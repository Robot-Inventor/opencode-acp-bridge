use super::*;

impl AgentService {
    pub(super) async fn fetch_agents(&self, cwd: &str) -> Vec<dto::AgentInfo> {
        match self.backend.agents(cwd).await {
            Ok(agents) => agents,
            Err(e) => {
                tracing::warn!(error = %e, "agents fetch failed — empty mode list");
                Vec::new()
            }
        }
    }

    pub(super) async fn set_mode(
        self: &Arc<Self>,
        req: acp::SetSessionModeRequest,
        responder: Responder<acp::SetSessionModeResponse>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let Some(entry) = self.session_entry(&req.session_id) else {
            return responder.respond_with_error(invalid("set_mode: unknown session"));
        };
        let mode = req.mode_id.0.to_string();
        if let Err(e) = self
            .switch_agent_logged(&entry, &req.session_id.0, &mode)
            .await
        {
            return responder
                .respond_with_internal_error(format!("opencode agent switch failed: {e}"));
        }
        tracing::info!(session = %req.session_id, mode, "session/set_mode -> opencode agent");
        responder.respond(acp::SetSessionModeResponse::new())?;
        notify(
            &cx,
            &req.session_id,
            acp::SessionUpdate::CurrentModeUpdate(acp::CurrentModeUpdate::new(mode)),
        )?;
        self.push_config_options(&req.session_id, &entry, &cx).await;
        Ok(())
    }

    pub(super) async fn set_config_option(
        self: &Arc<Self>,
        req: acp::SetSessionConfigOptionRequest,
        responder: Responder<acp::SetSessionConfigOptionResponse>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let Some(entry) = self.session_entry(&req.session_id) else {
            return responder.respond_with_error(invalid("set_config_option: unknown session"));
        };
        let reject = async |responder: Responder<acp::SetSessionConfigOptionResponse>,
                            message: String| {
            responder.respond_with_error(invalid(message))?;
            self.push_config_options(&req.session_id, &entry, &cx).await;
            Ok(())
        };
        let value = req.value.as_value_id().map(|v| v.0.as_ref()).unwrap_or("");
        let switched_mode = match req.config_id.0.as_ref() {
            "model" | "reasoning_effort" => {
                if let Err(message) = self
                    .apply_model_option(&req.session_id, &entry, req.config_id.0.as_ref(), value)
                    .await
                {
                    return reject(responder, message).await;
                }
                None
            }
            "agent" if value.is_empty() => {
                return reject(responder, "invalid agent value: empty".into()).await;
            }
            "agent" => {
                if let Err(e) = self
                    .switch_agent_logged(&entry, &req.session_id.0, value)
                    .await
                {
                    return responder
                        .respond_with_internal_error(format!("opencode agent switch failed: {e}"));
                }
                tracing::info!(
                    session = %req.session_id,
                    mode = value,
                    "set_config_option(agent) -> opencode agent"
                );
                Some(value.to_string())
            }
            other => {
                return responder.respond_with_error(invalid(format!(
                    "set_config_option: unknown config option {other:?}"
                )));
            }
        };
        let fresh = self.current_config_options(&entry).await;
        responder.respond(acp::SetSessionConfigOptionResponse::new(fresh))?;
        if let Some(mode) = switched_mode {
            notify(
                &cx,
                &req.session_id,
                acp::SessionUpdate::CurrentModeUpdate(acp::CurrentModeUpdate::new(mode)),
            )?;
        }
        self.push_config_options(&req.session_id, &entry, &cx).await;
        Ok(())
    }

    async fn apply_model_option(
        &self,
        session_id: &acp::SessionId,
        entry: &SessionEntry,
        config_id: &str,
        value: &str,
    ) -> Result<(), String> {
        if config_id == "model" && value == "__default__" {
            tracing::info!(session = %session_id, "set_config_option(model=__default__) no-op");
            return Ok(());
        }
        let target = if config_id == "model" {
            let Some(ids) = value.split_once('/') else {
                return Err(format!(
                    "invalid model value {value:?}: expected \"<provider>/<model>\""
                ));
            };
            Some(ids)
        } else {
            None
        };

        let mut models = self
            .backend
            .list_models(&entry.cwd)
            .await
            .unwrap_or_default();
        let switch_guard = entry.switch_lock.lock().await;
        let current = {
            let mode = entry.mode.lock().expect("mode lock");
            let model = entry.model.lock().expect("model lock").clone();
            entry
                .model_defaults
                .apply(&mut models, mode.as_deref(), model)
        }
        .0;
        let model = if let Some((provider, id)) = target {
            let Some(model) = find_model(&models, provider, id) else {
                return Err(format!("unknown model {value:?}: not in the model catalog"));
            };
            let variant = current
                .as_ref()
                .and_then(dto::ModelRef::effort)
                .filter(|effort| model.variants.iter().any(|v| v.id == *effort))
                .map(str::to_owned);
            dto::ModelRef {
                id: model.id.clone(),
                providerID: model.providerID.clone(),
                variant,
            }
        } else {
            let Some(mut model) = current else {
                return Err("cannot set reasoning effort before the session model is known".into());
            };
            let variant =
                (value != "__default__" && value != dto::DEFAULT_VARIANT).then_some(value);
            if let Some(effort) = variant
                && model.effort() != variant
                && !find_model(&models, &model.providerID, &model.id)
                    .is_some_and(|m| m.variants.iter().any(|v| v.id == effort))
            {
                return Err(format!(
                    "unknown reasoning effort {effort:?} for {}/{}",
                    model.providerID, model.id
                ));
            }
            model.variant = variant.map(str::to_owned);
            model
        };

        if let Err(e) = self.backend.set_model(&session_id.0, &model).await {
            let message = if target.is_some() {
                tracing::error!(
                    error = %e,
                    session = %session_id,
                    model = %value,
                    "set_model failed"
                );
                format!("model switch failed: {e}")
            } else {
                tracing::error!(
                    error = %e,
                    session = %session_id,
                    effort = value,
                    "set_model(effort) failed"
                );
                format!("reasoning effort switch failed: {e}")
            };
            return Err(message);
        }
        *entry.model.lock().expect("model lock") = Some(model);
        drop(switch_guard);
        if target.is_some() {
            tracing::info!(
                session = %session_id,
                model = %value,
                "set_config_option(model) -> opencode"
            );
        } else {
            tracing::info!(
                session = %session_id,
                effort = value,
                "set_config_option(reasoning_effort) -> opencode"
            );
        }
        Ok(())
    }

    pub(super) async fn apply_initial_config_options(
        &self,
        session_id: &acp::SessionId,
        entry: &SessionEntry,
        options: &[acp::InitialSessionConfigOption],
    ) {
        let value = |config_id: &str| {
            options
                .iter()
                .find(|option| option.config_id.0.as_ref() == config_id)
                .and_then(|option| option.value.as_value_id())
                .map(|value| value.0.as_ref())
        };
        if let Some(agent) = value("agent") {
            if agent.is_empty() {
                tracing::warn!(session = %session_id, "ignoring empty initial config option(agent)");
            } else {
                match self.switch_agent_logged(entry, &session_id.0, agent).await {
                    Ok(()) => tracing::info!(
                        session = %session_id,
                        mode = agent,
                        "initial config option(agent) -> opencode agent"
                    ),
                    Err(error) => tracing::warn!(
                        session = %session_id,
                        mode = agent,
                        %error,
                        "ignoring initial config option"
                    ),
                }
            }
        }
        for config_id in ["model", "reasoning_effort"] {
            let Some(value) = value(config_id) else {
                continue;
            };
            if let Err(error) = self
                .apply_model_option(session_id, entry, config_id, value)
                .await
            {
                tracing::warn!(
                    session = %session_id,
                    option = config_id,
                    value,
                    %error,
                    "ignoring initial config option"
                );
            }
        }
    }

    pub(super) async fn current_config_options(
        self: &Arc<Self>,
        entry: &SessionEntry,
    ) -> Vec<acp::SessionConfigOption> {
        if !self.config_options_supported.load(Ordering::SeqCst) {
            return Vec::new();
        }
        let agents = self.fetch_agents(&entry.cwd).await;
        let models = self.backend.list_models(&entry.cwd).await;
        let catalog_available = models.is_some();
        let mut models = models.unwrap_or_default();
        let mode = entry.mode.lock().expect("mode lock").clone();
        let (model, missing_details) = entry.model_defaults.apply(
            &mut models,
            mode.as_deref(),
            entry.model.lock().expect("model lock").clone(),
        );
        let limit = model
            .as_ref()
            .and_then(|m| find_model(&models, &m.providerID, &m.id))
            .and_then(|item| item.limit.as_ref().and_then(|l| l.context));
        if catalog_available || limit.is_some() {
            *entry.context_limit.lock().expect("context_limit lock") = limit;
        }
        build_config_options(
            &agents,
            &models,
            mode.as_deref(),
            model.as_ref(),
            missing_details,
        )
    }

    pub(super) async fn push_config_options(
        self: &Arc<Self>,
        session_id: &acp::SessionId,
        entry: &SessionEntry,
        cx: &ConnectionTo<Client>,
    ) {
        let options = self.current_config_options(entry).await;
        if options.is_empty() {
            return;
        }
        let update = acp::SessionUpdate::ConfigOptionUpdate(acp::ConfigOptionUpdate::new(options));
        tracing::info!(session = %session_id, "config_option_update push");
        let _ = notify(cx, session_id, update);
    }

    async fn switch_agent_logged(
        &self,
        entry: &SessionEntry,
        session_id: &str,
        agent: &str,
    ) -> Result<(), String> {
        let _guard = entry.switch_lock.lock().await;
        match self.backend.set_agent(session_id, agent).await {
            Ok(()) => {
                *entry.mode.lock().expect("mode lock") = Some(agent.to_string());
                Ok(())
            }
            Err(e) => {
                tracing::error!(error = %e, session = %session_id, mode = %agent, "set_agent failed");
                Err(e.to_string())
            }
        }
    }

    pub(super) async fn track_agent_model(
        self: &Arc<Self>,
        session_id: &acp::SessionId,
        event: &dto::SessionEvent,
        entry: &SessionEntry,
        cx: &ConnectionTo<Client>,
        remote: bool,
    ) -> Result<bool, AcpError> {
        let (agent_prefix, model_prefix, echo_prefix) = if remote {
            ("remote agent switch: ", "remote model switch: ", "remote ")
        } else {
            ("", "", "")
        };
        let (event_agent, event_model): (Option<&str>, Option<&dto::ModelRef>) = match event {
            dto::SessionEvent::AgentSelected(sel) if sel.sessionID == session_id.0.as_ref() => {
                (Some(&sel.agent), None)
            }
            dto::SessionEvent::ModelSelected(sel) if sel.sessionID == session_id.0.as_ref() => {
                (None, Some(&sel.model))
            }
            dto::SessionEvent::StepStarted(s) if s.session.sessionID == session_id.0.as_ref() => {
                (s.agent.as_deref(), s.model.as_ref())
            }
            _ => (None, None),
        };
        let mut any_changed = false;
        if let Some(agent) = event_agent {
            let changed = track_mode(entry, agent);
            if changed {
                any_changed = true;
                tracing::info!(session = %session_id, agent, "{agent_prefix}current mode -> {agent}");
                notify(
                    cx,
                    session_id,
                    acp::SessionUpdate::CurrentModeUpdate(acp::CurrentModeUpdate::new(
                        agent.to_string(),
                    )),
                )?;
            } else {
                tracing::debug!(
                    session = %session_id,
                    agent,
                    "{echo_prefix}agent echo suppressed (tracked mode unchanged)"
                );
            }
        }
        if let Some(model) = event_model {
            let changed = track_model(entry, model);
            if changed {
                any_changed = true;
                tracing::info!(
                    session = %session_id,
                    model = %format!("{}/{}", model.providerID, model.id),
                    "{model_prefix}current model -> {}/{}",
                    model.providerID,
                    model.id
                );
            } else {
                tracing::debug!(
                    session = %session_id,
                    model = %format!("{}/{}", model.providerID, model.id),
                    "{echo_prefix}model echo suppressed (tracked model unchanged)"
                );
            }
        }
        if any_changed {
            self.push_config_options(session_id, entry, cx).await;
        }
        let is_selection = matches!(
            event,
            dto::SessionEvent::AgentSelected(_) | dto::SessionEvent::ModelSelected(_)
        );
        Ok(is_selection && (!remote || event_agent.is_some() || event_model.is_some()))
    }
}

#[derive(Default)]
pub(super) struct SessionModelDefaults {
    pub(super) location_model: Option<dto::ModelInfo>,
    pub(super) agent_models: HashMap<String, dto::ModelRef>,
}

impl SessionModelDefaults {
    pub(super) fn apply(
        &self,
        models: &mut Vec<dto::ModelInfo>,
        mode: Option<&str>,
        selected: Option<dto::ModelRef>,
    ) -> (Option<dto::ModelRef>, bool) {
        if let Some(model) = &self.location_model
            && (!models.is_empty()
                || selected.as_ref().is_none_or(|selected| {
                    selected.providerID == model.providerID && selected.id == model.id
                }))
            && find_model(models, &model.providerID, &model.id).is_none()
        {
            models.push(model.clone());
        }

        let agent_model = mode.and_then(|mode| self.agent_models.get(mode));
        let explicit = selected.is_some();
        if let Some(mut model) = selected.or_else(|| agent_model.cloned()) {
            if let Some(info) = find_model(models, &model.providerID, &model.id) {
                if !explicit {
                    model.variant = model
                        .variant
                        .filter(|variant| info.variants.iter().any(|item| item.id == *variant));
                }
                return (Some(model), false);
            }

            if explicit
                && !self.agent_models.values().any(|agent_model| {
                    agent_model.providerID == model.providerID && agent_model.id == model.id
                })
            {
                return (Some(model), false);
            }

            models.push(dto::ModelInfo {
                id: model.id.clone(),
                providerID: model.providerID.clone(),
                modelID: None,
                name: None,
                limit: None,
                variants: Vec::new(),
            });
            if !explicit {
                model.variant = None;
            }
            return (Some(model), true);
        }

        let model = self.location_model.as_ref().map(|model| dto::ModelRef {
            id: model.id.clone(),
            providerID: model.providerID.clone(),
            variant: None,
        });
        (model, false)
    }
}

pub(super) fn to_session_modes(agents: &[dto::AgentInfo]) -> Vec<acp::SessionMode> {
    agents
        .iter()
        .filter(|a| visible_agent(a))
        .map(|a| {
            let mut mode = acp::SessionMode::new(a.id.clone(), a.name.clone());
            if let Some(d) = &a.description {
                mode = mode.description(d.clone());
            }
            mode
        })
        .collect()
}

pub(super) fn default_mode_id(agents: &[dto::AgentInfo]) -> Option<String> {
    agents
        .iter()
        .find(|a| !a.hidden && a.mode.as_deref() == Some("primary"))
        .or_else(|| agents.iter().find(|a| visible_agent(a)))
        .map(|a| a.id.clone())
}

pub(super) fn initial_model_selection(
    options: &[acp::InitialSessionConfigOption],
) -> Option<dto::ModelRef> {
    let option = options
        .iter()
        .find(|option| option.config_id.0.as_ref() == "model")?;
    let value = option.value.as_value_id()?;
    let (provider_id, id) = value.0.split_once('/')?;
    Some(dto::ModelRef {
        id: id.to_string(),
        providerID: provider_id.to_string(),
        variant: None,
    })
}

pub(super) fn restored_selection(
    info: Option<&dto::SessionInfo>,
    records: &[dto::MessageRecord],
    agents: &[dto::AgentInfo],
) -> (Option<String>, Option<dto::ModelRef>) {
    let last = records.iter().rev().find(|r| r.kind == "assistant");
    let agent = info
        .and_then(|info| info.agent.clone())
        .or_else(|| last.and_then(|r| r.agent.clone()))
        .or_else(|| default_mode_id(agents));
    let model = info
        .and_then(|info| info.model.clone())
        .or_else(|| last.and_then(|r| r.model.clone()));
    (agent, model)
}

fn track_mode(entry: &SessionEntry, agent: &str) -> bool {
    let mut mode = entry.mode.lock().expect("mode lock");
    if mode.as_deref() != Some(agent) {
        *mode = Some(agent.to_string());
        true
    } else {
        false
    }
}

fn track_model(entry: &SessionEntry, model: &dto::ModelRef) -> bool {
    let mut tracked = entry.model.lock().expect("model lock");
    if tracked
        .as_ref()
        .is_none_or(|tracked| !tracked.same_selection(model))
    {
        *tracked = Some(model.clone());
        true
    } else {
        false
    }
}

fn find_model<'a>(
    models: &'a [dto::ModelInfo],
    provider: &str,
    id: &str,
) -> Option<&'a dto::ModelInfo> {
    models
        .iter()
        .find(|item| item.providerID == provider && item.id == id)
}

fn visible_agent(a: &dto::AgentInfo) -> bool {
    !a.hidden && matches!(a.mode.as_deref(), Some("primary") | Some("all"))
}

pub(super) fn build_config_options(
    agents: &[dto::AgentInfo],
    models: &[dto::ModelInfo],
    current_agent: Option<&str>,
    current_model: Option<&dto::ModelRef>,
    missing_model_details: bool,
) -> Vec<acp::SessionConfigOption> {
    let mut options = Vec::with_capacity(3);

    let visible: Vec<&dto::AgentInfo> = agents.iter().filter(|a| visible_agent(a)).collect();
    if let Some(current) = current_agent
        && visible.iter().any(|a| a.id == current)
    {
        let select_options: Vec<acp::SessionConfigSelectOption> = visible
            .iter()
            .map(|a| acp::SessionConfigSelectOption::new(a.id.clone(), a.name.clone()))
            .collect();
        options.push(
            acp::SessionConfigOption::select(
                "agent",
                "Agent",
                current.to_string(),
                acp::SessionConfigSelectOptions::Ungrouped(select_options),
            )
            .category(acp::SessionConfigOptionCategory::Mode),
        );
    }

    if !models.is_empty() {
        let mut groups: Vec<acp::SessionConfigSelectGroup> = Vec::new();
        for m in models {
            let entry = groups
                .iter_mut()
                .find(|g| g.group.0.as_ref() == m.providerID);
            let name = m
                .name
                .clone()
                .unwrap_or_else(|| m.modelID.clone().unwrap_or_else(|| m.id.clone()));
            let option =
                acp::SessionConfigSelectOption::new(format!("{}/{}", m.providerID, m.id), name);
            match entry {
                Some(group) => group.options.push(option),
                None => groups.push(acp::SessionConfigSelectGroup::new(
                    m.providerID.clone(),
                    m.providerID.clone(),
                    vec![option],
                )),
            }
        }
        let current = current_model
            .map(|m| format!("{}/{}", m.providerID, m.id))
            .unwrap_or_else(|| "__default__".to_string());
        if current_model.is_none()
            && let Some(first) = groups.first_mut()
        {
            first.options.insert(0, default_option());
        }
        options.push(
            acp::SessionConfigOption::select(
                "model",
                "Model",
                current,
                acp::SessionConfigSelectOptions::Grouped(groups),
            )
            .category(acp::SessionConfigOptionCategory::Model),
        );
    }

    let current_model_info =
        current_model.and_then(|current| find_model(models, &current.providerID, &current.id));
    if let Some(model) = current_model_info {
        let current_variant = current_model.and_then(dto::ModelRef::effort);
        let has_variants = !model.variants.is_empty();
        if has_variants || current_variant.is_some() || missing_model_details {
            let mut values = vec![default_option()];
            if let Some(variant) = current_variant
                && !model.variants.iter().any(|v| v.id == variant)
            {
                values.push(acp::SessionConfigSelectOption::new(
                    variant.to_string(),
                    effort_label(variant),
                ));
            }
            for variant in model
                .variants
                .iter()
                .filter(|variant| variant.id != dto::DEFAULT_VARIANT)
            {
                values.push(acp::SessionConfigSelectOption::new(
                    variant.id.clone(),
                    effort_label(&variant.id),
                ));
            }
            let current = current_variant.unwrap_or("__default__");
            options.push(
                acp::SessionConfigOption::select(
                    "reasoning_effort",
                    "Reasoning effort",
                    current.to_string(),
                    acp::SessionConfigSelectOptions::Ungrouped(values),
                )
                .category(acp::SessionConfigOptionCategory::ThoughtLevel),
            );
        }
    }

    options
}

fn default_option() -> acp::SessionConfigSelectOption {
    acp::SessionConfigSelectOption::new("__default__", "Default")
}

fn effort_label(id: &str) -> String {
    let mut chars = id.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
        None => id.to_string(),
    }
}
