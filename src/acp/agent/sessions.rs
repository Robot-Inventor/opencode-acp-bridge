use super::configuration::{restored_selection, to_session_modes};
use super::*;

fn restored_modes(
    current: Option<&str>,
    modes: Vec<acp::SessionMode>,
) -> Option<acp::SessionModeState> {
    current
        .filter(|_| !modes.is_empty())
        .map(|id| acp::SessionModeState::new(id.to_owned(), modes))
}

impl AgentService {
    pub(super) async fn new_session(
        self: &Arc<Self>,
        req: acp::NewSessionRequest,
        responder: Responder<acp::NewSessionResponse>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let cwd = req.cwd;
        if !cwd.is_absolute() {
            return responder.respond_with_error(AcpError::invalid_params().data(
                serde_json::json!({
                    "message": "newSession.cwd must be an absolute path"
                }),
            ));
        }
        let cwd = cwd.to_string_lossy().to_string();
        let session_id = match self.backend.create_session(&cwd).await {
            Ok(id) => id,
            Err(e) => {
                tracing::error!(error = %e, "backend create_session failed");
                return responder
                    .respond_with_internal_error(format!("opencode session creation failed: {e}"));
            }
        };
        let agents = match self.backend.agents(&cwd).await {
            Ok(a) => a,
            Err(e) => {
                tracing::warn!(error = %e, "agents fetch failed — empty mode list");
                Vec::new()
            }
        };
        let modes = to_session_modes(&agents);
        let current = default_mode_id(&agents);
        let config_options_supported = self.config_options_supported.load(Ordering::SeqCst);
        let (models, location_model) = if config_options_supported {
            tokio::join!(
                self.backend.list_models(&cwd),
                self.backend.default_model(&cwd)
            )
        } else {
            (None, None)
        };
        let model_defaults = SessionModelDefaults {
            location_model: location_model
                .filter(|model| !model.id.is_empty() && !model.providerID.is_empty()),
            agent_models: agents
                .iter()
                .filter_map(|agent| Some((agent.id.clone(), agent.model.clone()?)))
                .filter(|(_, model)| !model.id.is_empty() && !model.providerID.is_empty())
                .collect(),
        };
        let options = if config_options_supported {
            let mut models = models.unwrap_or_default();
            let (model, missing_details) =
                model_defaults.apply(&mut models, current.as_deref(), None);
            build_config_options(
                &agents,
                &models,
                current.as_deref(),
                model.as_ref(),
                missing_details,
            )
        } else {
            Vec::new()
        };
        let session_id = acp::SessionId::from(session_id);
        self.sessions.lock().expect("sessions lock").insert(
            session_id.clone(),
            Arc::new(SessionEntry {
                mode: Mutex::new(current.clone()),
                model_defaults,
                kind: SessionKind::Root,
                cursors: self.new_cursor_timeline(),
                ..SessionEntry::new(cwd.clone())
            }),
        );
        tracing::info!(%session_id, modes = %modes.len(), current_mode = ?current, "ACP newSession -> opencode session");
        let response = acp::NewSessionResponse::new(session_id.clone())
            .modes(current.map(|id| acp::SessionModeState::new(id, modes)))
            .config_options((!options.is_empty()).then_some(options));
        responder.respond(response)?;
        self.spawn_commands_push(&session_id, &cwd, &cx);
        Ok(())
    }

    pub(super) async fn list_sessions(
        &self,
        req: acp::ListSessionsRequest,
        responder: Responder<acp::ListSessionsResponse>,
    ) -> Result<(), AcpError> {
        let cwd = req.cwd.as_ref().map(|p| p.to_string_lossy().to_string());
        let (sessions, next) = match self
            .backend
            .list_sessions(cwd.as_deref(), req.cursor.as_deref())
            .await
        {
            Ok(ok) => ok,
            Err(e) => {
                tracing::error!(error = %e, "backend list_sessions failed");
                return responder
                    .respond_with_internal_error(format!("failed to list sessions: {e}"));
            }
        };
        let mapped: Vec<acp::SessionInfo> = sessions
            .iter()
            .map(|s| to_acp_session_info(s, cwd.as_deref()))
            .collect();
        tracing::info!(sessions = mapped.len(), ?next, "ACP session/list");
        responder.respond(acp::ListSessionsResponse::new(mapped).next_cursor(next))
    }

    pub(super) async fn set_session_title(
        &self,
        req: acp::SetSessionTitleRequest,
        responder: Responder<acp::SetSessionTitleResponse>,
    ) -> Result<(), AcpError> {
        if req.title.is_empty() {
            return responder.respond_with_error(AcpError::invalid_params().data(
                serde_json::json!({
                    "message": "Title must not be empty"
                }),
            ));
        }

        match self
            .backend
            .set_session_title(&req.session_id.0, &req.title)
            .await
        {
            Ok(()) => responder.respond(acp::SetSessionTitleResponse::new(req.title)),
            Err(e)
                if matches!(
                    e.downcast_ref::<crate::opencode::api::ApiError>(),
                    Some(crate::opencode::api::ApiError::Http { status: 404, .. })
                ) =>
            {
                responder.respond_with_error(acp::Error::session_not_found(req.session_id).into())
            }
            Err(e) => {
                tracing::error!(error = %e, session = %req.session_id, "backend set_session_title failed");
                responder
                    .respond_with_internal_error(format!("opencode session rename failed: {e}"))
            }
        }
    }

    pub(super) async fn resume_session(
        self: &Arc<Self>,
        req: acp::ResumeSessionRequest,
        responder: Responder<acp::ResumeSessionResponse>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let records = match self.backend.messages(&req.session_id.0).await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, session = %req.session_id, "resume: messages fetch failed (mode falls back to the default)");
                Vec::new()
            }
        };
        let agents = self.fetch_agents(&req.cwd.to_string_lossy()).await;
        let session_info = match self.backend.get_session(&req.session_id.0).await {
            Ok(info) => Some(info),
            Err(e) => {
                tracing::warn!(error = %e, session = %req.session_id, "resume: get_session failed (agent/model fall back to messages/catalog)");
                None
            }
        };
        let models = if self.config_options_supported.load(Ordering::SeqCst) {
            self.backend.list_models(&req.cwd.to_string_lossy()).await
        } else {
            None
        };
        let (current, current_model) = restored_selection(session_info.as_ref(), &records, &agents);
        let modes = to_session_modes(&agents);
        self.sessions.lock().expect("sessions lock").insert(
            req.session_id.clone(),
            Arc::new(SessionEntry {
                mode: Mutex::new(current.clone()),
                model: Mutex::new(current_model.clone()),
                kind: SessionKind::from_info(session_info.as_ref()),
                cursors: self.new_cursor_timeline(),
                ..SessionEntry::new(req.cwd.to_string_lossy().into_owned())
            }),
        );
        let response = acp::ResumeSessionResponse::new()
            .modes(restored_modes(current.as_deref(), modes))
            .config_options(self.restored_config_options(
                &agents,
                models.as_deref(),
                current.as_deref(),
                current_model.as_ref(),
            ));
        tracing::info!(session = %req.session_id, "ACP session/resume (no replay)");
        responder.respond(response)?;
        self.spawn_commands_push(&req.session_id, req.cwd.to_string_lossy().as_ref(), &cx);
        Ok(())
    }

    pub(super) async fn delete_session(
        &self,
        req: acp::DeleteSessionRequest,
        responder: Responder<acp::DeleteSessionResponse>,
    ) -> Result<(), AcpError> {
        self.sessions
            .lock()
            .expect("sessions lock")
            .remove(&req.session_id);
        match self.backend.delete_session(&req.session_id.0).await {
            Ok(()) => {
                tracing::info!(session = %req.session_id, "ACP session/delete -> opencode");
                responder.respond(acp::DeleteSessionResponse::new())
            }
            Err(e) => {
                tracing::error!(error = %e, session = %req.session_id, "backend delete_session failed");
                responder
                    .respond_with_internal_error(format!("opencode session deletion failed: {e}"))
            }
        }
    }

    /// Release 0.4.0 `session/close`: the client is done with the session.
    /// Per the ACP contract, ongoing work is cancelled (the exact
    /// `session/cancel` semantics: flag the turn loop + best-effort
    /// interrupt) and the session's resources are freed. opencode has NO
    /// close concept (OpenAPI probe: no close endpoint exists; sessions
    /// live in the server store until deleted), so this is a bridge-local
    /// cleanup: the tracked entry is dropped and the opencode session is
    /// left intact. Unknown sessions are a no-op success (nothing to free).
    pub(super) async fn close_session(
        &self,
        req: acp::CloseSessionRequest,
        responder: Responder<acp::CloseSessionResponse>,
    ) -> Result<(), AcpError> {
        let Some(entry) = self
            .sessions
            .lock()
            .expect("sessions lock")
            .remove(&req.session_id)
        else {
            tracing::info!(session = %req.session_id, "ACP session/close (unknown session — no-op)");
            return responder.respond(acp::CloseSessionResponse::new());
        };
        entry.cancel_epoch.fetch_add(1, Ordering::AcqRel);
        entry.cancel.store(true, Ordering::Release);
        entry.background_cancel_done.store(false, Ordering::Release);
        self.cancel_session_work(&req.session_id.0, &entry).await;
        entry.background_cancel_done.store(true, Ordering::Release);
        tracing::info!(session = %req.session_id, "ACP session/close -> unregistered (opencode session kept)");
        responder.respond(acp::CloseSessionResponse::new())
    }

    /// Release 0.4.0 `session/fork`: fork an opencode session at its LATEST
    /// boundary (`POST /api/session/{id}/fork`, body `{"before": null}` —
    /// the ACP request has no boundary field, so the fork copies the full
    /// transcript up to now). The fork response's `agent`/`model` are
    /// authoritative for the new session's mode/config-option current values
    /// (wire-verified: a forked session inherits the parent's agent and
    /// model). The request `cwd` is bridge-side only — opencode forks
    /// inherit the parent's location (no fork-into-directory support), so it
    /// is used for the catalog fetch and the tracked entry, while the
    /// response carries the server's real values. `additional_directories`
    /// and `mcp_servers` are not modeled on the wire and are ignored.
    pub(super) async fn fork_session(
        self: &Arc<Self>,
        req: acp::ForkSessionRequest,
        responder: Responder<acp::ForkSessionResponse>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        if !req.cwd.is_absolute() {
            return responder.respond_with_error(AcpError::invalid_params().data(
                serde_json::json!({
                    "message": "fork.cwd must be an absolute path"
                }),
            ));
        }
        let boundary = if let Some(cursor) = &req.cursor_id {
            // Reject a foreign or malformed cursor before any backend I/O.
            let Some(target) = cursors::cursor_target(&req.session_id, cursor) else {
                return responder.respond_with_error(
                    AcpError::invalid_params()
                        .data(serde_json::json!({"message": "invalid session cursor"})),
                );
            };
            let records = match self.backend.cursor_messages(&req.session_id.0, true).await {
                Ok(records) => records,
                Err(error) => {
                    tracing::warn!(%error, session = %req.session_id, "could not read cursor history");
                    return responder.respond_with_error(
                        AcpError::invalid_params().data(
                            serde_json::json!({"message": "could not resolve session cursor"}),
                        ),
                    );
                }
            };
            let registered_root = {
                let sessions = self.sessions.lock().expect("sessions lock");
                sessions
                    .get(&req.session_id)
                    .map(|entry| entry.kind == SessionKind::Root)
            };
            let known_root = match registered_root {
                Some(known_root) => known_root,
                None => match self.backend.get_session(&req.session_id.0).await {
                    Ok(info) => info.parentID.is_none(),
                    Err(error) => {
                        tracing::warn!(
                            %error,
                            session = %req.session_id,
                            "could not verify session for cursor validation"
                        );
                        return responder.respond_with_internal_error(
                            "could not verify the session for cursor validation".to_string(),
                        );
                    }
                },
            };
            let compaction_supported =
                self.compaction_supported.load(Ordering::SeqCst) && known_root;
            let Some(boundary) = cursors::fork_boundary(target, &records, |records| {
                replay::replay_updates(
                    records,
                    self.no_aft,
                    compaction_supported,
                    &[],
                    self.show_synthetic,
                    None,
                )
            }) else {
                return responder.respond_with_error(
                    AcpError::invalid_params()
                        .data(serde_json::json!({"message": "invalid session cursor"})),
                );
            };
            Some(boundary)
        } else {
            None
        };
        let info = match self.backend.fork_session(&req.session_id.0, boundary).await {
            Ok(info) => info,
            Err(error) if error.is::<dto::ForkBoundaryChanged>() => {
                return responder.respond_with_error(
                    AcpError::invalid_params()
                        .data(serde_json::json!({"message": error.to_string()})),
                );
            }
            Err(e) => {
                tracing::error!(error = %e, session = %req.session_id, "backend fork_session failed");
                return responder
                    .respond_with_internal_error(format!("opencode session fork failed: {e}"));
            }
        };
        let new_id = acp::SessionId::from(info.id.clone());
        let cwd = req.cwd.to_string_lossy().to_string();
        let agents = self.fetch_agents(&cwd).await;
        let current = info.agent.clone().or_else(|| default_mode_id(&agents));
        let current_model = info.model.clone();
        let modes = to_session_modes(&agents);
        self.sessions.lock().expect("sessions lock").insert(
            new_id.clone(),
            Arc::new(SessionEntry {
                mode: Mutex::new(current.clone()),
                model: Mutex::new(current_model.clone()),
                kind: SessionKind::from_info(Some(&info)),
                cursors: self.new_cursor_timeline(),
                ..SessionEntry::new(cwd.clone())
            }),
        );
        let mut response = acp::ForkSessionResponse::new(new_id.clone())
            .modes(restored_modes(current.as_deref(), modes));
        if self.config_options_supported.load(Ordering::SeqCst) {
            let options = build_config_options(
                &agents,
                self.backend
                    .list_models(&cwd)
                    .await
                    .as_deref()
                    .unwrap_or(&[]),
                current.as_deref(),
                current_model.as_ref(),
                false,
            );
            response = response.config_options((!options.is_empty()).then_some(options));
        }
        tracing::info!(session = %req.session_id, fork = %new_id, "ACP session/fork -> opencode");
        responder.respond(response)?;
        self.spawn_commands_push(&new_id, &cwd, &cx);
        Ok(())
    }

    fn new_cursor_timeline(&self) -> Option<Mutex<cursors::Timeline>> {
        self.cursors_supported
            .load(Ordering::SeqCst)
            .then(Mutex::default)
    }

    pub(super) async fn load_session(
        self: &Arc<Self>,
        req: acp::LoadSessionRequest,
        responder: Responder<acp::LoadSessionResponse>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let cursor_records = if self.cursors_supported.load(Ordering::SeqCst) {
            self.backend
                .cursor_messages(&req.session_id.0, true)
                .await
                .inspect_err(|error| tracing::warn!(%error, "could not load cursor history"))
                .ok()
        } else {
            None
        };
        let mut timeline = cursor_records.is_some().then(cursors::Timeline::default);
        let records = match if let Some(records) = cursor_records {
            Ok(records)
        } else {
            self.backend.messages(&req.session_id.0).await
        } {
            Ok(r) => r,
            Err(e) => {
                tracing::error!(error = %e, session = %req.session_id, "load: messages fetch failed");
                return responder
                    .respond_with_internal_error(format!("failed to load session messages: {e}"));
            }
        };
        let session_info = self.backend.get_session(&req.session_id.0).await
            .inspect_err(|e| tracing::warn!(error = %e, session = %req.session_id, "load: get_session failed"))
            .ok();
        let children = self.discover_children(&req.session_id.0, &records).await;
        let child_metas: Vec<replay::ReplayChildMeta> = children
            .iter()
            .flat_map(|child| child.metas.iter().cloned())
            .collect();
        let cwd = req.cwd.to_string_lossy();
        let project = |records: &[dto::MessageRecord]| {
            replay::replay_updates(
                records,
                self.no_aft,
                self.session_compaction_supported(session_info.as_ref()),
                &child_metas,
                self.show_synthetic,
                Some(cwd.as_ref()),
            )
        };
        let updates = if let Some(timeline) = &mut timeline {
            timeline.replay(&req.session_id, &records, project)
        } else {
            project(&records)
        };
        self.stream_stored_history(&req.session_id, updates, &children, Some(cwd.as_ref()), &cx)?;
        let agents = self.fetch_agents(&req.cwd.to_string_lossy()).await;
        let models = if self.config_options_supported.load(Ordering::SeqCst) {
            self.backend.list_models(&req.cwd.to_string_lossy()).await
        } else {
            None
        };
        let (current, current_model) = restored_selection(session_info.as_ref(), &records, &agents);
        let modes = to_session_modes(&agents);
        let child_histories = children
            .iter()
            .filter(|_| self.subagent_supported.load(Ordering::SeqCst));
        let recovery_floors = std::iter::once((req.session_id.0.as_ref(), records.as_slice()))
            .chain(
                child_histories.map(|child| (child.session_id.as_str(), child.records.as_slice())),
            )
            .filter_map(|(id, records)| Some((id.to_owned(), Arc::new(records.first()?.clone()))))
            .collect();
        self.sessions.lock().expect("sessions lock").insert(
            req.session_id.clone(),
            Arc::new(SessionEntry {
                recovery_floors,
                mode: Mutex::new(current.clone()),
                model: Mutex::new(current_model.clone()),
                subagents: Mutex::new(updates::SubagentTracker::with_replayed_links(
                    child_metas
                        .into_iter()
                        .filter(|child| child.include_session_reference)
                        .map(|child| (child.call_id, child.session_id)),
                )),
                kind: SessionKind::from_info(session_info.as_ref()),
                cursors: timeline.map(Mutex::new),
                ..SessionEntry::new(cwd.into_owned())
            }),
        );
        let response = acp::LoadSessionResponse::new()
            .modes(restored_modes(current.as_deref(), modes))
            .config_options(self.restored_config_options(
                &agents,
                models.as_deref(),
                current.as_deref(),
                current_model.as_ref(),
            ));
        responder.respond(response)?;
        self.spawn_commands_push(&req.session_id, req.cwd.to_string_lossy().as_ref(), &cx);
        Ok(())
    }

    fn restored_config_options(
        &self,
        agents: &[dto::AgentInfo],
        models: Option<&[dto::ModelInfo]>,
        current: Option<&str>,
        model: Option<&dto::ModelRef>,
    ) -> Option<Vec<acp::SessionConfigOption>> {
        self.config_options_supported
            .load(Ordering::SeqCst)
            .then(|| {
                build_config_options(agents, models.unwrap_or_default(), current, model, false)
            })
            .filter(|options| !options.is_empty())
    }

    /// Announce discovered children, stream the replayed parent updates,
    /// then replay each child's stored history — the wire order shared by
    /// `session/load` (attached) and `_session/read` (preview).
    fn stream_stored_history(
        self: &Arc<Self>,
        session_id: &acp::SessionId,
        updates: Vec<acp::SessionUpdate>,
        children: &[DiscoveredChild],
        cwd: Option<&str>,
        cx: &ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        if self.subagent_supported.load(Ordering::SeqCst) {
            let announce_cwd = cwd.unwrap_or_default();
            for child in children {
                cx.send_notification(acp::SessionNotification::new(
                    session_id.clone(),
                    updates::subagent_announce(
                        &child.session_id,
                        &child.title,
                        announce_cwd,
                        false,
                    ),
                ))?;
            }
        }
        for update in updates {
            cx.send_notification(acp::SessionNotification::new(session_id.clone(), update))?;
        }
        if self.subagent_supported.load(Ordering::SeqCst) {
            for child in children {
                let child_session = acp::SessionId::from(child.session_id.clone());
                for update in replay::replay_updates(
                    &child.records,
                    self.no_aft,
                    false,
                    &[],
                    self.show_synthetic,
                    cwd,
                ) {
                    cx.send_notification(acp::SessionNotification::new(
                        child_session.clone(),
                        update,
                    ))?;
                }
            }
        }
        Ok(())
    }

    pub(super) async fn session_read(
        self: &Arc<Self>,
        req: SessionReadRequest,
        responder: Responder<serde_json::Value>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        if req.session_id.0.is_empty() {
            return responder.respond_with_error(AcpError::invalid_params().data(
                serde_json::json!({
                    "message": "_session/read sessionId must be a non-empty string"
                }),
            ));
        }
        let cwd = match req.cwd {
            None => None,
            Some(cwd) if cwd.is_absolute() => Some(cwd.to_string_lossy().to_string()),
            Some(_) => {
                return responder.respond_with_error(AcpError::invalid_params().data(
                    serde_json::json!({
                        "message": "_session/read cwd must be an absolute path"
                    }),
                ));
            }
        };
        if let Some(SessionReadOrigin::Cursor { cursor_id }) = &req.replay_from {
            return responder.respond_with_error(AcpError::invalid_params().data(
                serde_json::json!({
                    "reason": "invalid_cursor",
                    "message": format!(
                        "the bridge never issues read cursors, so {cursor_id} cannot continue this read; read without replayFrom instead"
                    ),
                }),
            ));
        }
        let open = self
            .sessions
            .lock()
            .expect("sessions lock")
            .contains_key(&req.session_id);
        // `insert` returns false when the id is already claimed — a single
        // locked step that rejects a second concurrent read of the session.
        if open
            || !self
                .reads
                .lock()
                .expect("read guard lock")
                .insert(req.session_id.clone())
        {
            return responder.respond_with_error(
                AcpError::new(
                    agent_client_protocol::ErrorCode::INVALID_REQUEST,
                    format!("session {} is open on this connection", req.session_id),
                )
                .data(serde_json::json!({"reason": "session_already_open"})),
            );
        }
        let streamed: Result<(), AcpError> = async {
            let info = match self.backend.get_session(&req.session_id.0).await {
                Ok(info) => Some(info),
                Err(error)
                    if matches!(
                        error.downcast_ref::<crate::opencode::api::ApiError>(),
                        Some(crate::opencode::api::ApiError::Http { status: 404, .. })
                    ) =>
                {
                    return Err(acp::Error::session_not_found(req.session_id.clone()).into());
                }
                Err(error) => {
                    tracing::warn!(
                        error = %error,
                        session = %req.session_id,
                        "read: get_session failed — streaming the stored history anyway"
                    );
                    None
                }
            };
            if info.as_ref().is_some_and(|info| info.parentID.is_some()) {
                return Err(AcpError::invalid_params().data(serde_json::json!({
                    "message": "subagent child sessions replay as part of their parent session"
                })));
            }
            // No request cwd → the location recorded on the opencode session.
            let cwd = cwd.or_else(|| {
                info.as_ref()
                    .and_then(|info| info.location.as_ref())
                    .map(|location| location.directory.clone())
                    .filter(|directory| !directory.is_empty())
            });
            let records = match self.backend.messages(&req.session_id.0).await {
                Ok(records) => records,
                Err(error) => {
                    tracing::error!(
                        error = %error,
                        session = %req.session_id,
                        "read: messages fetch failed"
                    );
                    return Err(AcpError::new(
                        agent_client_protocol::ErrorCode::INTERNAL_ERROR,
                        format!("failed to load session messages: {error}"),
                    ));
                }
            };
            let children = self.discover_children(&req.session_id.0, &records).await;
            let child_metas: Vec<replay::ReplayChildMeta> = children
                .iter()
                .flat_map(|child| child.metas.iter().cloned())
                .collect();
            let updates = replay::replay_updates(
                &records,
                self.no_aft,
                self.session_compaction_supported(info.as_ref()),
                &child_metas,
                self.show_synthetic,
                cwd.as_deref(),
            );
            self.stream_stored_history(&req.session_id, updates, &children, cwd.as_deref(), &cx)?;
            Ok(())
        }
        .await;
        // An attach that interleaves the read fails the response, marking
        // the preview as invalidated rather than authoritative.
        let streamed = match streamed {
            Ok(())
                if self
                    .sessions
                    .lock()
                    .expect("sessions lock")
                    .contains_key(&req.session_id) =>
            {
                Err(AcpError::new(
                    agent_client_protocol::ErrorCode::INVALID_REQUEST,
                    format!(
                        "session {} was opened concurrently during the read",
                        req.session_id
                    ),
                )
                .data(serde_json::json!({"reason": "session_already_open"})))
            }
            outcome => outcome,
        };
        self.reads
            .lock()
            .expect("read guard lock")
            .remove(&req.session_id);
        match streamed {
            Ok(()) => {
                tracing::info!(
                    session = %req.session_id,
                    "ACP _session/read -> stored history replayed (read-only)"
                );
                responder.respond(serde_json::json!({}))
            }
            Err(error) => responder.respond_with_error(error),
        }
    }

    async fn discover_children(
        self: &Arc<Self>,
        parent_id: &str,
        records: &[dto::MessageRecord],
    ) -> Vec<DiscoveredChild> {
        let Ok(mut children) = self.backend.list_children(parent_id).await else {
            tracing::debug!(parent = %parent_id, "replay: children discovery unavailable/failed — parent-only replay");
            return Vec::new();
        };
        if children.is_empty() {
            return Vec::new();
        }
        let calls: Vec<(String, Option<String>)> = records
            .iter()
            .rev()
            .filter(|r| r.kind == "assistant")
            .flat_map(|r| r.content.iter().flatten())
            .filter_map(|p| match p {
                dto::Part::Tool {
                    id, name, state, ..
                } if updates::is_spawner_name(name)
                    && matches!(
                        state.as_ref(),
                        dto::ToolState::Running { .. } | dto::ToolState::Completed { .. }
                    ) =>
                {
                    let continuation = state
                        .input()
                        .and_then(|input| input.get("sessionID"))
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string);
                    Some((id.clone(), continuation))
                }
                _ => None,
            })
            .collect();
        if calls.is_empty() {
            return Vec::new();
        }
        children.sort_by_key(|c| {
            c.time
                .as_ref()
                .and_then(|t| t.get("created"))
                .and_then(|v| v.as_u64())
                .unwrap_or(0)
        });
        let by_id: HashMap<String, usize> = children
            .iter()
            .enumerate()
            .map(|(index, child)| (child.id.clone(), index))
            .collect();
        let mut pairs = Vec::new();
        let mut fresh_calls = Vec::new();
        for (call_id, continuation) in calls {
            match continuation {
                Some(id) => match by_id.get(&id).copied() {
                    Some(index) => pairs.push((call_id, index)),
                    None => tracing::warn!(
                        parent = %parent_id,
                        call = %call_id,
                        child = %id,
                        "replay: continuation child not in the child list — call skipped"
                    ),
                },
                None => fresh_calls.push(call_id),
            }
        }
        let dropped = children.len().saturating_sub(fresh_calls.len());
        let proven_drop = pairs.iter().any(|(_, index)| *index < dropped);
        let first_fresh = if fresh_calls.len() == children.len() {
            0
        } else if proven_drop && fresh_calls.len() < children.len() {
            dropped
        } else {
            tracing::warn!(
                parent = %parent_id,
                fresh_calls = fresh_calls.len(),
                children = children.len(),
                "replay: ambiguous child pairing for non-continuation calls — no meta attached to them"
            );
            children.len()
        };
        pairs.extend(fresh_calls.into_iter().zip(first_fresh..children.len()));
        let mut calls_by_child: Vec<Vec<String>> = vec![Vec::new(); children.len()];
        for (call_id, index) in pairs {
            calls_by_child[index].push(call_id);
        }
        let mut discovered = Vec::new();
        for (index, child) in children.into_iter().enumerate() {
            if calls_by_child[index].is_empty() {
                continue;
            }
            let records = match self.backend.messages(&child.id).await {
                Ok(records) => records,
                Err(e) => {
                    tracing::warn!(
                        child = %child.id,
                        error = %e,
                        "replay: child history fetch failed — announcement without history"
                    );
                    Vec::new()
                }
            };
            let entries = updates::count_entry_records(&records);
            let title = child
                .title
                .clone()
                .filter(|t| !t.is_empty())
                .unwrap_or_else(|| "Subagent".to_string());
            let metas = calls_by_child[index]
                .iter()
                .map(|call_id| replay::ReplayChildMeta {
                    call_id: call_id.clone(),
                    session_id: child.id.clone(),
                    entries,
                    include_session_reference: self.subagent_supported.load(Ordering::SeqCst),
                })
                .collect();
            discovered.push(DiscoveredChild {
                session_id: child.id,
                title,
                records,
                metas,
            });
        }
        tracing::info!(
            parent = %parent_id,
            children = discovered.len(),
            "replay: child sessions paired with their task calls"
        );
        discovered
    }
}
