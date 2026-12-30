use super::configuration::{initial_model_selection, restored_selection, to_session_modes};
use super::*;

fn is_not_found(error: &anyhow::Error) -> bool {
    crate::opencode::api::http_status(error) == Some(404)
}
fn is_busy(error: &anyhow::Error) -> bool {
    crate::opencode::api::http_status(error) == Some(409)
}
fn session_not_found(session_id: &acp::SessionId) -> AcpError {
    acp::Error::session_not_found(session_id.clone()).into()
}
fn invalid_cursor() -> AcpError {
    invalid("invalid session cursor")
}

fn session_already_open(message: String) -> AcpError {
    AcpError::new(agent_client_protocol::ErrorCode::INVALID_REQUEST, message)
        .data(serde_json::json!({"reason": "session_already_open"}))
}

fn cut_staged_revert(records: &mut Vec<dto::MessageRecord>, revert: Option<&dto::SessionRevert>) {
    if let Some(boundary) = revert.and_then(|revert| revert.messageID.as_deref())
        && let Some(index) = records.iter().position(|record| record.id == boundary)
    {
        records.drain(..=index);
    }
}

fn restored_modes(
    current: Option<&str>,
    modes: Vec<acp::SessionMode>,
) -> Option<acp::SessionModeState> {
    let id = current.filter(|id| modes.iter().any(|mode| mode.id.0.as_ref() == *id))?;
    Some(acp::SessionModeState::new(id.to_owned(), modes))
}

fn sorted_pairs<T>(items: &[T], pair: impl Fn(&T) -> (String, String)) -> Vec<(String, String)> {
    let mut pairs: Vec<_> = items.iter().map(pair).collect();
    pairs.sort();
    pairs
}

const SYSTEM_PROMPT_ENTRY_KEY: &str = "acp-system-prompt";
const MAX_SYSTEM_PROMPT_BYTES: usize = 256 * 1024;

fn validated_system_prompt(prompt: &acp::SystemPrompt) -> Result<String, AcpError> {
    match &prompt.mode {
        acp::SystemPromptMode::Append => {}
        acp::SystemPromptMode::Override => {
            return Err(invalid("systemPrompt.mode \"override\" is not supported"));
        }
        acp::SystemPromptMode::Other(mode) => {
            return Err(invalid(format!("unsupported systemPrompt mode: {mode}")));
        }
        _ => return Err(invalid("unsupported systemPrompt mode")),
    }
    let mut text = String::new();
    for block in &prompt.content {
        let acp::ContentBlock::Text(block) = block else {
            return Err(invalid("systemPrompt content blocks must be text"));
        };
        text.push_str(&block.text);
    }
    if text.is_empty() {
        return Err(invalid("systemPrompt.content must not be empty"));
    }
    match serde_json::to_vec(&text) {
        Ok(bytes) if bytes.len() <= MAX_SYSTEM_PROMPT_BYTES => Ok(text),
        _ => Err(invalid("systemPrompt content exceeds the 256 KiB limit")),
    }
}

fn extracted_system_prompt(prompt: Option<&acp::SystemPrompt>) -> Result<Option<String>, AcpError> {
    prompt.map(validated_system_prompt).transpose()
}

impl AgentService {
    async fn apply_system_prompt(&self, session_id: &str, text: &str) -> Result<(), AcpError> {
        self.backend
            .put_instruction_entry(session_id, SYSTEM_PROMPT_ENTRY_KEY, text)
            .await
            .map_err(|error| {
                if crate::opencode::api::http_status(&error) == Some(413) {
                    invalid("systemPrompt content exceeds the 256 KiB limit")
                } else {
                    tracing::error!(error = %error, %session_id, "applying systemPrompt failed");
                    AcpError::new(
                        agent_client_protocol::ErrorCode::INTERNAL_ERROR,
                        format!("failed to apply systemPrompt: {error}"),
                    )
                }
            })
    }

    async fn fork_source_session(
        &self,
        session_id: &acp::SessionId,
        log: &str,
        message: &str,
    ) -> Result<dto::SessionInfo, AcpError> {
        self.backend
            .get_session(&session_id.0)
            .await
            .map_err(|error| {
                if is_not_found(&error) {
                    session_not_found(session_id)
                } else {
                    tracing::warn!(%error, session = %session_id, "{log}");
                    AcpError::internal_error().data(message.to_string())
                }
            })
    }

    fn sync_client_mcp(
        self: &Arc<Self>,
        session_id: &acp::SessionId,
        servers: &[acp::McpServer],
        cwd: &str,
        cx: &ConnectionTo<Client>,
    ) {
        let mut sanitized: HashMap<String, String> = HashMap::new();
        let mut declared: Vec<ClientServer> = Vec::new();
        for server in servers {
            let (raw_name, converted) = match server {
                acp::McpServer::Stdio(s) => (
                    s.name.as_str(),
                    ClientServer::Stdio(StdioServer {
                        name: client_mcp::sanitized_server_name(&s.name),
                        command: s.command.clone(),
                        args: s.args.clone(),
                        env: sorted_pairs(&s.env, |env| (env.name.clone(), env.value.clone())),
                    }),
                ),
                acp::McpServer::Http(s) => (
                    s.name.as_str(),
                    ClientServer::Http(HttpServer {
                        name: client_mcp::sanitized_server_name(&s.name),
                        url: s.url.clone(),
                        headers: sorted_pairs(&s.headers, |header| {
                            (header.name.clone(), header.value.clone())
                        }),
                    }),
                ),
                acp::McpServer::Acp(s) => (
                    s.name.as_str(),
                    ClientServer::Acp(AcpServer {
                        name: client_mcp::sanitized_server_name(&s.name),
                        server_id: s.server_id.0.to_string(),
                    }),
                ),
                acp::McpServer::Sse(server) => {
                    tracing::info!(name = %server.name, "sse MCP servers are not supported; ignored");
                    continue;
                }
                _ => {
                    tracing::info!("an unsupported MCP transport was declared; ignored");
                    continue;
                }
            };
            let name = converted.name().to_string();
            if let Some(previous) = sanitized.insert(name.clone(), raw_name.to_string())
                && previous != raw_name
            {
                tracing::warn!(%name, previous = %previous, declared = %raw_name,
                    "two declared MCP servers sanitize to the same opencode name; the later one wins");
            }
            declared.push(converted);
        }
        let Some(entry) = self.session_entry(session_id) else {
            return;
        };
        let sender: Arc<dyn client_mcp::McpMessageSender> = Arc::new(ConnectionSender {
            connection: cx.clone(),
            service: Arc::downgrade(self),
        });
        *entry
            .client_mcp
            .lock()
            .expect("client MCP declaration lock") = Some(ClientMcpDeclaration {
            servers: declared,
            sender,
        });
        let directory = cwd.to_string();
        let service = Arc::downgrade(self);
        tokio::spawn(async move {
            let Some(service) = service.upgrade() else {
                return;
            };
            let _ops = service.client_mcp_ops.lock().await;
            service.reconcile_client_mcp_locked(&directory).await;
        });
    }

    async fn reconcile_client_mcp_directory(&self, cwd: &str) {
        let _ops = self.client_mcp_ops.lock().await;
        self.reconcile_client_mcp_locked(cwd).await;
    }

    async fn reconcile_client_mcp_locked(&self, directory: &str) {
        let mut declarations: Vec<(String, ClientMcpDeclaration)> = self
            .sessions
            .lock()
            .expect("sessions lock")
            .iter()
            .filter_map(|(session_id, entry)| {
                if entry.cwd != directory {
                    return None;
                }
                entry
                    .client_mcp
                    .lock()
                    .expect("client MCP declaration lock")
                    .clone()
                    .map(|declaration| (session_id.to_string(), declaration))
            })
            .collect();
        declarations.sort_by(|left, right| left.0.cmp(&right.0));
        if declarations.is_empty() {
            self.client_mcp.detach_directory(directory).await;
            return;
        }
        let Some((base_url, password)) = self.backend.connection_info() else {
            tracing::debug!("client MCP reconcile skipped: no opencode connection coordinates");
            return;
        };
        let mut union: HashMap<String, (ClientServer, Arc<dyn client_mcp::McpMessageSender>)> =
            HashMap::new();
        for (_, declaration) in declarations {
            for server in declaration.servers {
                union.insert(
                    server.name().to_string(),
                    (server, Arc::clone(&declaration.sender)),
                );
            }
        }
        self.client_mcp
            .sync_with_senders(
                directory,
                union.into_values().collect(),
                &base_url,
                &password,
            )
            .await;
    }

    pub(super) async fn new_session(
        self: &Arc<Self>,
        req: acp::NewSessionRequest,
        responder: Responder<acp::NewSessionResponse>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let cwd = req.cwd;
        if !cwd.is_absolute() {
            return responder
                .respond_with_error(invalid("newSession.cwd must be an absolute path"));
        }
        let cwd = cwd.to_string_lossy().to_string();
        let system_prompt = match extracted_system_prompt(req.system_prompt.as_ref()) {
            Ok(text) => text,
            Err(error) => return responder.respond_with_error(error),
        };
        let config_options_supported = self.config_options_supported.load(Ordering::SeqCst);
        let initial_model = config_options_supported
            .then(|| initial_model_selection(&req.config_options))
            .flatten();
        if config_options_supported
            && let Err(error) = self
                .backend
                .prepare_model_catalog(&cwd, initial_model.as_ref())
                .await
        {
            tracing::warn!(%error, %cwd, "model catalog readiness wait failed");
        }
        let session_id = match self.backend.create_session(&cwd).await {
            Ok(id) => id,
            Err(e) => {
                tracing::error!(error = %e, "backend create_session failed");
                return responder
                    .respond_with_internal_error(format!("opencode session creation failed: {e}"));
            }
        };
        if let Some(text) = &system_prompt
            && let Err(error) = self.apply_system_prompt(&session_id, text).await
        {
            self.discard_session(&session_id, "session after systemPrompt failure")
                .await;
            return responder.respond_with_error(error);
        }
        let agents = self.fetch_agents(&cwd).await;
        let modes = to_session_modes(&agents);
        let current = default_mode_id(&agents);
        let (model_defaults, _) = self
            .initial_config_options(&cwd, &agents, current.as_deref(), None)
            .await;
        let session_id = acp::SessionId::from(session_id);
        self.install_session(
            &session_id,
            SessionEntry {
                mode: Mutex::new(current.clone()),
                model_defaults,
                kind: SessionKind::Root,
                cursors: self.new_cursor_timeline(),
                ..SessionEntry::new(cwd.clone())
            },
            &cwd,
            &req.mcp_servers,
            &cx,
        )
        .await;
        let entry = self
            .session_entry(&session_id)
            .expect("new session is installed");
        if config_options_supported && !req.config_options.is_empty() {
            self.apply_initial_config_options(&session_id, &entry, &req.config_options)
                .await;
        }
        let current_mode = entry.mode.lock().expect("mode lock").clone().or(current);
        let options = if config_options_supported {
            let options = self.current_config_options(&entry).await;
            (!options.is_empty()).then_some(options)
        } else {
            None
        };
        tracing::info!(
            %session_id,
            modes = %modes.len(),
            current_mode = ?current_mode,
            "ACP newSession -> opencode session"
        );
        let response = acp::NewSessionResponse::new(session_id.clone())
            .modes(restored_modes(current_mode.as_deref(), modes))
            .config_options(options);
        responder.respond(response)?;
        self.spawn_commands_push(&session_id, &cx, true);
        Ok(())
    }

    pub(super) async fn session_options(
        self: &Arc<Self>,
        req: acp::SessionOptionsRequest,
        responder: Responder<acp::SessionOptionsResponse>,
    ) -> Result<(), AcpError> {
        if !req.cwd.is_absolute() {
            return responder
                .respond_with_error(invalid("session/options.cwd must be an absolute path"));
        }
        if !self.config_options_supported.load(Ordering::SeqCst) {
            return responder.respond(acp::SessionOptionsResponse::new());
        }
        let cwd = req.cwd.to_string_lossy().to_string();
        let agents = self.fetch_agents(&cwd).await;
        let (modes, options) = if let Some(session_id) = &req.session_id {
            let records = match self.backend.messages(&session_id.0).await {
                Ok(records) => records,
                Err(error) if is_not_found(&error) => {
                    return responder.respond_with_error(session_not_found(session_id));
                }
                Err(error) => {
                    tracing::warn!(%error, %session_id, "session/options: messages fetch failed");
                    Vec::new()
                }
            };
            let info = match self.backend.get_session(&session_id.0).await {
                Ok(info) => Some(info),
                Err(error) if is_not_found(&error) => {
                    return responder.respond_with_error(session_not_found(session_id));
                }
                Err(error) => {
                    tracing::warn!(%error, %session_id, "session/options: get_session failed");
                    None
                }
            };
            let (_, modes, options) = self
                .restored_session(cwd, &agents, info.as_ref(), &records)
                .await;
            (modes, options)
        } else {
            let current = default_mode_id(&agents);
            if let Err(error) = self.backend.prepare_model_catalog(&cwd, None).await {
                tracing::warn!(%error, %cwd, "model catalog readiness wait failed");
            }
            let (_, options) = self
                .initial_config_options(&cwd, &agents, current.as_deref(), None)
                .await;
            (
                restored_modes(current.as_deref(), to_session_modes(&agents)),
                options,
            )
        };
        responder.respond(
            acp::SessionOptionsResponse::new()
                .modes(modes)
                .config_options(options),
        )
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
            return responder.respond_with_error(invalid("Title must not be empty"));
        }
        match self
            .backend
            .set_session_title(&req.session_id.0, &req.title)
            .await
        {
            Ok(()) => responder.respond(acp::SetSessionTitleResponse::new(req.title)),
            Err(e) if is_not_found(&e) => {
                responder.respond_with_error(session_not_found(&req.session_id))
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
        let system_prompt = match extracted_system_prompt(req.system_prompt.as_ref()) {
            Ok(text) => text,
            Err(error) => return responder.respond_with_error(error),
        };
        let records = match self.backend.messages(&req.session_id.0).await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    session = %req.session_id,
                    "resume: messages fetch failed (mode falls back to the default)"
                );
                Vec::new()
            }
        };
        let cwd = req.cwd.to_string_lossy().into_owned();
        let agents = self.fetch_agents(&cwd).await;
        let session_info = match self.backend.get_session(&req.session_id.0).await {
            Ok(info) => Some(info),
            Err(e) if is_not_found(&e) => {
                return responder.respond_with_error(session_not_found(&req.session_id));
            }
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    session = %req.session_id,
                    "resume: get_session failed (agent/model fall back to messages/catalog)"
                );
                None
            }
        };
        if let Some(text) = &system_prompt
            && let Err(error) = self.apply_system_prompt(&req.session_id.0, text).await
        {
            return responder.respond_with_error(error);
        }
        let (mut entry, mut modes, mut options) = self
            .restored_session(cwd.clone(), &agents, session_info.as_ref(), &records)
            .await;
        entry.cursors = self.new_cursor_timeline();
        self.install_session(&req.session_id, entry, &cwd, &req.mcp_servers, &cx)
            .await;
        if self.config_options_supported.load(Ordering::SeqCst)
            && !req.config_options.is_empty()
            && let Some(entry) = self.session_entry(&req.session_id)
        {
            self.apply_initial_config_options(&req.session_id, &entry, &req.config_options)
                .await;
            let current = entry.mode.lock().expect("mode lock").clone();
            modes = restored_modes(current.as_deref(), to_session_modes(&agents));
            let fresh = self.current_config_options(&entry).await;
            options = (!fresh.is_empty()).then_some(fresh);
        }
        let response = acp::ResumeSessionResponse::new()
            .modes(modes)
            .config_options(options);
        tracing::info!(session = %req.session_id, "ACP session/resume (no replay)");
        responder.respond(response)?;
        self.spawn_commands_push(&req.session_id, &cx, true);
        Ok(())
    }

    async fn cursor_history(
        &self,
        session_id: &acp::SessionId,
        log_message: &str,
        invalid_message: &str,
    ) -> Result<Vec<dto::MessageRecord>, AcpError> {
        self.backend
            .cursor_messages(&session_id.0, true)
            .await
            .map_err(|error| {
                if is_not_found(&error) {
                    session_not_found(session_id)
                } else {
                    tracing::warn!(%error, session = %session_id, "{log_message}");
                    invalid(invalid_message)
                }
            })
    }

    fn replay_updates(
        &self,
        records: &[dto::MessageRecord],
        compaction_supported: bool,
        children: &[replay::ReplayChildMeta],
        cwd: Option<&str>,
    ) -> Vec<acp::SessionUpdate> {
        replay::replay_updates(
            records,
            self.no_aft,
            compaction_supported,
            self.plan_supported.load(Ordering::SeqCst),
            children,
            self.show_synthetic,
            cwd,
        )
    }

    async fn prepare_replay(
        &self,
        session_id: &acp::SessionId,
        mut records: Vec<dto::MessageRecord>,
        info: Option<&dto::SessionInfo>,
    ) -> (
        Vec<dto::MessageRecord>,
        Vec<DiscoveredChild>,
        Vec<replay::ReplayChildMeta>,
    ) {
        cut_staged_revert(&mut records, info.and_then(|info| info.revert.as_ref()));
        let children = self.discover_children(&session_id.0, &records).await;
        let metas = children
            .iter()
            .flat_map(|child| child.metas.iter().cloned())
            .collect();
        (records, children, metas)
    }

    async fn discard_session(&self, session_id: &str, reason: &str) {
        if let Err(error) = self.backend.delete_session(session_id).await {
            tracing::warn!(error = %error, session = %session_id, "could not remove {reason}");
        }
    }

    async fn fetch_messages(
        &self,
        session_id: &acp::SessionId,
        op: &str,
    ) -> Result<Vec<dto::MessageRecord>, String> {
        self.backend.messages(&session_id.0).await.map_err(|error| {
            tracing::error!(error = %error, session = %session_id, "{op}: messages fetch failed");
            format!("failed to load session messages: {error}")
        })
    }

    async fn install_session(
        self: &Arc<Self>,
        session_id: &acp::SessionId,
        entry: SessionEntry,
        cwd: &str,
        mcp_servers: &[acp::McpServer],
        cx: &ConnectionTo<Client>,
    ) {
        let previous_cwd = self
            .sessions
            .lock()
            .expect("sessions lock")
            .insert(session_id.clone(), Arc::new(entry))
            .map(|entry| entry.cwd.clone());
        if let Some(previous_cwd) = previous_cwd.filter(|previous| previous != cwd) {
            self.reconcile_client_mcp_directory(&previous_cwd).await;
        }
        self.sync_client_mcp(session_id, mcp_servers, cwd, cx);
    }

    async fn unregister_session(&self, session_id: &acp::SessionId) {
        let removed = self
            .sessions
            .lock()
            .expect("sessions lock")
            .remove(session_id);
        if let Some(entry) = removed {
            self.reconcile_client_mcp_directory(&entry.cwd).await;
        }
    }

    pub(super) async fn delete_session(
        &self,
        req: acp::DeleteSessionRequest,
        responder: Responder<acp::DeleteSessionResponse>,
    ) -> Result<(), AcpError> {
        match self.backend.delete_session(&req.session_id.0).await {
            Ok(()) => {
                self.unregister_session(&req.session_id).await;
                tracing::info!(session = %req.session_id, "ACP session/delete -> opencode");
                responder.respond(acp::DeleteSessionResponse::new())
            }
            Err(e) if is_not_found(&e) => {
                self.unregister_session(&req.session_id).await;
                tracing::info!(session = %req.session_id, "ACP session/delete -> already gone on opencode");
                responder.respond_with_error(session_not_found(&req.session_id))
            }
            Err(e) => {
                tracing::error!(error = %e, session = %req.session_id, "backend delete_session failed");
                responder
                    .respond_with_internal_error(format!("opencode session deletion failed: {e}"))
            }
        }
    }

    pub(super) async fn close_session(
        &self,
        req: acp::CloseSessionRequest,
        responder: Responder<acp::CloseSessionResponse>,
    ) -> Result<(), AcpError> {
        let removed = self
            .sessions
            .lock()
            .expect("sessions lock")
            .remove(&req.session_id);
        let Some(entry) = removed else {
            tracing::info!(session = %req.session_id, "ACP session/close (unknown session — no-op)");
            return responder.respond(acp::CloseSessionResponse::new());
        };
        self.cancel_session(&req.session_id, &entry).await;
        self.reconcile_client_mcp_directory(&entry.cwd).await;
        tracing::info!(
            session = %req.session_id,
            "ACP session/close -> unregistered (opencode session kept)"
        );
        responder.respond(acp::CloseSessionResponse::new())
    }

    pub(super) async fn fork_session(
        self: &Arc<Self>,
        req: acp::ForkSessionRequest,
        responder: Responder<acp::ForkSessionResponse>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        if !req.cwd.is_absolute() {
            return responder.respond_with_error(invalid("fork.cwd must be an absolute path"));
        }
        let system_prompt = match extracted_system_prompt(req.system_prompt.as_ref()) {
            Ok(text) => text,
            Err(error) => return responder.respond_with_error(error),
        };
        let entry = self.session_entry(&req.session_id);
        let boundary = if let Some(cursor) = &req.cursor_id {
            let Some(target) = cursors::cursor_target(cursor) else {
                return responder.respond_with_error(invalid_cursor());
            };
            let records = match self
                .cursor_history(
                    &req.session_id,
                    "could not read cursor history",
                    "could not resolve session cursor",
                )
                .await
            {
                Ok(records) => records,
                Err(error) => return responder.respond_with_error(error),
            };
            let known_root = match &entry {
                Some(entry) => entry.kind == SessionKind::Root,
                None => {
                    let info = match self
                        .fork_source_session(
                            &req.session_id,
                            "could not verify session for cursor validation",
                            "could not verify the session for cursor validation",
                        )
                        .await
                    {
                        Ok(info) => info,
                        Err(error) => return responder.respond_with_error(error),
                    };
                    info.parentID.is_none()
                }
            };
            let compaction_supported =
                self.compaction_supported.load(Ordering::SeqCst) && known_root;
            let Some(boundary) = cursors::fork_boundary(target, &records, |records| {
                self.replay_updates(records, compaction_supported, &[], None)
            }) else {
                return responder.respond_with_error(invalid_cursor());
            };
            Some(boundary)
        } else {
            None
        };
        let source_mode = match &entry {
            Some(entry) => entry.mode.lock().expect("mode lock").clone(),
            None => match self
                .fork_source_session(
                    &req.session_id,
                    "could not read the fork source agent",
                    "could not read the fork source session agent",
                )
                .await
            {
                Ok(info) => info.agent,
                Err(error) => return responder.respond_with_error(error),
            },
        };
        let info = match self.backend.fork_session(&req.session_id.0, boundary).await {
            Ok(info) => info,
            Err(error) if error.is::<dto::ForkBoundaryChanged>() => {
                return responder.respond_with_error(
                    AcpError::invalid_params()
                        .data(serde_json::json!({"message": error.to_string()})),
                );
            }
            Err(error) if is_not_found(&error) => {
                return responder.respond_with_error(session_not_found(&req.session_id));
            }
            Err(e) => {
                tracing::error!(error = %e, session = %req.session_id, "backend fork_session failed");
                return responder
                    .respond_with_internal_error(format!("opencode session fork failed: {e}"));
            }
        };
        let new_id = acp::SessionId::from(info.id.clone());
        if new_id == req.session_id || self.session_entry(&new_id).is_some() {
            return responder.respond_with_error(invalid("fork returned an existing session id"));
        }
        if let (Some(source), Some(forked)) = (source_mode.as_deref(), info.agent.as_deref())
            && source != forked
        {
            self.discard_session(&info.id, "fork after agent mismatch")
                .await;
            return responder.respond_with_error(invalid(format!(
                "fork changed the source session's agent from {source:?} to {forked:?}"
            )));
        }
        let current = info.agent.clone().or(source_mode);
        if info.agent.is_none()
            && let Some(agent) = current.as_deref()
            && let Err(error) = self.backend.set_agent(&info.id, agent).await
        {
            self.discard_session(&info.id, "fork after agent restore failure")
                .await;
            tracing::error!(error = %error, session = %info.id, agent, "could not restore the fork agent");
            return responder.respond_with_internal_error(format!(
                "opencode fork agent restore failed: {error}"
            ));
        }
        if let Some(text) = &system_prompt
            && let Err(error) = self.apply_system_prompt(&info.id, text).await
        {
            self.discard_session(&info.id, "fork after systemPrompt failure")
                .await;
            return responder.respond_with_error(error);
        }
        let cwd = req.cwd.to_string_lossy().to_string();
        if self.config_options_supported.load(Ordering::SeqCst) {
            let expected =
                initial_model_selection(&req.config_options).or_else(|| info.model.clone());
            if let Err(error) = self
                .backend
                .prepare_model_catalog(&cwd, expected.as_ref())
                .await
            {
                tracing::warn!(%error, %cwd, "model catalog readiness wait failed");
            }
        }
        let agents = self.fetch_agents(&cwd).await;
        let current = current.or_else(|| default_mode_id(&agents));
        let current_model = info.model.clone();
        let modes = to_session_modes(&agents);
        self.install_session(
            &new_id,
            SessionEntry {
                mode: Mutex::new(current.clone()),
                model: Mutex::new(current_model.clone()),
                kind: SessionKind::from_info(Some(&info)),
                cursors: self.new_cursor_timeline(),
                ..SessionEntry::new(cwd.clone())
            },
            &cwd,
            &req.mcp_servers,
            &cx,
        )
        .await;
        if self.config_options_supported.load(Ordering::SeqCst)
            && !req.config_options.is_empty()
            && let Some(entry) = self.session_entry(&new_id)
        {
            self.apply_initial_config_options(&new_id, &entry, &req.config_options)
                .await;
        }
        let current_mode = self
            .session_entry(&new_id)
            .and_then(|entry| entry.mode.lock().expect("mode lock").clone())
            .or(current);
        let mut response = acp::ForkSessionResponse::new(new_id.clone())
            .modes(restored_modes(current_mode.as_deref(), modes));
        if self.config_options_supported.load(Ordering::SeqCst) {
            let options = if req.config_options.is_empty() {
                build_config_options(
                    &agents,
                    self.backend
                        .list_models(&cwd)
                        .await
                        .as_deref()
                        .unwrap_or(&[]),
                    current_mode.as_deref(),
                    current_model.as_ref(),
                    false,
                )
            } else {
                let entry = self
                    .session_entry(&new_id)
                    .expect("fork session is installed");
                self.current_config_options(&entry).await
            };
            response = response.config_options((!options.is_empty()).then_some(options));
        }
        tracing::info!(session = %req.session_id, fork = %new_id, "ACP session/fork -> opencode");
        responder.respond(response)?;
        self.spawn_commands_push(&new_id, &cx, true);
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
        let system_prompt = match extracted_system_prompt(req.system_prompt.as_ref()) {
            Ok(text) => text,
            Err(error) => return responder.respond_with_error(error),
        };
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
        let records = match cursor_records {
            Some(records) => records,
            None => match self.fetch_messages(&req.session_id, "load").await {
                Ok(records) => records,
                Err(message) => return responder.respond_with_internal_error(message),
            },
        };
        let session_info = self.backend.get_session(&req.session_id.0).await
            .inspect_err(|e| tracing::warn!(error = %e, session = %req.session_id, "load: get_session failed")).ok();
        if let Some(text) = &system_prompt
            && let Err(error) = self.apply_system_prompt(&req.session_id.0, text).await
        {
            return responder.respond_with_error(error);
        }
        let (records, children, child_metas) = self
            .prepare_replay(&req.session_id, records, session_info.as_ref())
            .await;
        let cwd = req.cwd.to_string_lossy();
        let compaction = self.session_compaction_supported(session_info.as_ref());
        let project = |records: &[dto::MessageRecord]| {
            self.replay_updates(records, compaction, &child_metas, Some(cwd.as_ref()))
        };
        let updates = if let Some(timeline) = &mut timeline {
            timeline.replay(&records, project)
        } else {
            project(&records)
        };
        self.stream_stored_history(&req.session_id, updates, &children, Some(cwd.as_ref()), &cx)?;
        let agents = self.fetch_agents(&cwd).await;
        let (mut entry, mut modes, mut options) = self
            .restored_session(
                cwd.as_ref().to_owned(),
                &agents,
                session_info.as_ref(),
                &records,
            )
            .await;
        let child_histories = children
            .iter()
            .filter(|_| self.subagent_supported.load(Ordering::SeqCst));
        entry.recovery_floors = std::iter::once((req.session_id.0.as_ref(), records.as_slice()))
            .chain(
                child_histories.map(|child| (child.session_id.as_str(), child.records.as_slice())),
            )
            .filter_map(|(id, records)| Some((id.to_owned(), Arc::new(records.first()?.clone()))))
            .collect();
        entry.subagents = Mutex::new(updates::SubagentTracker::with_replayed_links(
            child_metas
                .into_iter()
                .filter(|child| child.include_session_reference)
                .map(|child| (child.call_id, child.session_id)),
        ));
        entry.cursors = timeline.map(Mutex::new);
        self.install_session(&req.session_id, entry, cwd.as_ref(), &req.mcp_servers, &cx)
            .await;
        if self.config_options_supported.load(Ordering::SeqCst)
            && !req.config_options.is_empty()
            && let Some(entry) = self.session_entry(&req.session_id)
        {
            self.apply_initial_config_options(&req.session_id, &entry, &req.config_options)
                .await;
            let current = entry.mode.lock().expect("mode lock").clone();
            modes = restored_modes(current.as_deref(), to_session_modes(&agents));
            let fresh = self.current_config_options(&entry).await;
            options = (!fresh.is_empty()).then_some(fresh);
        }
        let response = acp::LoadSessionResponse::new()
            .modes(modes)
            .config_options(options);
        responder.respond(response)?;
        self.spawn_commands_push(&req.session_id, &cx, true);
        Ok(())
    }

    async fn restored_session(
        &self,
        cwd: String,
        agents: &[dto::AgentInfo],
        info: Option<&dto::SessionInfo>,
        records: &[dto::MessageRecord],
    ) -> (
        SessionEntry,
        Option<acp::SessionModeState>,
        Option<Vec<acp::SessionConfigOption>>,
    ) {
        let (current, model) = restored_selection(info, records, agents);
        if self.config_options_supported.load(Ordering::SeqCst)
            && let Err(error) = self
                .backend
                .prepare_model_catalog(&cwd, model.as_ref())
                .await
        {
            tracing::warn!(%error, %cwd, "model catalog readiness wait failed");
        }
        let (model_defaults, options) = self
            .initial_config_options(&cwd, agents, current.as_deref(), model.clone())
            .await;
        let modes = restored_modes(current.as_deref(), to_session_modes(agents));
        let entry = SessionEntry {
            mode: Mutex::new(current),
            model: Mutex::new(model),
            model_defaults,
            kind: SessionKind::from_info(info),
            ..SessionEntry::new(cwd)
        };
        (entry, modes, options)
    }

    async fn initial_config_options(
        &self,
        cwd: &str,
        agents: &[dto::AgentInfo],
        current: Option<&str>,
        selected: Option<dto::ModelRef>,
    ) -> (SessionModelDefaults, Option<Vec<acp::SessionConfigOption>>) {
        if !self.config_options_supported.load(Ordering::SeqCst) {
            return (SessionModelDefaults::default(), None);
        }
        let (models, location_model) = tokio::join!(
            self.backend.list_models(cwd),
            self.backend.default_model(cwd)
        );
        let defaults = SessionModelDefaults {
            location_model: location_model
                .filter(|model| !model.id.is_empty() && !model.providerID.is_empty()),
            agent_models: agents
                .iter()
                .filter_map(|agent| Some((agent.id.clone(), agent.model.clone()?)))
                .filter(|(_, model)| !model.id.is_empty() && !model.providerID.is_empty())
                .collect(),
        };
        let mut models = models.unwrap_or_default();
        let (model, missing_details) = defaults.apply(&mut models, current, selected);
        let options =
            build_config_options(agents, &models, current, model.as_ref(), missing_details);
        (defaults, (!options.is_empty()).then_some(options))
    }

    fn stream_stored_history(
        &self,
        session_id: &acp::SessionId,
        updates: Vec<acp::SessionUpdate>,
        children: &[DiscoveredChild],
        cwd: Option<&str>,
        cx: &ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let subagents = self.subagent_supported.load(Ordering::SeqCst);
        if subagents {
            let announce_cwd = cwd.unwrap_or_default();
            for child in children {
                notify(
                    cx,
                    session_id,
                    updates::subagent_announce(
                        &child.session_id,
                        &child.title,
                        announce_cwd,
                        false,
                    ),
                )?;
            }
        }
        for update in updates {
            notify(cx, session_id, update)?;
        }
        if subagents {
            for child in children {
                let child_session = acp::SessionId::from(child.session_id.clone());
                for update in self.replay_updates(&child.records, false, &[], cwd) {
                    notify(cx, &child_session, update)?;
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
            return responder.respond_with_error(invalid(
                "_session/read sessionId must be a non-empty string",
            ));
        }
        let cwd = match req.cwd {
            None => None,
            Some(cwd) if cwd.is_absolute() => Some(cwd.to_string_lossy().to_string()),
            Some(_) => {
                return responder
                    .respond_with_error(invalid("_session/read cwd must be an absolute path"));
            }
        };
        if let Some(SessionReadOrigin::Cursor { cursor_id }) = &req.replay_from {
            return responder.respond_with_error(AcpError::invalid_params().data(serde_json::json!({
                "reason": "invalid_cursor",
                "message": format!("the bridge never issues read cursors, so {cursor_id} cannot continue this read; read without replayFrom instead"),
            })));
        }
        if self.session_open(&req.session_id)
            || !self
                .reads
                .lock()
                .expect("read guard lock")
                .insert(req.session_id.clone())
        {
            return responder.respond_with_error(session_already_open(format!(
                "session {} is open on this connection",
                req.session_id
            )));
        }
        let streamed: Result<(), AcpError> = async {
            let info = match self.backend.get_session(&req.session_id.0).await {
                Ok(info) => Some(info),
                Err(error) if is_not_found(&error) => {
                    return Err(session_not_found(&req.session_id));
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
                return Err(invalid(
                    "subagent child sessions replay as part of their parent session",
                ));
            }
            let cwd = cwd.or_else(|| {
                info.as_ref()
                    .and_then(|info| info.location.as_ref())
                    .map(|location| location.directory.clone())
                    .filter(|directory| !directory.is_empty())
            });
            let records =
                self.fetch_messages(&req.session_id, "read")
                    .await
                    .map_err(|message| {
                        AcpError::new(agent_client_protocol::ErrorCode::INTERNAL_ERROR, message)
                    })?;
            let (records, children, child_metas) = self
                .prepare_replay(&req.session_id, records, info.as_ref())
                .await;
            let updates = self.replay_updates(
                &records,
                self.session_compaction_supported(info.as_ref()),
                &child_metas,
                cwd.as_deref(),
            );
            self.stream_stored_history(&req.session_id, updates, &children, cwd.as_deref(), &cx)?;
            Ok(())
        }
        .await;
        let streamed = match streamed {
            Ok(()) if self.session_open(&req.session_id) => Err(session_already_open(format!(
                "session {} was opened concurrently during the read",
                req.session_id
            ))),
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
        &self,
        parent_id: &str,
        records: &[dto::MessageRecord],
    ) -> Vec<DiscoveredChild> {
        let Ok(mut children) = self.backend.list_children(parent_id).await else {
            tracing::debug!(
                parent = %parent_id,
                "replay: children discovery unavailable/failed — parent-only replay"
            );
            return Vec::new();
        };
        children.retain(|child| {
            child
                .parentID
                .as_deref()
                .is_none_or(|parent| parent == parent_id)
        });
        if children.is_empty() {
            return Vec::new();
        }
        let calls: Vec<(String, Option<String>)> = records
            .iter()
            .rev()
            .filter(|r| r.kind == "assistant")
            .flat_map(|r| r.content.iter().flatten())
            .filter_map(|p| {
                let dto::Part::Tool {
                    id, name, state, ..
                } = p
                else {
                    return None;
                };
                if !updates::is_spawner_name(name)
                    || !matches!(
                        state.as_ref(),
                        dto::ToolState::Running { .. } | dto::ToolState::Completed { .. }
                    )
                {
                    return None;
                }
                let continuation = state
                    .input()
                    .and_then(|input| input.get("sessionID"))
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string);
                Some((id.clone(), continuation))
            })
            .collect();
        if calls.is_empty() {
            return Vec::new();
        }
        children.sort_by_key(|c| {
            c.time
                .as_ref()
                .and_then(|t| t.get("created"))
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0)
        });
        let mut calls_by_child = vec![Vec::new(); children.len()];
        let mut fresh_calls = Vec::new();
        for (call_id, continuation) in calls {
            if let Some(id) = continuation {
                match children.iter().position(|child| child.id == id) {
                    Some(index) => calls_by_child[index].push(call_id),
                    None => tracing::warn!(parent = %parent_id, call = %call_id, child = %id,
                        "replay: continuation child not in the child list — call skipped"),
                }
            } else {
                fresh_calls.push(call_id);
            }
        }
        let dropped = children.len().saturating_sub(fresh_calls.len());
        let proven_drop = calls_by_child[..dropped]
            .iter()
            .any(|calls| !calls.is_empty());
        if fresh_calls.len() == children.len() || proven_drop {
            for (calls, call) in calls_by_child[dropped..].iter_mut().zip(fresh_calls) {
                calls.push(call);
            }
        } else {
            tracing::warn!(parent = %parent_id, fresh_calls = fresh_calls.len(), children = children.len(),
                "replay: ambiguous child pairing for non-continuation calls — no meta attached to them");
        }
        let mut discovered = Vec::new();
        for (child, calls) in children.into_iter().zip(calls_by_child) {
            if calls.is_empty() {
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
                .filter(|t| !t.is_empty())
                .unwrap_or_else(|| "Subagent".to_string());
            let metas = calls
                .into_iter()
                .map(|call_id| replay::ReplayChildMeta {
                    call_id,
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

    pub(super) async fn rewind_session(
        self: &Arc<Self>,
        req: RewindRequest,
        responder: Responder<RewindResponse>,
    ) -> Result<(), AcpError> {
        let Some(entry) = self.session_entry(&req.session_id) else {
            return responder.respond_with_error(session_not_found(&req.session_id));
        };
        if entry.kind == SessionKind::Child {
            return responder
                .respond_with_error(invalid("subagent child sessions cannot be rewound"));
        }
        let Ok(_turn_slot) = entry.turn_lock.try_lock() else {
            return responder.respond(RewindResponse::refused("busy"));
        };
        let active = match self.backend.active_sessions().await {
            Ok(active) => active,
            Err(error) => {
                tracing::warn!(%error, session = %req.session_id, "rewind: active session lookup failed");
                return responder.respond_with_internal_error(format!(
                    "could not check whether the session is running: {error}"
                ));
            }
        };
        if active.contains(req.session_id.0.as_ref()) {
            return responder.respond(RewindResponse::refused("busy"));
        }
        let jobs = match self.backend.pending_jobs(&req.session_id.0).await {
            Ok(jobs) => jobs,
            Err(error) => {
                tracing::warn!(%error, session = %req.session_id, "rewind: pending job lookup failed");
                return responder.respond_with_internal_error(format!(
                    "could not check the session's background work: {error}"
                ));
            }
        };
        if !jobs.is_empty() {
            return responder.respond(RewindResponse::refused("backgroundWork"));
        }
        let Some(target) = cursors::cursor_target(&req.cursor_id) else {
            return responder.respond_with_error(invalid_cursor());
        };
        let records = match self
            .cursor_history(
                &req.session_id,
                "rewind: could not read history",
                "could not resolve the session cursor",
            )
            .await
        {
            Ok(records) => records,
            Err(error) => return responder.respond_with_error(error),
        };
        let Some(boundary) = cursors::rewind_target(target, &records) else {
            return responder.respond_with_error(invalid_cursor());
        };
        match self
            .backend
            .rewind_session(&req.session_id.0, &boundary)
            .await
        {
            Ok(()) => {}
            Err(error) if error.is::<dto::RevertPending>() => {
                return responder.respond(RewindResponse::refused("revertPending"));
            }
            Err(error) if is_busy(&error) => {
                return responder.respond(RewindResponse::refused("busy"));
            }
            Err(error) if is_not_found(&error) => {
                return responder
                    .respond_with_error(invalid("the session or cursor no longer exists"));
            }
            Err(error) => {
                tracing::error!(%error, session = %req.session_id, "rewind: OpenCode revert failed");
                return responder.respond_with_internal_error(format!(
                    "opencode session rewind failed: {error}"
                ));
            }
        }
        entry.reset_after_rewind();
        tracing::info!(
            session = %req.session_id,
            boundary = %boundary,
            "ACP _session/rewind -> opencode revert (history only)"
        );
        responder.respond(RewindResponse::rewound())
    }
}

struct ConnectionSender {
    connection: ConnectionTo<Client>,
    service: std::sync::Weak<AgentService>,
}

impl client_mcp::McpMessageSender for ConnectionSender {
    fn send(
        &self,
        request: acp::MessageMcpRequest,
    ) -> BoxFuture<'static, Result<acp::MessageMcpResponse, AcpError>> {
        Box::pin(self.connection.send_request(request).block_task())
    }

    fn knows_session(&self, session: &str) -> bool {
        let session = acp::SessionId::from(session.to_owned());
        self.service.upgrade().is_some_and(|service| {
            service
                .sessions
                .lock()
                .expect("sessions lock")
                .contains_key(&session)
        })
    }
}
