//! Concurrency note: the prompt turn is **spawned** (`ConnectionTo::spawn`)
//! rather than awaited inline, so the dispatch loop stays free to process
//! `session/cancel` while a turn streams. Cancel sets a per-session flag the
//! turn loop polls between events; the loop then calls
//! [`OpenCodeBackend::interrupt`] and answers `StopReason::Cancelled`
//! (ACP v1 requirement for `session/cancel`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::schema as acp;
use agent_client_protocol::v1::{ConnectionTo, Responder};
use agent_client_protocol::{
    Agent, Client, ConnectTo, Error as AcpError, on_receive_notification, on_receive_request,
};
use futures_util::{Stream, StreamExt};

use crate::dto;

use super::{cursors, replay, updates};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type EventStream = Pin<Box<dyn Stream<Item = dto::SessionEvent> + Send>>;
#[derive(Clone)]
pub enum RecoveryFloor {
    Loaded(Arc<dto::MessageRecord>),
    Terminal(String),
}

pub type AttachedSession = (String, Option<RecoveryFloor>);
pub type AttachedSessions =
    Arc<dyn Fn(Option<std::time::Instant>) -> Vec<AttachedSession> + Send + Sync>;

#[derive(
    Debug, Clone, serde::Serialize, serde::Deserialize, agent_client_protocol::JsonRpcRequest,
)]
#[request(method = "_session/steering", response = serde_json::Value)]
#[serde(transparent)]
struct SteeringRequest(acp::PromptRequest);

/// Issue #11 `_session/read` — Codex ACP-style read-only history preview:
/// streams a stored session's history WITHOUT attaching it for live sync.
#[derive(
    Debug, Clone, serde::Serialize, serde::Deserialize, agent_client_protocol::JsonRpcRequest,
)]
#[request(method = "_session/read", response = serde_json::Value)]
#[serde(rename_all = "camelCase")]
struct SessionReadRequest {
    session_id: acp::SessionId,
    #[serde(default)]
    cwd: Option<std::path::PathBuf>,
    #[serde(default)]
    replay_from: Option<SessionReadOrigin>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
enum SessionReadOrigin {
    Start,
    Cursor { cursor_id: String },
}

enum PromptResponder {
    Client {
        responder: Responder<acp::PromptResponse>,
        cancel_epoch: u64,
    },
    Steering {
        started: Option<(
            Responder<serde_json::Value>,
            tokio::sync::OwnedMutexGuard<()>,
        )>,
        cancel_epoch: u64,
        session_id: acp::SessionId,
        cx: ConnectionTo<Client>,
    },
}

impl PromptResponder {
    fn started(&mut self) -> Result<(), AcpError> {
        if let Self::Steering { started, .. } = self
            && let Some((responder, _serial)) = started.take()
        {
            responder.respond(serde_json::json!({"outcome": "startedNewTurn"}))?;
        }
        Ok(())
    }

    fn respond(self, response: acp::PromptResponse) -> Result<(), AcpError> {
        match self {
            Self::Client { responder, .. } => responder.respond(response),
            detached => detached.finish(serde_json::json!({"result": response})),
        }
    }

    fn respond_with_error(self, error: AcpError) -> Result<(), AcpError> {
        match self {
            Self::Client { responder, .. } => responder.respond_with_error(error),
            detached => detached.finish(serde_json::json!({"error": error})),
        }
    }

    fn respond_with_internal_error(self, message: impl Into<String>) -> Result<(), AcpError> {
        self.respond_with_error(AcpError::internal_error().data(message.into()))
    }

    fn finish(self, result: serde_json::Value) -> Result<(), AcpError> {
        if let Self::Steering {
            started,
            session_id,
            cx,
            ..
        } = self
        {
            if let Some((responder, _serial)) = started {
                responder.respond(serde_json::json!({"outcome": "failed"}))?;
            } else {
                cx.send_notification(acp::SessionNotification::new(
                    session_id,
                    acp::SessionUpdate::SessionInfoUpdate(acp::SessionInfoUpdate::new().meta(
                        serde_json::Map::from_iter([("opencode/steering".into(), result)]),
                    )),
                ))?;
            }
        }
        Ok(())
    }
}

pub type SessionList = (Vec<dto::SessionInfo>, Option<String>);

pub trait OpenCodeBackend: Send + Sync + 'static {
    fn create_session(&self, cwd: &str) -> BoxFuture<'_, Result<String, anyhow::Error>>;

    /// Enqueue a prompt (turn start). `files` are the official `files[]`
    /// entries (`{type:"file", url, filename, mime}`) derived from the ACP
    /// prompt's Image/ResourceLink/Resource blocks — `file://` urls are
    /// resolved by the opencode server (co-located with the client). `skills`
    /// (Release 0.9.0) are the skill ids from a skill slash route — attached
    /// as the wire `skills[]` entries (`{id}`), the server's structured
    /// skill-load path (it does NOT parse text for skill mentions). Returns
    /// once enqueued — the turn itself plays out on the event stream. The
    /// Ok value (Release 0.5.0) is the enqueued user message's inbox id,
    /// when the backend can report it: the background listener matches
    /// `session.inbox.enqueued` against it so the LOCAL user message never
    /// projects as a remote `user_message_chunk`.
    fn prompt(
        &self,
        session_id: &str,
        text: &str,
        files: &[dto::PromptFile],
        skills: &[String],
        resume: Option<bool>,
    ) -> BoxFuture<'_, Result<Option<String>, anyhow::Error>>;

    fn interrupt(&self, session_id: &str) -> BoxFuture<'_, Result<(), anyhow::Error>>;

    fn command(
        &self,
        session_id: &str,
        name: &str,
        text: &str,
        files: &[dto::PromptFile],
    ) -> BoxFuture<'_, Result<Option<String>, anyhow::Error>>;

    fn compact(&self, session_id: &str) -> BoxFuture<'_, Result<Option<String>, anyhow::Error>>;

    fn messages(
        &self,
        session_id: &str,
    ) -> BoxFuture<'_, Result<Vec<dto::MessageRecord>, anyhow::Error>>;

    fn event_stream(&self, session_id: &str) -> BoxFuture<'_, Result<EventStream, anyhow::Error>>;

    fn event_stream_global(
        &self,
        _attached: AttachedSessions,
    ) -> BoxFuture<'_, Result<EventStream, anyhow::Error>> {
        Box::pin(async {
            Err(anyhow::anyhow!(
                "event_stream_global not available on this backend"
            ))
        })
    }

    fn ensure_ready(&self) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        Box::pin(async { Ok(()) })
    }

    fn recover_turn(&self, _error: &anyhow::Error) -> BoxFuture<'_, Result<bool, anyhow::Error>> {
        Box::pin(async { Ok(false) })
    }

    fn turn_backend(&self) -> Option<Arc<dyn OpenCodeBackend>> {
        None
    }

    fn permission_reply(
        &self,
        session_id: &str,
        request_id: &str,
        decision: dto::PermissionReply,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>>;

    fn form_reply(
        &self,
        session_id: &str,
        form_id: &str,
        req: &dto::FormReplyRequest,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>>;

    fn form_cancel(
        &self,
        session_id: &str,
        form_id: &str,
        message: Option<&str>,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>>;

    fn shell_output(
        &self,
        shell_id: &str,
        cwd: &str,
        cursor: Option<u64>,
        limit: Option<u64>,
    ) -> BoxFuture<'_, Result<crate::opencode::api::ShellOutput, anyhow::Error>>;

    fn pending_jobs(
        &self,
        session_id: &str,
    ) -> BoxFuture<'_, Result<Vec<dto::JobInfo>, anyhow::Error>> {
        let _ = session_id;
        Box::pin(async { Ok(Vec::new()) })
    }

    fn active_sessions(&self) -> BoxFuture<'_, Result<HashSet<String>, anyhow::Error>> {
        Box::pin(async { Ok(HashSet::new()) })
    }

    fn has_pending_permissions(
        &self,
        _session_id: &str,
    ) -> BoxFuture<'_, Result<bool, anyhow::Error>> {
        Box::pin(async { Ok(false) })
    }

    fn inbox_empty(&self, session_id: &str) -> BoxFuture<'_, Result<bool, anyhow::Error>> {
        let _ = session_id;
        Box::pin(async { Ok(true) })
    }

    fn cancel_session_inbox(
        &self,
        session_id: &str,
        local_inbox_id: Option<&str>,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        let _ = (session_id, local_inbox_id);
        Box::pin(async { Ok(()) })
    }

    fn cancel_inbox_item(
        &self,
        session_id: &str,
        inbox_id: &str,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        let _ = (session_id, inbox_id);
        Box::pin(async { anyhow::bail!("single-item inbox cancellation is unavailable") })
    }

    fn cancel_job(&self, job_id: &str) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        let _ = job_id;
        Box::pin(async { Ok(()) })
    }

    fn list_models(&self, _directory: &str) -> BoxFuture<'_, Option<Vec<dto::ModelInfo>>> {
        Box::pin(async { None })
    }

    fn default_model(&self, _directory: &str) -> BoxFuture<'_, Option<dto::ModelInfo>> {
        Box::pin(async { None })
    }

    fn list_commands(&self, directory: &str) -> BoxFuture<'_, Option<Vec<serde_json::Value>>> {
        let _ = directory;
        Box::pin(async { None })
    }

    fn list_skills(&self, directory: &str) -> BoxFuture<'_, Option<Vec<serde_json::Value>>> {
        let _ = directory;
        Box::pin(async { None })
    }

    fn list_sessions(
        &self,
        _directory: Option<&str>,
        _cursor: Option<&str>,
    ) -> BoxFuture<'_, Result<SessionList, anyhow::Error>> {
        Box::pin(async {
            Err(anyhow::anyhow!(
                "list_sessions not available on this backend"
            ))
        })
    }

    fn delete_session(&self, _session_id: &str) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        Box::pin(async {
            Err(anyhow::anyhow!(
                "delete_session not available on this backend"
            ))
        })
    }

    fn fork_session(
        &self,
        _session_id: &str,
        _boundary: Option<dto::ForkBoundary>,
    ) -> BoxFuture<'_, Result<dto::SessionInfo, anyhow::Error>> {
        Box::pin(async {
            Err(anyhow::anyhow!(
                "fork_session not available on this backend"
            ))
        })
    }

    fn cursor_messages(
        &self,
        session_id: &str,
        _full_history: bool,
    ) -> BoxFuture<'_, Result<Vec<dto::MessageRecord>, anyhow::Error>> {
        self.messages(session_id)
    }

    fn agents(
        &self,
        _directory: &str,
    ) -> BoxFuture<'_, Result<Vec<dto::AgentInfo>, anyhow::Error>> {
        Box::pin(async { Err(anyhow::anyhow!("agents not available on this backend")) })
    }

    fn set_agent(
        &self,
        _session_id: &str,
        _agent: &str,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        Box::pin(async { Err(anyhow::anyhow!("set_agent not available on this backend")) })
    }

    fn view_terminal(
        &self,
        _session_id: &str,
        _message_id: &str,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        Box::pin(async { Ok(()) })
    }

    fn get_session(
        &self,
        _session_id: &str,
    ) -> BoxFuture<'_, Result<dto::SessionInfo, anyhow::Error>> {
        Box::pin(async { Err(anyhow::anyhow!("get_session not available on this backend")) })
    }

    fn set_session_title(
        &self,
        _session_id: &str,
        _title: &str,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        Box::pin(async {
            Err(anyhow::anyhow!(
                "set_session_title not available on this backend"
            ))
        })
    }

    fn list_children(
        &self,
        _parent_id: &str,
    ) -> BoxFuture<'_, Result<Vec<dto::SessionInfo>, anyhow::Error>> {
        Box::pin(async {
            Err(anyhow::anyhow!(
                "list_children not available on this backend"
            ))
        })
    }

    fn set_model(
        &self,
        _session_id: &str,
        _model: &dto::ModelRef,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        Box::pin(async { Err(anyhow::anyhow!("set_model not available on this backend")) })
    }
}

pub struct AgentService {
    backend: Arc<dyn OpenCodeBackend>,
    sessions: Mutex<HashMap<acp::SessionId, Arc<SessionEntry>>>,
    drain_window: std::time::Duration,
    no_aft: bool,
    zed_git_add: bool,
    show_synthetic: bool,
    shell_terminal: bool,
    config_options_supported: AtomicBool,
    form_elicitation_supported: AtomicBool,
    subagent_supported: AtomicBool,
    /// Issue #3: whether the client declared the ACP v1 `session.compaction`
    /// capability in its initialize request. Gates the native
    /// `compaction_update` / `compaction_summary_chunk` updates (spec: MUST
    /// NOT be sent without the advertisement, live OR replay) — clients
    /// without it keep the legacy `_meta["opencode/compaction"]` marker.
    /// Child sessions always keep the marker (official parity).
    compaction_supported: AtomicBool,
    cursors_supported: AtomicBool,
    /// Issue #11: session ids with a `_session/read` in flight — a read
    /// must not race another read of the same session on this connection.
    reads: Mutex<HashSet<acp::SessionId>>,
}

struct DiscoveredChild {
    session_id: String,
    title: String,
    records: Vec<dto::MessageRecord>,
    metas: Vec<replay::ReplayChildMeta>,
}

struct SessionEntry {
    recovery_floors: Vec<(String, Arc<dto::MessageRecord>)>,
    last_local_turn: Mutex<Option<std::time::Instant>>,
    local_terminals: Mutex<HashMap<String, String>>,
    cancel: AtomicBool,
    cancel_epoch: AtomicU64,
    background_cancel_done: AtomicBool,
    active_jobs: Mutex<HashSet<String>>,
    cwd: String,
    context_limit: Mutex<Option<u64>>,
    mode: Mutex<Option<String>>,
    model: Mutex<Option<dto::ModelRef>>,
    model_defaults: SessionModelDefaults,
    switch_lock: tokio::sync::Mutex<()>,
    steering_lock: Arc<tokio::sync::Mutex<()>>,
    turn_lock: tokio::sync::Mutex<()>,
    in_turn: AtomicBool,
    local_inbox_id: Mutex<Option<String>>,
    remote_inbox: Mutex<RemoteInbox>,
    inbox_changed: tokio::sync::Notify,
    subagents: Mutex<updates::SubagentTracker>,
    parent_id: Option<String>,
    is_known_root: bool,
    open_compaction: Arc<Mutex<Option<String>>>,
    pushed_commands: Mutex<Option<Vec<acp::AvailableCommand>>>,
    catalog_reload: tokio::sync::Mutex<()>,
    git_add: Mutex<crate::git_add::GitAddState>,
    cursors: Option<Mutex<cursors::Timeline>>,
}

impl SessionEntry {
    fn replayed_message(&self, session_id: &str) -> Option<&dto::MessageRecord> {
        self.recovery_floors
            .iter()
            .find(|(id, _)| id == session_id)
            .map(|(_, message)| message.as_ref())
    }

    fn reset_cursor_timeline(&self) {
        if let Some(timeline) = &self.cursors {
            *timeline.lock().expect("cursor timeline lock") = cursors::Timeline::default();
        }
    }

    fn publish_update(
        &self,
        session: &acp::SessionId,
        update: acp::SessionUpdate,
        cx: &ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let mut timeline = self
            .cursors
            .as_ref()
            .map(|timeline| timeline.lock().expect("cursor timeline lock"));
        if let Some(timeline) = timeline.as_mut() {
            timeline.observe(&update);
        }
        cx.send_notification(acp::SessionNotification::new(session.clone(), update))
    }

    fn publish_cursor(
        &self,
        session: &acp::SessionId,
        cx: &ConnectionTo<Client>,
        cursor: impl FnOnce(&mut cursors::Timeline) -> Option<acp::SessionUpdate>,
    ) -> Result<(), AcpError> {
        if let Some(timeline) = &self.cursors
            && let Some(update) = cursor(&mut timeline.lock().expect("cursor timeline lock"))
        {
            cx.send_notification(acp::SessionNotification::new(session.clone(), update))?;
        }
        Ok(())
    }
}

struct CompletionProbe {
    active: Result<HashSet<String>, anyhow::Error>,
    jobs: Result<Vec<dto::JobInfo>, anyhow::Error>,
    inbox_empty: Result<bool, anyhow::Error>,
}

impl SessionEntry {
    fn config_model(&self, models: &mut Vec<dto::ModelInfo>) -> (Option<dto::ModelRef>, bool) {
        let mode = self.mode.lock().expect("mode lock");
        let model = self.model.lock().expect("model lock").clone();
        self.model_defaults.apply(models, mode.as_deref(), model)
    }
}

#[derive(Default)]
struct SessionModelDefaults {
    location_model: Option<dto::ModelInfo>,
    agent_models: HashMap<String, dto::ModelRef>,
}

impl SessionModelDefaults {
    fn apply(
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
            && !models
                .iter()
                .any(|item| item.providerID == model.providerID && item.id == model.id)
        {
            models.push(model.clone());
        }

        let agent_model = mode.and_then(|mode| self.agent_models.get(mode));
        let explicit = selected.is_some();
        if let Some(mut model) = selected.or_else(|| agent_model.cloned()) {
            if let Some(info) = models
                .iter()
                .find(|item| item.providerID == model.providerID && item.id == model.id)
            {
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

impl CompletionProbe {
    fn is_quiet(&self, relevant_sessions: &HashSet<String>) -> bool {
        matches!(
            (&self.active, &self.jobs, &self.inbox_empty),
            (Ok(active), Ok(jobs), Ok(true))
                if jobs.is_empty() && active.is_disjoint(relevant_sessions)
        )
    }
}

#[derive(Default)]
struct RemoteInbox {
    pending: VecDeque<(String, dto::InboxPayload)>,
    delivered: VecDeque<String>,
    finished: VecDeque<String>,
    background_execution_has_delivery: Option<bool>,
}

impl RemoteInbox {
    const LIMIT: usize = 1024;

    fn observe<'a>(&mut self, event: &'a dto::SessionEvent) -> Option<&'a str> {
        match event {
            dto::SessionEvent::InboxEnqueued(inbox) => {
                let item = inbox
                    .item
                    .as_ref()
                    .filter(|item| item.kind.as_deref() == Some("user"))?;
                let payload = item.payload.as_ref()?;
                let id = &inbox.inboxID;
                if !self.finished.contains(id) && !self.pending.iter().any(|(key, _)| key == id) {
                    self.pending.push_back((id.clone(), payload.clone()));
                    if self.pending.len() > Self::LIMIT {
                        self.pending.pop_front();
                    }
                }
                Some(id)
            }
            dto::SessionEvent::InboxDelivered(inbox) => {
                let id = &inbox.inboxID;
                if !self.finished.contains(id) && !self.delivered.contains(id) {
                    self.delivered.push_back(id.clone());
                    if self.delivered.len() > Self::LIMIT {
                        self.delivered.pop_front();
                    }
                }
                Some(id)
            }
            dto::SessionEvent::InboxCancelled(inbox) => {
                self.finish(&inbox.inboxID);
                None
            }
            _ => None,
        }
    }

    fn finish(&mut self, id: &str) {
        self.pending.retain(|(key, _)| key != id);
        self.delivered.retain(|key| key != id);
        if !self.finished.iter().any(|key| key == id) {
            self.finished.push_back(id.to_owned());
            if self.finished.len() > Self::LIMIT {
                self.finished.pop_front();
            }
        }
    }

    fn take_delivered(&mut self, id: &str) -> Option<dto::InboxPayload> {
        if !self.is_delivered(id) {
            return None;
        }
        let index = self.pending.iter().position(|(key, _)| key == id)?;
        let (_, payload) = self.pending.remove(index)?;
        self.finish(id);
        Some(payload)
    }

    fn is_delivered(&self, id: &str) -> bool {
        self.delivered.iter().any(|key| key == id)
    }

    fn is_ready(&self, id: &str) -> bool {
        self.is_delivered(id) && self.pending.iter().any(|(key, _)| key == id)
    }

    fn background_starts_user_turn(&mut self, event: &dto::SessionEvent) -> bool {
        match event {
            dto::SessionEvent::ExecutionStarted(_) => {
                self.background_execution_has_delivery = Some(false);
            }
            dto::SessionEvent::ExecutionSucceeded(_)
            | dto::SessionEvent::ExecutionFailed(_)
            | dto::SessionEvent::ExecutionInterrupted(_) => {
                self.background_execution_has_delivery = None;
            }
            dto::SessionEvent::InboxDelivered(_) => {
                return match &mut self.background_execution_has_delivery {
                    Some(has_delivery) => !std::mem::replace(has_delivery, true),
                    None => false,
                };
            }
            _ => {}
        }
        false
    }

    fn publish_ready(
        &mut self,
        entry: &SessionEntry,
        session_id: &acp::SessionId,
        cx: &ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        for id in self.delivered.clone() {
            if let Some(payload) = self.take_delivered(&id) {
                publish_inbox_message(entry, &payload, &id, session_id, cx)?;
            }
        }
        Ok(())
    }
}

fn publish_inbox_message(
    entry: &SessionEntry,
    payload: &dto::InboxPayload,
    id: &str,
    session_id: &acp::SessionId,
    cx: &ConnectionTo<Client>,
) -> Result<(), AcpError> {
    if let Some(text) = &payload.text {
        let chunk = acp::ContentChunk::new(acp::ContentBlock::Text(acp::TextContent::new(text)))
            .message_id(id);
        entry.publish_update(session_id, acp::SessionUpdate::UserMessageChunk(chunk), cx)?;
    }
    for file in payload.files.iter().flatten() {
        if let Some(update) = replay::user_file_link(file, id) {
            entry.publish_update(session_id, update, cx)?;
        }
    }
    Ok(())
}

struct InTurnGuard<'a> {
    entry: Arc<SessionEntry>,
    session_id: &'a acp::SessionId,
    cx: &'a ConnectionTo<Client>,
}

impl<'a> InTurnGuard<'a> {
    fn new(
        entry: Arc<SessionEntry>,
        session_id: &'a acp::SessionId,
        cx: &'a ConnectionTo<Client>,
    ) -> Self {
        {
            let _inbox = entry.remote_inbox.lock().expect("remote inbox lock");
            entry.in_turn.store(true, Ordering::Release);
        }
        Self {
            entry,
            session_id,
            cx,
        }
    }
}

impl Drop for InTurnGuard<'_> {
    fn drop(&mut self) {
        let mut inbox = self.entry.remote_inbox.lock().expect("remote inbox lock");
        *self.entry.last_local_turn.lock().expect("local turn lock") =
            Some(std::time::Instant::now());
        self.entry.in_turn.store(false, Ordering::Release);
        let _ = inbox.publish_ready(&self.entry, self.session_id, self.cx);
    }
}

impl AgentService {
    async fn publish_live_start(
        &self,
        entry: &SessionEntry,
        session: &acp::SessionId,
        message: &str,
        cx: &ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let can_start = entry
            .cursors
            .as_ref()
            .is_some_and(|timeline| timeline.lock().expect("cursor timeline lock").can_start());
        if can_start
            && let Ok(Ok(records)) = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                self.backend.cursor_messages(&session.0, false),
            )
            .await
            && cursors::has_turn_start(&records, message)
        {
            entry.publish_cursor(session, cx, |timeline| timeline.before(session, message))?;
        }
        Ok(())
    }

    fn session_compaction_supported(&self, info: Option<&dto::SessionInfo>) -> bool {
        self.compaction_supported.load(Ordering::SeqCst)
            && info.is_some_and(|info| info.parentID.is_none())
    }

    pub fn new(backend: Arc<dyn OpenCodeBackend>) -> Self {
        Self {
            backend,
            sessions: Mutex::new(HashMap::new()),
            drain_window: std::time::Duration::from_secs(5),
            no_aft: false,
            zed_git_add: false,
            show_synthetic: false,
            shell_terminal: false,
            config_options_supported: AtomicBool::new(false),
            cursors_supported: AtomicBool::new(false),
            form_elicitation_supported: AtomicBool::new(false),
            subagent_supported: AtomicBool::new(false),
            compaction_supported: AtomicBool::new(false),
            reads: Mutex::new(HashSet::new()),
        }
    }

    pub fn with_zed_git_add(mut self, zed_git_add: bool) -> Self {
        self.zed_git_add = zed_git_add;
        self
    }

    pub fn with_show_synthetic(mut self, show_synthetic: bool) -> Self {
        self.show_synthetic = show_synthetic;
        self
    }

    pub fn with_shell_terminal(mut self, shell_terminal: bool) -> Self {
        self.shell_terminal = shell_terminal;
        self
    }

    fn collect_step_files(
        &self,
        root_sid: &str,
        event: &dto::SessionEvent,
        entry: &Arc<SessionEntry>,
    ) {
        if !self.zed_git_add {
            return;
        }
        let dto::SessionEvent::StepEnded(step) = event else {
            return;
        };
        let Some(files) = &step.files else {
            return;
        };
        let mut pending = entry.git_add.lock().expect("git_add lock");
        for f in files {
            tracing::debug!(session = root_sid, file = %f, "zed-git-add: tracked (step snapshot diff)");
            pending.add(f.clone());
        }
    }

    async fn stage_pending(
        &self,
        root_sid: &acp::SessionId,
        child_parents: Option<&HashMap<String, (String, String)>>,
    ) {
        if !self.zed_git_add {
            return;
        }
        let Some(entry) = self
            .sessions
            .lock()
            .expect("sessions lock")
            .get(root_sid)
            .cloned()
        else {
            return;
        };
        if entry.parent_id.is_some()
            || child_parents.is_some_and(|m| m.contains_key(root_sid.0.as_ref()))
        {
            return;
        }
        let paths = {
            let pending = entry.git_add.lock().expect("git_add lock");
            if pending.is_empty() {
                return;
            }
            pending.pending()
        };
        let cwd = std::path::PathBuf::from(&entry.cwd);
        let set: std::collections::HashSet<String> = paths.iter().cloned().collect();
        match crate::git_add::stage_paths(&cwd, &set).await {
            crate::git_add::StagingOutcome::Staged => {
                entry.git_add.lock().expect("git_add lock").clear();
                tracing::info!(
                    session = %root_sid,
                    count = paths.len(),
                    first = %paths[0],
                    "zed-git-add: staged"
                );
            }
            crate::git_add::StagingOutcome::PrecheckFailed => {
                tracing::warn!(
                    session = %root_sid,
                    count = paths.len(),
                    "zed-git-add: pre-check failed — retaining for the next prompt"
                );
            }
            crate::git_add::StagingOutcome::Failed => {
                tracing::warn!(
                    session = %root_sid,
                    count = paths.len(),
                    "zed-git-add: git add failed after retries — retaining for the next prompt"
                );
            }
        }
    }

    pub fn with_no_aft(mut self, no_aft: bool) -> Self {
        self.no_aft = no_aft;
        self
    }

    #[allow(dead_code)]
    pub fn with_drain_window(mut self, drain_window: std::time::Duration) -> Self {
        self.drain_window = drain_window;
        self
    }

    pub async fn serve(
        self: Arc<Self>,
        transport: impl ConnectTo<Agent> + 'static,
    ) -> Result<(), AcpError> {
        Agent
            .v1()
            .name("opencode")
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::InitializeRequest, responder, _cx| {
                        svc.initialize(req, responder).await
                    }
                },
                on_receive_request!(),
            )
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::NewSessionRequest, responder, cx| {
                        svc.new_session(req, responder, cx).await
                    }
                },
                on_receive_request!(),
            )
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::ListSessionsRequest, responder, _cx| {
                        svc.list_sessions(req, responder).await
                    }
                },
                on_receive_request!(),
            )
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::SetSessionTitleRequest, responder, _cx| {
                        svc.set_session_title(req, responder).await
                    }
                },
                on_receive_request!(),
            )
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::ResumeSessionRequest, responder, cx| {
                        svc.resume_session(req, responder, cx).await
                    }
                },
                on_receive_request!(),
            )
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::DeleteSessionRequest, responder, _cx| {
                        svc.delete_session(req, responder).await
                    }
                },
                on_receive_request!(),
            )
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::CloseSessionRequest, responder, _cx| {
                        svc.close_session(req, responder).await
                    }
                },
                on_receive_request!(),
            )
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::ForkSessionRequest, responder, cx| {
                        svc.fork_session(req, responder, cx).await
                    }
                },
                on_receive_request!(),
            )
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::SetSessionModeRequest, responder, cx| {
                        svc.set_mode(req, responder, cx).await
                    }
                },
                on_receive_request!(),
            )
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::SetSessionConfigOptionRequest, responder, cx| {
                        svc.set_config_option(req, responder, cx).await
                    }
                },
                on_receive_request!(),
            )
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::LoadSessionRequest, responder, cx| {
                        svc.load_session(req, responder, cx).await
                    }
                },
                on_receive_request!(),
            )
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: SessionReadRequest,
                                responder: Responder<serde_json::Value>,
                                cx| {
                        svc.session_read(req, responder, cx).await
                    }
                },
                on_receive_request!(),
            )
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::PromptRequest, responder, cx| {
                        let cancel_epoch = svc
                            .sessions
                            .lock()
                            .expect("sessions lock")
                            .get(&req.session_id)
                            .map_or(0, |entry| entry.cancel_epoch.load(Ordering::Acquire));
                        let svc = Arc::clone(&svc);
                        let cx_task = cx.clone();
                        cx.spawn(async move {
                            let session_id = req.session_id.clone();
                            let mut terminal_to_view = None;
                            svc.run_prompt(
                                req,
                                PromptResponder::Client {
                                    responder,
                                    cancel_epoch,
                                },
                                cx_task,
                                &mut terminal_to_view,
                            )
                            .await?;
                            if let Some((backend, message_id)) = terminal_to_view {
                                let _ = tokio::time::timeout(
                                    std::time::Duration::from_millis(500),
                                    backend.view_terminal(&session_id.0, &message_id),
                                )
                                .await;
                            }
                            Ok(())
                        })?;
                        Ok(())
                    }
                },
                on_receive_request!(),
            )
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: SteeringRequest,
                                responder: Responder<serde_json::Value>,
                                cx: ConnectionTo<Client>| {
                        let svc = Arc::clone(&svc);
                        let cx_task = cx.clone();
                        cx.spawn(async move {
                            let mut responder = Some(responder);
                            let outcome = svc.steer(req.0, cx_task, &mut responder).await;
                            match (responder, outcome) {
                                (Some(responder), Ok(Some(outcome))) => responder.respond(outcome),
                                (Some(responder), Err(error)) => {
                                    responder.respond_with_error(error)
                                }
                                (_, outcome) => outcome.map(|_| ()),
                            }
                        })?;
                        Ok(())
                    }
                },
                on_receive_request!(),
            )
            .on_receive_notification(
                {
                    let svc = Arc::clone(&self);
                    async move |notif: acp::CancelNotification, cx| {
                        svc.cancel(notif.session_id, cx).await
                    }
                },
                on_receive_notification!(),
            )
            .connect_with(transport, {
                let svc = Arc::clone(&self);
                async move |cx: ConnectionTo<Client>| {
                    if let Err(e) = svc.spawn_background_listener(cx.clone()) {
                        tracing::error!(error = %e, "background listener spawn failed");
                    }
                    // NOTE: `drain_outgoing` is private to the crate —
                    // connect_to's default main_fn runs it; here we only
                    // wait for the close. The listener task is dropped
                    // with the connection either way.
                    cx.incoming_closed().await;
                    Ok(())
                }
            })
            .await
    }

    async fn initialize(
        &self,
        req: acp::InitializeRequest,
        responder: Responder<acp::InitializeResponse>,
    ) -> Result<(), AcpError> {
        let caps = acp::AgentCapabilities::new()
            // Release 0.8.7: mirror the official 2.0.22 adapter's
            // `promptCapabilities: {embeddedContext: true, image: true}`.
            // Without `embeddedContext` Zed downgrades every @-mention to a
            // content-less `resource_link`, so the line/range it encodes in the
            // URI fragment is lost when opencode reads the file server-side;
            // without `image` Zed never sends image blocks at all.
            .prompt_capabilities(
                acp::PromptCapabilities::new()
                    .embedded_context(true)
                    .image(true),
            )
            .load_session(true)
            .session_capabilities(
                acp::SessionCapabilities::new()
                    .list(acp::SessionListCapabilities::new())
                    .title(acp::SessionTitleCapabilities::new())
                    .delete(acp::SessionDeleteCapabilities::new())
                    .resume(acp::SessionResumeCapabilities::new())
                    .close(acp::SessionCloseCapabilities::new())
                    .fork(acp::SessionForkCapabilities::new()),
            );
        // Release 0.3.0: the config-options capability gate. Zed declares
        // `clientCapabilities.session.configOptions` → it renders the model
        // picker ONLY via configOptions (mutually exclusive with the modes
        // dropdown); other clients keep receiving `modes`. Storing the flag
        // per connection is exact because the service serves exactly one ACP
        // connection.
        let config_options_supported = req
            .client_capabilities
            .session
            .as_ref()
            .and_then(|s| s.config_options.as_ref())
            .is_some();
        self.config_options_supported
            .store(config_options_supported, Ordering::SeqCst);
        self.cursors_supported.store(
            req.client_capabilities
                .session
                .as_ref()
                .is_some_and(|session| session.cursors.is_some()),
            Ordering::SeqCst,
        );
        tracing::debug!(config_options_supported, "initialize: client capabilities");
        let form_elicitation_supported = req
            .client_capabilities
            .elicitation
            .as_ref()
            .and_then(|e| e.form.as_ref())
            .is_some();
        self.form_elicitation_supported
            .store(form_elicitation_supported, Ordering::SeqCst);
        tracing::debug!(
            form_elicitation_supported,
            "initialize: elicitation capability"
        );
        let subagent_supported = req.client_capabilities.subagents.is_some();
        self.subagent_supported
            .store(subagent_supported, Ordering::SeqCst);
        tracing::debug!(subagent_supported, "initialize: subagents capability");
        let compaction_supported = req
            .client_capabilities
            .session
            .as_ref()
            .and_then(|s| s.compaction.as_ref())
            .is_some();
        self.compaction_supported
            .store(compaction_supported, Ordering::SeqCst);
        tracing::debug!(compaction_supported, "initialize: compaction capability");
        let info = acp::Implementation::new(
            "opencode-acp-bridge",
            concat!("opencode ", env!("CARGO_PKG_VERSION")),
        );
        if let Err(e) = self.backend.ensure_ready().await {
            tracing::error!(error = %e, "connection setup failed");
            return responder.respond_with_error(AcpError::new(
                agent_client_protocol::ErrorCode::INTERNAL_ERROR,
                e.to_string(),
            ));
        }
        let response = acp::InitializeResponse::new(ProtocolVersion::V1)
            .agent_capabilities(caps)
            .agent_info(info)
            .meta(serde_json::Map::from_iter([
                ("steering".into(), serde_json::json!({"supported": true})),
                (
                    // Issue #11: Codex ACP `_session/read` capability flag —
                    // a client may preview a stored session (or one open in
                    // another window) without attaching it.
                    "sessionRead".into(),
                    serde_json::json!({"supported": true}),
                ),
            ]));
        responder.respond(response)
    }

    async fn new_session(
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
                recovery_floors: Vec::new(),
                last_local_turn: Mutex::default(),
                local_terminals: Mutex::default(),
                cancel: AtomicBool::new(false),
                cancel_epoch: AtomicU64::new(0),
                background_cancel_done: AtomicBool::new(true),
                active_jobs: Mutex::new(HashSet::new()),
                cwd: cwd.clone(),
                context_limit: Mutex::new(None),
                mode: Mutex::new(current.clone()),
                model: Mutex::new(None),
                model_defaults,
                switch_lock: tokio::sync::Mutex::new(()),
                steering_lock: Arc::default(),
                turn_lock: tokio::sync::Mutex::new(()),
                in_turn: AtomicBool::new(false),
                local_inbox_id: Mutex::new(None),
                remote_inbox: Mutex::default(),
                inbox_changed: tokio::sync::Notify::new(),
                subagents: Mutex::new(updates::SubagentTracker::default()),
                parent_id: None,
                is_known_root: true,
                open_compaction: Default::default(),
                git_add: Mutex::new(crate::git_add::GitAddState::default()),
                cursors: self
                    .cursors_supported
                    .load(Ordering::SeqCst)
                    .then(Mutex::default),
                pushed_commands: Mutex::new(None),
                catalog_reload: tokio::sync::Mutex::new(()),
            }),
        );
        tracing::info!(%session_id, modes = %modes.len(), current_mode = ?current, "ACP newSession -> opencode session");
        let mut response = match &current {
            Some(id) => acp::NewSessionResponse::new(session_id.clone())
                .modes(acp::SessionModeState::new(id.clone(), modes)),
            // No pickable modes: omit the payload — Zed renders no picker
            // instead of an unmatched "Unknown" current mode.
            None => acp::NewSessionResponse::new(session_id.clone()),
        };
        if !options.is_empty() {
            response = response.config_options(options);
        }
        responder.respond(response)?;
        self.spawn_commands_push(&session_id, &cwd, &cx);
        Ok(())
    }

    async fn list_sessions(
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

    async fn set_session_title(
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

    async fn fetch_agents(&self, cwd: &str) -> Vec<dto::AgentInfo> {
        match self.backend.agents(cwd).await {
            Ok(agents) => agents,
            Err(e) => {
                tracing::warn!(error = %e, "agents fetch failed — empty mode list");
                Vec::new()
            }
        }
    }

    async fn resume_session(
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
        let current = session_info
            .as_ref()
            .and_then(|i| i.agent.clone())
            .or_else(|| last_assistant_agent(&records))
            .or_else(|| default_mode_id(&agents));
        let current_model = session_info
            .as_ref()
            .and_then(|i| i.model.clone())
            .or_else(|| last_assistant_model(&records));
        let modes = to_session_modes(&agents);
        self.sessions.lock().expect("sessions lock").insert(
            req.session_id.clone(),
            Arc::new(SessionEntry {
                recovery_floors: Vec::new(),
                last_local_turn: Mutex::default(),
                local_terminals: Mutex::default(),
                cancel: AtomicBool::new(false),
                cancel_epoch: AtomicU64::new(0),
                background_cancel_done: AtomicBool::new(true),
                active_jobs: Mutex::new(HashSet::new()),
                cwd: req.cwd.to_string_lossy().to_string(),
                context_limit: Mutex::new(None),
                mode: Mutex::new(current.clone()),
                model: Mutex::new(current_model.clone()),
                model_defaults: SessionModelDefaults::default(),
                switch_lock: tokio::sync::Mutex::new(()),
                steering_lock: Arc::default(),
                turn_lock: tokio::sync::Mutex::new(()),
                in_turn: AtomicBool::new(false),
                local_inbox_id: Mutex::new(None),
                remote_inbox: Mutex::default(),
                inbox_changed: tokio::sync::Notify::new(),
                subagents: Mutex::new(updates::SubagentTracker::default()),
                parent_id: session_info.as_ref().and_then(|i| i.parentID.clone()),
                is_known_root: session_info.as_ref().is_some_and(|i| i.parentID.is_none()),
                open_compaction: Default::default(),
                git_add: Mutex::new(crate::git_add::GitAddState::default()),
                cursors: self
                    .cursors_supported
                    .load(Ordering::SeqCst)
                    .then(Mutex::default),
                pushed_commands: Mutex::new(None),
                catalog_reload: tokio::sync::Mutex::new(()),
            }),
        );
        // No pickable modes → omit the payload (Zed renders no picker
        // instead of an unmatched "Unknown" current mode).
        let mut response = if modes.is_empty() {
            acp::ResumeSessionResponse::new()
        } else {
            acp::ResumeSessionResponse::new().modes(acp::SessionModeState::new(
                current
                    .clone()
                    .expect("modes non-empty ⇒ a derived default exists"),
                modes,
            ))
        };
        if self.config_options_supported.load(Ordering::SeqCst) {
            let options = build_config_options(
                &agents,
                models.as_deref().unwrap_or(&[]),
                current.as_deref(),
                current_model.as_ref(),
                false,
            );
            if !options.is_empty() {
                response = response.config_options(options);
            }
        }
        tracing::info!(session = %req.session_id, "ACP session/resume (no replay)");
        responder.respond(response)?;
        self.spawn_commands_push(&req.session_id, req.cwd.to_string_lossy().as_ref(), &cx);
        Ok(())
    }

    /// Wave 6b `session/set_mode`: switch the opencode agent running the
    /// session (`POST /api/session/{id}/agent` body `{"agent": modeId}` →
    /// 204 → empty ACP response). Tracks the mode FIRST, then emits exactly
    /// one `current_mode_update` — the server's own-switch SSE echo
    /// (`session.agent.selected` with the same agent) then diffs to zero
    /// against the tracked value and stays suppressed.
    async fn set_mode(
        self: &Arc<Self>,
        req: acp::SetSessionModeRequest,
        responder: Responder<acp::SetSessionModeResponse>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let Some(entry) = self
            .sessions
            .lock()
            .expect("sessions lock")
            .get(&req.session_id)
            .cloned()
        else {
            return responder.respond_with_error(AcpError::invalid_params().data(
                serde_json::json!({
                    "message": "set_mode: unknown session"
                }),
            ));
        };
        let switch_guard = entry.switch_lock.lock().await;
        if let Err(e) = self
            .backend
            .set_agent(&req.session_id.0, &req.mode_id.0)
            .await
        {
            tracing::error!(error = %e, session = %req.session_id, mode = %req.mode_id, "set_agent failed");
            return responder
                .respond_with_internal_error(format!("opencode agent switch failed: {e}"));
        }
        let mode = req.mode_id.0.to_string();
        *entry.mode.lock().expect("mode lock") = Some(mode.clone());
        drop(switch_guard);
        tracing::info!(session = %req.session_id, mode, "session/set_mode -> opencode agent");
        responder.respond(acp::SetSessionModeResponse::new())?;
        cx.send_notification(acp::SessionNotification::new(
            req.session_id.clone(),
            acp::SessionUpdate::CurrentModeUpdate(acp::CurrentModeUpdate::new(mode)),
        ))?;
        // Release 0.3.0: keep the config-options surface honest too — Zed
        // renders the agent picker from the config option, so a mode switch
        // from another client must refresh it. Tracked-first means the
        // server's own-switch SSE echo diffs to zero.
        self.push_config_options(&req.session_id, &entry, &cx).await;
        Ok(())
    }

    async fn set_config_option(
        self: &Arc<Self>,
        req: acp::SetSessionConfigOptionRequest,
        responder: Responder<acp::SetSessionConfigOptionResponse>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let Some(entry) = self
            .sessions
            .lock()
            .expect("sessions lock")
            .get(&req.session_id)
            .cloned()
        else {
            return responder.respond_with_error(AcpError::invalid_params().data(
                serde_json::json!({
                    "message": "set_config_option: unknown session"
                }),
            ));
        };
        let value = req.value.as_value_id().map(|v| v.0.as_ref()).unwrap_or("");
        match req.config_id.0.as_ref() {
            "model" => match value {
                // No server API to unset a model: accept the synthetic
                // default as a no-op and echo the current state (the
                // "__default__" option stays listed while the model is
                // unknown).
                "__default__" => {
                    tracing::info!(session = %req.session_id, "set_config_option(model=__default__) no-op");
                    let state = self.current_config_options(&entry).await;
                    responder.respond(acp::SetSessionConfigOptionResponse::new(state.clone()))?;
                    self.push_config_options(&req.session_id, &entry, &cx).await;
                }
                v => {
                    // Split on the FIRST `/`: provider ids may contain
                    // slashes, model ids may not (the value scheme is the
                    // CLI's `<provider>/<model>`).
                    let Some((provider, model_id)) = v.split_once('/') else {
                        return self
                            .reject_config_value(
                                &req,
                                responder,
                                &entry,
                                &cx,
                                format!(
                                    "invalid model value {v:?}: expected \"<provider>/<model>\""
                                ),
                            )
                            .await;
                    };
                    let mut models = self
                        .backend
                        .list_models(&entry.cwd)
                        .await
                        .unwrap_or_default();
                    let switch_guard = entry.switch_lock.lock().await;
                    let (current, _) = entry.config_model(&mut models);
                    let found = models
                        .iter()
                        .find(|m| m.providerID == provider && m.id == model_id)
                        .cloned();
                    let Some(model) = found else {
                        drop(switch_guard);
                        return self
                            .reject_config_value(
                                &req,
                                responder,
                                &entry,
                                &cx,
                                format!("unknown model {v:?}: not in the model catalog"),
                            )
                            .await;
                    };
                    let current_variant = current
                        .as_ref()
                        .and_then(|m| m.effort().map(str::to_string));
                    let variant = current_variant
                        .filter(|v| model.variants.iter().any(|candidate| candidate.id == *v));
                    let model_ref = dto::ModelRef {
                        id: model.id.clone(),
                        providerID: model.providerID.clone(),
                        variant,
                    };
                    if let Err(e) = self.backend.set_model(&req.session_id.0, &model_ref).await {
                        tracing::error!(error = %e, session = %req.session_id, model = %value, "set_model failed");
                        return self
                            .reject_config_value(
                                &req,
                                responder,
                                &entry,
                                &cx,
                                format!("model switch failed: {e}"),
                            )
                            .await;
                    }
                    *entry.model.lock().expect("model lock") = Some(model_ref);
                    drop(switch_guard);
                    tracing::info!(session = %req.session_id, model = %value, "set_config_option(model) -> opencode");
                    let fresh = self.current_config_options(&entry).await;
                    responder.respond(acp::SetSessionConfigOptionResponse::new(fresh))?;
                    self.push_config_options(&req.session_id, &entry, &cx).await;
                }
            },
            "reasoning_effort" => {
                let mut models = self
                    .backend
                    .list_models(&entry.cwd)
                    .await
                    .unwrap_or_default();
                let switch_guard = entry.switch_lock.lock().await;
                let (current, _) = entry.config_model(&mut models);
                let Some(current) = current else {
                    return self
                        .reject_config_value(
                            &req,
                            responder,
                            &entry,
                            &cx,
                            "cannot set reasoning effort before the session model is known".into(),
                        )
                        .await;
                };
                let variant = (value != "__default__" && value != dto::DEFAULT_VARIANT)
                    .then(|| value.to_string());
                if let Some(variant) = &variant {
                    let supported = models
                        .iter()
                        .find(|m| m.providerID == current.providerID && m.id == current.id)
                        .is_some_and(|m| m.variants.iter().any(|v| v.id == *variant));
                    let is_current = current.effort() == Some(variant.as_str());
                    if !supported && !is_current {
                        return self
                            .reject_config_value(
                                &req,
                                responder,
                                &entry,
                                &cx,
                                format!(
                                    "unknown reasoning effort {variant:?} for {}/{}",
                                    current.providerID, current.id
                                ),
                            )
                            .await;
                    }
                }
                let model_ref = dto::ModelRef {
                    id: current.id,
                    providerID: current.providerID,
                    variant,
                };
                if let Err(e) = self.backend.set_model(&req.session_id.0, &model_ref).await {
                    tracing::error!(error = %e, session = %req.session_id, effort = value, "set_model(effort) failed");
                    return self
                        .reject_config_value(
                            &req,
                            responder,
                            &entry,
                            &cx,
                            format!("reasoning effort switch failed: {e}"),
                        )
                        .await;
                }
                *entry.model.lock().expect("model lock") = Some(model_ref);
                drop(switch_guard);
                tracing::info!(session = %req.session_id, effort = value, "set_config_option(reasoning_effort) -> opencode");
                let fresh = self.current_config_options(&entry).await;
                responder.respond(acp::SetSessionConfigOptionResponse::new(fresh))?;
                self.push_config_options(&req.session_id, &entry, &cx).await;
            }
            "agent" => {
                if value.is_empty() {
                    return self
                        .reject_config_value(
                            &req,
                            responder,
                            &entry,
                            &cx,
                            "invalid agent value: empty".into(),
                        )
                        .await;
                }
                let switch_guard = entry.switch_lock.lock().await;
                if let Err(e) = self.backend.set_agent(&req.session_id.0, value).await {
                    tracing::error!(error = %e, session = %req.session_id, mode = %value, "set_agent failed");
                    return responder
                        .respond_with_internal_error(format!("opencode agent switch failed: {e}"));
                }
                let mode = value.to_string();
                *entry.mode.lock().expect("mode lock") = Some(mode.clone());
                drop(switch_guard);
                tracing::info!(session = %req.session_id, mode, "set_config_option(agent) -> opencode agent");
                let fresh = self.current_config_options(&entry).await;
                responder.respond(acp::SetSessionConfigOptionResponse::new(fresh))?;
                cx.send_notification(acp::SessionNotification::new(
                    req.session_id.clone(),
                    acp::SessionUpdate::CurrentModeUpdate(acp::CurrentModeUpdate::new(mode)),
                ))?;
                self.push_config_options(&req.session_id, &entry, &cx).await;
            }
            other => {
                return responder.respond_with_error(AcpError::invalid_params().data(
                    serde_json::json!({
                        "message": format!("set_config_option: unknown config option {other:?}")
                    }),
                ));
            }
        }
        Ok(())
    }

    async fn reject_config_value(
        self: &Arc<Self>,
        req: &acp::SetSessionConfigOptionRequest,
        responder: Responder<acp::SetSessionConfigOptionResponse>,
        entry: &SessionEntry,
        cx: &ConnectionTo<Client>,
        message: String,
    ) -> Result<(), AcpError> {
        responder.respond_with_error(
            AcpError::invalid_params().data(serde_json::json!({ "message": message })),
        )?;
        let state = self.current_config_options(entry).await;
        if !state.is_empty() {
            let update =
                acp::SessionUpdate::ConfigOptionUpdate(acp::ConfigOptionUpdate::new(state));
            let _ = cx.send_notification(acp::SessionNotification::new(
                req.session_id.clone(),
                update,
            ));
        }
        Ok(())
    }

    async fn delete_session(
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
    async fn close_session(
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
    async fn fork_session(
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
            // Issue #5: classify with the registered session's own
            // known-root flag — the same value the issuing replay used — so a
            // transient metadata failure cannot invalidate a live cursor.
            let registered_root = {
                let sessions = self.sessions.lock().expect("sessions lock");
                sessions
                    .get(&req.session_id)
                    .map(|entry| entry.is_known_root)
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
                recovery_floors: Vec::new(),
                last_local_turn: Mutex::default(),
                local_terminals: Mutex::default(),
                cancel: AtomicBool::new(false),
                cancel_epoch: AtomicU64::new(0),
                background_cancel_done: AtomicBool::new(true),
                active_jobs: Mutex::new(HashSet::new()),
                cwd: cwd.clone(),
                context_limit: Mutex::new(None),
                mode: Mutex::new(current.clone()),
                model: Mutex::new(current_model.clone()),
                model_defaults: SessionModelDefaults::default(),
                switch_lock: tokio::sync::Mutex::new(()),
                steering_lock: Arc::default(),
                turn_lock: tokio::sync::Mutex::new(()),
                in_turn: AtomicBool::new(false),
                local_inbox_id: Mutex::new(None),
                remote_inbox: Mutex::default(),
                inbox_changed: tokio::sync::Notify::new(),
                subagents: Mutex::new(updates::SubagentTracker::default()),
                parent_id: info.parentID.clone(),
                is_known_root: info.parentID.is_none(),
                open_compaction: Default::default(),
                git_add: Mutex::new(crate::git_add::GitAddState::default()),
                cursors: self
                    .cursors_supported
                    .load(Ordering::SeqCst)
                    .then(Mutex::default),
                pushed_commands: Mutex::new(None),
                catalog_reload: tokio::sync::Mutex::new(()),
            }),
        );
        let mut response = if modes.is_empty() {
            acp::ForkSessionResponse::new(new_id.clone())
        } else {
            acp::ForkSessionResponse::new(new_id.clone()).modes(acp::SessionModeState::new(
                current
                    .clone()
                    .expect("modes non-empty ⇒ a derived default exists"),
                modes,
            ))
        };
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
            if !options.is_empty() {
                response = response.config_options(options);
            }
        }
        tracing::info!(session = %req.session_id, fork = %new_id, "ACP session/fork -> opencode");
        responder.respond(response)?;
        self.spawn_commands_push(&new_id, &cwd, &cx);
        Ok(())
    }

    async fn load_session(
        self: &Arc<Self>,
        req: acp::LoadSessionRequest,
        responder: Responder<acp::LoadSessionResponse>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let mut timeline = None;
        let cursor_records = if self.cursors_supported.load(Ordering::SeqCst) {
            self.backend
                .cursor_messages(&req.session_id.0, true)
                .await
                .inspect_err(|error| tracing::warn!(%error, "could not load cursor history"))
                .ok()
        } else {
            None
        };
        let records = match if let Some(records) = cursor_records {
            timeline = Some(cursors::Timeline::default());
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
        let current = session_info
            .as_ref()
            .and_then(|i| i.agent.clone())
            .or_else(|| last_assistant_agent(&records))
            .or_else(|| default_mode_id(&agents));
        let current_model = session_info
            .as_ref()
            .and_then(|i| i.model.clone())
            .or_else(|| last_assistant_model(&records));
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
                last_local_turn: Mutex::default(),
                local_terminals: Mutex::default(),
                cancel: AtomicBool::new(false),
                cancel_epoch: AtomicU64::new(0),
                background_cancel_done: AtomicBool::new(true),
                active_jobs: Mutex::new(HashSet::new()),
                cwd: req.cwd.to_string_lossy().to_string(),
                context_limit: Mutex::new(None),
                mode: Mutex::new(current.clone()),
                model: Mutex::new(current_model.clone()),
                model_defaults: SessionModelDefaults::default(),
                switch_lock: tokio::sync::Mutex::new(()),
                steering_lock: Arc::default(),
                turn_lock: tokio::sync::Mutex::new(()),
                in_turn: AtomicBool::new(false),
                local_inbox_id: Mutex::new(None),
                remote_inbox: Mutex::default(),
                inbox_changed: tokio::sync::Notify::new(),
                subagents: Mutex::new(updates::SubagentTracker::with_replayed_links(
                    child_metas
                        .into_iter()
                        .filter(|child| child.include_session_reference)
                        .map(|child| (child.call_id, child.session_id)),
                )),
                parent_id: session_info.as_ref().and_then(|i| i.parentID.clone()),
                is_known_root: session_info.as_ref().is_some_and(|i| i.parentID.is_none()),
                open_compaction: Default::default(),
                git_add: Mutex::new(crate::git_add::GitAddState::default()),
                cursors: timeline.map(Mutex::new),
                pushed_commands: Mutex::new(None),
                catalog_reload: tokio::sync::Mutex::new(()),
            }),
        );
        // No pickable modes → omit the payload (Zed renders no picker
        // instead of an unmatched "Unknown" current mode).
        let mut response = if modes.is_empty() {
            acp::LoadSessionResponse::new()
        } else {
            acp::LoadSessionResponse::new().modes(acp::SessionModeState::new(
                current
                    .clone()
                    .expect("modes non-empty ⇒ a derived default exists"),
                modes,
            ))
        };
        if self.config_options_supported.load(Ordering::SeqCst) {
            let options = build_config_options(
                &agents,
                models.as_deref().unwrap_or(&[]),
                current.as_deref(),
                current_model.as_ref(),
                false,
            );
            if !options.is_empty() {
                response = response.config_options(options);
            }
        }
        responder.respond(response)?;
        self.spawn_commands_push(&req.session_id, req.cwd.to_string_lossy().as_ref(), &cx);
        Ok(())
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

    /// Issue #11 `_session/read`: read-only stored-history preview (Codex
    /// ACP parity). Streams the SAME replayed updates as `session/load` —
    /// through the shared `replay::replay_updates` renderer — but never
    /// registers the session: no live sync, no work started, no permission
    /// ownership (asks of a running turn keep flowing to its owning
    /// connection). The response is the completion marker and reaches the
    /// client after every replayed update. Incremental cursors are
    /// evaluated separately (issue scope): the bridge never issues read
    /// cursors, so a `cursor` origin fails `invalid_cursor`, while a
    /// `start` origin performs the same full read (spec: `{}` is valid
    /// when there is no usable root anchor).
    async fn session_read(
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

    async fn steer(
        self: &Arc<Self>,
        req: acp::PromptRequest,
        cx: ConnectionTo<Client>,
        responder: &mut Option<Responder<serde_json::Value>>,
    ) -> Result<Option<serde_json::Value>, AcpError> {
        let prompt_required = match req.meta.as_ref().and_then(|meta| meta.get("steering")) {
            None => false,
            Some(serde_json::Value::Object(steering)) => match steering.get("idleBehavior") {
                None => false,
                Some(value) if value == "promptRequired" => true,
                _ => return Err(AcpError::invalid_params()),
            },
            _ => return Err(AcpError::invalid_params()),
        };
        let (text, files) = Self::prompt_content(&req.prompt)?;
        let entry = self
            .sessions
            .lock()
            .expect("sessions lock")
            .get(&req.session_id)
            .cloned()
            .ok_or_else(AcpError::invalid_params)?;
        let cancel_epoch = entry.cancel_epoch.load(Ordering::Acquire);
        let cancelled = || entry.cancel_epoch.load(Ordering::Acquire) != cancel_epoch;
        let serial = Arc::clone(&entry.steering_lock).lock_owned().await;
        let session_id = req.session_id.clone();
        let session_id = session_id.0.as_ref();
        let backend = self
            .backend
            .turn_backend()
            .unwrap_or_else(|| Arc::clone(&self.backend));
        let no_running_turn = serde_json::json!({
            "outcome": "promptRequired", "reason": "noRunningTurn"
        });
        let failed = serde_json::json!({"outcome": "failed"});
        let result = async {
            if cancelled() || !entry.background_cancel_done.load(Ordering::Acquire) {
                return Ok(Some(failed.clone()));
            }
            let stream = if backend.active_sessions().await?.contains(session_id) {
                Some(backend.event_stream(session_id).await?)
            } else {
                None
            };
            if let Some(mut stream) = stream
                && backend.active_sessions().await?.contains(session_id)
            {
                if prompt_required && backend.has_pending_permissions(session_id).await? {
                    return Ok(Some(no_running_turn));
                }
                if cancelled() {
                    return Ok(Some(failed.clone()));
                }
                let Some(id) = backend
                    .prompt(session_id, &text, &files, &[], Some(false))
                    .await?
                else {
                    return Ok(Some(failed.clone()));
                };
                let delivery_deadline =
                    tokio::time::Instant::now() + std::time::Duration::from_secs(120);
                let mut should_withdraw = cancelled()
                    || matches!(
                        tokio::time::timeout(
                            std::time::Duration::from_millis(500),
                            backend.active_sessions(),
                        )
                        .await,
                        Ok(Ok(active)) if !active.contains(session_id)
                    );
                let mut reconcile_until = None;
                loop {
                    should_withdraw |=
                        cancelled() || tokio::time::Instant::now() >= delivery_deadline;
                    if should_withdraw && reconcile_until.is_none() {
                        let withdrawal = tokio::time::timeout(
                            std::time::Duration::from_millis(500),
                            backend.cancel_inbox_item(session_id, &id),
                        )
                        .await;
                        if !matches!(withdrawal, Ok(Ok(()))) {
                            tracing::warn!(?withdrawal, "steering inbox withdrawal failed");
                        }
                        reconcile_until =
                            Some(tokio::time::Instant::now() + std::time::Duration::from_secs(2));
                    }
                    let wait_until = reconcile_until.unwrap_or_else(|| {
                        delivery_deadline.min(
                            tokio::time::Instant::now() + std::time::Duration::from_millis(100),
                        )
                    });
                    let event = match tokio::time::timeout_at(wait_until, stream.next()).await {
                        Ok(Some(event)) => event,
                        Err(_) if reconcile_until.is_none() => continue,
                        _ => return Ok(Some(failed.clone())),
                    };
                    let event = match &event {
                        dto::SessionEvent::TerminalRecord { event, .. } => event.as_ref(),
                        dto::SessionEvent::StreamDisconnected => return Ok(Some(failed.clone())),
                        event => event,
                    };
                    if updates::event_session_id(event) != Some(session_id) {
                        continue;
                    }
                    match event {
                        dto::SessionEvent::InboxDelivered(delivery) if delivery.inboxID == id => {
                            return Ok(Some(serde_json::json!({"outcome": "injected"})));
                        }
                        dto::SessionEvent::InboxCancelled(item) if item.inboxID == id => {
                            if reconcile_until.is_none()
                                || cancelled()
                                || tokio::time::Instant::now() >= delivery_deadline
                            {
                                return Ok(Some(failed.clone()));
                            }
                            break;
                        }
                        _ if reconcile_until.is_none()
                            && (updates::stop_update(event).is_some()
                                || (prompt_required
                                    && matches!(event, dto::SessionEvent::PermissionAsked(_)))) =>
                        {
                            should_withdraw = true;
                        }
                        _ => {}
                    }
                }
            }
            if prompt_required {
                return Ok(Some(no_running_turn));
            }
            let svc = Arc::clone(self);
            let cx_task = cx.clone();
            let turn_session_id = req.session_id.clone();
            let responder = PromptResponder::Steering {
                started: Some((responder.take().expect("steering responder"), serial)),
                cancel_epoch,
                session_id: req.session_id.clone(),
                cx: cx.clone(),
            };
            cx.spawn(async move {
                let mut terminal_to_view = None;
                svc.run_prompt(req, responder, cx_task, &mut terminal_to_view)
                    .await?;
                if let Some((backend, message_id)) = terminal_to_view {
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_millis(500),
                        backend.view_terminal(&turn_session_id.0, &message_id),
                    )
                    .await;
                }
                Ok(())
            })?;
            Ok::<_, anyhow::Error>(None)
        }
        .await;
        match result {
            Ok(outcome) => Ok(outcome),
            Err(error) => {
                tracing::warn!(?error, "steering outcome could not be confirmed");
                Ok(Some(failed))
            }
        }
    }

    fn prompt_content(
        blocks: &[acp::ContentBlock],
    ) -> Result<(String, Vec<dto::PromptFile>), AcpError> {
        // ACP prompt block → opencode prompt body mapping (official 2.0.21
        // adapter semantics): Text appends to `text`; Image / ResourceLink /
        // blob Resource become `files[]` entries; text file:// Resources
        // append `[path] content` to `text`; anything unmappable (Audio,
        // future variants) is dropped with a warning — a mappable block must
        // never kill the turn.
        let mut text = String::new();
        let mut files: Vec<dto::PromptFile> = Vec::new();
        for block in blocks {
            match block {
                acp::ContentBlock::Text(t) => text.push_str(&t.text),
                acp::ContentBlock::Image(img) => {
                    if !img.data.is_empty() {
                        files.push(dto::PromptFile::new(
                            format!("data:{};base64,{}", img.mime_type, img.data),
                            basename_of(img.uri.as_deref()).unwrap_or_else(|| "image".to_string()),
                            img.mime_type.clone(),
                        ));
                    } else {
                        match img.uri.as_deref() {
                            Some(uri)
                                if uri.starts_with("data:")
                                    || uri.starts_with("http://")
                                    || uri.starts_with("https://") =>
                            {
                                files.push(dto::PromptFile::new(
                                    uri.to_string(),
                                    basename_of(Some(uri)).unwrap_or_else(|| "image".to_string()),
                                    img.mime_type.clone(),
                                ));
                            }
                            other => {
                                tracing::warn!(uri = ?other, "dropping image prompt block: unsupported uri scheme");
                            }
                        }
                        continue;
                    }
                }
                acp::ContentBlock::ResourceLink(link) => {
                    // The BUG: Zed @-mentions arrive as resource_link. The
                    // uri goes into `url` verbatim — the opencode server
                    // resolves file:// locally (server co-located with the
                    // client).
                    let filename = if link.name.is_empty() {
                        basename_of(Some(&link.uri)).unwrap_or_else(|| "file".to_string())
                    } else {
                        link.name.clone()
                    };
                    files.push(dto::PromptFile::new(
                        link.uri.clone(),
                        filename,
                        link.mime_type
                            .clone()
                            .unwrap_or_else(|| "text/plain".to_string()),
                    ));
                }
                acp::ContentBlock::Resource(res) => {
                    // Rare from Zed (it prefers resource_link): text
                    // file:// resources fold into `text` as `[path] content`
                    // (official emits `[${path}${line? ":"+line : ""}]`),
                    // data:/blob resources become files entries.
                    match &res.resource {
                        acp::EmbeddedResourceResource::TextResourceContents(t) => {
                            let (path, line) = path_and_line(&t.uri);
                            if t.uri.starts_with("file://") {
                                let mut head = path.unwrap_or_default();
                                if let Some(line) = line {
                                    head.push(':');
                                    head.push_str(&line);
                                }
                                text.push_str(&format!("[{head}] {}", t.text));
                            } else if t.uri.starts_with("data:") {
                                files.push(dto::PromptFile::new(
                                    t.uri.clone(),
                                    basename_of(Some(&t.uri)).unwrap_or_else(|| "file".to_string()),
                                    t.mime_type
                                        .clone()
                                        .unwrap_or_else(|| "text/plain".to_string()),
                                ));
                            } else {
                                tracing::warn!(uri = %t.uri, "dropping text resource prompt block: unsupported uri scheme");
                            }
                        }
                        acp::EmbeddedResourceResource::BlobResourceContents(b) => {
                            if b.uri.starts_with("file://") || b.uri.starts_with("data:") {
                                files.push(dto::PromptFile::new(
                                    b.uri.clone(),
                                    basename_of(Some(&b.uri)).unwrap_or_else(|| "file".to_string()),
                                    b.mime_type
                                        .clone()
                                        .unwrap_or_else(|| "application/octet-stream".to_string()),
                                ));
                            } else {
                                tracing::warn!(uri = %b.uri, "dropping blob resource prompt block: unsupported uri scheme");
                            }
                        }
                        other => {
                            // Future resource content kinds: drop, never fail
                            // the turn.
                            tracing::warn!(kind = ?other, "dropping unmappable resource prompt block");
                        }
                    }
                }
                other => {
                    // Audio and any future variant: no official mapping, a
                    // dropped block must NOT kill the turn.
                    tracing::warn!(kind = ?other, "dropping unmappable prompt content block");
                }
            }
        }
        if text.trim().is_empty() && files.is_empty() {
            return Err(AcpError::invalid_params());
        }
        Ok((text, files))
    }

    async fn run_prompt(
        self: Arc<Self>,
        req: acp::PromptRequest,
        mut responder: PromptResponder,
        cx: ConnectionTo<Client>,
        terminal_to_view: &mut Option<(Arc<dyn OpenCodeBackend>, String)>,
    ) -> Result<(), AcpError> {
        let Some(entry) = self
            .sessions
            .lock()
            .expect("sessions lock")
            .get(&req.session_id)
            .cloned()
        else {
            return responder.respond_with_error(AcpError::invalid_params().data(
                serde_json::json!({
                    "message": "unknown session (call session/new or session/load first)"
                }),
            ));
        };
        let _turn_slot = entry.turn_lock.lock().await;
        let detached = matches!(responder, PromptResponder::Steering { .. });
        let cancel_epoch = match &responder {
            PromptResponder::Client { cancel_epoch, .. }
            | PromptResponder::Steering { cancel_epoch, .. } => *cancel_epoch,
        };
        if entry.cancel_epoch.load(Ordering::Acquire) != cancel_epoch {
            return responder.respond(acp::PromptResponse::new(acp::StopReason::Cancelled));
        }
        entry.cancel.store(false, Ordering::Release);
        let cancelled = || {
            entry.cancel.load(Ordering::Acquire)
                || entry.cancel_epoch.load(Ordering::Acquire) != cancel_epoch
        };
        let _in_turn = InTurnGuard::new(Arc::clone(&entry), &req.session_id, &cx);
        let (text, files) = match Self::prompt_content(&req.prompt) {
            Ok(content) => content,
            Err(error) => return responder.respond_with_error(error),
        };
        if cancelled() {
            return responder.respond(acp::PromptResponse::new(acp::StopReason::Cancelled));
        }

        self.stage_pending(&req.session_id, None).await;

        let backend = Arc::clone(&self.backend);
        // Subscribe BEFORE posting the prompt: the SSE stream has no replay
        // (no Last-Event-ID), and a fast-failing turn — bad provider token,
        // model outage — can emit its terminal `session.execution.failed`
        // event within milliseconds of the POST, i.e. before a
        // post-then-subscribe sequence connects. The loop would then wait
        // forever and the ACP `session/prompt` response never arrives. A
        // subscribe failure also leaves no orphaned turn server-side.
        let mut turn_backend = backend
            .turn_backend()
            .unwrap_or_else(|| Arc::clone(&backend));
        let mut recovered = false;
        let mut subscription = turn_backend.event_stream(&req.session_id.0).await;
        if let Err(error) = &subscription {
            match backend.recover_turn(error).await {
                Ok(true) => {
                    recovered = true;
                    turn_backend = backend
                        .turn_backend()
                        .unwrap_or_else(|| Arc::clone(&backend));
                    subscription = turn_backend.event_stream(&req.session_id.0).await;
                }
                Ok(false) => {}
                Err(e) => {
                    return responder.respond_with_error(AcpError::new(
                        agent_client_protocol::ErrorCode::INTERNAL_ERROR,
                        format!("failed to subscribe to events: {error}; {e}"),
                    ));
                }
            }
        }
        let mut stream = match subscription {
            Ok(s) => s,
            Err(e) => {
                tracing::error!(error = %e, "backend event_stream failed");
                return responder.respond_with_error(AcpError::new(
                    agent_client_protocol::ErrorCode::INTERNAL_ERROR,
                    format!("failed to subscribe to events: {e}"),
                ));
            }
        };
        entry
            .remote_inbox
            .lock()
            .expect("remote inbox lock")
            .publish_ready(&entry, &req.session_id, &cx)?;
        // Release 0.8.5: slash-command routing — official
        // `detectSlashCommand` + catalog. `/compact` is a builtin; a listed
        // command runs as a command; an advertised skill id (Release 0.9.0)
        // attaches the skill over a normal prompt with the text VERBATIM
        // (official parity: "as an @skill mention does elsewhere" — the
        // server loads the skill from the structured attachment, it does not
        // parse text); anything else prompts normally. Fetch failures
        // degrade to a normal prompt.
        let slash = detect_slash_command(&text);
        let (command_name, skill_id) = match &slash {
            Some((name, _)) if name != "compact" => {
                let commands = self
                    .backend
                    .list_commands(&entry.cwd)
                    .await
                    .unwrap_or_default();
                if commands.iter().any(|c| {
                    c.get("name").and_then(serde_json::Value::as_str) == Some(name.as_str())
                }) {
                    (Some(name.clone()), None)
                } else {
                    let skills = self
                        .backend
                        .list_skills(&entry.cwd)
                        .await
                        .unwrap_or_default();
                    let is_skill = skills.iter().any(|s| {
                        s.get("id").and_then(serde_json::Value::as_str) == Some(name.as_str())
                    });
                    (None, is_skill.then(|| name.clone()))
                }
            }
            _ => (None, None),
        };
        let submit = async |backend: &dyn OpenCodeBackend| {
            if slash.as_ref().is_some_and(|(n, _)| n == "compact") {
                backend.compact(&req.session_id.0).await
            } else if let Some(name) = &command_name {
                let (_, args) = slash.as_ref().expect("command implies slash");
                backend.command(&req.session_id.0, name, args, &files).await
            } else if let Some(skill) = &skill_id {
                backend
                    .prompt(
                        &req.session_id.0,
                        &text,
                        &files,
                        std::slice::from_ref(skill),
                        None,
                    )
                    .await
            } else {
                backend
                    .prompt(&req.session_id.0, &text, &files, &[], None)
                    .await
            }
        };
        if detached {
            let settled = tokio::time::timeout(std::time::Duration::from_secs(1), async {
                while !cancelled()
                    && turn_backend
                        .active_sessions()
                        .await?
                        .contains(req.session_id.0.as_ref())
                {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
                Ok::<_, anyhow::Error>(())
            })
            .await;
            if !matches!(settled, Ok(Ok(()))) {
                return responder
                    .respond_with_internal_error("steering fallback session is not idle");
            }
        }
        if cancelled() {
            return responder.respond(acp::PromptResponse::new(acp::StopReason::Cancelled));
        }
        let mut submitted = submit(turn_backend.as_ref()).await;
        if let Err(error) = &submitted
            && !recovered
            && !detached
        {
            match backend.recover_turn(error).await {
                Ok(true) => {
                    turn_backend = backend
                        .turn_backend()
                        .unwrap_or_else(|| Arc::clone(&backend));
                    stream = match turn_backend.event_stream(&req.session_id.0).await {
                        Ok(stream) => stream,
                        Err(e) => {
                            return responder.respond_with_internal_error(format!(
                                "failed to subscribe to events after reconnecting: {e}"
                            ));
                        }
                    };
                    if cancelled() {
                        return responder
                            .respond(acp::PromptResponse::new(acp::StopReason::Cancelled));
                    }
                    submitted = submit(turn_backend.as_ref()).await;
                }
                Ok(false) => {}
                Err(e) => {
                    return responder.respond_with_error(AcpError::new(
                        agent_client_protocol::ErrorCode::INTERNAL_ERROR,
                        format!("prompt failed: {error}; {e}"),
                    ));
                }
            }
        }
        let inbox_id = match submitted {
            Ok(id) => id,
            Err(e) => {
                tracing::error!(error = %e, "backend prompt failed");
                return responder.respond_with_internal_error(format!("prompt failed: {e}"));
            }
        };
        let inbox_id = inbox_id.filter(|id| !id.is_empty());
        if detached && inbox_id.is_none() {
            return responder
                .respond_with_internal_error("steering fallback did not return an inbox ID");
        }
        let admission_deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        if let Some(id) = &inbox_id
            && !detached
        {
            entry
                .remote_inbox
                .lock()
                .expect("remote inbox lock")
                .finish(id);
        }
        *entry.local_inbox_id.lock().expect("inbox lock") = inbox_id.clone();
        let mut execution_observed = false;
        let mut first_delivery = false;
        let mut own_delivery = false;
        let mut detached_delivered = false;
        let mut completed_record = None;
        let cancelled_during_submit = cancelled();
        if cancelled_during_submit {
            let inbox_id = entry.local_inbox_id.lock().expect("inbox lock").clone();
            let _ = tokio::join!(
                tokio::time::timeout(
                    std::time::Duration::from_millis(500),
                    self.backend
                        .cancel_session_inbox(&req.session_id.0, inbox_id.as_deref()),
                ),
                tokio::time::timeout(
                    std::time::Duration::from_millis(500),
                    self.backend.interrupt(&req.session_id.0),
                ),
            );
        }

        let terminal_registry = Arc::new(std::sync::Mutex::new(Vec::new()));
        let _terminal_guard = TerminalStopGuard(Arc::clone(&terminal_registry));
        let mut state = updates::MappingState::new()
            .with_no_aft(self.no_aft)
            .with_cwd(entry.cwd.clone())
            .with_shell_terminal(self.shell_terminal)
            .with_compaction(
                entry.is_known_root && self.compaction_supported.load(Ordering::SeqCst),
            )
            .with_terminal_registry(Arc::clone(&terminal_registry));
        state.open_compaction = Arc::clone(&entry.open_compaction);
        let mut child_states: HashMap<String, updates::MappingState> = HashMap::new();
        let mut permission_decisions = HashMap::<String, dto::PermissionReply>::new();
        let mut draining = cancelled_during_submit;
        let mut drain_deadline = std::time::Instant::now()
            + self.drain_window.min(std::time::Duration::from_millis(500));
        let parent_sid: &str = req.session_id.0.as_ref();
        let mut parent_finished = false;
        let mut job_poll_deadline: Option<std::time::Instant> = None;
        let mut waiting_for_recovery = false;
        let mut empty_job_checks = 0u8;
        let mut descendant_sessions = HashSet::new();
        loop {
            if detached && !detached_delivered && std::time::Instant::now() >= admission_deadline {
                if let Some(id) = &inbox_id {
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_millis(500),
                        turn_backend.cancel_inbox_item(parent_sid, id),
                    )
                    .await;
                }
                break;
            }
            let event = if draining {
                let remaining = drain_deadline.saturating_duration_since(std::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match tokio::time::timeout(remaining, stream.next()).await {
                    Ok(Some(event)) => event,
                    _ => break,
                }
            } else if let Some(deadline) = job_poll_deadline.filter(|_| !waiting_for_recovery) {
                let remaining = deadline
                    .saturating_duration_since(std::time::Instant::now())
                    .max(std::time::Duration::from_millis(1));
                match tokio::time::timeout(remaining, stream.next()).await {
                    Ok(Some(event)) => event,
                    Ok(None) => break,
                    Err(_) => {
                        if cancelled() {
                            draining = true;
                            drain_deadline = std::time::Instant::now() + self.drain_window;
                            continue;
                        }
                        let mut relevant_sessions = descendant_sessions.clone();
                        relevant_sessions.insert(parent_sid.to_string());
                        tokio::select! {
                            biased;
                            maybe_event = stream.next() => {
                                if let Some(event) = maybe_event {
                                    event
                                } else {
                                    break;
                                }
                            }
                            probe = self.completion_probe(parent_sid) => {
                                let Some(probe) = probe else {
                                    tracing::warn!(session = %req.session_id, "completion probe timed out");
                                    empty_job_checks = 0;
                                    job_poll_deadline = Some(
                                        std::time::Instant::now()
                                            + std::time::Duration::from_millis(500),
                                    );
                                    continue;
                                };
                                if let Ok(jobs) = &probe.jobs {
                                    let mut observed = entry.active_jobs.lock().expect("jobs lock");
                                    observed.extend(jobs.iter().map(|job| job.id.clone()));
                                }
                                if let Err(e) = &probe.active {
                                    tracing::warn!(error = %e, "failed to inspect active sessions");
                                }
                                if let Err(e) = &probe.jobs {
                                    tracing::warn!(error = %e, "failed to inspect descendant jobs");
                                }
                                if let Err(e) = &probe.inbox_empty {
                                    tracing::warn!(error = %e, "failed to inspect session inbox");
                                }
                                 if cancelled() {
                                    draining = true;
                                    drain_deadline =
                                        std::time::Instant::now() + self.drain_window;
                                    continue;
                                }
                                if probe.is_quiet(&relevant_sessions) {
                                    if empty_job_checks == 0 {
                                        empty_job_checks = 1;
                                        job_poll_deadline = Some(
                                            std::time::Instant::now()
                                                + std::time::Duration::from_millis(500),
                                        );
                                        continue;
                                    }
                                    match tokio::time::timeout(
                                        std::time::Duration::from_millis(10),
                                        stream.next(),
                                    ).await {
                                        Ok(Some(event)) => {
                                            job_poll_deadline =
                                                Some(std::time::Instant::now());
                                            event
                                        }
                                        _ => {
                                             if cancelled() {
                                                draining = true;
                                                drain_deadline =
                                                    std::time::Instant::now() + self.drain_window;
                                                continue;
                                            }
                                            if let Some(update) = state.settle_compaction(acp::CompactionStatus::Failed) {
                                                cx.send_notification(acp::SessionNotification::new(req.session_id.clone(), update))?;
                                            }
                                            entry.active_jobs.lock().expect("jobs lock").clear();
                                            tracing::info!(session = %req.session_id, "turn ended (end_turn)");
                                            *terminal_to_view = completed_record
                                                .take()
                                                .map(|id| (Arc::clone(&turn_backend), id));
                                            return responder.respond(
                                                self.stop_response(acp::StopReason::EndTurn, &state),
                                            );
                                        }
                                    }
                                } else {
                                    empty_job_checks = 0;
                                    job_poll_deadline = Some(
                                        std::time::Instant::now()
                                            + std::time::Duration::from_millis(500),
                                    );
                                    continue;
                                }
                            }
                        }
                    }
                }
            } else {
                match tokio::time::timeout(std::time::Duration::from_millis(50), stream.next())
                    .await
                {
                    Ok(Some(event)) => event,
                    Ok(None) => break,
                    Err(_) => {
                        if cancelled() {
                            draining = true;
                            drain_deadline = std::time::Instant::now() + self.drain_window;
                        }
                        continue;
                    }
                }
            };
            if !draining && cancelled() {
                draining = true;
                drain_deadline = std::time::Instant::now() + self.drain_window;
            }
            if matches!(event, dto::SessionEvent::StreamDisconnected) {
                waiting_for_recovery = true;
                if !draining && state.has_open_compaction() {
                    empty_job_checks = 0;
                    job_poll_deadline =
                        Some(std::time::Instant::now() + std::time::Duration::from_millis(500));
                }
                continue;
            }
            if let dto::SessionEvent::StreamReconnected { complete } = event {
                if !complete {
                    entry.reset_cursor_timeline();
                    if !draining {
                        return responder.respond_with_internal_error(
                            "OpenCode reconnected, but missed session updates could not be recovered",
                        );
                    }
                }
                waiting_for_recovery = false;
                continue;
            }
            let (event, terminal_record) = match event {
                dto::SessionEvent::TerminalRecord { event, message_id } => {
                    (*event, Some(message_id))
                }
                event => (event, None),
            };
            let event_sid = updates::event_session_id(&event).map(str::to_string);
            let outcome = updates::stop_update(&event);
            if event_sid.as_deref() == Some(parent_sid) {
                match &event {
                    dto::SessionEvent::InboxCancelled(item)
                        if detached && inbox_id.as_deref() == Some(item.inboxID.as_str()) =>
                    {
                        break;
                    }
                    dto::SessionEvent::ExecutionStarted(_) => {
                        execution_observed = true;
                        first_delivery = true;
                        own_delivery = false;
                        completed_record = None;
                    }
                    dto::SessionEvent::InboxDelivered(delivery) => {
                        if std::mem::take(&mut first_delivery) {
                            self.publish_live_start(
                                &entry,
                                &req.session_id,
                                &delivery.inboxID,
                                &cx,
                            )
                            .await?;
                        }
                        if inbox_id.as_deref() == Some(delivery.inboxID.as_str()) {
                            own_delivery = true;
                            if !cancelled_during_submit {
                                detached_delivered = true;
                                responder.started()?;
                            }
                        } else if !own_delivery {
                            execution_observed = false;
                        }
                    }
                    _ if outcome.is_some() => {
                        completed_record = terminal_record
                            .as_ref()
                            .filter(|_| execution_observed && own_delivery)
                            .cloned();
                        execution_observed = false;
                        own_delivery = false;
                    }
                    _ => {}
                }
            }
            if cancelled_during_submit {
                if completed_record.is_some() {
                    break;
                }
                continue;
            }
            if detached && !detached_delivered && outcome.is_some() && !draining {
                continue;
            }

            if event_sid.as_deref() == Some(parent_sid) {
                entry
                    .remote_inbox
                    .lock()
                    .expect("remote inbox lock")
                    .observe(&event);
                if let dto::SessionEvent::InboxDelivered(delivery) = &event {
                    Self::publish_turn_delivery(&entry, delivery, &req.session_id, &cx).await?;
                }
            }

            if let dto::SessionEvent::SessionCreated(created) = &event {
                let mut child_started = false;
                if let (Some(child_id), Some(parent_id)) =
                    (created.sessionID.as_deref(), created.parentID.as_deref())
                {
                    if parent_id == parent_sid || descendant_sessions.contains(parent_id) {
                        child_started = descendant_sessions.insert(child_id.to_string());
                    }
                }
                if child_started {
                    empty_job_checks = 0;
                    job_poll_deadline = Some(std::time::Instant::now());
                }
                if created.parentID.as_deref() == Some(parent_sid) {
                    let outcome = {
                        let mut tracker = entry.subagents.lock().expect("subagents lock");
                        updates::track_event(&mut tracker, &event, parent_sid)
                    };
                    if let Some((child_id, call_id, meta)) = outcome.announce {
                        self.announce_subagent(
                            &child_id,
                            &call_id,
                            Some(meta),
                            &mut state,
                            &mut child_states,
                            &entry,
                            &req,
                            &cx,
                        )
                        .await?;
                    }
                }
                continue;
            }
            let is_child_event = event_sid.as_deref().is_some_and(|sid| {
                sid != parent_sid
                    && entry
                        .subagents
                        .lock()
                        .expect("subagents lock")
                        .is_child(sid)
            });
            let is_known_descendant = event_sid
                .as_deref()
                .is_some_and(|sid| descendant_sessions.contains(sid));
            let is_nested_request = is_known_descendant
                && matches!(
                    &event,
                    dto::SessionEvent::PermissionAsked(_) | dto::SessionEvent::FormCreated(_)
                );
            let is_relevant_job = matches!(
                &event,
                dto::SessionEvent::JobUpdated(job)
                    if job.info.sessionID == parent_sid
                        || descendant_sessions.contains(&job.info.sessionID)
            );
            if matches!(
                event_sid.as_deref(),
                Some(sid) if sid != parent_sid
                    && !is_child_event
                    && !is_known_descendant
                    && !is_relevant_job
            ) {
                continue;
            }
            if let (Some(id), Some(terminal)) = (&event_sid, terminal_record.as_ref()) {
                entry
                    .local_terminals
                    .lock()
                    .expect("local terminal lock")
                    .insert(id.clone(), terminal.clone());
            }

            if event_sid.as_deref() == Some(parent_sid)
                || is_child_event
                || is_known_descendant
                || is_relevant_job
            {
                empty_job_checks = 0;
            }

            if let dto::SessionEvent::JobUpdated(j) = &event {
                let tracker_outcome = {
                    let mut tracker = entry.subagents.lock().expect("subagents lock");
                    updates::track_event(&mut tracker, &event, parent_sid)
                };
                if let Some(settle) = tracker_outcome.settle {
                    self.settle_subagent_card(&req.session_id, &settle, &entry, &cx)?;
                }
                let mut active = entry.active_jobs.lock().expect("jobs lock");
                if j.info.status == "running" {
                    active.insert(j.info.id.clone());
                } else {
                    active.remove(&j.info.id);
                }
                continue;
            }

            if is_known_descendant && !is_child_event && !is_nested_request {
                continue;
            }

            tracing::debug!(session = %req.session_id, event = ?event, "sse event");

            if !draining && cancelled() {
                draining = true;
                drain_deadline = std::time::Instant::now() + self.drain_window;
                tracing::info!(
                    session = %req.session_id,
                    window_ms = self.drain_window.as_millis(),
                    "turn cancelled via session/cancel — draining in-flight events"
                );
            }

            if !draining {
                let event_agent: Option<&str> = match &event {
                    dto::SessionEvent::AgentSelected(sel)
                        if sel.sessionID == req.session_id.0.as_ref() =>
                    {
                        Some(&sel.agent)
                    }
                    dto::SessionEvent::StepStarted(s)
                        if s.session.sessionID == req.session_id.0.as_ref() =>
                    {
                        s.agent.as_deref()
                    }
                    _ => None,
                };
                let event_model: Option<&dto::ModelRef> = match &event {
                    dto::SessionEvent::ModelSelected(sel)
                        if sel.sessionID == req.session_id.0.as_ref() =>
                    {
                        Some(&sel.model)
                    }
                    dto::SessionEvent::StepStarted(s)
                        if s.session.sessionID == req.session_id.0.as_ref() =>
                    {
                        s.model.as_ref()
                    }
                    _ => None,
                };
                let mut any_changed = false;
                if let Some(agent) = event_agent {
                    let changed = {
                        let mut mode = entry.mode.lock().expect("mode lock");
                        if mode.as_deref() != Some(agent) {
                            *mode = Some(agent.to_string());
                            true
                        } else {
                            false
                        }
                    };
                    if changed {
                        any_changed = true;
                        tracing::info!(session = %req.session_id, agent, "current mode -> {agent}");
                        cx.send_notification(acp::SessionNotification::new(
                            req.session_id.clone(),
                            acp::SessionUpdate::CurrentModeUpdate(acp::CurrentModeUpdate::new(
                                agent.to_string(),
                            )),
                        ))?;
                    } else {
                        tracing::debug!(
                            session = %req.session_id,
                            agent,
                            "agent echo suppressed (tracked mode unchanged)"
                        );
                    }
                }
                if let Some(model) = event_model {
                    let changed = {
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
                    };
                    if changed {
                        any_changed = true;
                        tracing::info!(
                            session = %req.session_id,
                            model = %format!("{}/{}", model.providerID, model.id),
                            "current model -> {}/{}",
                            model.providerID,
                            model.id
                        );
                    } else {
                        tracing::debug!(
                            session = %req.session_id,
                            model = %format!("{}/{}", model.providerID, model.id),
                            "model echo suppressed (tracked model unchanged)"
                        );
                    }
                }
                if any_changed {
                    self.push_config_options(&req.session_id, &entry, &cx).await;
                }
                if matches!(
                    event,
                    dto::SessionEvent::AgentSelected(_) | dto::SessionEvent::ModelSelected(_)
                ) {
                    continue;
                }
            }

            if let dto::SessionEvent::PermissionAsked(asked) = &event {
                if draining {
                    if let Err(e) = self
                        .backend
                        .permission_reply(&asked.sessionID, &asked.id, dto::PermissionReply::Reject)
                        .await
                    {
                        tracing::warn!(
                            error = %e,
                            session = %asked.sessionID,
                            request = %asked.id,
                            "drain-time permission reject failed"
                        );
                    }
                } else {
                    let child = {
                        let tracker = entry.subagents.lock().expect("subagents lock");
                        tracker
                            .is_child(&asked.sessionID)
                            .then(|| asked.sessionID.clone())
                    };
                    if is_known_descendant && child.is_none() {
                        if let Err(e) = self
                            .backend
                            .permission_reply(
                                &asked.sessionID,
                                &asked.id,
                                dto::PermissionReply::Reject,
                            )
                            .await
                        {
                            tracing::warn!(
                                error = %e,
                                session = %asked.sessionID,
                                request = %asked.id,
                                "nested permission reject failed"
                            );
                        }
                    } else {
                        let decision = if let Some(decision) = permission_decisions.get(&asked.id) {
                            decision.clone()
                        } else {
                            let decision = self
                                .forward_permission(
                                    asked,
                                    child.as_deref(),
                                    &req.session_id,
                                    &mut state,
                                    &entry.cwd,
                                    &cx,
                                )
                                .await;
                            permission_decisions.insert(asked.id.clone(), decision.clone());
                            decision
                        };
                        if let Err(error) = self
                            .backend
                            .permission_reply(&asked.sessionID, &asked.id, decision)
                            .await
                        {
                            tracing::warn!(
                                %error,
                                session = %asked.sessionID,
                                request = %asked.id,
                                "permission reply to opencode failed"
                            );
                        }
                    }
                }
                continue;
            }

            // ---------- form → elicitation bridging (Release 0.8.5) ----------
            // `form.created` (the `question` tool's forms.ask) is a
            // turn-level signal, not an update: ask the ACP client via
            // `elicitation/create` (form mode) and settle the form
            // server-side before the turn resumes — the server holds the
            // asker until a reply or cancel, with NO TTL, so an unhandled
            // form hangs the tool forever. Auto-cancel when the client
            // lacks the capability, the form is not representable, the
            // turn is draining, or the form belongs to a CHILD session
            // (native child ids are plain — the official child-namespaced
            // toolCallId would match nothing the client has seen; see
            // `forward_form` docs).
            if let dto::SessionEvent::FormCreated(created) = &event {
                let schema = crate::acp::form::requested_schema(
                    &created.form,
                    self.form_elicitation_supported.load(Ordering::SeqCst),
                );
                match schema {
                    Some(schema) if !draining && !is_child_event && !is_known_descendant => {
                        self.forward_form(created, &req.session_id, schema, &mut state, &cx)
                            .await;
                    }
                    _ => {
                        if let Err(e) = self
                            .backend
                            .form_cancel(&created.form.sessionID, &created.form.id, None)
                            .await
                        {
                            tracing::warn!(
                                error = %e,
                                session = %created.form.sessionID,
                                form = %created.form.id,
                                "form cancel failed"
                            );
                        }
                    }
                }
                continue;
            }

            if let dto::SessionEvent::ToolProgress(p) = &event
                && !is_child_event
                && self.shell_terminal
                && let (Some(shell_id), Some(name)) = (
                    p.metadata.as_ref().and_then(|m| m.shellID.as_ref()),
                    state.tool_name(&p.base.id),
                )
            {
                if updates::is_shell(name) && !state.terminal_streams.contains_key(&p.base.id) {
                    let cwd = state.cwd.clone();
                    self.spawn_shell_poller(
                        &req.session_id,
                        &p.base.id,
                        shell_id,
                        &cwd,
                        &mut state,
                        &cx,
                    );
                }
            }

            let mut tracker_outcome = {
                let mut tracker = entry.subagents.lock().expect("subagents lock");
                updates::track_event(&mut tracker, &event, parent_sid)
            };
            if let Some((child_id, call_id, meta)) = self.take_card_link(&mut tracker_outcome) {
                self.announce_subagent(
                    &child_id,
                    &call_id,
                    meta,
                    &mut state,
                    &mut child_states,
                    &entry,
                    &req,
                    &cx,
                )
                .await?;
            }
            let completion_meta = tracker_outcome.complete;
            if let Some((_, child_id, _)) = &completion_meta
                && self.subagent_supported.load(Ordering::SeqCst)
            {
                let end = {
                    let tracker = entry.subagents.lock().expect("subagents lock");
                    tracker
                        .child_end(child_id)
                        .expect("`complete` implies an observed child end")
                };
                cx.send_notification(acp::SessionNotification::new(
                    req.session_id.clone(),
                    updates::subagent_idle(child_id, end),
                ))?;
            }
            if let Some(settle) = tracker_outcome.settle {
                self.settle_subagent_card(&req.session_id, &settle, &entry, &cx)?;
            }
            let hold_terminal = tracker_outcome.hold_terminal;

            if is_child_event {
                let child_id = event_sid.expect("child events carry a session id");
                self.route_child_event(&event, &child_id, &mut child_states, &entry, &req, &cx)
                    .await?;
                continue;
            }

            match &event {
                dto::SessionEvent::ExecutionStarted(s) if s.sessionID == parent_sid => {
                    parent_finished = false;
                    job_poll_deadline = None;
                    empty_job_checks = 0;
                }
                dto::SessionEvent::ExecutionSucceeded(s) if s.sessionID == parent_sid => {
                    parent_finished = true;
                }
                _ => {}
            }

            if event_sid.as_deref() == Some(parent_sid)
                && let Some(terminal) = terminal_record.as_deref()
            {
                entry.publish_cursor(&req.session_id, &cx, |timeline| {
                    timeline.end(&req.session_id, terminal)
                })?;
            }

            if event_sid.as_deref() == Some(parent_sid)
                && outcome.is_some()
                && (draining || !matches!(outcome, Some(updates::TurnEnd::EndTurn)))
            {
                *terminal_to_view = completed_record
                    .take()
                    .map(|id| (Arc::clone(&turn_backend), id));
            }

            if draining && outcome.is_some() {
                self.wait_for_background_cancel(&entry).await;
                self.abandon_open_tools(&req, &mut state, &cx)?;
                return responder.respond(self.stop_response(acp::StopReason::Cancelled, &state));
            }
            if draining
                && matches!(&event, dto::SessionEvent::CompactionFailed(_))
                && let Some(update) = state.settle_compaction(acp::CompactionStatus::Cancelled)
            {
                cx.send_notification(acp::SessionNotification::new(
                    req.session_id.clone(),
                    update,
                ))?;
                continue;
            }
            if outcome.is_some()
                && !matches!(outcome, Some(updates::TurnEnd::Cancelled))
                && let Some(update) = state.settle_compaction(acp::CompactionStatus::Failed)
            {
                cx.send_notification(acp::SessionNotification::new(
                    req.session_id.clone(),
                    update,
                ))?;
            }
            match outcome {
                Some(updates::TurnEnd::EndTurn) => {}
                Some(updates::TurnEnd::Cancelled) => {
                    tracing::info!(session = %req.session_id, "turn cancelled (interrupted)");
                    self.wait_for_background_cancel(&entry).await;
                    self.abandon_open_tools(&req, &mut state, &cx)?;
                    return responder
                        .respond(self.stop_response(acp::StopReason::Cancelled, &state));
                }
                Some(updates::TurnEnd::MaxTokens) => {
                    tracing::info!(session = %req.session_id, "turn ended (max_tokens)");
                    return responder
                        .respond(self.stop_response(acp::StopReason::MaxTokens, &state));
                }
                Some(updates::TurnEnd::Refusal) => {
                    tracing::info!(session = %req.session_id, "turn ended (refusal)");
                    return responder.respond(self.stop_response(acp::StopReason::Refusal, &state));
                }
                Some(updates::TurnEnd::AuthRequired { message }) => {
                    let mut err = AcpError::auth_required();
                    if let Some(msg) = message {
                        err = err.data(serde_json::json!({ "message": msg }));
                    }
                    tracing::info!(session = %req.session_id, "turn failed (auth required)");
                    return responder.respond_with_error(err);
                }
                Some(updates::TurnEnd::Error { message }) => {
                    let msg = message.unwrap_or_else(|| "execution failed".to_string());
                    tracing::info!(session = %req.session_id, error = %msg, "turn failed");
                    return responder.respond_with_internal_error(msg);
                }
                None => {
                    if matches!(
                        &event,
                        dto::SessionEvent::ModelUpdated(_) | dto::SessionEvent::ProviderUpdated(_)
                    ) {
                        self.push_config_options(&req.session_id, &entry, &cx).await;
                    }
                    if let Some(outcome) = updates::step_failed_outcome(&event) {
                        tracing::info!(
                            session = %req.session_id,
                            step_outcome = ?outcome,
                            "step failed"
                        );
                    }
                    if matches!(&event, dto::SessionEvent::UsageUpdated(_)) {
                        state.context_limit =
                            *entry.context_limit.lock().expect("context_limit lock");
                    }
                    let terminal_call_id = match &event {
                        dto::SessionEvent::ToolSuccess(t) => Some(t.base.id.clone()),
                        dto::SessionEvent::ToolFailed(t) => Some(t.base.id.clone()),
                        _ => None,
                    };
                    if let Some(id) = terminal_call_id
                        && state.stop_terminal(&id)
                        && let Some(drained) = state
                            .terminal_streams
                            .get(&id)
                            .and_then(|s| s.take_drained())
                        && tokio::time::timeout(std::time::Duration::from_secs(2), drained)
                            .await
                            .is_err()
                    {
                        tracing::warn!(
                            session = %req.session_id,
                            call = %id,
                            "terminal drain wait timed out"
                        );
                    }
                    let mut updates = if completion_meta.is_some() {
                        updates::to_updates_annotated(
                            &event,
                            &mut state,
                            completion_meta.as_ref().map(|(_, _, m)| m),
                        )
                    } else {
                        updates::to_updates(&event, &mut state)
                    };
                    if let Some(hold) = &hold_terminal {
                        for update in &mut updates {
                            if let acp::SessionUpdate::ToolCallUpdate(t) = update
                                && t.tool_call_id.0.as_ref() == hold
                            {
                                t.fields.status = Some(acp::ToolCallStatus::InProgress);
                            }
                        }
                    }
                    self.collect_step_files(parent_sid, &event, &entry);
                    for mut update in updates {
                        self.preserve_subagent_reference(&entry, &mut update);
                        entry.publish_update(&req.session_id, update, &cx)?;
                    }
                }
            }
            if parent_finished && job_poll_deadline.is_none() {
                job_poll_deadline = Some(std::time::Instant::now());
            }
        }

        if draining {
            *terminal_to_view = completed_record.map(|id| (Arc::clone(&turn_backend), id));
            if cancelled_during_submit {
                return responder.respond(acp::PromptResponse::new(acp::StopReason::Cancelled));
            }
            self.wait_for_background_cancel(&entry).await;
            self.abandon_open_tools(&req, &mut state, &cx)?;
            return responder.respond(self.stop_response(acp::StopReason::Cancelled, &state));
        }
        tracing::warn!(session = %req.session_id, "event stream ended without a terminal event");
        if let Some(update) = state.settle_compaction(acp::CompactionStatus::Failed) {
            cx.send_notification(acp::SessionNotification::new(
                req.session_id.clone(),
                update,
            ))?;
        }
        responder.respond_with_internal_error(
            "event stream ended before the execution completed".to_string(),
        )
    }

    async fn announce_subagent(
        self: &Arc<Self>,
        child_id: &str,
        call_id: &str,
        meta: Option<serde_json::Map<String, serde_json::Value>>,
        state: &mut updates::MappingState,
        child_states: &mut HashMap<String, updates::MappingState>,
        entry: &Arc<SessionEntry>,
        req: &acp::PromptRequest,
        cx: &ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        // Release 0.7.1: with the spawner declaration deferred to
        // `tool.input.ended`, a pairing that lands BEFORE the input stream
        // ends (created before ended/called — synthetic orderings; the real
        // wire always delivers the input first) would announce on an
        // undeclared card. Declare the card NOW — title: the dispatch
        // `description` if the input already arrived, else the tool name —
        // so the announce targets a card the client knows.
        if !state.is_introduced(call_id) {
            let name = state
                .tool_title(call_id)
                .map(str::to_string)
                .unwrap_or_else(|| "subagent".to_string());
            let title = updates::spawner_display_title(&name, state.tool_input(call_id));
            if let Some(decl) = state.introduce_tool(
                call_id,
                title,
                acp::ToolKind::Other,
                acp::ToolCallStatus::Pending,
                None,
                None,
            ) {
                cx.send_notification(acp::SessionNotification::new(req.session_id.clone(), decl))?;
            }
        }
        // Release 0.9.0: announce the CHILD SESSION itself on the parent
        // stream before the task-card meta and before any child traffic.
        // Zed creates its subagent thread from this update; the legacy card
        // meta alone renders a card with no thread behind it, so the card
        // cannot be opened.
        let mut fields = acp::ToolCallUpdateFields::new();
        if self.subagent_supported.load(Ordering::SeqCst) {
            fields.content = Some(vec![updates::subagent_reference(child_id)]);
        }
        if fields.content.is_some() && meta.is_some() {
            let title = entry
                .subagents
                .lock()
                .expect("subagents lock")
                .child_display_title(child_id);
            cx.send_notification(acp::SessionNotification::new(
                req.session_id.clone(),
                updates::subagent_announce(child_id, &title, &entry.cwd, true),
            ))?;
        }
        let mut update = acp::ToolCallUpdate::new(call_id.to_string(), fields);
        update.meta = meta;
        tracing::info!(
            session = %req.session_id,
            child = %child_id,
            call = %call_id,
            "subagent pairing announced on the task card"
        );
        cx.send_notification(acp::SessionNotification::new(
            req.session_id.clone(),
            acp::SessionUpdate::ToolCallUpdate(update),
        ))?;
        let pending = {
            let mut tracker = entry.subagents.lock().expect("subagents lock");
            tracker
                .child_mut(child_id)
                .map(|t| t.drain())
                .unwrap_or_default()
        };
        for ev in pending {
            self.route_child_event(&ev, child_id, child_states, entry, req, cx)
                .await?;
        }
        Ok(())
    }

    fn preserve_subagent_reference(&self, entry: &SessionEntry, update: &mut acp::SessionUpdate) {
        if !self.subagent_supported.load(Ordering::SeqCst) {
            return;
        }
        let (call_id, content) = match update {
            acp::SessionUpdate::ToolCall(call) => (&call.tool_call_id, &mut call.content),
            acp::SessionUpdate::ToolCallUpdate(update) => {
                let Some(content) = &mut update.fields.content else {
                    return;
                };
                (&update.tool_call_id, content)
            }
            _ => return,
        };
        let tracker = entry.subagents.lock().expect("subagents lock");
        if let Some(child_id) = tracker.linked_child(&call_id.0) {
            content.push(updates::subagent_reference(child_id));
        }
    }

    fn take_card_link(
        &self,
        outcome: &mut updates::TrackerOutcome,
    ) -> Option<(
        String,
        String,
        Option<serde_json::Map<String, serde_json::Value>>,
    )> {
        if let Some((child, call, meta)) = outcome.announce.take() {
            return Some((child, call, Some(meta)));
        }
        outcome
            .reference_only
            .take()
            .filter(|_| self.subagent_supported.load(Ordering::SeqCst))
            .map(|(child, call)| (child, call, None))
    }

    fn settle_subagent_card(
        &self,
        parent_sid: &acp::SessionId,
        settle: &updates::Settle,
        entry: &SessionEntry,
        cx: &ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        if self.subagent_supported.load(Ordering::SeqCst) {
            cx.send_notification(acp::SessionNotification::new(
                parent_sid.clone(),
                updates::subagent_idle(&settle.child_id, settle.end),
            ))?;
        }
        let meta = {
            let tracker = entry.subagents.lock().expect("subagents lock");
            let track = tracker
                .child(&settle.child_id)
                .expect("a settle only originates from a tracked child");
            track.meta_closed()
        };
        cx.send_notification(acp::SessionNotification::new(
            parent_sid.clone(),
            updates::subagent_card_settle(&settle.call_id, &meta, settle.end),
        ))?;
        tracing::info!(
            session = %parent_sid,
            child = %settle.child_id,
            call = %settle.call_id,
            end = ?settle.end,
            "subagent card settled from the child's own end"
        );
        Ok(())
    }

    async fn route_child_event(
        self: &Arc<Self>,
        event: &dto::SessionEvent,
        child_id: &str,
        child_states: &mut HashMap<String, updates::MappingState>,
        entry: &Arc<SessionEntry>,
        req: &acp::PromptRequest,
        cx: &ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let child_session = acp::SessionId::from(child_id.to_string());
        let registered_inbox = self.project_registered_child_inbox(event, &child_session, cx)?;
        let child_state = child_states.entry(child_id.to_string()).or_insert_with(|| {
            updates::MappingState::new()
                .with_no_aft(self.no_aft)
                .with_cwd(entry.cwd.clone())
                .with_shell_terminal(self.shell_terminal)
        });
        self.collect_step_files(&req.session_id.0, event, entry);
        let (child_updates, card) = {
            let mut tracker = entry.subagents.lock().expect("subagents lock");
            match tracker.child_mut(child_id) {
                Some(track) if track.parent_call.is_some() => {
                    updates::to_child_updates(event, child_state, track)
                }
                Some(track) => {
                    track.buffer(event.clone());
                    return Ok(());
                }
                None => (Vec::new(), None),
            }
        };
        for update in child_updates {
            if registered_inbox && matches!(update, acp::SessionUpdate::UserMessageChunk(_)) {
                continue;
            }
            cx.send_notification(acp::SessionNotification::new(child_session.clone(), update))?;
        }
        if let Some((call_id, mut content)) = card {
            if self.subagent_supported.load(Ordering::SeqCst) {
                content.push(updates::subagent_reference(child_id));
            }
            let update = acp::ToolCallUpdate::new(
                call_id,
                acp::ToolCallUpdateFields::new().content(Some(content)),
            );
            cx.send_notification(acp::SessionNotification::new(
                req.session_id.clone(),
                acp::SessionUpdate::ToolCallUpdate(update),
            ))?;
        }
        Ok(())
    }

    async fn publish_turn_delivery(
        entry: &SessionEntry,
        delivery: &dto::InboxDelivered,
        session_id: &acp::SessionId,
        cx: &ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let id = &delivery.inboxID;
        if let Ok(result) = tokio::time::timeout(std::time::Duration::from_millis(250), async {
            loop {
                let changed = entry.inbox_changed.notified();
                {
                    let mut inbox = entry.remote_inbox.lock().expect("remote inbox lock");
                    if let Some(payload) = inbox.take_delivered(id) {
                        return publish_inbox_message(entry, &payload, id, session_id, cx);
                    }
                    if inbox.finished.contains(id) {
                        return Ok(());
                    }
                }
                changed.await;
            }
        })
        .await
        {
            result?;
        }
        Ok(())
    }

    fn project_registered_child_inbox(
        &self,
        event: &dto::SessionEvent,
        session_id: &acp::SessionId,
        cx: &ConnectionTo<Client>,
    ) -> Result<bool, AcpError> {
        if !matches!(
            event,
            dto::SessionEvent::InboxEnqueued(_) | dto::SessionEvent::InboxDelivered(_)
        ) {
            return Ok(false);
        }
        let Some(entry) = self
            .sessions
            .lock()
            .expect("sessions lock")
            .get(session_id)
            .cloned()
        else {
            return Ok(false);
        };
        let mut inbox = entry.remote_inbox.lock().expect("remote inbox lock");
        if let Some(id) = inbox.observe(event) {
            entry.inbox_changed.notify_waiters();
            if !entry.in_turn.load(Ordering::Acquire)
                && let Some(payload) = inbox.take_delivered(id)
            {
                publish_inbox_message(&entry, &payload, id, session_id, cx)?;
            }
        }
        Ok(true)
    }

    /// Wave 3 permission bridging: turn a `permission.asked` event into an
    /// ACP `session/request_permission`, then route the client's decision
    /// back to opencode via [`OpenCodeBackend::permission_reply`].
    ///
    /// Wire contract (verified): `data.id` is the requestID the reply must
    /// target, `source.id` is the tool-call id, `action` is the permission
    /// kind (`"shell"`), `resources` are human-readable descriptions.
    ///
    /// Outcome routing per the official adapter (`packages/cli/src/acp/
    /// permission.ts`): `once` → allow_once "Allow once", `always` →
    /// allow_always "Always allow", `reject` → reject_once "Reject"; any
    /// other outcome (dismissed, cancelled, transport error) rejects — the
    /// "race cancel → reject" rule, and the server reply is uninterruptible.
    ///
    /// Release 0.6.0 (native subagents): `child` is `Some` for asks raised
    /// inside a child session — the client request is addressed to the
    /// CHILD session (Zed loaded it via the subagent card; ids/titles stay
    /// plain — no namespace) and the backend reply goes to the ask's OWN
    /// (child) sessionID (wire-verified: child asks carry the child
    /// sessionID).
    async fn forward_permission(
        self: &Arc<Self>,
        asked: &dto::PermissionAsked,
        child: Option<&str>,
        parent_session_id: &acp::SessionId,
        state: &mut updates::MappingState,
        cwd: &str,
        cx: &ConnectionTo<Client>,
    ) -> dto::PermissionReply {
        let tool_call_id = asked
            .source
            .as_ref()
            .map(|s| s.id.clone())
            .unwrap_or_else(|| asked.id.clone());
        let title = match asked.resources.first() {
            Some(resource) => format!("{}: {}", asked.action, resource),
            None => asked.action.clone(),
        };
        let mut input = serde_json::Map::new();
        if let Some(meta) = &asked.metadata {
            input.extend(meta.clone());
        }
        if let Some(serde_json::Value::Object(cached_obj)) = state.tool_input(&tool_call_id) {
            input.extend(cached_obj.clone());
        }
        // Release 0.8.5: diff previews from the ask's `metadata.files`
        // (FileDiff[], same shape as tool-success metadata — the server
        // reports edit single-match/replaceAll and write/patch there). The
        // existing diff chain runs on a constructed ToolMetadata; NO disk
        // reads (oldText comes from the wire patches). edit multi-match
        // asks carry no metadata.files — no preview there, no invented
        // transform (reported as an open item).
        let previews: Vec<acp::ToolCallContent> = asked
            .metadata
            .as_ref()
            .and_then(|meta| {
                serde_json::from_value::<dto::ToolMetadata>(serde_json::Value::Object(meta.clone()))
                    .ok()
            })
            .map(|meta| crate::acp::diff::diff_blocks_at(&meta, Some(&state.cwd)))
            .unwrap_or_default();
        let tool_name = state.tool_name(&tool_call_id);
        let name = tool_name.unwrap_or(&asked.action);
        let input_value = serde_json::Value::Object(input.clone());
        let locations: Vec<acp::ToolCallLocation> = {
            let preview_paths: Vec<String> = previews
                .iter()
                .filter_map(|p| match p {
                    acp::ToolCallContent::Diff(d) => Some(d.path.to_string_lossy().into_owned()),
                    _ => None,
                })
                .collect();
            if !preview_paths.is_empty() {
                let mut seen = std::collections::HashSet::new();
                preview_paths
                    .into_iter()
                    .filter(|p| seen.insert(p.clone()))
                    .map(acp::ToolCallLocation::new)
                    .collect()
            } else {
                let derived = updates::tool_locations(name, &input_value, cwd);
                if !derived.is_empty() {
                    derived
                } else {
                    asked
                        .resources
                        .iter()
                        .filter(|r| r.as_str() != "*")
                        .cloned()
                        .map(acp::ToolCallLocation::new)
                        .collect()
                }
            }
        };
        let mut fields = acp::ToolCallUpdateFields::new()
            .title(title)
            .status(acp::ToolCallStatus::Pending)
            .kind(updates::tool_kind(name))
            .raw_input(serde_json::Value::Object(input.clone()))
            .locations(locations);
        if let Some(name) = tool_name {
            fields = fields.name(name);
        }
        if !previews.is_empty() {
            fields = fields.content(Some(previews));
        }
        let update = acp::ToolCallUpdate::new(tool_call_id, fields);
        let request = acp::RequestPermissionRequest::new(
            child
                .map(|c| acp::SessionId::from(c.to_string()))
                .unwrap_or_else(|| parent_session_id.clone()),
            update,
            Vec::from([
                acp::PermissionOption::new(
                    "once",
                    "Allow once",
                    acp::PermissionOptionKind::AllowOnce,
                ),
                acp::PermissionOption::new(
                    "always",
                    "Always allow",
                    acp::PermissionOptionKind::AllowAlways,
                ),
                acp::PermissionOption::new(
                    "reject",
                    "Reject",
                    acp::PermissionOptionKind::RejectOnce,
                ),
            ]),
        );

        let decision = match cx.send_request(request).block_task().await {
            Ok(resp) => match &resp.outcome {
                acp::RequestPermissionOutcome::Selected(sel) => match sel.option_id.0.as_ref() {
                    "once" => dto::PermissionReply::Once,
                    "always" => dto::PermissionReply::Always,
                    other => {
                        tracing::warn!(
                            option = other,
                            session = %asked.sessionID,
                            "unknown permission option id — rejecting"
                        );
                        dto::PermissionReply::Reject
                    }
                },
                acp::RequestPermissionOutcome::Cancelled => dto::PermissionReply::Reject,
                _ => dto::PermissionReply::Reject,
            },
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    session = %asked.sessionID,
                    "permission request to ACP client failed — rejecting"
                );
                dto::PermissionReply::Reject
            }
        };
        tracing::info!(
            session = %asked.sessionID,
            request = %asked.id,
            ?decision,
            "permission decision forwarded to opencode"
        );
        decision
    }

    /// Release 0.8.5: forward a `form.created` to the ACP client as
    /// `elicitation/create` (form mode) and settle the form server-side from
    /// the client's answer — mirrors the official `ACPElicitation.reply` +
    /// `ask` pair.
    ///
    /// `toolCallId` mirrors the official `toolCallSent` gate: it rides only
    /// when the asking tool call has already been projected to the client as
    /// a `session/update` tool call (tracked in the mapping state) — a call
    /// id the client has never seen is worse than none. Child-session forms
    /// never reach here (the turn loop cancels them): native child ids are
    /// plain, so the official child-namespaced toolCallId would match
    /// nothing on the wire, and the child-title message prefix is card
    /// display cargo — an honest cancel is the anti-hang behavior.
    async fn forward_form(
        self: &Arc<Self>,
        created: &dto::FormCreated,
        session_id: &acp::SessionId,
        schema: acp::ElicitationSchema,
        state: &mut updates::MappingState,
        cx: &ConnectionTo<Client>,
    ) {
        let tool_call_id = created
            .form
            .metadata
            .as_ref()
            .and_then(|m| m.get("tool"))
            .and_then(|t| t.get("id"))
            .and_then(serde_json::Value::as_str)
            .filter(|id| state.knows_tool(id));
        let mut scope = acp::ElicitationSessionScope::new(session_id.clone());
        if let Some(id) = tool_call_id {
            scope = scope.tool_call_id(Some(acp::ToolCallId::new(id.to_string())));
        }
        let request = acp::CreateElicitationRequest::new(
            acp::ElicitationMode::Form(acp::ElicitationFormMode::new(
                acp::ElicitationScope::Session(scope),
                schema,
            )),
            created.form.title.clone(),
        );

        let answer = match cx.send_request(request).block_task().await {
            Ok(resp) => match resp.action {
                acp::ElicitationAction::Accept(accept) => accept
                    .content
                    .as_ref()
                    .and_then(|c| crate::acp::form::answer(&created.form, c)),
                _ => None,
            },
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    session = %session_id,
                    form = %created.form.id,
                    "elicitation request to ACP client failed — cancelling form"
                );
                None
            }
        };
        match answer {
            Some(answer) => {
                let req = dto::FormReplyRequest { answer };
                tracing::info!(
                    session = %created.form.sessionID,
                    form = %created.form.id,
                    "form answered via ACP elicitation"
                );
                if let Err(e) = self
                    .backend
                    .form_reply(&created.form.sessionID, &created.form.id, &req)
                    .await
                {
                    if !form_already_settled_or_gone(&e) {
                        tracing::warn!(
                            error = %e,
                            session = %created.form.sessionID,
                            form = %created.form.id,
                            "form reply failed — cancelling"
                        );
                        self.cancel_form(&created.form.sessionID, &created.form.id)
                            .await;
                    }
                }
            }
            None => {
                self.cancel_form(&created.form.sessionID, &created.form.id)
                    .await
            }
        }
    }

    async fn cancel_form(&self, session_id: &str, form_id: &str) {
        if let Err(e) = self.backend.form_cancel(session_id, form_id, None).await {
            if form_already_settled_or_gone(&e) {
                return;
            }
            tracing::warn!(
                error = %e,
                session = %session_id,
                form = %form_id,
                "form cancel failed — interrupting session"
            );
            if let Err(e2) = self.backend.interrupt(session_id).await {
                tracing::warn!(
                    error = %e2,
                    session = %session_id,
                    "session interrupt after failed form cancel failed"
                );
            }
        }
    }

    fn spawn_shell_poller(
        self: &Arc<Self>,
        session_id: &acp::SessionId,
        call_id: &str,
        shell_id: &str,
        cwd: &str,
        state: &mut updates::MappingState,
        cx: &ConnectionTo<Client>,
    ) {
        let terminal_id = format!("term_{call_id}");
        let stream = state.terminal_stream(call_id, terminal_id.clone());
        let (drained_tx, drained_rx) = tokio::sync::oneshot::channel();
        stream.set_drained(drained_rx);
        let backend = Arc::clone(&self.backend);
        let session_id = session_id.clone();
        let call_id = call_id.to_string();
        let shell_id = shell_id.to_string();
        let cwd = cwd.to_string();
        let task_cx = cx.clone();
        if let Err(e) = cx.clone().spawn(async move {
            let mut cursor: Option<u64> = None;
            let mut api_failed = false;
            let send = |data: String| {
                stream.streamed.store(true, Ordering::SeqCst);
                let update = updates::terminal_output_update(&call_id, &terminal_id, data);
                task_cx
                    .send_notification(acp::SessionNotification::new(session_id.clone(), update))
                    .is_err()
            };
            loop {
                if stream.stop.load(Ordering::SeqCst) {
                    break;
                }
                match backend.shell_output(&shell_id, &cwd, cursor, None).await {
                    Ok(page) => {
                        if !page.output.is_empty() {
                            let stopped = send(page.output);
                            if stopped {
                                break;
                            }
                        }
                        cursor = Some(page.cursor);
                    }
                    Err(e) => {
                        tracing::warn!(
                            error = %e,
                            session = %session_id,
                            shell = %shell_id,
                            "shell output poll failed — stopping"
                        );
                        api_failed = true;
                        break;
                    }
                }
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
            if !api_failed
                && let Ok(page) = backend.shell_output(&shell_id, &cwd, cursor, None).await
                && !page.output.is_empty()
            {
                let _ = send(page.output);
            }
            let _ = drained_tx.send(());
            Ok(())
        }) {
            tracing::warn!(error = %e, "shell poller spawn failed");
        }
    }
    fn abandon_open_tools(
        self: &Arc<Self>,
        req: &acp::PromptRequest,
        state: &mut updates::MappingState,
        cx: &ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        if let Some(update) = state.settle_compaction(acp::CompactionStatus::Cancelled) {
            cx.send_notification(acp::SessionNotification::new(
                req.session_id.clone(),
                update,
            ))?;
        }
        for update in state.abandon_open_tools() {
            cx.send_notification(acp::SessionNotification::new(
                req.session_id.clone(),
                update,
            ))?;
        }
        Ok(())
    }

    fn stop_response(
        &self,
        reason: acp::StopReason,
        state: &updates::MappingState,
    ) -> acp::PromptResponse {
        let response = acp::PromptResponse::new(reason);
        match state.retry_meta() {
            Some(meta) => {
                let mut response = response;
                response.meta = Some(serde_json::Map::from_iter([(
                    "opencode/retry".to_string(),
                    meta.clone(),
                )]));
                response
            }
            None => response,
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
                        state,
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

    fn spawn_commands_push(
        self: &Arc<Self>,
        session_id: &acp::SessionId,
        cwd: &str,
        cx: &ConnectionTo<Client>,
    ) {
        let session_id = session_id.clone();
        let cwd = cwd.to_string();
        let svc = Arc::clone(self);
        let task_cx = cx.clone();
        let log_id = session_id.clone();
        if let Err(e) = cx.clone().spawn(async move {
            svc.reload_and_push_commands(&session_id, &cwd, &task_cx)
                .await;
            Ok(())
        }) {
            tracing::warn!(error = %e, session = %log_id, "commands push spawn failed");
        }
    }

    async fn reload_and_push_commands(
        self: &Arc<Self>,
        session_id: &acp::SessionId,
        cwd: &str,
        cx: &ConnectionTo<Client>,
    ) {
        let Some(entry) = self
            .sessions
            .lock()
            .expect("sessions lock")
            .get(session_id)
            .cloned()
        else {
            return;
        };
        let _permit = entry.catalog_reload.lock().await;
        let commands = self.backend.list_commands(cwd).await;
        let skills = self.backend.list_skills(cwd).await;
        // Per-endpoint degrade (LOAD-BEARING): a server without the skill
        // endpoint (or a one-off skills fetch failure) must still push its
        // commands, so a partial failure proceeds with an empty half. The
        // trade-off: a transient failure of ONE endpoint briefly shrinks the
        // advertised menu until the next successful reload (typed commands
        // keep working; watch events and lifecycle pushes self-heal).
        let Some((commands, skills)) = (match (commands, skills) {
            (Some(c), Some(s)) => Some((c, s)),
            (Some(c), None) => Some((c, Vec::new())),
            (None, Some(s)) => Some((Vec::new(), s)),
            (None, None) => None,
        }) else {
            tracing::warn!(session = %session_id, "commands push skipped: no command catalog");
            return;
        };
        let available = build_available_commands(&commands, &skills);
        let mut pushed = entry.pushed_commands.lock().expect("pushed lock");
        if available.is_empty() && pushed.is_none() {
            return;
        }
        if pushed.as_ref() == Some(&available) {
            return;
        }
        let update = acp::SessionUpdate::AvailableCommandsUpdate(
            acp::AvailableCommandsUpdate::new(available.clone()),
        );
        tracing::info!(
            session = %session_id,
            commands = commands.len(),
            skills = skills.len(),
            "available_commands_update push"
        );
        let _ = cx.send_notification(acp::SessionNotification::new(session_id.clone(), update));
        *pushed = Some(available);
    }

    async fn current_config_options(
        self: &Arc<Self>,
        entry: &SessionEntry,
    ) -> Vec<acp::SessionConfigOption> {
        if !self.config_options_supported.load(Ordering::SeqCst) {
            return Vec::new();
        }
        let agents = match self.backend.agents(&entry.cwd).await {
            Ok(a) => a,
            Err(e) => {
                tracing::warn!(error = %e, "config options: agents fetch failed — agent option omitted");
                Vec::new()
            }
        };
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
            .and_then(|m| {
                models
                    .iter()
                    .find(|item| item.providerID == m.providerID && item.id == m.id)
            })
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

    async fn push_config_options(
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
        let _ = cx.send_notification(acp::SessionNotification::new(session_id.clone(), update));
    }

    async fn completion_probe(&self, session_id: &str) -> Option<CompletionProbe> {
        tokio::time::timeout(std::time::Duration::from_millis(500), async {
            let (active, jobs, inbox_empty) = tokio::join!(
                self.backend.active_sessions(),
                self.backend.pending_jobs(session_id),
                self.backend.inbox_empty(session_id),
            );
            CompletionProbe {
                active,
                jobs,
                inbox_empty,
            }
        })
        .await
        .ok()
    }

    async fn cancel_job_set(
        &self,
        session_id: &str,
        job_ids: impl IntoIterator<Item = String>,
        cancelled: &mut HashSet<String>,
        deadline: std::time::Instant,
    ) -> bool {
        for job_id in job_ids {
            if cancelled.contains(&job_id) {
                continue;
            }
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return true;
            }
            match tokio::time::timeout(remaining, self.backend.cancel_job(&job_id)).await {
                Ok(Ok(())) => {
                    cancelled.insert(job_id);
                }
                Ok(Err(e)) => {
                    tracing::warn!(
                        error = %e,
                        session = %session_id,
                        job = %job_id,
                        "background job cancel failed"
                    );
                }
                Err(_) => {
                    tracing::warn!(
                        session = %session_id,
                        job = %job_id,
                        "background job cancel timed out"
                    );
                    return true;
                }
            }
        }
        false
    }

    async fn cancel_descendant_jobs(&self, session_id: &str, active_jobs: &Mutex<HashSet<String>>) {
        let deadline = std::time::Instant::now() + self.drain_window;
        let empty_grace_deadline =
            std::time::Instant::now() + std::time::Duration::from_millis(500);
        let mut cancelled = HashSet::new();
        let mut saw_job = false;
        'cancel: loop {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            match tokio::time::timeout(remaining, self.backend.pending_jobs(session_id)).await {
                Ok(Ok(jobs)) if jobs.is_empty() => {
                    if saw_job || std::time::Instant::now() >= empty_grace_deadline {
                        active_jobs
                            .lock()
                            .expect("jobs lock")
                            .retain(|id| !cancelled.contains(id));
                        break;
                    }
                }
                Ok(Ok(jobs)) => {
                    saw_job = true;
                    if self
                        .cancel_job_set(
                            session_id,
                            jobs.into_iter().map(|job| job.id),
                            &mut cancelled,
                            deadline,
                        )
                        .await
                    {
                        break 'cancel;
                    }
                }
                Ok(Err(e)) => {
                    tracing::warn!(
                        error = %e,
                        session = %session_id,
                        "background job lookup during cancel failed"
                    );
                    let observed: Vec<String> = active_jobs
                        .lock()
                        .expect("jobs lock")
                        .iter()
                        .cloned()
                        .collect();
                    if self
                        .cancel_job_set(session_id, observed, &mut cancelled, deadline)
                        .await
                    {
                        break;
                    }
                }
                Err(_) => {
                    tracing::warn!(
                        session = %session_id,
                        "background job lookup timed out during cancel"
                    );
                    let observed: Vec<String> = active_jobs
                        .lock()
                        .expect("jobs lock")
                        .iter()
                        .cloned()
                        .collect();
                    let _ = self
                        .cancel_job_set(session_id, observed, &mut cancelled, deadline)
                        .await;
                    break;
                }
            }
            active_jobs
                .lock()
                .expect("jobs lock")
                .retain(|id| !cancelled.contains(id));
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }

    async fn wait_for_background_cancel(&self, entry: &SessionEntry) {
        let deadline = std::time::Instant::now() + self.drain_window;
        while !entry.background_cancel_done.load(Ordering::Acquire)
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    async fn cancel_session_work(&self, session_id: &str, entry: &SessionEntry) {
        let inbox_id = entry.local_inbox_id.lock().expect("inbox lock").clone();
        let inbox = async {
            match tokio::time::timeout(
                std::time::Duration::from_millis(500),
                self.backend
                    .cancel_session_inbox(session_id, inbox_id.as_deref()),
            )
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    tracing::warn!(error = %e, session = %session_id, "inbox cancel failed");
                }
                Err(_) => {
                    tracing::warn!(session = %session_id, "inbox cancel timed out");
                }
            }
        };
        let interrupt = async {
            match tokio::time::timeout(
                std::time::Duration::from_millis(500),
                self.backend.interrupt(session_id),
            )
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    tracing::warn!(error = %e, session = %session_id, "interrupt call failed");
                }
                Err(_) => {
                    tracing::warn!(session = %session_id, "interrupt timed out");
                }
            }
        };
        tokio::join!(
            inbox,
            interrupt,
            self.cancel_descendant_jobs(session_id, &entry.active_jobs)
        );
    }

    async fn cancel(
        &self,
        session_id: acp::SessionId,
        _cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let entry = self
            .sessions
            .lock()
            .expect("sessions lock")
            .get(&session_id)
            .cloned();
        let Some(entry) = entry else {
            return Ok(());
        };
        entry.cancel_epoch.fetch_add(1, Ordering::AcqRel);
        entry.cancel.store(true, Ordering::Release);
        entry.background_cancel_done.store(false, Ordering::Release);
        tracing::info!(session = %session_id, "session/cancel received");
        self.cancel_session_work(&session_id.0, &entry).await;
        entry.background_cancel_done.store(true, Ordering::Release);
        Ok(())
    }

    fn spawn_background_listener(
        self: &Arc<Self>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let svc = Arc::clone(self);
        let task_cx = cx.clone();
        cx.spawn(async move { svc.background_listener_loop(task_cx).await })
    }

    async fn background_listener_loop(
        self: Arc<Self>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let mut attempt = 0u32;
        let attached: AttachedSessions = {
            let agent = Arc::downgrade(&self);
            Arc::new(move |gap_start| {
                agent.upgrade().map_or_else(Vec::new, |agent| {
                    agent
                        .sessions
                        .lock()
                        .expect("sessions lock")
                        .iter()
                        .filter(|(_, entry)| {
                            gap_start.is_none() || !entry.in_turn.load(Ordering::Acquire)
                        })
                        .flat_map(|(id, entry)| {
                            let mut attached = vec![(id.0.to_string(), None)];
                            attached.extend(entry.recovery_floors.iter().map(|(id, floor)| {
                                (id.clone(), Some(RecoveryFloor::Loaded(floor.clone())))
                            }));
                            if gap_start.is_some_and(|start| {
                                entry
                                    .last_local_turn
                                    .lock()
                                    .expect("local turn lock")
                                    .is_some_and(|finished| finished >= start)
                            }) {
                                attached.extend(
                                    entry
                                        .local_terminals
                                        .lock()
                                        .expect("local terminal lock")
                                        .iter()
                                        .map(|(id, terminal)| {
                                            (
                                                id.clone(),
                                                Some(RecoveryFloor::Terminal(terminal.clone())),
                                            )
                                        }),
                                );
                            }
                            attached
                        })
                        .collect()
                })
            })
        };
        let mut stream = loop {
            match self.backend.event_stream_global(attached.clone()).await {
                Ok(stream) => break stream,
                Err(e) => {
                    tracing::warn!(
                        attempt,
                        error = %e,
                        "background listener: server-wide event stream connect failed"
                    );
                    attempt += 1;
                    tokio::time::sleep(crate::opencode::sse::backoff(attempt)).await;
                }
            }
        };
        tracing::debug!("background listener: server-wide event stream connected");
        let mut projectors: HashMap<acp::SessionId, updates::MappingState> = HashMap::new();
        let mut child_parents: HashMap<String, (String, String)> = HashMap::new();
        while let Some(event) = stream.next().await {
            let (event, terminal) = match &event {
                dto::SessionEvent::TerminalRecord { event, message_id } => {
                    (event.as_ref(), Some(message_id.as_str()))
                }
                event => (event, None),
            };
            if matches!(
                event,
                dto::SessionEvent::StreamReconnected { complete: false }
            ) {
                for entry in self.sessions.lock().expect("sessions lock").values() {
                    if !entry.in_turn.load(Ordering::Acquire) {
                        entry.reset_cursor_timeline();
                    }
                }
                continue;
            }
            if !self
                .handle_background_event(event, terminal, &mut projectors, &mut child_parents, &cx)
                .await
            {
                tracing::debug!("background listener ending: client connection gone");
                break;
            }
        }
        Ok(())
    }

    async fn handle_background_event(
        self: &Arc<Self>,
        event: &dto::SessionEvent,
        terminal: Option<&str>,
        projectors: &mut HashMap<acp::SessionId, updates::MappingState>,
        child_parents: &mut HashMap<String, (String, String)>,
        cx: &ConnectionTo<Client>,
    ) -> bool {
        if let dto::SessionEvent::CatalogUpdated(catalog) = event {
            tracing::debug!(
                kind = %catalog.kind,
                directory = ?catalog.location.as_ref().map(|l| &l.directory),
                "catalog source changed — reloading command/skill catalogs"
            );
            let directory = catalog.location.as_ref().map(|l| l.directory.clone());
            let targets: Vec<(acp::SessionId, Arc<SessionEntry>)> = {
                let sessions = self.sessions.lock().expect("sessions lock");
                let matched = directory
                    .as_deref()
                    .map(|dir| {
                        sessions
                            .iter()
                            .filter(|(_, e)| e.cwd == dir)
                            .map(|(id, e)| (id.clone(), Arc::clone(e)))
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                if matched.is_empty() {
                    sessions
                        .iter()
                        .map(|(id, e)| (id.clone(), Arc::clone(e)))
                        .collect()
                } else {
                    matched
                }
            };
            for (session_id, entry) in targets {
                self.spawn_commands_push(&session_id, &entry.cwd, cx);
            }
            return true;
        }
        if let dto::SessionEvent::SessionCreated(created) = event {
            if let (Some(child_id), Some(parent_id)) =
                (created.sessionID.as_deref(), created.parentID.as_deref())
            {
                child_parents.insert(
                    child_id.to_string(),
                    (
                        parent_id.to_string(),
                        created.title.clone().unwrap_or_default(),
                    ),
                );
                tracing::debug!(
                    parent = %parent_id,
                    child = %child_id,
                    "background listener learned a child session"
                );
                let parent_sid = acp::SessionId::from(parent_id.to_string());
                let parent_entry = self
                    .sessions
                    .lock()
                    .expect("sessions lock")
                    .get(&parent_sid)
                    .cloned();
                if let Some(parent_entry) =
                    parent_entry.filter(|e| !e.in_turn.load(Ordering::Acquire))
                {
                    let outcome = {
                        let mut tracker = parent_entry.subagents.lock().expect("subagents lock");
                        updates::track_event(&mut tracker, event, parent_id)
                    };
                    if let Some((child_id, call_id, meta)) = outcome.announce {
                        if self.background_announce(
                            &parent_sid,
                            &parent_entry,
                            &child_id,
                            &call_id,
                            Some(meta),
                            projectors,
                            cx,
                        ) {
                            let pending = {
                                let mut tracker =
                                    parent_entry.subagents.lock().expect("subagents lock");
                                tracker
                                    .child_mut(&child_id)
                                    .map(|t| t.drain())
                                    .unwrap_or_default()
                            };
                            for ev in pending {
                                if !self
                                    .route_background_child(
                                        &ev,
                                        &child_id,
                                        &parent_entry,
                                        projectors,
                                        cx,
                                    )
                                    .await
                                {
                                    return false;
                                }
                            }
                        }
                    }
                }
            }
            return true;
        }

        if matches!(
            event,
            dto::SessionEvent::ModelUpdated(_) | dto::SessionEvent::ProviderUpdated(_)
        ) {
            let idle: Vec<(acp::SessionId, Arc<SessionEntry>)> = self
                .sessions
                .lock()
                .expect("sessions lock")
                .iter()
                .filter(|(_, entry)| !entry.in_turn.load(Ordering::Acquire))
                .map(|(sid, entry)| (sid.clone(), entry.clone()))
                .collect();
            for (sid, entry) in idle {
                self.push_config_options(&sid, &entry, cx).await;
            }
            return true;
        }

        let Some(session_id) = updates::event_session_id(event) else {
            return true;
        };

        if let Some((parent_id, _title)) = child_parents.get(session_id) {
            let parent_sid = acp::SessionId::from(parent_id.clone());
            let child_sid = acp::SessionId::from(session_id.to_string());
            if self
                .project_registered_child_inbox(event, &child_sid, cx)
                .is_err()
            {
                return false;
            }
            let parent_entry = self
                .sessions
                .lock()
                .expect("sessions lock")
                .get(&parent_sid)
                .cloned();
            if let Some(parent_entry) = parent_entry {
                if parent_entry.in_turn.load(Ordering::Acquire) {
                    return true;
                }
                return self
                    .route_background_child(event, session_id, &parent_entry, projectors, cx)
                    .await;
            }
        }

        let session_id = acp::SessionId::from(session_id.to_string());
        let Some(entry) = self
            .sessions
            .lock()
            .expect("sessions lock")
            .get(&session_id)
            .cloned()
        else {
            return true;
        };

        let (ready_prompt, stage_remote_turn) = {
            let mut inbox = entry.remote_inbox.lock().expect("remote inbox lock");
            let stage = inbox.background_starts_user_turn(event);
            let id = inbox.observe(event);
            if id.is_some() {
                entry.inbox_changed.notify_waiters();
            }
            let ready = id.filter(|id| inbox.is_ready(id));
            (
                ready,
                stage && ready.is_some() && !entry.in_turn.load(Ordering::Acquire),
            )
        };
        if let Some(id) = ready_prompt {
            if stage_remote_turn {
                self.stage_pending(&session_id, Some(child_parents)).await;
                if self
                    .publish_live_start(&entry, &session_id, id, cx)
                    .await
                    .is_err()
                {
                    return false;
                }
            }
            let mut inbox = entry.remote_inbox.lock().expect("remote inbox lock");
            if !entry.in_turn.load(Ordering::Acquire)
                && let Some(payload) = inbox.take_delivered(id)
            {
                return publish_inbox_message(&entry, &payload, id, &session_id, cx).is_ok();
            }
            return true;
        }

        if entry.in_turn.load(Ordering::Acquire) {
            return true;
        }

        let mut tracker_outcome = {
            let mut tracker = entry.subagents.lock().expect("subagents lock");
            updates::track_event(&mut tracker, event, session_id.0.as_ref())
        };
        if let Some((child_id, call_id, meta)) = self.take_card_link(&mut tracker_outcome) {
            if self.background_announce(
                &session_id,
                &entry,
                &child_id,
                &call_id,
                meta,
                projectors,
                cx,
            ) {
                let pending = {
                    let mut tracker = entry.subagents.lock().expect("subagents lock");
                    tracker
                        .child_mut(&child_id)
                        .map(|t| t.drain())
                        .unwrap_or_default()
                };
                for ev in pending {
                    if !self
                        .route_background_child(&ev, &child_id, &entry, projectors, cx)
                        .await
                    {
                        return false;
                    }
                }
            }
        }
        let completion_meta = tracker_outcome.complete;
        if let Some((_, child_id, _)) = &completion_meta
            && self.subagent_supported.load(Ordering::SeqCst)
        {
            let end = {
                let tracker = entry.subagents.lock().expect("subagents lock");
                tracker
                    .child_end(child_id)
                    .expect("`complete` implies an observed child end")
            };
            if cx
                .send_notification(acp::SessionNotification::new(
                    session_id.clone(),
                    updates::subagent_idle(child_id, end),
                ))
                .is_err()
            {
                return false;
            }
        }
        if let Some(settle) = tracker_outcome.settle
            && self
                .settle_subagent_card(&session_id, &settle, &entry, cx)
                .is_err()
        {
            return false;
        }
        let hold_terminal = tracker_outcome.hold_terminal;

        if let dto::SessionEvent::InboxEnqueued(inbox) = event {
            if self.show_synthetic
                && let Some(payload) = inbox
                    .item
                    .as_ref()
                    .filter(|item| item.kind.as_deref() == Some("synthetic"))
                    .and_then(|item| item.payload.as_ref())
                    .filter(|payload| payload.text.is_some())
            {
                return publish_inbox_message(&entry, payload, &inbox.inboxID, &session_id, cx)
                    .is_ok();
            }
            return true;
        }

        match self
            .track_background_agent_model(&session_id, event, &entry, cx)
            .await
        {
            BgTrackOutcome::Consumed => return true,
            BgTrackOutcome::Stop => return false,
            BgTrackOutcome::Continue => {}
        }

        if matches!(
            event,
            dto::SessionEvent::ExecutionSucceeded(_)
                | dto::SessionEvent::ExecutionFailed(_)
                | dto::SessionEvent::ExecutionInterrupted(_)
        ) {
            if let Some(mut state) = projectors.remove(&session_id) {
                let status = match updates::stop_update(event) {
                    Some(updates::TurnEnd::Cancelled) => acp::CompactionStatus::Cancelled,
                    _ => acp::CompactionStatus::Failed,
                };
                if let Some(update) = state.settle_compaction(status) {
                    if entry.publish_update(&session_id, update, cx).is_err() {
                        return false;
                    }
                }
            }
            return terminal.is_none_or(|terminal| {
                entry
                    .publish_cursor(&session_id, cx, |timeline| {
                        timeline.end(&session_id, terminal)
                    })
                    .is_ok()
            });
        }

        let state = projectors.entry(session_id.clone()).or_insert_with(|| {
            updates::MappingState::new()
                .with_replayed_tools(entry.replayed_message(&session_id.0))
                .with_no_aft(self.no_aft)
                .with_cwd(entry.cwd.clone())
                .with_shell_terminal(self.shell_terminal)
                .with_compaction(
                    entry.is_known_root && self.compaction_supported.load(Ordering::SeqCst),
                )
        });
        state.open_compaction = Arc::clone(&entry.open_compaction);
        self.collect_step_files(&session_id.0, event, &entry);
        if matches!(event, dto::SessionEvent::UsageUpdated(_)) {
            state.context_limit = *entry.context_limit.lock().expect("context_limit lock");
        }
        let mut updates = if completion_meta.is_some() {
            updates::to_updates_annotated(event, state, completion_meta.as_ref().map(|(_, _, m)| m))
        } else {
            updates::to_updates(event, state)
        };
        if let Some(hold) = &hold_terminal {
            for update in &mut updates {
                if let acp::SessionUpdate::ToolCallUpdate(t) = update
                    && t.tool_call_id.0.as_ref() == hold
                {
                    t.fields.status = Some(acp::ToolCallStatus::InProgress);
                }
            }
        }
        for mut update in updates {
            self.preserve_subagent_reference(&entry, &mut update);
            if entry.publish_update(&session_id, update, cx).is_err() {
                return false;
            }
        }
        true
    }

    async fn route_background_child(
        self: &Arc<Self>,
        event: &dto::SessionEvent,
        child_id: &str,
        parent_entry: &Arc<SessionEntry>,
        projectors: &mut HashMap<acp::SessionId, updates::MappingState>,
        cx: &ConnectionTo<Client>,
    ) -> bool {
        let child_sid = acp::SessionId::from(child_id.to_string());
        if matches!(
            event,
            dto::SessionEvent::ExecutionSucceeded(_)
                | dto::SessionEvent::ExecutionFailed(_)
                | dto::SessionEvent::ExecutionInterrupted(_)
        ) {
            projectors.remove(&child_sid);
            let Some(end) = updates::child_end_of(event) else {
                return true;
            };
            let settle = {
                let mut tracker = parent_entry.subagents.lock().expect("subagents lock");
                tracker.mark_child_finished(child_id, end)
            };
            if let Some(settle) = settle {
                let parent_sid = self
                    .sessions
                    .lock()
                    .expect("sessions lock")
                    .iter()
                    .find(|(_, e)| Arc::ptr_eq(e, parent_entry))
                    .map(|(sid, _)| sid.clone());
                if let Some(parent_sid) = parent_sid
                    && self
                        .settle_subagent_card(&parent_sid, &settle, parent_entry, cx)
                        .is_err()
                {
                    return false;
                }
            }
            return true;
        }
        let child_state = projectors.entry(child_sid.clone()).or_insert_with(|| {
            updates::MappingState::new()
                .with_replayed_tools(parent_entry.replayed_message(child_id))
                .with_no_aft(self.no_aft)
                .with_cwd(parent_entry.cwd.clone())
                .with_shell_terminal(self.shell_terminal)
        });
        if self.zed_git_add {
            if matches!(event, dto::SessionEvent::StepEnded(_)) {
                let root_sid = self
                    .sessions
                    .lock()
                    .expect("sessions lock")
                    .iter()
                    .find(|(_, e)| Arc::ptr_eq(e, parent_entry))
                    .map(|(sid, _)| sid.0.clone());
                if let Some(root_sid) = root_sid {
                    self.collect_step_files(&root_sid, event, parent_entry);
                }
            }
        }
        let (child_updates, card) = {
            let mut tracker = parent_entry.subagents.lock().expect("subagents lock");
            match tracker.child_mut(child_id) {
                Some(track) if track.parent_call.is_some() => {
                    updates::to_child_updates(event, child_state, track)
                }
                Some(track) => {
                    track.buffer(event.clone());
                    return true;
                }
                None => (Vec::new(), None),
            }
        };
        let Ok(registered_inbox) = self.project_registered_child_inbox(event, &child_sid, cx)
        else {
            return false;
        };
        for update in child_updates {
            if registered_inbox && matches!(update, acp::SessionUpdate::UserMessageChunk(_)) {
                continue;
            }
            if cx
                .send_notification(acp::SessionNotification::new(child_sid.clone(), update))
                .is_err()
            {
                return false;
            }
        }
        if let Some((call_id, mut content)) = card {
            let parent_sid = self
                .sessions
                .lock()
                .expect("sessions lock")
                .iter()
                .find(|(_, e)| Arc::ptr_eq(e, parent_entry))
                .map(|(sid, _)| sid.clone());
            let declared = parent_sid.as_ref().map_or(false, |sid| {
                projectors
                    .get(sid)
                    .map(|s| s.is_introduced(&call_id))
                    .unwrap_or(false)
            });
            if declared {
                if self.subagent_supported.load(Ordering::SeqCst) {
                    content.push(updates::subagent_reference(child_id));
                }
                let update = acp::ToolCallUpdate::new(
                    call_id,
                    acp::ToolCallUpdateFields::new().content(Some(content)),
                );
                if let Some(sid) = parent_sid {
                    if cx
                        .send_notification(acp::SessionNotification::new(
                            sid,
                            acp::SessionUpdate::ToolCallUpdate(update),
                        ))
                        .is_err()
                    {
                        return false;
                    }
                }
            }
        }
        true
    }

    fn background_announce(
        &self,
        parent_sid: &acp::SessionId,
        entry: &SessionEntry,
        child_id: &str,
        call_id: &str,
        meta: Option<serde_json::Map<String, serde_json::Value>>,
        projectors: &mut HashMap<acp::SessionId, updates::MappingState>,
        cx: &ConnectionTo<Client>,
    ) -> bool {
        let state = projectors.entry(parent_sid.clone()).or_insert_with(|| {
            updates::MappingState::new()
                .with_replayed_tools(entry.replayed_message(&parent_sid.0))
                .with_no_aft(self.no_aft)
                .with_cwd(entry.cwd.clone())
                .with_shell_terminal(self.shell_terminal)
                .with_compaction(
                    entry.is_known_root && self.compaction_supported.load(Ordering::SeqCst),
                )
        });
        // Release 0.7.1: with the spawner declaration deferred to
        // `tool.input.ended`, a pairing landing before the input stream ends
        // (created before ended/called — synthetic orderings; the real wire
        // always delivers the input first) would announce on an undeclared
        // card. Declare the card NOW (title: the dispatch description if the
        // input already arrived, else the tool name) so the announce targets
        // a card the client knows.
        if !state.is_introduced(call_id) {
            let name = state
                .tool_title(call_id)
                .map(str::to_string)
                .unwrap_or_else(|| "subagent".to_string());
            let title = updates::spawner_display_title(&name, state.tool_input(call_id));
            if let Some(decl) = state.introduce_tool(
                call_id,
                title,
                acp::ToolKind::Other,
                acp::ToolCallStatus::Pending,
                None,
                None,
            ) {
                if cx
                    .send_notification(acp::SessionNotification::new(parent_sid.clone(), decl))
                    .is_err()
                {
                    return false;
                }
            }
        }
        let mut fields = acp::ToolCallUpdateFields::new();
        if self.subagent_supported.load(Ordering::SeqCst) {
            fields.content = Some(vec![updates::subagent_reference(child_id)]);
        }
        if fields.content.is_some() && meta.is_some() {
            let title = entry
                .subagents
                .lock()
                .expect("subagents lock")
                .child_display_title(child_id);
            if cx
                .send_notification(acp::SessionNotification::new(
                    parent_sid.clone(),
                    updates::subagent_announce(child_id, &title, &entry.cwd, true),
                ))
                .is_err()
            {
                return false;
            }
        }
        let mut update = acp::ToolCallUpdate::new(call_id.to_string(), fields);
        update.meta = meta;
        cx.send_notification(acp::SessionNotification::new(
            parent_sid.clone(),
            acp::SessionUpdate::ToolCallUpdate(update),
        ))
        .is_ok()
    }

    async fn track_background_agent_model(
        self: &Arc<Self>,
        session_id: &acp::SessionId,
        event: &dto::SessionEvent,
        entry: &SessionEntry,
        cx: &ConnectionTo<Client>,
    ) -> BgTrackOutcome {
        let event_agent: Option<&str> = match event {
            dto::SessionEvent::AgentSelected(sel) if sel.sessionID == session_id.0.as_ref() => {
                Some(&sel.agent)
            }
            dto::SessionEvent::StepStarted(s) if s.session.sessionID == session_id.0.as_ref() => {
                s.agent.as_deref()
            }
            _ => None,
        };
        let event_model: Option<&dto::ModelRef> = match event {
            dto::SessionEvent::ModelSelected(sel) if sel.sessionID == session_id.0.as_ref() => {
                Some(&sel.model)
            }
            dto::SessionEvent::StepStarted(s) if s.session.sessionID == session_id.0.as_ref() => {
                s.model.as_ref()
            }
            _ => None,
        };
        if event_agent.is_none() && event_model.is_none() {
            return BgTrackOutcome::Continue;
        }
        let mut any_changed = false;
        if let Some(agent) = event_agent {
            let changed = {
                let mut mode = entry.mode.lock().expect("mode lock");
                if mode.as_deref() != Some(agent) {
                    *mode = Some(agent.to_string());
                    true
                } else {
                    false
                }
            };
            if changed {
                any_changed = true;
                tracing::info!(
                    session = %session_id,
                    agent,
                    "remote agent switch: current mode -> {agent}"
                );
                if cx
                    .send_notification(acp::SessionNotification::new(
                        session_id.clone(),
                        acp::SessionUpdate::CurrentModeUpdate(acp::CurrentModeUpdate::new(
                            agent.to_string(),
                        )),
                    ))
                    .is_err()
                {
                    return BgTrackOutcome::Stop;
                }
            } else {
                tracing::debug!(
                    session = %session_id,
                    agent,
                    "remote agent echo suppressed (tracked mode unchanged)"
                );
            }
        }
        if let Some(model) = event_model {
            let changed = {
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
            };
            if changed {
                any_changed = true;
                tracing::info!(
                    session = %session_id,
                    model = %format!("{}/{}", model.providerID, model.id),
                    "remote model switch: current model -> {}/{}",
                    model.providerID,
                    model.id
                );
            } else {
                tracing::debug!(
                    session = %session_id,
                    model = %format!("{}/{}", model.providerID, model.id),
                    "remote model echo suppressed (tracked model unchanged)"
                );
            }
        }
        if any_changed {
            self.push_config_options(session_id, entry, cx).await;
        }
        if matches!(
            event,
            dto::SessionEvent::AgentSelected(_) | dto::SessionEvent::ModelSelected(_)
        ) {
            BgTrackOutcome::Consumed
        } else {
            BgTrackOutcome::Continue
        }
    }
}

enum BgTrackOutcome {
    Consumed,
    Stop,
    Continue,
}

struct TerminalStopGuard(Arc<std::sync::Mutex<Vec<Arc<updates::TerminalStream>>>>);

impl Drop for TerminalStopGuard {
    fn drop(&mut self) {
        let streams = match self.0.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        for stream in streams.iter() {
            stream.stop.store(true, Ordering::SeqCst);
        }
    }
}

fn detect_slash_command(text: &str) -> Option<(String, String)> {
    let value = text.trim();
    if !value.starts_with('/') {
        return None;
    }
    let mut tokens = value[1..].split_whitespace();
    let name = tokens.next()?;
    if name.is_empty() {
        return None;
    }
    let args = tokens.collect::<Vec<_>>().join(" ").trim().to_string();
    Some((name.to_string(), args))
}

/// Release 0.9.0: the advertised command list — opencode commands first
/// (wire order; a user command NAMED `compact` is dropped so the builtin's
/// description wins — official `catalog.ts` filter parity), then the
/// `/compact` builtin ("Compact the session", official `builtinCommands`),
/// then skills whose id does not collide. Official-adapter parity
/// (`catalog.ts`): a skill id matching the builtin or a listed command is
/// DROPPED, not renamed (`!builtinCommands.has(id) &&
/// !commandNames.has(id)`); skills advertise bare (the id as the command
/// name). Descriptions: commands default to "" (ACP requires one); skills
/// fall back to the display name (the wire `Skill.Info.name`), then the id —
/// a deliberate superset of the official `?? ""` (settled requirement: the
/// display name is more informative in the editor). No `input` — neither
/// source carries an input schema.
fn build_available_commands(
    commands: &[serde_json::Value],
    skills: &[serde_json::Value],
) -> Vec<acp::AvailableCommand> {
    let mut available: Vec<acp::AvailableCommand> = commands
        .iter()
        .filter_map(|c| {
            let name = c.get("name")?.as_str()?;
            if name == "compact" {
                return None;
            }
            let description = c
                .get("description")
                .and_then(|d| d.as_str())
                .unwrap_or("")
                .to_string();
            Some(acp::AvailableCommand::new(name.to_string(), description))
        })
        .collect();
    let command_names: HashSet<&str> = commands
        .iter()
        .filter_map(|c| c.get("name").and_then(serde_json::Value::as_str))
        .collect();
    available.push(acp::AvailableCommand::new(
        "compact".to_string(),
        "Compact the session".to_string(),
    ));
    for skill in skills {
        let Some(id) = skill.get("id").and_then(serde_json::Value::as_str) else {
            continue;
        };
        if id == "compact" || command_names.contains(id) {
            continue;
        }
        let description = skill
            .get("description")
            .and_then(serde_json::Value::as_str)
            .or_else(|| skill.get("name").and_then(serde_json::Value::as_str))
            .unwrap_or(id)
            .to_string();
        available.push(acp::AvailableCommand::new(id.to_string(), description));
    }
    available
}

fn form_already_settled_or_gone(err: &anyhow::Error) -> bool {
    matches!(
        err.downcast_ref::<crate::opencode::api::ApiError>(),
        Some(crate::opencode::api::ApiError::Http {
            status: 404 | 409,
            ..
        })
    )
}

fn to_acp_session_info(session: &dto::SessionInfo, fallback_cwd: Option<&str>) -> acp::SessionInfo {
    let cwd = session
        .location
        .as_ref()
        .map(|l| l.directory.as_str())
        .or(fallback_cwd)
        .unwrap_or_default();
    let updated_at = session
        .time
        .as_ref()
        .and_then(|t| t.get("updated"))
        .and_then(|u| {
            u.as_i64()
                .or_else(|| u.as_u64().map(|v| v as i64))
                .or_else(|| u.as_f64().map(|v| v as i64))
        })
        .and_then(epoch_ms_to_iso);
    acp::SessionInfo::new(session.id.clone(), cwd)
        .title(session.title.clone())
        .updated_at(updated_at)
}

pub fn epoch_ms_to_iso(epoch_ms: i64) -> Option<String> {
    let secs = epoch_ms.div_euclid(1000);
    let days = secs.div_euclid(86_400);
    let secs_of_day = secs.rem_euclid(86_400);
    let (h, min, s) = (
        secs_of_day / 3600,
        (secs_of_day % 3600) / 60,
        secs_of_day % 60,
    );

    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    Some(format!("{y:04}-{m:02}-{d:02}T{h:02}:{min:02}:{s:02}Z"))
}

fn to_session_modes(agents: &[dto::AgentInfo]) -> Vec<acp::SessionMode> {
    agents
        .iter()
        .filter(|a| !a.hidden && matches!(a.mode.as_deref(), Some("primary") | Some("all")))
        .map(|a| {
            let mut mode = acp::SessionMode::new(a.id.clone(), a.name.clone());
            if let Some(d) = &a.description {
                mode = mode.description(d.clone());
            }
            mode
        })
        .collect()
}

fn default_mode_id(agents: &[dto::AgentInfo]) -> Option<String> {
    agents
        .iter()
        .find(|a| !a.hidden && a.mode.as_deref() == Some("primary"))
        .or_else(|| {
            agents
                .iter()
                .find(|a| !a.hidden && matches!(a.mode.as_deref(), Some("primary") | Some("all")))
        })
        .map(|a| a.id.clone())
}

fn last_assistant_agent(records: &[dto::MessageRecord]) -> Option<String> {
    records
        .iter()
        .rev()
        .find(|r| r.kind == "assistant")
        .and_then(|r| r.agent.clone())
}

pub(crate) fn basename_of(uri: Option<&str>) -> Option<String> {
    let uri = uri?;
    if uri.starts_with("data:") {
        return None;
    }
    let path = uri
        .split(['#', '?'])
        .next()
        .unwrap_or(uri)
        .strip_prefix("file://")
        .unwrap_or(uri);
    path.rsplit('/')
        .next()
        .filter(|b| !b.is_empty())
        .map(str::to_string)
}

/// Release 0.3.1, extended in 0.8.7: `(pathname, line)` of a `file://` URI
/// for the text resource folding `[path[:line]] content` — the pathname with
/// the query stripped, the line taken from the START of the fragment's
/// `L<digits>` (Zed emits ranges as `#L10:20` and single lines as `#L42:42`;
/// a bare `#42` stays accepted). Only the start line is kept, matching the
/// official adapter's `/^#L(\d+)/`. Non-`file://` uris yield `(None, None)`.
fn path_and_line(uri: &str) -> (Option<String>, Option<String>) {
    if !uri.starts_with("file://") {
        return (None, None);
    }
    // Fragment first: Zed's shape is `file:///abs/path?column=5#L10:20`, so
    // stripping the query before the fragment would drop the line with it.
    let (without_fragment, fragment) = match uri.split_once('#') {
        Some((p, f)) => (p, Some(f)),
        None => (uri, None),
    };
    let path_part = without_fragment
        .split('?')
        .next()
        .unwrap_or(without_fragment);
    let path = path_part.strip_prefix("file://");
    let line = fragment.and_then(|f| {
        let digits = f.strip_prefix('L').unwrap_or(f);
        let digits: String = digits.chars().take_while(char::is_ascii_digit).collect();
        (!digits.is_empty()).then_some(digits)
    });
    (path.map(str::to_string), line)
}

fn last_assistant_model(records: &[dto::MessageRecord]) -> Option<dto::ModelRef> {
    records
        .iter()
        .rev()
        .find(|r| r.kind == "assistant")
        .and_then(|r| r.model.clone())
}

/// An unresolved model (`current_model == None`) surfaces as the
/// synthetic value `"__default__"` with a `"Default"` option PREPENDED to the
/// first group. There is no server API to unset a model, so once the model is
/// concrete the Default option is not listed.
fn build_config_options(
    agents: &[dto::AgentInfo],
    models: &[dto::ModelInfo],
    current_agent: Option<&str>,
    current_model: Option<&dto::ModelRef>,
    missing_model_details: bool,
) -> Vec<acp::SessionConfigOption> {
    let mut options = Vec::with_capacity(3);

    let visible: Vec<&dto::AgentInfo> = agents
        .iter()
        .filter(|a| !a.hidden && matches!(a.mode.as_deref(), Some("primary") | Some("all")))
        .collect();
    if let Some(current) = current_agent {
        if visible.iter().any(|a| a.id == current) {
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
        if current_model.is_none() {
            // UNKNOWN current model: list the synthetic Default option FIRST
            // so the current value is a listed option (an unmatched value
            // renders "Unknown" in Zed).
            if let Some(first) = groups.first_mut() {
                first.options.insert(
                    0,
                    acp::SessionConfigSelectOption::new("__default__", "Default"),
                );
            }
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

    let current_model_info = current_model.and_then(|current| {
        models
            .iter()
            .find(|m| m.providerID == current.providerID && m.id == current.id)
    });
    if let Some(model) = current_model_info {
        let current_variant = current_model.and_then(|m| m.effort());
        let has_variants = !model.variants.is_empty();
        if has_variants || current_variant.is_some() || missing_model_details {
            let mut values = vec![acp::SessionConfigSelectOption::new(
                "__default__",
                "Default",
            )];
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

fn effort_label(id: &str) -> String {
    let mut chars = id.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
        None => id.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_client_protocol::schema::ProtocolVersion;
    use agent_client_protocol::v1::schema::{
        CancelNotification, ClientCapabilities, ClientSessionCapabilities, ContentBlock,
        InitializeRequest, LoadSessionRequest, NewSessionRequest, PromptRequest,
        SessionConfigOptionsCapabilities, SessionNotification, TextContent,
    };
    use std::collections::VecDeque;
    use tokio::sync::{broadcast, oneshot};

    fn test_cwd() -> String {
        std::env::temp_dir().to_string_lossy().to_string()
    }

    fn fixture_cwd() -> String {
        std::env::temp_dir()
            .join("opencode")
            .join("acp-fixture-project")
            .to_string_lossy()
            .to_string()
    }

    fn fixture_file(name: &str) -> String {
        std::env::temp_dir()
            .join("opencode")
            .join(name)
            .to_string_lossy()
            .to_string()
    }

    type FormReplyRecord = (String, String, serde_json::Map<String, serde_json::Value>);

    type PromptRecord = (String, String, Vec<dto::PromptFile>, Vec<String>);

    type CommandCallRecord = (String, String, String, Vec<dto::PromptFile>);

    type ShellPages = HashMap<String, Vec<(String, u64, u64)>>;

    struct MockBackend {
        events_tx: Mutex<broadcast::Sender<dto::SessionEvent>>,
        pending: Mutex<Vec<dto::SessionEvent>>,
        remote_tx: Mutex<broadcast::Sender<dto::SessionEvent>>,
        messages_out: Mutex<Option<Vec<dto::MessageRecord>>>,
        messages_called: AtomicBool,
        interrupted: AtomicBool,
        interrupt_seen: Mutex<Option<oneshot::Sender<()>>>,
        permission_replies: Mutex<Vec<(String, String, dto::PermissionReply)>>,
        permission_seen: Mutex<Option<oneshot::Sender<()>>>,
        form_replies: Mutex<Vec<FormReplyRecord>>,
        form_reply_seen: Mutex<Option<oneshot::Sender<()>>>,
        form_cancels: Mutex<Vec<(String, String, Option<String>)>>,
        models: Mutex<Option<Vec<dto::ModelInfo>>>,
        default_model: Mutex<Option<dto::ModelInfo>>,
        sessions_out: Mutex<Option<Vec<dto::SessionInfo>>>,
        list_calls: Mutex<Vec<(Option<String>, Option<String>)>>,
        deleted: Mutex<Vec<String>>,
        commands: Mutex<Option<Vec<serde_json::Value>>>,
        skills: Mutex<Option<Vec<serde_json::Value>>>,
        listed_directories: Mutex<Vec<(String, String)>>,
        commands_gate: Mutex<Option<oneshot::Receiver<()>>>,
        agents_out: Mutex<Option<Vec<dto::AgentInfo>>>,
        agents_fail: AtomicBool,
        set_agent_calls: Mutex<Vec<(String, String)>>,
        session_out: Mutex<Option<dto::SessionInfo>>,
        get_session_calls: Mutex<Vec<String>>,
        session_not_found: AtomicBool,
        prompt_bodies: Mutex<Vec<PromptRecord>>,
        prompt_inbox: Mutex<Option<String>>,
        prompt_release: Mutex<Option<oneshot::Receiver<()>>>,
        viewed_terminals: Mutex<Vec<(String, String)>>,
        cancelled_inboxes: Mutex<Vec<(String, String)>>,
        command_calls: Mutex<Vec<CommandCallRecord>>,
        compact_calls: Mutex<Vec<String>>,
        shell_pages: Mutex<ShellPages>,
        shell_output_calls: Mutex<Vec<String>>,
        set_model_calls: Mutex<Vec<(String, dto::ModelRef)>>,
        set_model_fail: AtomicBool,
        fork_out: Mutex<Option<dto::SessionInfo>>,
        forked: Mutex<Vec<String>>,
        fork_boundaries: Mutex<Vec<Option<dto::ForkBoundary>>>,
        ensure_ready_error: Mutex<Option<String>>,
        fork_fail: AtomicBool,
        children_out: Mutex<Option<Vec<dto::SessionInfo>>>,
        child_list_calls: Mutex<Vec<String>>,
        repeat_messages: AtomicBool,
        running_jobs: Mutex<Vec<dto::JobInfo>>,
        running_job_sequence: Mutex<VecDeque<Vec<dto::JobInfo>>>,
        job_failures: std::sync::atomic::AtomicUsize,
        active_sessions: Mutex<HashSet<String>>,
        inbox_pending: Mutex<HashSet<String>>,
        inbox_items: Mutex<Vec<String>>,
        session_active_failures: std::sync::atomic::AtomicUsize,
        job_list_calls: Mutex<Vec<String>>,
        cancelled_jobs: Mutex<Vec<String>>,
    }

    impl MockBackend {
        fn new() -> Arc<Self> {
            let (tx, _rx) = broadcast::channel(1024);
            let (remote_tx, _remote_rx) = broadcast::channel(1024);
            Arc::new(Self {
                events_tx: Mutex::new(tx),
                remote_tx: Mutex::new(remote_tx),
                pending: Mutex::new(Vec::new()),
                messages_out: Mutex::new(None),
                messages_called: AtomicBool::new(false),
                interrupted: AtomicBool::new(false),
                interrupt_seen: Mutex::new(None),
                permission_replies: Mutex::new(Vec::new()),
                permission_seen: Mutex::new(None),
                form_replies: Mutex::new(Vec::new()),
                form_reply_seen: Mutex::new(None),
                form_cancels: Mutex::new(Vec::new()),
                models: Mutex::new(None),
                default_model: Mutex::new(None),
                sessions_out: Mutex::new(None),
                list_calls: Mutex::new(Vec::new()),
                deleted: Mutex::new(Vec::new()),
                commands: Mutex::new(None),
                skills: Mutex::new(None),
                listed_directories: Mutex::new(Vec::new()),
                commands_gate: Mutex::new(None),
                agents_out: Mutex::new(None),
                agents_fail: AtomicBool::new(false),
                set_agent_calls: Mutex::new(Vec::new()),
                prompt_bodies: Mutex::new(Vec::new()),
                prompt_inbox: Mutex::new(None),
                prompt_release: Mutex::new(None),
                viewed_terminals: Mutex::new(Vec::new()),
                cancelled_inboxes: Mutex::new(Vec::new()),
                command_calls: Mutex::new(Vec::new()),
                compact_calls: Mutex::new(Vec::new()),
                shell_pages: Mutex::new(HashMap::new()),
                shell_output_calls: Mutex::new(Vec::new()),
                session_out: Mutex::new(None),
                get_session_calls: Mutex::new(Vec::new()),
                session_not_found: AtomicBool::new(false),
                set_model_calls: Mutex::new(Vec::new()),
                set_model_fail: AtomicBool::new(false),
                fork_out: Mutex::new(None),
                forked: Mutex::new(Vec::new()),
                fork_boundaries: Mutex::new(Vec::new()),
                fork_fail: AtomicBool::new(false),
                children_out: Mutex::new(None),
                child_list_calls: Mutex::new(Vec::new()),
                repeat_messages: AtomicBool::new(false),
                running_jobs: Mutex::new(Vec::new()),
                running_job_sequence: Mutex::new(VecDeque::new()),
                job_failures: std::sync::atomic::AtomicUsize::new(0),
                active_sessions: Mutex::new(HashSet::new()),
                inbox_pending: Mutex::new(HashSet::new()),
                inbox_items: Mutex::new(Vec::new()),
                session_active_failures: std::sync::atomic::AtomicUsize::new(0),
                job_list_calls: Mutex::new(Vec::new()),
                cancelled_jobs: Mutex::new(Vec::new()),
                ensure_ready_error: Mutex::new(None),
            })
        }

        fn set_ensure_ready_error(&self, message: &str) {
            *self.ensure_ready_error.lock().expect("ensure_ready lock") = Some(message.to_string());
        }

        fn ensure_ready_error(&self) -> Option<String> {
            self.ensure_ready_error
                .lock()
                .expect("ensure_ready lock")
                .clone()
        }

        fn push(&self, event: dto::SessionEvent) {
            self.pending
                .lock()
                .expect("pending lock")
                .push(event.clone());
            let _ = self.events_tx.lock().expect("tx lock").send(event);
        }

        fn remote_push(&self, event: dto::SessionEvent) {
            let _ = self.remote_tx.lock().expect("tx lock").send(event);
        }

        fn remote_deliver(&self, session_id: &str, inbox_id: &str) {
            self.remote_push(dto::SessionEvent::InboxDelivered(dto::InboxDelivered {
                sessionID: session_id.into(),
                inboxID: inbox_id.into(),
            }));
        }

        fn remote_subscription_count(&self) -> usize {
            self.remote_tx.lock().expect("tx lock").receiver_count()
        }

        fn set_messages(&self, records: Vec<dto::MessageRecord>) {
            *self.messages_out.lock().expect("messages lock") = Some(records);
        }

        fn set_sessions(&self, sessions: Vec<dto::SessionInfo>) {
            *self.sessions_out.lock().expect("sessions lock") = Some(sessions);
        }

        fn set_children(&self, children: Vec<dto::SessionInfo>) {
            *self.children_out.lock().expect("children lock") = Some(children);
        }

        fn recorded_child_list_calls(&self) -> Vec<String> {
            self.child_list_calls
                .lock()
                .expect("child list lock")
                .clone()
        }

        fn repeat_messages_on(&self) {
            self.repeat_messages.store(true, Ordering::SeqCst);
        }

        fn recorded_list_calls(&self) -> Vec<(Option<String>, Option<String>)> {
            self.list_calls.lock().expect("list lock").clone()
        }

        fn recorded_deleted(&self) -> Vec<String> {
            self.deleted.lock().expect("deleted lock").clone()
        }

        fn set_commands(&self, commands: Vec<serde_json::Value>) {
            *self.commands.lock().expect("commands lock") = Some(commands);
        }

        fn set_skills(&self, skills: Vec<serde_json::Value>) {
            *self.skills.lock().expect("skills lock") = Some(skills);
        }

        fn set_agents(&self, agents: Vec<dto::AgentInfo>) {
            *self.agents_out.lock().expect("agents lock") = Some(agents);
        }

        fn fail_agents(&self) {
            self.agents_fail.store(true, Ordering::SeqCst);
        }

        fn recorded_set_agent_calls(&self) -> Vec<(String, String)> {
            self.set_agent_calls.lock().expect("set_agent lock").clone()
        }

        fn recorded_prompt_bodies(&self) -> Vec<PromptRecord> {
            self.prompt_bodies.lock().expect("prompt lock").clone()
        }

        fn recorded_prompt_skills(&self) -> Vec<Vec<String>> {
            self.prompt_bodies
                .lock()
                .expect("prompt lock")
                .clone()
                .into_iter()
                .map(|record| record.3)
                .collect()
        }

        fn set_prompt_inbox(&self, inbox_id: &str) {
            *self.prompt_inbox.lock().expect("inbox lock") = Some(inbox_id.to_string());
        }

        fn set_inbox_items(&self, items: Vec<&str>) {
            *self.inbox_items.lock().expect("inbox lock") =
                items.into_iter().map(str::to_string).collect();
        }

        fn recorded_cancelled_inboxes(&self) -> Vec<(String, String)> {
            self.cancelled_inboxes.lock().expect("inbox lock").clone()
        }

        fn recorded_command_calls(&self) -> Vec<CommandCallRecord> {
            self.command_calls.lock().expect("command lock").clone()
        }

        fn recorded_compact_calls(&self) -> Vec<String> {
            self.compact_calls.lock().expect("compact lock").clone()
        }

        fn set_shell_output(&self, shell_id: &str, pages: Vec<(String, u64, u64)>) {
            self.shell_pages
                .lock()
                .expect("shell lock")
                .insert(shell_id.to_string(), pages);
        }

        fn recorded_shell_outputs(&self) -> Vec<String> {
            self.shell_output_calls.lock().expect("shell lock").clone()
        }

        fn recorded_listed_directories(&self) -> Vec<(String, String)> {
            self.listed_directories.lock().expect("listed lock").clone()
        }

        fn gate_commands(&self) -> oneshot::Sender<()> {
            let (tx, rx) = oneshot::channel();
            *self.commands_gate.lock().expect("gate lock") = Some(rx);
            tx
        }

        fn install_interrupt_seen(&self) -> oneshot::Receiver<()> {
            let (tx, rx) = oneshot::channel();
            *self.interrupt_seen.lock().expect("interrupt lock") = Some(tx);
            rx
        }

        fn install_permission_seen(&self) -> oneshot::Receiver<()> {
            let (tx, rx) = oneshot::channel();
            *self.permission_seen.lock().expect("permission lock") = Some(tx);
            rx
        }

        fn recorded_replies(&self) -> Vec<(String, String, dto::PermissionReply)> {
            self.permission_replies
                .lock()
                .expect("permission lock")
                .clone()
        }

        fn install_form_reply_seen(&self) -> oneshot::Receiver<()> {
            let (tx, rx) = oneshot::channel();
            *self.form_reply_seen.lock().expect("form lock") = Some(tx);
            rx
        }

        fn recorded_form_replies(&self) -> Vec<FormReplyRecord> {
            self.form_replies.lock().expect("form lock").clone()
        }

        fn recorded_form_cancels(&self) -> Vec<(String, String, Option<String>)> {
            self.form_cancels.lock().expect("form lock").clone()
        }

        fn set_models(&self, models: Vec<dto::ModelInfo>) {
            *self.models.lock().expect("models lock") = Some(models);
        }

        fn set_session(&self, info: dto::SessionInfo) {
            *self.session_out.lock().expect("session lock") = Some(info);
        }

        fn set_session_not_found(&self) {
            self.session_not_found.store(true, Ordering::SeqCst);
        }

        fn recorded_get_session_calls(&self) -> Vec<String> {
            self.get_session_calls
                .lock()
                .expect("get_session lock")
                .clone()
        }

        fn recorded_set_model_calls(&self) -> Vec<(String, dto::ModelRef)> {
            self.set_model_calls.lock().expect("set_model lock").clone()
        }

        fn fail_set_model(&self) {
            self.set_model_fail.store(true, Ordering::SeqCst);
        }

        fn set_fork(&self, info: dto::SessionInfo) {
            *self.fork_out.lock().expect("fork lock") = Some(info);
        }

        fn recorded_forked(&self) -> Vec<String> {
            self.forked.lock().expect("fork lock").clone()
        }

        fn fail_fork(&self) {
            self.fork_fail.store(true, Ordering::SeqCst);
        }

        fn set_running_jobs(&self, jobs: Vec<dto::JobInfo>) {
            *self.running_jobs.lock().expect("jobs lock") = jobs;
        }

        fn set_running_job_sequence(&self, jobs: Vec<Vec<dto::JobInfo>>) {
            *self.running_job_sequence.lock().expect("jobs lock") = jobs.into();
        }

        fn fail_jobs(&self, count: usize) {
            self.job_failures.store(count, Ordering::SeqCst);
        }

        fn recorded_job_list_calls(&self) -> Vec<String> {
            self.job_list_calls.lock().expect("jobs lock").clone()
        }

        fn recorded_cancelled_jobs(&self) -> Vec<String> {
            self.cancelled_jobs.lock().expect("jobs lock").clone()
        }
    }

    impl OpenCodeBackend for MockBackend {
        fn ensure_ready(&self) -> BoxFuture<'_, Result<(), anyhow::Error>> {
            let error = self.ensure_ready_error();
            Box::pin(async move {
                match error {
                    Some(message) => Err(anyhow::anyhow!(message)),
                    None => Ok(()),
                }
            })
        }

        fn create_session(&self, _cwd: &str) -> BoxFuture<'_, Result<String, anyhow::Error>> {
            Box::pin(async { Ok("ses_mock_1".to_string()) })
        }

        fn prompt(
            &self,
            session_id: &str,
            text: &str,
            files: &[dto::PromptFile],
            skills: &[String],
            _resume: Option<bool>,
        ) -> BoxFuture<'_, Result<Option<String>, anyhow::Error>> {
            self.prompt_bodies.lock().expect("prompt lock").push((
                session_id.to_string(),
                text.to_string(),
                files.to_vec(),
                skills.to_vec(),
            ));
            let inbox = self.prompt_inbox.lock().expect("inbox lock").clone();
            let release = self
                .prompt_release
                .lock()
                .expect("prompt release lock")
                .take();
            Box::pin(async move {
                if let Some(release) = release {
                    release.await?;
                }
                Ok(inbox)
            })
        }

        fn command(
            &self,
            session_id: &str,
            name: &str,
            text: &str,
            files: &[dto::PromptFile],
        ) -> BoxFuture<'_, Result<Option<String>, anyhow::Error>> {
            self.command_calls.lock().expect("command lock").push((
                session_id.to_string(),
                name.to_string(),
                text.to_string(),
                files.to_vec(),
            ));
            Box::pin(async { Ok(None) })
        }

        fn compact(
            &self,
            session_id: &str,
        ) -> BoxFuture<'_, Result<Option<String>, anyhow::Error>> {
            self.compact_calls
                .lock()
                .expect("compact lock")
                .push(session_id.to_string());
            Box::pin(async { Ok(None) })
        }

        fn pending_jobs(
            &self,
            session_id: &str,
        ) -> BoxFuture<'_, Result<Vec<dto::JobInfo>, anyhow::Error>> {
            self.job_list_calls
                .lock()
                .expect("jobs lock")
                .push(session_id.to_string());
            if self
                .job_failures
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                return Box::pin(async { Err(anyhow::anyhow!("job lookup failed")) });
            }
            let jobs = self
                .running_job_sequence
                .lock()
                .expect("jobs lock")
                .pop_front()
                .unwrap_or_else(|| self.running_jobs.lock().expect("jobs lock").clone());
            Box::pin(async move { Ok(jobs) })
        }

        fn active_sessions(&self) -> BoxFuture<'_, Result<HashSet<String>, anyhow::Error>> {
            if self
                .session_active_failures
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                return Box::pin(async { Err(anyhow::anyhow!("session active lookup failed")) });
            }
            let active = self.active_sessions.lock().expect("active lock").clone();
            Box::pin(async move { Ok(active) })
        }

        fn inbox_empty(&self, session_id: &str) -> BoxFuture<'_, Result<bool, anyhow::Error>> {
            let pending = self
                .inbox_pending
                .lock()
                .expect("inbox lock")
                .contains(session_id);
            Box::pin(async move { Ok(!pending) })
        }

        fn cancel_inbox_item(
            &self,
            session_id: &str,
            inbox_id: &str,
        ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
            let event = dto::SessionEvent::InboxCancelled(dto::InboxDelivered {
                sessionID: session_id.into(),
                inboxID: inbox_id.into(),
            });
            let _ = self.events_tx.lock().expect("tx lock").send(event);
            Box::pin(async { Ok(()) })
        }

        fn cancel_session_inbox(
            &self,
            session_id: &str,
            local_inbox_id: Option<&str>,
        ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
            let mut items = self.inbox_items.lock().expect("inbox lock").clone();
            if let Some(local) = local_inbox_id {
                items.push(local.to_string());
            }
            let mut cancelled = self.cancelled_inboxes.lock().expect("inbox lock");
            for inbox_id in items {
                cancelled.push((session_id.to_string(), inbox_id));
            }
            Box::pin(async { Ok(()) })
        }

        fn cancel_job(&self, job_id: &str) -> BoxFuture<'_, Result<(), anyhow::Error>> {
            self.cancelled_jobs
                .lock()
                .expect("jobs lock")
                .push(job_id.to_string());
            Box::pin(async { Ok(()) })
        }

        fn shell_output(
            &self,
            shell_id: &str,
            _cwd: &str,
            cursor: Option<u64>,
            _limit: Option<u64>,
        ) -> BoxFuture<'_, Result<crate::opencode::api::ShellOutput, anyhow::Error>> {
            let shell_id = shell_id.to_string();
            let pages = self.shell_pages.lock().expect("shell lock").clone();
            self.shell_output_calls
                .lock()
                .expect("shell lock")
                .push(shell_id.clone());
            Box::pin(async move {
                let pages = pages
                    .get(&shell_id)
                    .ok_or_else(|| anyhow::anyhow!("unknown shell {shell_id}"))?;
                let idx = match cursor {
                    Some(c) => pages
                        .iter()
                        .position(|(_, end, _)| *end > c)
                        .unwrap_or(pages.len().saturating_sub(1)),
                    None => 0,
                };
                if pages.iter().all(|(_, end, _)| Some(*end) <= cursor) {
                    return Ok(crate::opencode::api::ShellOutput {
                        output: String::new(),
                        cursor: cursor.unwrap_or(0),
                        size: pages.last().map(|(_, _, s)| *s).unwrap_or(0),
                        truncated: false,
                    });
                }
                let (data, end, size) = pages[idx].clone();
                Ok(crate::opencode::api::ShellOutput {
                    output: data,
                    cursor: end,
                    size,
                    truncated: false,
                })
            })
        }
        fn interrupt(&self, _session_id: &str) -> BoxFuture<'_, Result<(), anyhow::Error>> {
            let seen = self.interrupt_seen.lock().expect("interrupt lock").take();
            self.interrupted.store(true, Ordering::SeqCst);
            Box::pin(async move {
                if let Some(tx) = seen {
                    let _ = tx.send(());
                }
                Ok(())
            })
        }

        fn messages(
            &self,
            _session_id: &str,
        ) -> BoxFuture<'_, Result<Vec<dto::MessageRecord>, anyhow::Error>> {
            self.messages_called.store(true, Ordering::SeqCst);
            let out = if self.repeat_messages.load(Ordering::SeqCst) {
                self.messages_out
                    .lock()
                    .expect("messages lock")
                    .clone()
                    .unwrap_or_default()
            } else {
                self.messages_out
                    .lock()
                    .expect("messages lock")
                    .take()
                    .unwrap_or_default()
            };
            Box::pin(async move { Ok(out) })
        }

        fn event_stream(
            &self,
            _session_id: &str,
        ) -> BoxFuture<'_, Result<EventStream, anyhow::Error>> {
            let ledger = std::mem::take(&mut *self.pending.lock().expect("pending lock"));
            let tx = self.events_tx.lock().expect("tx lock").clone();
            Box::pin(async move {
                let rx = tx.subscribe();
                let live = futures_util::stream::unfold(rx, |mut rx| async move {
                    loop {
                        match rx.recv().await {
                            Ok(event) => return Some((event, rx)),
                            Err(broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(broadcast::error::RecvError::Closed) => return None,
                        }
                    }
                });
                let stream: EventStream = Box::pin(futures_util::stream::iter(ledger).chain(live));
                Ok(stream)
            })
        }

        fn event_stream_global(
            &self,
            _attached: AttachedSessions,
        ) -> BoxFuture<'_, Result<EventStream, anyhow::Error>> {
            let tx = self.remote_tx.lock().expect("tx lock").clone();
            Box::pin(async move {
                let rx = tx.subscribe();
                let stream = futures_util::stream::unfold(rx, |mut rx| async move {
                    loop {
                        match rx.recv().await {
                            Ok(event) => return Some((event, rx)),
                            Err(broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(broadcast::error::RecvError::Closed) => return None,
                        }
                    }
                });
                let stream: EventStream = Box::pin(stream);
                Ok(stream)
            })
        }

        fn permission_reply(
            &self,
            session_id: &str,
            request_id: &str,
            decision: dto::PermissionReply,
        ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
            self.permission_replies
                .lock()
                .expect("permission lock")
                .push((session_id.to_string(), request_id.to_string(), decision));
            let seen = self.permission_seen.lock().expect("permission lock").take();
            Box::pin(async move {
                if let Some(tx) = seen {
                    let _ = tx.send(());
                }
                Ok(())
            })
        }

        fn form_reply(
            &self,
            session_id: &str,
            form_id: &str,
            req: &dto::FormReplyRequest,
        ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
            self.form_replies.lock().expect("form lock").push((
                session_id.to_string(),
                form_id.to_string(),
                req.answer.clone(),
            ));
            let seen = self.form_reply_seen.lock().expect("form lock").take();
            Box::pin(async move {
                if let Some(tx) = seen {
                    let _ = tx.send(());
                }
                Ok(())
            })
        }

        fn form_cancel(
            &self,
            session_id: &str,
            form_id: &str,
            message: Option<&str>,
        ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
            self.form_cancels.lock().expect("form lock").push((
                session_id.to_string(),
                form_id.to_string(),
                message.map(str::to_string),
            ));
            Box::pin(async move { Ok(()) })
        }

        fn list_models(&self, _directory: &str) -> BoxFuture<'_, Option<Vec<dto::ModelInfo>>> {
            let models = self.models.lock().expect("models lock").clone();
            Box::pin(async move { models })
        }

        fn default_model(&self, _directory: &str) -> BoxFuture<'_, Option<dto::ModelInfo>> {
            let model = self
                .default_model
                .lock()
                .expect("default model lock")
                .clone();
            Box::pin(async move { model })
        }

        fn list_commands(&self, directory: &str) -> BoxFuture<'_, Option<Vec<serde_json::Value>>> {
            let commands = self.commands.lock().expect("commands lock").clone();
            self.listed_directories
                .lock()
                .expect("listed lock")
                .push(("command".to_string(), directory.to_string()));
            let gate = self.commands_gate.lock().expect("gate lock").take();
            Box::pin(async move {
                if let Some(rx) = gate {
                    let _ = tokio::time::timeout(std::time::Duration::from_secs(10), rx).await;
                }
                commands
            })
        }

        fn list_skills(&self, directory: &str) -> BoxFuture<'_, Option<Vec<serde_json::Value>>> {
            let skills = self.skills.lock().expect("skills lock").clone();
            self.listed_directories
                .lock()
                .expect("listed lock")
                .push(("skill".to_string(), directory.to_string()));
            Box::pin(async move { skills })
        }

        fn list_sessions(
            &self,
            directory: Option<&str>,
            cursor: Option<&str>,
        ) -> BoxFuture<'_, Result<(Vec<dto::SessionInfo>, Option<String>), anyhow::Error>> {
            self.list_calls
                .lock()
                .expect("list lock")
                .push((directory.map(str::to_string), cursor.map(str::to_string)));
            let out = self.sessions_out.lock().expect("sessions lock").clone();
            let next = cursor
                .map(str::to_string)
                .or_else(|| Some("next-page-token".into()));
            Box::pin(async move { Ok((out.unwrap_or_default(), next)) })
        }

        fn delete_session(&self, session_id: &str) -> BoxFuture<'_, Result<(), anyhow::Error>> {
            self.deleted
                .lock()
                .expect("deleted lock")
                .push(session_id.to_string());
            Box::pin(async { Ok(()) })
        }

        fn list_children(
            &self,
            parent_id: &str,
        ) -> BoxFuture<'_, Result<Vec<dto::SessionInfo>, anyhow::Error>> {
            self.child_list_calls
                .lock()
                .expect("child list lock")
                .push(parent_id.to_string());
            let out = self.children_out.lock().expect("children lock").clone();
            Box::pin(async move { Ok(out.unwrap_or_default()) })
        }

        fn fork_session(
            &self,
            session_id: &str,
            boundary: Option<dto::ForkBoundary>,
        ) -> BoxFuture<'_, Result<dto::SessionInfo, anyhow::Error>> {
            self.fork_boundaries
                .lock()
                .expect("fork boundaries lock")
                .push(boundary);
            self.forked
                .lock()
                .expect("fork lock")
                .push(session_id.to_string());
            let out = self.fork_out.lock().expect("fork lock").clone();
            let fail = self.fork_fail.load(Ordering::SeqCst);
            Box::pin(async move {
                if fail {
                    Err(anyhow::anyhow!("mock fork failure"))
                } else {
                    out.ok_or_else(|| anyhow::anyhow!("no canned fork result"))
                }
            })
        }

        fn agents(
            &self,
            _directory: &str,
        ) -> BoxFuture<'_, Result<Vec<dto::AgentInfo>, anyhow::Error>> {
            let fail = self.agents_fail.load(Ordering::SeqCst);
            let out = self.agents_out.lock().expect("agents lock").clone();
            Box::pin(async move {
                if fail {
                    Err(anyhow::anyhow!("mock agents fetch failure"))
                } else {
                    Ok(out.unwrap_or_default())
                }
            })
        }

        fn set_agent(
            &self,
            session_id: &str,
            agent: &str,
        ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
            self.set_agent_calls
                .lock()
                .expect("set_agent lock")
                .push((session_id.to_string(), agent.to_string()));
            Box::pin(async { Ok(()) })
        }

        fn view_terminal(
            &self,
            session_id: &str,
            message_id: &str,
        ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
            self.viewed_terminals
                .lock()
                .expect("viewed terminals lock")
                .push((session_id.to_owned(), message_id.to_owned()));
            Box::pin(async { Ok(()) })
        }

        fn get_session(
            &self,
            session_id: &str,
        ) -> BoxFuture<'_, Result<dto::SessionInfo, anyhow::Error>> {
            self.get_session_calls
                .lock()
                .expect("get_session lock")
                .push(session_id.to_string());
            if self.session_not_found.load(Ordering::SeqCst) {
                let path = format!("/session/{session_id}");
                return Box::pin(async move {
                    Err(anyhow::Error::new(crate::opencode::api::ApiError::Http {
                        status: 404,
                        method: "GET".to_string(),
                        path,
                        body: String::new(),
                    }))
                });
            }
            let out = self.session_out.lock().expect("session lock").clone();
            Box::pin(async move {
                out.ok_or_else(|| anyhow::anyhow!("mock get_session not configured"))
            })
        }

        fn set_model(
            &self,
            session_id: &str,
            model: &dto::ModelRef,
        ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
            self.set_model_calls
                .lock()
                .expect("set_model lock")
                .push((session_id.to_string(), model.clone()));
            let fail = self.set_model_fail.load(Ordering::SeqCst);
            Box::pin(async move {
                if fail {
                    Err(anyhow::anyhow!("mock set_model failure"))
                } else {
                    Ok(())
                }
            })
        }
    }

    #[tokio::test]
    async fn protocol_turn_round_trip() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });
        let collected = Arc::new(Mutex::new(Vec::<SessionNotification>::new()));

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .on_receive_notification(
                {
                    let collected = Arc::clone(&collected);
                    async move |notif: SessionNotification, _cx| {
                        collected.lock().expect("collected lock").push(notif);
                        Ok(())
                    }
                },
                on_receive_notification!(),
            )
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let init = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    assert!(init.agent_capabilities.load_session);
                    assert!(init.agent_capabilities.prompt_capabilities.embedded_context);
                    assert!(init.agent_capabilities.prompt_capabilities.image);
                    assert_eq!(
                        init.agent_info.as_ref().map(|i| i.name.as_str()),
                        Some("opencode-acp-bridge")
                    );

                    let ns = cx
                        .send_request(NewSessionRequest::new(fixture_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();
                    assert_eq!(sid.0.as_ref(), "ses_mock_1");

                    const SID: &str = "ses_mock_1";
                    backend.push(dto::SessionEvent::TextStarted(dto::OrdinalRef {
                        sessionID: SID.into(),
                        assistantMessageID: "msg_mock_1".into(),
                        ordinal: Some(0),
                    }));
                    backend.push(dto::SessionEvent::TextDelta(dto::TextDelta {
                        base: dto::OrdinalRef {
                            sessionID: SID.into(),
                            assistantMessageID: "msg_mock_1".into(),
                            ordinal: Some(0),
                        },
                        delta: "hello from the bridge".into(),
                    }));
                    backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                        sessionID: SID.into(),
                    }));

                    let prompt_req = cx
                        .send_request(PromptRequest::new(
                            sid.clone(),
                            vec![ContentBlock::Text(TextContent::new("write a file"))],
                        ))
                        .block_task()
                        .await?;

                    assert_eq!(prompt_req.stop_reason, acp::StopReason::EndTurn);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        let chunks: Vec<&str> = notifications
            .iter()
            .filter_map(|n| match &n.update {
                acp::SessionUpdate::AgentMessageChunk(c) => {
                    let ContentBlock::Text(t) = &c.content else {
                        return None;
                    };
                    Some(t.text.as_str())
                }
                _ => None,
            })
            .collect();
        assert_eq!(chunks, vec!["hello from the bridge"]);
        assert!(
            notifications
                .iter()
                .all(|n| &*n.session_id.0 == "ses_mock_1")
        );
    }

    #[tokio::test]
    async fn turn_waits_for_descendant_jobs_across_resume_cycles() {
        let backend = MockBackend::new();
        backend.set_running_jobs(vec![job("ses_mock_1", "job_review", "running")]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();

                    backend.push(dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));
                    backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));

                    let pending = cx.send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("review this"))],
                    ));
                    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
                    tokio::spawn(async move {
                        let _ = tx.send(pending.block_task().await);
                    });

                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
                    while backend.recorded_job_list_calls().is_empty()
                        && std::time::Instant::now() < deadline
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    assert!(!backend.recorded_job_list_calls().is_empty());
                    assert!(
                        tokio::time::timeout(std::time::Duration::from_millis(100), rx.recv())
                            .await
                            .is_err(),
                        "the prompt must stay open while a descendant job runs"
                    );

                    backend.set_running_jobs(Vec::new());
                    backend.push(dto::SessionEvent::JobUpdated(dto::JobUpdated {
                        info: job("ses_child", "job_review", "completed"),
                    }));
                    backend.push(dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));
                    backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));

                    let response =
                        tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv())
                            .await
                            .expect("the resumed turn did not finish")
                            .expect("prompt result channel closed")
                            .expect("prompt failed");
                    assert_eq!(response.stop_reason, acp::StopReason::EndTurn);
                    assert!(backend.recorded_job_list_calls().len() >= 2);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn completed_job_finishes_idle_turn_without_parent_resume() {
        let backend = MockBackend::new();
        backend.set_running_jobs(vec![job("ses_mock_1", "job_review", "running")]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();

                    backend.push(dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));
                    backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));

                    let pending = cx.send_request(PromptRequest::new(
                        sid,
                        vec![ContentBlock::Text(TextContent::new("review this"))],
                    ));
                    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
                    tokio::spawn(async move {
                        let _ = tx.send(pending.block_task().await);
                    });

                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
                    while backend.recorded_job_list_calls().is_empty()
                        && std::time::Instant::now() < deadline
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    assert!(!backend.recorded_job_list_calls().is_empty());

                    backend.set_running_jobs(Vec::new());
                    backend.push(dto::SessionEvent::JobUpdated(dto::JobUpdated {
                        info: job("ses_mock_1", "job_review", "completed"),
                    }));
                    backend.push(dto::SessionEvent::TextDelta(dto::TextDelta {
                        base: dto::OrdinalRef {
                            sessionID: "ses_mock_1".into(),
                            assistantMessageID: "msg_tail".into(),
                            ordinal: Some(0),
                        },
                        delta: "tail".into(),
                    }));

                    let response =
                        tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv())
                            .await
                            .expect("the completed job did not finish the turn")
                            .expect("prompt result channel closed")
                            .expect("prompt failed");
                    assert_eq!(response.stop_reason, acp::StopReason::EndTurn);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn active_root_and_pending_inbox_block_completion() {
        let backend = MockBackend::new();
        backend
            .active_sessions
            .lock()
            .expect("active lock")
            .insert("ses_mock_1".into());
        backend
            .inbox_pending
            .lock()
            .expect("inbox lock")
            .insert("ses_mock_1".into());
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();
                    backend.push(dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));
                    backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));
                    let pending = cx.send_request(PromptRequest::new(
                        sid,
                        vec![ContentBlock::Text(TextContent::new("quiescence"))],
                    ));
                    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
                    tokio::spawn(async move {
                        let _ = tx.send(pending.block_task().await);
                    });

                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
                    while backend.recorded_job_list_calls().is_empty()
                        && std::time::Instant::now() < deadline
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    assert!(
                        tokio::time::timeout(std::time::Duration::from_millis(100), rx.recv())
                            .await
                            .is_err(),
                        "active root must block completion"
                    );

                    backend
                        .active_sessions
                        .lock()
                        .expect("active lock")
                        .remove("ses_mock_1");
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
                    while backend.recorded_job_list_calls().len() < 2
                        && std::time::Instant::now() < deadline
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    assert!(
                        tokio::time::timeout(std::time::Duration::from_millis(100), rx.recv())
                            .await
                            .is_err(),
                        "pending inbox must block completion"
                    );

                    backend
                        .inbox_pending
                        .lock()
                        .expect("inbox lock")
                        .remove("ses_mock_1");
                    let response =
                        tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv())
                            .await
                            .expect("quiescent turn did not finish")
                            .expect("prompt result channel closed")
                            .expect("prompt failed");
                    assert_eq!(response.stop_reason, acp::StopReason::EndTurn);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn unrelated_session_traffic_does_not_block_completion() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();
                    backend.push(dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));
                    backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));
                    let feeder = tokio::spawn({
                        let backend = Arc::clone(&backend);
                        async move {
                            for _ in 0..30 {
                                backend.push(dto::SessionEvent::TextDelta(dto::TextDelta {
                                    base: dto::OrdinalRef {
                                        sessionID: "ses_other".into(),
                                        assistantMessageID: "msg_other".into(),
                                        ordinal: Some(0),
                                    },
                                    delta: "foreign".into(),
                                }));
                                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                            }
                        }
                    });
                    let response = tokio::time::timeout(
                        std::time::Duration::from_secs(3),
                        cx.send_request(PromptRequest::new(
                            sid,
                            vec![ContentBlock::Text(TextContent::new("quiet"))],
                        ))
                        .block_task(),
                    )
                    .await
                    .expect("foreign traffic blocked completion")
                    .expect("prompt failed");
                    feeder.abort();
                    assert_eq!(response.stop_reason, acp::StopReason::EndTurn);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn transient_job_lookup_failure_keeps_turn_open() {
        let backend = MockBackend::new();
        backend.fail_jobs(4);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();

                    backend.push(dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));
                    backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));
                    let response = cx
                        .send_request(PromptRequest::new(
                            sid,
                            vec![ContentBlock::Text(TextContent::new("retry jobs"))],
                        ))
                        .block_task()
                        .await?;
                    assert_eq!(response.stop_reason, acp::StopReason::EndTurn);
                    assert!(backend.recorded_job_list_calls().len() >= 3);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn load_session_replays_history_before_responding() {
        let backend = MockBackend::new();
        let raw = include_str!("../../tests/fixtures/messages-tool-turn.json");
        let env: dto::MessagesEnvelope = serde_json::from_str(raw).expect("fixture parses");
        let records: Vec<dto::MessageRecord> = env
            .data
            .into_iter()
            .filter(|r| r.kind == "user" || r.kind == "assistant")
            .collect();
        backend.set_messages(records);

        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });
        let collected = Arc::new(Mutex::new(Vec::<SessionNotification>::new()));

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .on_receive_notification(
                {
                    let collected = Arc::clone(&collected);
                    async move |notif: SessionNotification, _cx| {
                        collected.lock().expect("collected lock").push(notif);
                        Ok(())
                    }
                },
                on_receive_notification!(),
            )
            .connect_with(client_side, async move |cx| {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let resp = cx
                    .send_request(LoadSessionRequest::new("ses_mock_1", fixture_cwd()))
                    .block_task()
                    .await?;
                assert!(
                    resp.modes.is_none(),
                    "empty catalog omits the modes payload"
                );
                Ok(())
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        assert!(
            notifications.len() >= 5,
            "user msgs + tool call + updates + final text, got {}",
            notifications.len()
        );
        assert!(matches!(
            &notifications[0].update,
            acp::SessionUpdate::UserMessageChunk(_)
        ));
        assert!(notifications.iter().any(|n| matches!(
            &n.update,
            acp::SessionUpdate::ToolCall(t) if t.tool_call_id.0.as_ref() == "call_9663d4974690464f98d40e7c"
        )));
        assert!(notifications.iter().any(|n| matches!(
            &n.update,
            acp::SessionUpdate::ToolCallUpdate(u) if u.fields.status == Some(acp::ToolCallStatus::Completed)
        )));
        let last = notifications.last().expect("updates present");
        let acp::SessionUpdate::AgentMessageChunk(c) = &last.update else {
            panic!("last replayed update is the final assistant text");
        };
        assert_eq!(
            c.message_id.as_ref().map(|m| &*m.0),
            Some("msg_0fac22cb7001wso3ZZF1AWkVXt")
        );
    }

    fn session_read_request(session_id: &str) -> SessionReadRequest {
        SessionReadRequest {
            session_id: acp::SessionId::from(session_id.to_string()),
            cwd: Some(fixture_cwd().into()),
            replay_from: None,
        }
    }

    fn load_read_fixture(backend: &MockBackend) {
        let raw = include_str!("../../tests/fixtures/messages-tool-turn.json");
        let env: dto::MessagesEnvelope = serde_json::from_str(raw).expect("fixture parses");
        let records: Vec<dto::MessageRecord> = env
            .data
            .into_iter()
            .filter(|r| r.kind == "user" || r.kind == "assistant")
            .collect();
        backend.set_messages(records);
    }

    #[test]
    fn session_read_parses_the_documented_wire_shape() {
        let req: SessionReadRequest = serde_json::from_value(serde_json::json!({
            "sessionId": "ses_wire",
            "replayFrom": {"type": "cursor", "cursorId": "ses_wire/after/msg_1"}
        }))
        .expect("spec-shaped params parse");
        assert_eq!(req.session_id.0.as_ref(), "ses_wire");
        assert_eq!(
            req.replay_from,
            Some(SessionReadOrigin::Cursor {
                cursor_id: "ses_wire/after/msg_1".into()
            })
        );

        let start: SessionReadRequest = serde_json::from_value(serde_json::json!({
            "sessionId": "ses_wire",
            "cwd": fixture_cwd(),
            "replayFrom": {"type": "start"}
        }))
        .expect("start origin parses");
        assert_eq!(start.replay_from, Some(SessionReadOrigin::Start));
        assert_eq!(
            start.cwd.as_deref(),
            Some(std::path::Path::new(fixture_cwd().as_str()))
        );
    }

    #[tokio::test]
    async fn session_read_streams_history_without_attaching() {
        let backend = MockBackend::new();
        load_read_fixture(&backend);
        backend.set_session(
            serde_json::from_value(serde_json::json!({
                "id": "ses_mock_1",
                "location": {"directory": fixture_cwd()}
            }))
            .expect("session info parses"),
        );

        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });
        let collected = Arc::new(Mutex::new(Vec::<SessionNotification>::new()));

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .on_receive_notification(
                {
                    let collected = Arc::clone(&collected);
                    async move |notif: SessionNotification, _cx| {
                        collected.lock().expect("collected lock").push(notif);
                        Ok(())
                    }
                },
                on_receive_notification!(),
            )
            .connect_with(client_side, async move |cx| {
                let init = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let supported = init
                    .meta
                    .as_ref()
                    .and_then(|meta| meta.get("sessionRead"))
                    .and_then(|flag| flag.get("supported"))
                    .and_then(serde_json::Value::as_bool);
                assert_eq!(supported, Some(true), "initialize advertises sessionRead");

                let resp = cx
                    // No cwd: the recorded session location is the fallback.
                    .send_request(SessionReadRequest {
                        cwd: None,
                        ..session_read_request("ses_mock_1")
                    })
                    .block_task()
                    .await
                    .expect("read succeeds");
                assert_eq!(resp, serde_json::json!({}), "empty result marks completion");
                Ok(())
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        assert!(
            notifications.len() >= 5,
            "user msgs + tool call + updates + final text, got {}",
            notifications.len()
        );
        assert!(matches!(
            &notifications[0].update,
            acp::SessionUpdate::UserMessageChunk(_)
        ));
        assert!(notifications.iter().any(|n| matches!(
            &n.update,
            acp::SessionUpdate::ToolCall(t) if t.tool_call_id.0.as_ref() == "call_9663d4974690464f98d40e7c"
        )));
        let sid = acp::SessionId::from("ses_mock_1".to_string());
        assert!(
            !svc.sessions
                .lock()
                .expect("sessions lock")
                .contains_key(&sid),
            "a read must not attach the session for live sync"
        );
    }

    #[tokio::test]
    async fn session_read_rejects_open_sessions_and_bad_params() {
        let backend = MockBackend::new();
        load_read_fixture(&backend);

        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .connect_with(client_side, async move |cx| {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let _ = cx
                    .send_request(LoadSessionRequest::new("ses_mock_1", fixture_cwd()))
                    .block_task()
                    .await?;

                let open_error = cx
                    .send_request(session_read_request("ses_mock_1"))
                    .block_task()
                    .await
                    .expect_err("an open session must be rejected");
                assert_eq!(
                    open_error.code,
                    agent_client_protocol::ErrorCode::INVALID_REQUEST
                );
                assert_eq!(
                    open_error.data.as_ref().and_then(|data| data.get("reason")),
                    Some(&serde_json::json!("session_already_open"))
                );

                let relative = SessionReadRequest {
                    cwd: Some("relative/dir".into()),
                    ..session_read_request("ses_mock_2")
                };
                let cwd_error = cx
                    .send_request(relative)
                    .block_task()
                    .await
                    .expect_err("relative cwd must be rejected");
                assert_eq!(
                    cwd_error.code,
                    agent_client_protocol::ErrorCode::INVALID_PARAMS
                );

                let cursor = SessionReadRequest {
                    replay_from: Some(SessionReadOrigin::Cursor {
                        cursor_id: "ses_mock_2/after/msg_1".into(),
                    }),
                    ..session_read_request("ses_mock_2")
                };
                let cursor_error = cx
                    .send_request(cursor)
                    .block_task()
                    .await
                    .expect_err("cursor origins are not issued by this bridge");
                assert_eq!(
                    cursor_error.code,
                    agent_client_protocol::ErrorCode::INVALID_PARAMS
                );
                assert_eq!(
                    cursor_error
                        .data
                        .as_ref()
                        .and_then(|data| data.get("reason")),
                    Some(&serde_json::json!("invalid_cursor"))
                );
                Ok(())
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn session_read_unknown_session_reports_not_found() {
        let backend = MockBackend::new();
        backend.set_session_not_found();

        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .connect_with(client_side, async move |cx| {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let error = cx
                    .send_request(session_read_request("ses_missing"))
                    .block_task()
                    .await
                    .expect_err("unknown sessions report not-found");
                assert_eq!(
                    error.code,
                    agent_client_protocol::ErrorCode::RESOURCE_NOT_FOUND
                );
                Ok(())
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn session_read_rejects_subagent_child() {
        let backend = MockBackend::new();
        backend.set_session(
            serde_json::from_value(serde_json::json!({
                "id": "ses_child",
                "parentID": "ses_parent"
            }))
            .expect("session info parses"),
        );

        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .connect_with(client_side, async move |cx| {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let error = cx
                    .send_request(session_read_request("ses_child"))
                    .block_task()
                    .await
                    .expect_err("child sessions are read through their parent");
                assert_eq!(error.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
                Ok(())
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn cancel_maps_to_interrupt_and_cancelled_response() {
        let backend = MockBackend::new();
        let interrupt_seen = backend.install_interrupt_seen();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .connect_with(client_side, async move |cx| {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();

                let prompt = cx.send_request(PromptRequest::new(
                    sid.clone(),
                    vec![ContentBlock::Text(TextContent::new("do something"))],
                ));

                cx.send_notification(CancelNotification::new(sid.clone()))?;

                let _ = tokio::time::timeout(std::time::Duration::from_secs(5), interrupt_seen)
                    .await
                    .expect("cancel handler must trigger backend.interrupt");
                assert!(
                    backend.interrupted.load(Ordering::SeqCst),
                    "backend interrupt must have been called"
                );

                backend.push(dto::SessionEvent::TextDelta(dto::TextDelta {
                    base: dto::OrdinalRef {
                        sessionID: "ses_mock_1".into(),
                        assistantMessageID: "msg_mock_1".into(),
                        ordinal: Some(0),
                    },
                    delta: "never rendered".into(),
                }));
                backend.push(dto::SessionEvent::ExecutionInterrupted(dto::SessionRef {
                    sessionID: "ses_mock_1".into(),
                }));

                let resp = prompt.block_task().await?;
                assert_eq!(resp.stop_reason, acp::StopReason::Cancelled);
                Ok(())
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn cancel_latch_does_not_poison_the_next_turn() {
        async fn wait_for_prompts(backend: &MockBackend, n: usize) {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
            while backend.recorded_prompt_bodies().len() < n && std::time::Instant::now() < deadline
            {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }

        let backend = MockBackend::new();
        let svc = Arc::new(
            AgentService::new(Arc::clone(&backend) as Arc<dyn OpenCodeBackend>)
                .with_drain_window(std::time::Duration::from_millis(50)),
        );
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let prompts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stops: Arc<std::sync::Mutex<Vec<acp::StopReason>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));

        let interrupt_seen = backend.install_interrupt_seen();
        let run = {
            let prompts = Arc::clone(&prompts);
            let stops = Arc::clone(&stops);
            Client
                .v1()
                .name("acp-test-client")
                .connect_with(client_side, async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();

                    let p1 = cx.send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("turn one"))],
                    ));
                    wait_for_prompts(&backend, 1).await;
                    cx.send_notification(CancelNotification::new(sid.clone()))?;
                    let _ = tokio::time::timeout(std::time::Duration::from_secs(5), interrupt_seen)
                        .await;
                    backend.push(step_ended("ses_mock_1", "msg_cancel", None));
                    let r1 = p1.block_task().await?;

                    let p2 = cx.send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("turn two"))],
                    ));
                    wait_for_prompts(&backend, 2).await;
                    backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));
                    let r2 = p2.block_task().await?;

                    stops
                        .lock()
                        .expect("stops lock")
                        .extend([r1.stop_reason, r2.stop_reason]);
                    prompts.store(
                        backend.recorded_prompt_bodies().len(),
                        std::sync::atomic::Ordering::SeqCst,
                    );
                    Ok(())
                })
        };

        let outcome = tokio::time::timeout(std::time::Duration::from_secs(20), run).await;
        agent_task.abort();
        outcome
            .expect("client run timed out — the turn loop never finished")
            .expect("client run ok");
        let recorded = prompts.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            recorded, 2,
            "the prompt after a cancelled turn must reach the backend — a leaked cancel \
             latch answered it Cancelled locally ({recorded} prompt(s) sent)"
        );
        let stops = stops.lock().expect("stops lock").clone();
        assert_eq!(stops[0], acp::StopReason::Cancelled);
        assert_eq!(stops[1], acp::StopReason::EndTurn);
    }

    #[tokio::test]
    async fn cancel_stops_running_descendant_jobs() {
        let backend = MockBackend::new();
        backend.set_running_job_sequence(vec![
            Vec::new(),
            vec![job("ses_mock_1", "job_review", "running")],
            Vec::new(),
        ]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let interrupt_seen = backend.install_interrupt_seen();
        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();

                    let pending = cx.send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("cancel this"))],
                    ));
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
                    while backend.recorded_prompt_bodies().is_empty()
                        && std::time::Instant::now() < deadline
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    assert!(!backend.recorded_prompt_bodies().is_empty());

                    cx.send_notification(CancelNotification::new(sid))?;
                    tokio::time::timeout(std::time::Duration::from_secs(3), interrupt_seen)
                        .await
                        .expect("interrupt was not called")
                        .expect("interrupt signal dropped");
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
                    while backend.recorded_cancelled_jobs().is_empty()
                        && std::time::Instant::now() < deadline
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    assert_eq!(backend.recorded_cancelled_jobs(), vec!["job_review"]);

                    backend.push(dto::SessionEvent::ExecutionInterrupted(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));
                    let response = pending.block_task().await?;
                    assert_eq!(response.stop_reason, acp::StopReason::Cancelled);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn cancel_uses_observed_jobs_when_lookup_fails() {
        let backend = MockBackend::new();
        backend.fail_jobs(100);
        let svc = Arc::new(
            AgentService::new(Arc::clone(&backend) as Arc<dyn OpenCodeBackend>)
                .with_drain_window(std::time::Duration::from_millis(500)),
        );
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();
                    backend.push(dto::SessionEvent::JobUpdated(dto::JobUpdated {
                        info: job("ses_other", "job_foreign", "running"),
                    }));
                    backend.push(dto::SessionEvent::JobUpdated(dto::JobUpdated {
                        info: job("ses_mock_1", "job_observed", "running"),
                    }));
                    let pending = cx.send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("cancel observed job"))],
                    ));
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
                    while backend.recorded_prompt_bodies().is_empty()
                        && std::time::Instant::now() < deadline
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    cx.send_notification(CancelNotification::new(sid))?;
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
                    while backend.recorded_cancelled_jobs().is_empty()
                        && std::time::Instant::now() < deadline
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    assert_eq!(backend.recorded_cancelled_jobs(), vec!["job_observed"]);
                    backend.push(dto::SessionEvent::ExecutionInterrupted(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));
                    let response = pending.block_task().await?;
                    assert_eq!(response.stop_reason, acp::StopReason::Cancelled);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn cancel_during_job_poll_returns_cancelled() {
        let backend = MockBackend::new();
        backend.set_running_jobs(vec![job("ses_mock_1", "job_poll", "running")]);
        let svc = Arc::new(
            AgentService::new(Arc::clone(&backend) as Arc<dyn OpenCodeBackend>)
                .with_drain_window(std::time::Duration::from_millis(200)),
        );
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();
                    backend.push(dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));
                    backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));
                    let pending = cx.send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("cancel poll"))],
                    ));
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
                    while backend.recorded_job_list_calls().is_empty()
                        && std::time::Instant::now() < deadline
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    assert!(!backend.recorded_job_list_calls().is_empty());
                    cx.send_notification(CancelNotification::new(sid))?;
                    backend.push(dto::SessionEvent::ExecutionInterrupted(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));
                    let response = pending.block_task().await?;
                    assert_eq!(response.stop_reason, acp::StopReason::Cancelled);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn cancel_removes_undelivered_prompt() {
        let backend = MockBackend::new();
        backend.set_prompt_inbox("inbox_pending");
        backend.set_inbox_items(vec!["inbox_extra"]);
        let svc = Arc::new(
            AgentService::new(Arc::clone(&backend) as Arc<dyn OpenCodeBackend>)
                .with_drain_window(std::time::Duration::from_millis(200)),
        );
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();
                    let pending = cx.send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("queued"))],
                    ));
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
                    while backend.recorded_prompt_bodies().is_empty()
                        && std::time::Instant::now() < deadline
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    cx.send_notification(CancelNotification::new(sid))?;
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
                    while backend.recorded_cancelled_inboxes().is_empty()
                        && std::time::Instant::now() < deadline
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    let cancelled = backend.recorded_cancelled_inboxes();
                    assert_eq!(cancelled.len(), 2);
                    assert!(cancelled.contains(&("ses_mock_1".into(), "inbox_pending".into())));
                    assert!(cancelled.contains(&("ses_mock_1".into(), "inbox_extra".into())));
                    backend.push(dto::SessionEvent::ExecutionInterrupted(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));
                    let response = pending.block_task().await?;
                    assert_eq!(response.stop_reason, acp::StopReason::Cancelled);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn new_session_rejects_relative_cwd() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .connect_with(client_side, async move |cx| {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let resp = cx
                    .send_request(NewSessionRequest::new("relative/dir"))
                    .block_task()
                    .await
                    .expect_err("relative cwd must be rejected");
                assert_eq!(resp.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
                Ok(())
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
    }

    fn asked_frame(id: &str, call_id: &str, resource: &str) -> dto::SessionEvent {
        dto::SessionEvent::PermissionAsked(dto::PermissionAsked {
            id: id.into(),
            sessionID: "ses_mock_1".into(),
            action: "shell".into(),
            resources: vec![resource.into()],
            save: None,
            metadata: None,
            source: Some(dto::PermissionSource {
                kind: Some("tool".into()),
                messageID: Some("msg_mock_1".into()),
                id: call_id.into(),
            }),
        })
    }

    #[derive(Clone)]
    enum ClientReply {
        Outcome(acp::RequestPermissionOutcome),
        HandlerError,
    }

    #[tokio::test]
    async fn permission_asked_forwards_decisions() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let responses = Arc::new(Mutex::new(std::collections::VecDeque::from([
            ClientReply::Outcome(acp::RequestPermissionOutcome::Selected(
                acp::SelectedPermissionOutcome::new("once"),
            )),
            ClientReply::Outcome(acp::RequestPermissionOutcome::Selected(
                acp::SelectedPermissionOutcome::new("always"),
            )),
        ])));
        let seen_requests = Arc::new(Mutex::new(Vec::new()));
        let reply_seen = backend.install_permission_seen();

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .on_receive_request(
                {
                    let seen_requests = Arc::clone(&seen_requests);
                    let responses = Arc::clone(&responses);
                    async move |req: acp::RequestPermissionRequest,
                                responder: Responder<acp::RequestPermissionResponse>,
                                _cx: ConnectionTo<Agent>| {
                        seen_requests.lock().expect("requests lock").push(req);
                        match responses.lock().expect("responses lock").pop_front() {
                            Some(ClientReply::Outcome(outcome)) => {
                                responder.respond(acp::RequestPermissionResponse::new(outcome))
                            }
                            Some(ClientReply::HandlerError) => Err(AcpError::internal_error()),
                            None => panic!("permission request with no queued client reply"),
                        }
                    }
                },
                on_receive_request!(),
            )
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(fixture_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();

                    backend.push(dto::SessionEvent::ToolInputEnded(dto::ToolInputEnded {
                        base: dto::ToolRef {
                            sessionID: "ses_mock_1".into(),
                            assistantMessageID: "msg_mock_1".into(),
                            id: "call_42b2e3814e6a4745a9d2aa1e".into(),
                        },
                        text: r#"{"command": "echo hi"}"#.into(),
                    }));
                    backend.push(dto::SessionEvent::ToolCalled(dto::ToolCalled {
                        base: dto::ToolRef {
                            sessionID: "ses_mock_1".into(),
                            assistantMessageID: "msg_mock_1".into(),
                            id: "call_42b2e3814e6a4745a9d2aa1e".into(),
                        },
                        input: serde_json::json!({"command": "echo hi", "description": "greet"}),
                        executed: None,
                    }));
                    backend.push(asked_frame(
                        "per_0fb5ca336001m94Lbqk9xdVFcC",
                        "call_42b2e3814e6a4745a9d2aa1e",
                        "echo hi",
                    ));
                    backend.push(dto::SessionEvent::ToolInputEnded(dto::ToolInputEnded {
                        base: dto::ToolRef {
                            sessionID: "ses_mock_1".into(),
                            assistantMessageID: "msg_mock_1".into(),
                            id: "call_2".into(),
                        },
                        text: r#"{"command": "echo bye"}"#.into(),
                    }));
                    backend.push(dto::SessionEvent::PermissionAsked(dto::PermissionAsked {
                        id: "per_2".into(),
                        sessionID: "ses_mock_1".into(),
                        action: "shell".into(),
                        resources: vec!["echo bye".into()],
                        save: None,
                        metadata: Some(
                            serde_json::json!({"confirm": true})
                                .as_object()
                                .unwrap()
                                .clone(),
                        ),
                        source: Some(dto::PermissionSource {
                            kind: Some("tool".into()),
                            messageID: Some("msg_mock_1".into()),
                            id: "call_2".into(),
                        }),
                    }));
                    backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));

                    let prompt_req = cx
                        .send_request(PromptRequest::new(
                            sid.clone(),
                            vec![ContentBlock::Text(TextContent::new("run echo"))],
                        ))
                        .block_task()
                        .await?;
                    assert_eq!(prompt_req.stop_reason, acp::StopReason::EndTurn);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");

        assert_eq!(
            backend.recorded_replies(),
            vec![
                (
                    "ses_mock_1".to_string(),
                    "per_0fb5ca336001m94Lbqk9xdVFcC".to_string(),
                    dto::PermissionReply::Once
                ),
                (
                    "ses_mock_1".to_string(),
                    "per_2".to_string(),
                    dto::PermissionReply::Always
                ),
            ]
        );

        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), reply_seen)
            .await
            .expect("permission replies must reach the backend");

        let requests = seen_requests.lock().expect("requests lock");
        assert_eq!(requests.len(), 2, "one requestPermission per ask");
        let options = &requests[0].options;
        assert_eq!(options.len(), 3);
        assert_eq!(options[0].option_id.0.as_ref(), "once");
        assert_eq!(options[0].name, "Allow once");
        assert_eq!(options[0].kind, acp::PermissionOptionKind::AllowOnce);
        assert_eq!(options[1].option_id.0.as_ref(), "always");
        assert_eq!(options[1].name, "Always allow");
        assert_eq!(options[1].kind, acp::PermissionOptionKind::AllowAlways);
        assert_eq!(options[2].option_id.0.as_ref(), "reject");
        assert_eq!(options[2].name, "Reject");
        assert_eq!(options[2].kind, acp::PermissionOptionKind::RejectOnce);

        let tc = &requests[0].tool_call;
        assert_eq!(tc.tool_call_id.0.as_ref(), "call_42b2e3814e6a4745a9d2aa1e");
        assert_eq!(tc.fields.title.as_deref(), Some("shell: echo hi"));
        assert_eq!(tc.fields.status, Some(acp::ToolCallStatus::Pending));
        assert_eq!(
            tc.fields.raw_input,
            Some(serde_json::json!({ "command": "echo hi", "description": "greet" }))
        );
        let locations = tc.fields.locations.as_ref().expect("locations set");
        assert_eq!(locations.len(), 1);
        assert_eq!(locations[0].path.to_string_lossy(), fixture_cwd());
        let tc2 = &requests[1].tool_call;
        assert_eq!(tc2.tool_call_id.0.as_ref(), "call_2");
        assert_eq!(tc2.fields.title.as_deref(), Some("shell: echo bye"));
        assert_eq!(
            tc2.fields.raw_input,
            Some(serde_json::json!({ "confirm": true, "command": "echo bye" }))
        );
    }

    #[tokio::test]
    async fn permission_cancelled_or_dismissed_rejects() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let responses = Arc::new(Mutex::new(std::collections::VecDeque::from([
            ClientReply::Outcome(acp::RequestPermissionOutcome::Cancelled),
            ClientReply::HandlerError,
        ])));
        let seen_requests = Arc::new(Mutex::new(Vec::new()));

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .on_receive_request(
                {
                    let seen_requests = Arc::clone(&seen_requests);
                    let responses = Arc::clone(&responses);
                    async move |req: acp::RequestPermissionRequest,
                                responder: Responder<acp::RequestPermissionResponse>,
                                _cx: ConnectionTo<Agent>| {
                        seen_requests.lock().expect("requests lock").push(req);
                        match responses.lock().expect("responses lock").pop_front() {
                            Some(ClientReply::Outcome(outcome)) => {
                                responder.respond(acp::RequestPermissionResponse::new(outcome))
                            }
                            Some(ClientReply::HandlerError) => Err(AcpError::internal_error()),
                            None => panic!("permission request with no queued client reply"),
                        }
                    }
                },
                on_receive_request!(),
            )
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();

                    backend.push(asked_frame("per_c1", "call_c1", "rm -rf /"));
                    backend.push(asked_frame("per_c2", "call_c2", "sudo rm -rf /"));
                    backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));

                    let prompt_req = cx
                        .send_request(PromptRequest::new(
                            sid.clone(),
                            vec![ContentBlock::Text(TextContent::new("run commands"))],
                        ))
                        .block_task()
                        .await?;
                    assert_eq!(prompt_req.stop_reason, acp::StopReason::EndTurn);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");

        assert_eq!(
            backend.recorded_replies(),
            vec![
                (
                    "ses_mock_1".to_string(),
                    "per_c1".to_string(),
                    dto::PermissionReply::Reject
                ),
                (
                    "ses_mock_1".to_string(),
                    "per_c2".to_string(),
                    dto::PermissionReply::Reject
                ),
            ]
        );
    }

    #[tokio::test]
    async fn permission_replied_echo_is_ignored() {
        // The server echoes our own replies as `permission.replied`; the turn
        // must not treat it as anything (no requestPermission to the client).
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });
        let seen_requests = Arc::new(Mutex::new(Vec::new()));
        let responses = Arc::new(Mutex::new(std::collections::VecDeque::new()));

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .on_receive_request(
                {
                    let seen_requests = Arc::clone(&seen_requests);
                    let responses = Arc::clone(&responses);
                    async move |req: acp::RequestPermissionRequest,
                                responder: Responder<acp::RequestPermissionResponse>,
                                _cx: ConnectionTo<Agent>| {
                        seen_requests.lock().expect("requests lock").push(req);
                        match responses.lock().expect("responses lock").pop_front() {
                            Some(ClientReply::Outcome(outcome)) => {
                                responder.respond(acp::RequestPermissionResponse::new(outcome))
                            }
                            Some(ClientReply::HandlerError) => Err(AcpError::internal_error()),
                            None => panic!("permission request with no queued client reply"),
                        }
                    }
                },
                on_receive_request!(),
            )
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let _ = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;

                    backend.push(dto::SessionEvent::PermissionReplied(
                        dto::PermissionReplied {
                            sessionID: "ses_mock_1".into(),
                            requestID: "per_ignored".into(),
                            reply: Some("once".into()),
                        },
                    ));
                    backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));

                    let prompt_req = cx
                        .send_request(PromptRequest::new(
                            "ses_mock_1",
                            vec![ContentBlock::Text(TextContent::new("hi"))],
                        ))
                        .block_task()
                        .await?;
                    assert_eq!(prompt_req.stop_reason, acp::StopReason::EndTurn);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
        assert!(
            seen_requests.lock().expect("requests lock").is_empty(),
            "no client request for the echo"
        );
        assert!(
            backend.recorded_replies().is_empty(),
            "no reply forwarded for the echo"
        );
    }

    #[tokio::test]
    async fn execution_interrupted_stops_with_cancelled() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let _ = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    backend.push(dto::SessionEvent::ExecutionInterrupted(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));
                    let prompt_req = cx
                        .send_request(PromptRequest::new(
                            "ses_mock_1",
                            vec![ContentBlock::Text(TextContent::new("run"))],
                        ))
                        .block_task()
                        .await?;
                    assert_eq!(prompt_req.stop_reason, acp::StopReason::Cancelled);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn provider_auth_failure_surfaces_auth_required_error() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let _ = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    backend.push(dto::SessionEvent::ExecutionFailed(dto::ExecutionFailed {
                        session: dto::SessionRef {
                            sessionID: "ses_mock_1".into(),
                        },
                        error: dto::StructuredError {
                            kind: Some("provider.auth".into()),
                            message: Some("provider astra is not authenticated".into()),
                        },
                    }));
                    let resp = cx
                        .send_request(PromptRequest::new(
                            "ses_mock_1",
                            vec![ContentBlock::Text(TextContent::new("run"))],
                        ))
                        .block_task()
                        .await
                        .expect_err("provider.auth must fail the request");
                    assert_eq!(
                        resp.code,
                        agent_client_protocol::ErrorCode::AUTH_REQUIRED,
                        "official authRequired code -32000"
                    );
                    assert_eq!(
                        resp.data.as_ref().and_then(|d| d.get("message")),
                        Some(&serde_json::json!("provider astra is not authenticated"))
                    );
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn content_filter_failure_stops_with_refusal() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let _ = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    backend.push(dto::SessionEvent::ExecutionFailed(dto::ExecutionFailed {
                        session: dto::SessionRef {
                            sessionID: "ses_mock_1".into(),
                        },
                        error: dto::StructuredError {
                            kind: Some("content-filter".into()),
                            message: Some("blocked by content policy".into()),
                        },
                    }));
                    let prompt_req = cx
                        .send_request(PromptRequest::new(
                            "ses_mock_1",
                            vec![ContentBlock::Text(TextContent::new("run"))],
                        ))
                        .block_task()
                        .await?;
                    assert_eq!(prompt_req.stop_reason, acp::StopReason::Refusal);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
    }

    fn child_created(parent: &str) -> dto::SessionEvent {
        dto::SessionEvent::SessionCreated(dto::SessionCreated {
            sessionID: Some("ses_child_1".into()),
            slug: None,
            version: None,
            projectID: None,
            location: None,
            subpath: None,
            parentID: Some(parent.into()),
            title: Some("List the repo".into()),
        })
    }

    fn child_tool_started(id: &str) -> dto::SessionEvent {
        dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: dto::ToolRef {
                sessionID: "ses_child_1".into(),
                assistantMessageID: "msg_c1".into(),
                id: id.into(),
            },
            name: "grep".into(),
        })
    }

    #[tokio::test]
    async fn dispatch_time_spawner_success_keeps_card_running_until_child_ends() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, collected, cx| async move {
                let _ = cx
                    .send_request(
                        InitializeRequest::new(ProtocolVersion::V1).client_capabilities(
                            ClientCapabilities::new()
                                .subagents(acp::SubagentCapabilities::new()),
                        ),
                    )
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let parent = ns.session_id.0.as_ref().to_string();

                let prompt_task = cx
                    .send_request(PromptRequest::new(
                        ns.session_id.clone(),
                        vec![ContentBlock::Text(TextContent::new("use the subagent"))],
                    ))
                    .block_task();

                backend.push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                    base: dto::ToolRef {
                        sessionID: parent.clone(),
                        assistantMessageID: "msg_p1".into(),
                        id: "call_task_1".into(),
                    },
                    name: "subagent".into(),
                }));
                backend.push(dto::SessionEvent::ToolInputEnded(dto::ToolInputEnded {
                    base: dto::ToolRef {
                        sessionID: parent.clone(),
                        assistantMessageID: "msg_p1".into(),
                        id: "call_task_1".into(),
                    },
                    text: "{\"agent\": \"explorer\", \"description\": \"List the repo\", \"prompt\": \"go\"}"
                        .to_string(),
                }));
                backend.push(dto::SessionEvent::ToolCalled(dto::ToolCalled {
                    base: dto::ToolRef {
                        sessionID: parent.clone(),
                        assistantMessageID: "msg_p1".into(),
                        id: "call_task_1".into(),
                    },
                    input: serde_json::json!({"agent": "explorer", "description": "List the repo", "prompt": "go"}),
                    executed: Some(false),
                }));
                backend.push(child_created(&parent));
                backend.push(dto::SessionEvent::ToolProgress(dto::ToolProgress {
                    base: dto::ToolRef {
                        sessionID: parent.clone(),
                        assistantMessageID: "msg_p1".into(),
                        id: "call_task_1".into(),
                    },
                    metadata: Some(dto::ToolProgressMeta {
                        sessionID: Some("ses_child_1".into()),
                        status: Some("running".into()),
                        shellID: None,
                    }),
                }));
                backend.push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                    base: dto::ToolRef {
                        sessionID: parent.clone(),
                        assistantMessageID: "msg_p1".into(),
                        id: "call_task_1".into(),
                    },
                    content: Some(vec![dto::ToolContent::Text {
                        text: "dispatched".into(),
                    }]),
                    metadata: None,
                    executed: None,
                }));
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: parent.clone(),
                }));

                backend.push(dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                    inboxID: "msg_in_child".into(),
                    sessionID: Some("ses_child_1".into()),
                    item: Some(dto::InboxEventItem {
                        kind: Some("user".into()),
                        payload: Some(dto::InboxPayload {
                            text: Some("You are a subagent spawned by another session.\ngo".into()),
                            files: None,
                        }),
                    }),
                }));
                backend.push(child_tool_started("call_c1"));
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_child_1".into(),
                }));
                wait_for(&collected, |n| {
                    n.iter().any(|x| {
                        matches!(&x.update, acp::SessionUpdate::UserMessageChunk(c)
                            if c.message_id.as_ref().map(|m| m.0.as_ref()) == Some("msg_in_child"))
                    })
                })
                .await;
                let stop = prompt_task.await?;
                assert_eq!(stop.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        let child_end_idx = notifications
            .iter()
            .position(|n| {
                matches!(&n.update, acp::SessionUpdate::UserMessageChunk(c)
                    if c.message_id.as_ref().map(|m| m.0.as_ref()) == Some("msg_in_child"))
            })
            .expect("child traffic exists");
        let premature = notifications[..child_end_idx]
            .iter()
            .any(|n| match &n.update {
                acp::SessionUpdate::ToolCallUpdate(u)
                    if u.tool_call_id.0.as_ref() == "call_task_1"
                        && u.fields.status == Some(acp::ToolCallStatus::Completed) =>
                {
                    true
                }
                acp::SessionUpdate::SubagentUpdate(u)
                    if u.session_id.0.as_ref() == "ses_child_1"
                        && matches!(
                            &u.state,
                            agent_client_protocol::schema::MaybeUndefined::Value(
                                acp::StateUpdate::Idle(_)
                            )
                        ) =>
                {
                    true
                }
                _ => false,
            });
        assert!(
            !premature,
            "the card must not settle while the child job is still running"
        );
        let settled_idx = notifications[child_end_idx..]
            .iter()
            .position(|n| {
                matches!(
                    &n.update,
                    acp::SessionUpdate::ToolCallUpdate(u)
                        if u.tool_call_id.0.as_ref() == "call_task_1"
                            && u.fields.status == Some(acp::ToolCallStatus::Completed)
                )
            })
            .map(|i| child_end_idx + i)
            .expect("the card settles completed after the child ends");
        assert!(
            notifications[child_end_idx..=settled_idx].iter().any(|n| matches!(
                &n.update,
                acp::SessionUpdate::SubagentUpdate(u)
                    if u.session_id.0.as_ref() == "ses_child_1"
                        && matches!(&u.state, agent_client_protocol::schema::MaybeUndefined::Value(acp::StateUpdate::Idle(_)))
            )),
            "the idle state accompanies the settled card"
        );
    }

    #[tokio::test]
    async fn background_listener_settles_a_card_after_the_parent_turn_ended() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, collected, cx| async move {
                let _ = cx
                    .send_request(
                        InitializeRequest::new(ProtocolVersion::V1).client_capabilities(
                            ClientCapabilities::new()
                                .subagents(acp::SubagentCapabilities::new()),
                        ),
                    )
                    .block_task()
                    .await?;
                wait_for_listener(&backend).await;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let parent = ns.session_id.0.as_ref().to_string();

                backend.push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                    base: dto::ToolRef {
                        sessionID: parent.clone(),
                        assistantMessageID: "msg_p1".into(),
                        id: "call_task_1".into(),
                    },
                    name: "subagent".into(),
                }));
                backend.push(dto::SessionEvent::ToolInputEnded(dto::ToolInputEnded {
                    base: dto::ToolRef {
                        sessionID: parent.clone(),
                        assistantMessageID: "msg_p1".into(),
                        id: "call_task_1".into(),
                    },
                    text: "{\"agent\": \"explorer\", \"description\": \"List the repo\", \"prompt\": \"go\"}"
                        .to_string(),
                }));
                backend.push(dto::SessionEvent::ToolCalled(dto::ToolCalled {
                    base: dto::ToolRef {
                        sessionID: parent.clone(),
                        assistantMessageID: "msg_p1".into(),
                        id: "call_task_1".into(),
                    },
                    input: serde_json::json!({"agent": "explorer", "description": "List the repo", "prompt": "go"}),
                    executed: Some(false),
                }));
                backend.push(child_created(&parent));
                backend.push(dto::SessionEvent::ToolProgress(dto::ToolProgress {
                    base: dto::ToolRef {
                        sessionID: parent.clone(),
                        assistantMessageID: "msg_p1".into(),
                        id: "call_task_1".into(),
                    },
                    metadata: Some(dto::ToolProgressMeta {
                        sessionID: Some("ses_child_1".into()),
                        status: Some("running".into()),
                        shellID: None,
                    }),
                }));
                backend.push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                    base: dto::ToolRef {
                        sessionID: parent.clone(),
                        assistantMessageID: "msg_p1".into(),
                        id: "call_task_1".into(),
                    },
                    content: Some(vec![dto::ToolContent::Text {
                        text: "dispatched".into(),
                    }]),
                    metadata: None,
                    executed: None,
                }));
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: parent.clone(),
                }));

                let resp = cx
                    .send_request(PromptRequest::new(
                        ns.session_id.clone(),
                        vec![ContentBlock::Text(TextContent::new("use the subagent"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(resp.stop_reason, acp::StopReason::EndTurn);
                assert!(
                    !collected.lock().expect("collected lock").iter().any(|n| matches!(
                        &n.update,
                        acp::SessionUpdate::ToolCallUpdate(u)
                            if u.tool_call_id.0.as_ref() == "call_task_1"
                                && u.fields.status == Some(acp::ToolCallStatus::Completed)
                    )),
                    "the dispatch-time terminal must not settle the card"
                );

                backend.remote_push(child_created(&parent));
                backend.remote_push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_child_1".into(),
                }));
                wait_for(&collected, |n| {
                    n.iter().any(|x| {
                        matches!(
                            &x.update,
                            acp::SessionUpdate::ToolCallUpdate(u)
                                if u.tool_call_id.0.as_ref() == "call_task_1"
                                    && u.fields.status == Some(acp::ToolCallStatus::Completed)
                        )
                    })
                })
                .await;
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        let settle_idx = notifications
            .iter()
            .position(|n| {
                matches!(
                    &n.update,
                    acp::SessionUpdate::ToolCallUpdate(u)
                        if u.tool_call_id.0.as_ref() == "call_task_1"
                            && u.fields.status == Some(acp::ToolCallStatus::Completed)
                )
            })
            .expect("the listener settles the card");
        let acp::SessionUpdate::ToolCallUpdate(settle) = &notifications[settle_idx].update else {
            unreachable!()
        };
        let info = settle.meta.as_ref().expect("settled meta")["subagent_session_info"]
            .as_object()
            .expect("subagent meta object");
        assert_eq!(info["session_id"], serde_json::json!("ses_child_1"));
        assert_eq!(
            info["message_end_index"],
            serde_json::json!(0),
            "no child traffic streamed — the closed slice degenerates to the start index"
        );
        assert!(
            notifications[..settle_idx].iter().any(|n| matches!(
                &n.update,
                acp::SessionUpdate::SubagentUpdate(u)
                    if u.session_id.0.as_ref() == "ses_child_1"
                        && matches!(&u.state, agent_client_protocol::schema::MaybeUndefined::Value(acp::StateUpdate::Idle(_)))
            )),
            "the idle state precedes the settled card"
        );
    }

    fn make_git_repo(tag: &str) -> (crate::git_add::tempdir_guard::TempDir, std::path::PathBuf) {
        let dir = crate::git_add::tempdir_guard::TempDir::new(tag);
        let out = std::process::Command::new("git")
            .arg("init")
            .arg("-q")
            .arg(&dir.path)
            .output()
            .expect("git init runs in tests");
        assert!(out.status.success(), "git init failed");
        let path = dir.path.clone();
        (dir, path)
    }

    fn staged_files(repo: &std::path::Path) -> Vec<String> {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(repo)
            .args([
                "-c",
                "diff.renames=false",
                "diff",
                "--cached",
                "--name-only",
            ])
            .output()
            .expect("git diff runs in tests");
        assert!(out.status.success());
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .map(str::to_string)
            .collect()
    }

    fn step_ended(session: &str, msg: &str, files: Option<Vec<&str>>) -> dto::SessionEvent {
        dto::SessionEvent::StepEnded(dto::StepEnded {
            session: dto::SessionRef {
                sessionID: session.into(),
            },
            assistantMessageID: msg.into(),
            finish: Some("end_turn".into()),
            rawFinish: None,
            cost: None,
            tokens: None,
            snapshot: None,
            files: files.map(|f| f.into_iter().map(str::to_string).collect()),
        })
    }

    fn job(session: &str, id: &str, status: &str) -> dto::JobInfo {
        dto::JobInfo {
            id: id.into(),
            sessionID: session.into(),
            status: status.into(),
            childSessionID: Some("ses_child".into()),
        }
    }

    #[tokio::test]
    async fn zed_git_add_stages_previous_turn_write_on_next_prompt() {
        let (_guard, repo) = make_git_repo("zed-git-add-1");
        std::fs::write(repo.join("notes.txt"), "hello").unwrap();
        let backend = MockBackend::new();
        let svc = Arc::new(
            AgentService::new(Arc::clone(&backend) as Arc<dyn OpenCodeBackend>)
                .with_zed_git_add(true),
        );
        let cwd2 = repo.to_string_lossy().to_string();
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(&cwd2))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let parent = sid.0.as_ref().to_string();

                backend.push(step_ended(&parent, "msg_1", Some(vec!["notes.txt"])));
                backend.push(step_ended(&parent, "msg_2", Some(vec!["notes.txt"])));
                std::fs::write(repo.join("notes.txt"), "hello2").unwrap();
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: parent.clone(),
                }));
                let _ = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("turn one"))],
                    ))
                    .block_task()
                    .await?;

                assert!(
                    staged_files(&repo).is_empty(),
                    "nothing staged before the second prompt"
                );

                std::fs::write(repo.join("unrelated.txt"), "user manual edit").unwrap();

                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: parent.clone(),
                }));
                let _ = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("turn two"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(staged_files(&repo), vec!["notes.txt"]);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn zed_git_add_interrupted_step_without_files_stages_nothing() {
        let (_guard, repo) = make_git_repo("zed-git-add-2");
        std::fs::write(repo.join("notes.txt"), "hello").unwrap();
        let backend = MockBackend::new();
        let svc = Arc::new(
            AgentService::new(Arc::clone(&backend) as Arc<dyn OpenCodeBackend>)
                .with_zed_git_add(true),
        );
        let cwd2 = repo.to_string_lossy().to_string();
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(&cwd2))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let parent = sid.0.as_ref().to_string();

                backend.push(step_ended(&parent, "msg_1", None));
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: parent.clone(),
                }));
                let _ = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("turn one"))],
                    ))
                    .block_task()
                    .await?;
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: parent.clone(),
                }));
                let _ = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("turn two"))],
                    ))
                    .block_task()
                    .await?;
                assert!(
                    staged_files(&repo).is_empty(),
                    "interrupted step ⇒ no files ⇒ nothing staged"
                );
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn zed_git_add_child_writes_stage_under_parent_prompt() {
        let (_guard, repo) = make_git_repo("zed-git-add-3");
        std::fs::write(repo.join("child.txt"), "a").unwrap();
        let backend = MockBackend::new();
        let svc = Arc::new(
            AgentService::new(Arc::clone(&backend) as Arc<dyn OpenCodeBackend>)
                .with_zed_git_add(true),
        );
        let cwd2 = repo.to_string_lossy().to_string();
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(&cwd2))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let parent = sid.0.as_ref().to_string();

                backend.push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                    base: dto::ToolRef {
                        sessionID: parent.clone(),
                        assistantMessageID: "msg_p1".into(),
                        id: "call_task_1".into(),
                    },
                    name: "subagent".into(),
                }));
                backend.push(dto::SessionEvent::ToolCalled(dto::ToolCalled {
                    base: dto::ToolRef {
                        sessionID: parent.clone(),
                        assistantMessageID: "msg_p1".into(),
                        id: "call_task_1".into(),
                    },
                    input: serde_json::json!({"agent": "explorer", "prompt": "go"}),
                    executed: Some(false),
                }));
                backend.push(child_created(&parent));
                backend.push(step_ended("ses_child_1", "msg_c1", Some(vec!["child.txt"])));
                std::fs::write(repo.join("child.txt"), "b").unwrap();
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_child_1".into(),
                }));
                backend.push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                    base: dto::ToolRef {
                        sessionID: parent.clone(),
                        assistantMessageID: "msg_p1".into(),
                        id: "call_task_1".into(),
                    },
                    content: Some(vec![dto::ToolContent::Text {
                        text: "done".into(),
                    }]),
                    metadata: None,
                    executed: None,
                }));
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: parent.clone(),
                }));
                let _ = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("turn one"))],
                    ))
                    .block_task()
                    .await?;
                assert!(
                    staged_files(&repo).is_empty(),
                    "the first prompt stages nothing"
                );

                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: parent.clone(),
                }));
                let _ = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("turn two"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(
                    staged_files(&repo),
                    vec!["child.txt"],
                    "child edit under the parent"
                );
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn zed_git_add_flag_off_never_stages() {
        let (_guard, repo) = make_git_repo("zed-git-add-4");
        std::fs::write(repo.join("notes.txt"), "hello").unwrap();
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let cwd2 = repo.to_string_lossy().to_string();
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(&cwd2))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let parent = sid.0.as_ref().to_string();

                backend.push(step_ended(&parent, "msg_1", Some(vec!["notes.txt"])));
                std::fs::write(repo.join("notes.txt"), "hello2").unwrap();
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: parent.clone(),
                }));
                let _ = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("turn one"))],
                    ))
                    .block_task()
                    .await?;
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: parent.clone(),
                }));
                let _ = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("turn two"))],
                    ))
                    .block_task()
                    .await?;
                assert!(staged_files(&repo).is_empty(), "flag off ⇒ never stage");
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn zed_git_add_failure_retains_then_recovers() {
        let (_guard, repo) = make_git_repo("zed-git-add-5");
        std::fs::write(repo.join("a.txt"), "hello").unwrap();
        let backend = MockBackend::new();
        let svc = Arc::new(
            AgentService::new(Arc::clone(&backend) as Arc<dyn OpenCodeBackend>)
                .with_zed_git_add(true),
        );
        let cwd2 = repo.to_string_lossy().to_string();
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(&cwd2))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let parent = sid.0.as_ref().to_string();

                backend.push(step_ended(&parent, "msg_1", Some(vec!["a.txt"])));
                std::fs::write(repo.join("a.txt"), "hello2").unwrap();
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: parent.clone(),
                }));
                let _ = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("turn one"))],
                    ))
                    .block_task()
                    .await?;

                std::fs::write(repo.join(".git/index.lock"), "held").unwrap();
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: parent.clone(),
                }));
                let _ = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("turn two"))],
                    ))
                    .block_task()
                    .await?;
                assert!(
                    staged_files(&repo).is_empty(),
                    "staging failed under the lock"
                );

                std::fs::remove_file(repo.join(".git/index.lock")).unwrap();
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: parent.clone(),
                }));
                let _ = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("turn three"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(
                    staged_files(&repo),
                    vec!["a.txt"],
                    "retained set staged at the next prompt"
                );
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn zed_git_add_remote_prompt_stages_previous_remote_turn() {
        let (_guard, repo) = make_git_repo("zed-git-add-6");
        std::fs::write(repo.join("r.txt"), "hello").unwrap();
        let backend = MockBackend::new();
        let svc = Arc::new(
            AgentService::new(Arc::clone(&backend) as Arc<dyn OpenCodeBackend>)
                .with_zed_git_add(true),
        );
        let cwd2 = repo.to_string_lossy().to_string();
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(&cwd2))
                    .block_task()
                    .await?;
                let _sid = ns.session_id;
                wait_for_listener(&backend).await;

                let enqueue = |id: &str, text: &str| {
                    backend.remote_push(dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                        inboxID: id.into(),
                        sessionID: Some("ses_mock_1".into()),
                        item: Some(dto::InboxEventItem {
                            kind: Some("user".into()),
                            payload: Some(dto::InboxPayload {
                                text: Some(text.into()),
                                files: None,
                            }),
                        }),
                    }));
                };
                let start = || {
                    backend.remote_push(dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }))
                };
                enqueue("msg_remote_1", "remote turn one");
                start();
                backend.remote_deliver("ses_mock_1", "msg_remote_1");
                backend.remote_push(step_ended("ses_mock_1", "msg_r1", Some(vec!["r.txt"])));
                std::fs::write(repo.join("r.txt"), "hello2").unwrap();
                enqueue("msg_steer", "steer remote turn one");
                backend.remote_deliver("ses_mock_1", "msg_steer");
                wait_for(&collected, |n| {
                    n.iter().any(|x| {
                        matches!(&x.update, acp::SessionUpdate::UserMessageChunk(c)
                        if c.message_id.as_ref().map(|m| m.0.as_ref()) == Some("msg_steer"))
                    })
                })
                .await;
                assert!(
                    staged_files(&repo).is_empty(),
                    "a steer does not stage current writes"
                );

                backend.remote_push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_mock_1".into(),
                }));

                enqueue("msg_remote_2", "remote turn two");
                start();
                backend.remote_deliver("ses_mock_1", "msg_remote_2");
                wait_for(&collected, |n| {
                    n.iter().any(|x| {
                        matches!(&x.update, acp::SessionUpdate::UserMessageChunk(c)
                        if c.message_id.as_ref().map(|m| m.0.as_ref()) == Some("msg_remote_2"))
                    })
                })
                .await;
                assert_eq!(
                    staged_files(&repo),
                    vec!["r.txt"],
                    "remote prompt stages the previous remote turn's writes"
                );
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn synthetic_inbox_default_off_skips_rendering_and_never_stages() {
        let (_guard, repo) = make_git_repo("zed-git-add-8");
        std::fs::write(repo.join("a.txt"), "v1").unwrap();
        let backend = MockBackend::new();
        let svc = Arc::new(
            AgentService::new(Arc::clone(&backend) as Arc<dyn OpenCodeBackend>)
                .with_zed_git_add(true),
        );
        let cwd2 = repo.to_string_lossy().to_string();
        let (outcome, _collected) = run_client(svc, Arc::clone(&backend), move |backend, collected, cx| async move {
            let _ = cx
                .send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let ns = cx
                .send_request(NewSessionRequest::new(&cwd2))
                .block_task()
                .await?;
            let _sid = ns.session_id;
            wait_for_listener(&backend).await;

            backend.remote_push(step_ended("ses_mock_1", "msg_s1", Some(vec!["a.txt"])));
            std::fs::write(repo.join("a.txt"), "v2").unwrap();
            backend.remote_push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                sessionID: "ses_mock_1".into(),
            }));

            backend.remote_push(dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                inboxID: "msg_syn_1".into(),
                sessionID: Some("ses_mock_1".into()),
                item: Some(dto::InboxEventItem {
                    kind: Some("synthetic".into()),
                    payload: Some(dto::InboxPayload {
                        text: Some("<shell id=\"sh_1\" state=\"completed\" command=\"sleep 2\">\ndone\n</shell>".into()),
                        files: None,
                    }),
                }),
            }));
            backend.remote_push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                sessionID: "ses_mock_1".into(),
            }));
            std::thread::sleep(std::time::Duration::from_millis(150));
            assert!(
                staged_files(&repo).is_empty(),
                "a synthetic item never triggers staging (a.txt must still be unstaged)"
            );

            std::fs::remove_file(repo.join("a.txt")).unwrap();
            backend.remote_push(dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                inboxID: "msg_user_1".into(),
                sessionID: Some("ses_mock_1".into()),
                item: Some(dto::InboxEventItem {
                    kind: Some("user".into()),
                    payload: Some(dto::InboxPayload {
                        text: Some("real prompt".into()),
                        files: None,
                    }),
                }),
            }));
            backend.remote_push(dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                sessionID: "ses_mock_1".into(),
            }));
            backend.remote_deliver("ses_mock_1", "msg_user_1");
            wait_for(&collected, |n| {
                n.iter().any(|x| {
                    matches!(&x.update, acp::SessionUpdate::UserMessageChunk(c)
                        if c.message_id.as_ref().map(|m| m.0.as_ref()) == Some("msg_user_1"))
                })
            })
            .await;
            assert!(
                staged_files(&repo).is_empty(),
                "deleted pending file retains the set — and the synthetic item earlier never staged it"
            );
            let notifications = collected.lock().expect("collected lock");
            let user_chunks = notifications
                .iter()
                .filter(|x| matches!(&x.update, acp::SessionUpdate::UserMessageChunk(_)))
                .count();
            assert_eq!(user_chunks, 1, "flag off: the synthetic item renders nothing");
            Ok(())
        })
        .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn synthetic_inbox_renders_with_flag_and_compaction_move_skip_always() {
        let (_guard, repo) = make_git_repo("zed-git-add-9");
        std::fs::write(repo.join("a.txt"), "v1").unwrap();
        let backend = MockBackend::new();
        let svc = Arc::new(
            AgentService::new(Arc::clone(&backend) as Arc<dyn OpenCodeBackend>)
                .with_zed_git_add(true)
                .with_show_synthetic(true),
        );
        let cwd2 = repo.to_string_lossy().to_string();
        let (outcome, _collected) = run_client(svc, Arc::clone(&backend), move |backend, collected, cx| async move {
            let _ = cx
                .send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let ns = cx
                .send_request(NewSessionRequest::new(&cwd2))
                .block_task()
                .await?;
            let _sid = ns.session_id;
            wait_for_listener(&backend).await;

            backend.remote_push(step_ended("ses_mock_1", "msg_s1", Some(vec!["a.txt"])));
            std::fs::write(repo.join("a.txt"), "v2").unwrap();
            backend.remote_push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                sessionID: "ses_mock_1".into(),
            }));

            backend.remote_push(dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                inboxID: "msg_syn_2".into(),
                sessionID: Some("ses_mock_1".into()),
                item: Some(dto::InboxEventItem {
                    kind: Some("synthetic".into()),
                    payload: Some(dto::InboxPayload {
                        text: Some("background bash completed".into()),
                        files: None,
                    }),
                }),
            }));
            backend.remote_push(dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                inboxID: "msg_compact_1".into(),
                sessionID: Some("ses_mock_1".into()),
                item: Some(dto::InboxEventItem {
                    kind: Some("compaction".into()),
                    payload: Some(dto::InboxPayload {
                        text: Some("compact summary".into()),
                        files: None,
                    }),
                }),
            }));
            backend.remote_push(dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                inboxID: "msg_move_1".into(),
                sessionID: Some("ses_mock_1".into()),
                item: Some(dto::InboxEventItem {
                    kind: Some("move".into()),
                    payload: Some(dto::InboxPayload {
                        text: Some("moved elsewhere".into()),
                        files: None,
                    }),
                }),
            }));
            backend.remote_push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                sessionID: "ses_mock_1".into(),
            }));
            std::thread::sleep(std::time::Duration::from_millis(150));
            assert!(
                staged_files(&repo).is_empty(),
                "neither synthetic nor compaction/move items ever stage"
            );
            backend.remote_push(dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                    inboxID: "msg_user_2".into(),
                sessionID: Some("ses_mock_1".into()),
                item: Some(dto::InboxEventItem {
                    kind: Some("user".into()),
                    payload: Some(dto::InboxPayload {
                        text: Some("real prompt".into()),
                        files: None,
                    }),
                }),
            }));
            backend.remote_push(dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                sessionID: "ses_mock_1".into(),
            }));
            backend.remote_deliver("ses_mock_1", "msg_user_2");
            wait_for(&collected, |n| {
                n.iter().any(|x| {
                    matches!(&x.update, acp::SessionUpdate::UserMessageChunk(c)
                        if c.message_id.as_ref().map(|m| m.0.as_ref()) == Some("msg_user_2"))
                })
            })
            .await;
            assert_eq!(staged_files(&repo), vec!["a.txt"], "user prompt stages");

            let notifications = collected.lock().expect("collected lock");
            let user_chunks: Vec<&acp::ContentChunk> = notifications
                .iter()
                .filter_map(|n| match &n.update {
                    acp::SessionUpdate::UserMessageChunk(c) => Some(c),
                    _ => None,
                })
                .collect();
            assert_eq!(user_chunks.len(), 2, "synthetic + user render, nothing else");
            let synthetic_rendered = user_chunks.iter().any(|c| {
                c.message_id.as_ref().map(|m| m.0.as_ref()) == Some("msg_syn_2")
                    && matches!(&c.content, acp::ContentBlock::Text(t) if t.text == "background bash completed")
            });
            assert!(synthetic_rendered, "the synthetic item renders its payload text");
            assert!(
                user_chunks
                    .iter()
                    .all(|c| c.message_id.as_ref().map(|m| m.0.as_ref()) != Some("msg_compact_1")
                        && c.message_id.as_ref().map(|m| m.0.as_ref()) != Some("msg_move_1")),
                "compaction/move items never render"
            );
            Ok(())
        })
        .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn zed_git_add_registered_child_continuation_inbox_never_stages() {
        let (_guard, repo) = make_git_repo("zed-git-add-7");
        std::fs::write(repo.join("c.txt"), "hello").unwrap();
        let backend = MockBackend::new();
        let svc = Arc::new(
            AgentService::new(Arc::clone(&backend) as Arc<dyn OpenCodeBackend>)
                .with_zed_git_add(true),
        );
        let cwd2 = repo.to_string_lossy().to_string();
        let (outcome, _collected) = run_client(svc, Arc::clone(&backend), move |backend, collected, cx| async move {
            let _ = cx
                .send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let _ns = cx
                .send_request(NewSessionRequest::new(&cwd2))
                .block_task()
                .await?;
            backend.set_session(dto::SessionInfo {
                id: "ses_child_1".into(),
                fork: None,
                projectID: None,
                title: Some("child card".into()),
                version: None,
                subpath: None,
                parentID: Some("ses_parent".into()),
                location: None,
                agent: None,
                model: None,
                summary: None,
                cost: None,
                tokens: None,
                time: None,
            });
            backend.set_messages(vec![]);
            let _resp = cx
                .send_request(LoadSessionRequest::new("ses_child_1", &cwd2))
                .block_task()
                .await?;
            wait_for_listener(&backend).await;

            backend.remote_push(step_ended("ses_child_1", "msg_c1", Some(vec!["c.txt"])));
            backend.remote_push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                sessionID: "ses_child_1".into(),
            }));
            backend.remote_push(dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                inboxID: "msg_dispatch".into(),
                sessionID: Some("ses_child_1".into()),
                item: Some(dto::InboxEventItem {
                    kind: Some("user".into()),
                    payload: Some(dto::InboxPayload {
                        text: Some("continue".into()),
                        files: None,
                    }),
                }),
            }));
            backend.remote_deliver("ses_child_1", "msg_dispatch");
            wait_for(&collected, |n| {
                n.iter().any(|x| {
                    matches!(&x.update, acp::SessionUpdate::UserMessageChunk(c)
                        if c.message_id.as_ref().map(|m| m.0.as_ref()) == Some("msg_dispatch"))
                })
            })
            .await;
            assert!(
                staged_files(&repo).is_empty(),
                "a child continuation dispatch never stages — without the parent_id guard, c.txt would be staged"
            );
            Ok(())
        })
        .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn native_subagent_turn_projects_child_stream_and_announces_meta() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(svc, Arc::clone(&backend), move |backend, _collected, cx| async move {
            let _ = cx
                .send_request(
                    InitializeRequest::new(ProtocolVersion::V1).client_capabilities(
                        ClientCapabilities::new()
                            .subagents(acp::SubagentCapabilities::new()),
                    ),
                )
                .block_task()
                .await?;
            let ns = cx.send_request(NewSessionRequest::new(test_cwd())).block_task().await?;
            let sid = ns.session_id.clone();

            let parent = sid.0.as_ref().to_string();
            backend.push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                base: dto::ToolRef {
                    sessionID: parent.clone(),
                    assistantMessageID: "msg_p1".into(),
                    id: "call_task_1".into(),
                },
                name: "subagent".into(),
            }));
            backend.push(dto::SessionEvent::ToolInputEnded(dto::ToolInputEnded {
                base: dto::ToolRef {
                    sessionID: parent.clone(),
                    assistantMessageID: "msg_p1".into(),
                    id: "call_task_1".into(),
                },
                text: "{\"agent\": \"explorer\", \"description\": \"List the repo\", \"prompt\": \"go\"}"
                    .to_string(),
            }));
            backend.push(dto::SessionEvent::ToolCalled(dto::ToolCalled {
                base: dto::ToolRef {
                    sessionID: parent.clone(),
                    assistantMessageID: "msg_p1".into(),
                    id: "call_task_1".into(),
                },
                input: serde_json::json!({"agent": "explorer", "description": "List the repo", "prompt": "go"}),
                executed: Some(false),
            }));
            backend.push(child_created(&parent));
            let continuation = dto::ToolRef {
                sessionID: parent.clone(),
                assistantMessageID: "msg_p1".into(),
                id: "call_continue".into(),
            };
            backend.push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                base: continuation.clone(),
                name: "task".into(),
            }));
            backend.push(dto::SessionEvent::ToolCalled(dto::ToolCalled {
                base: continuation.clone(),
                input: serde_json::json!({"sessionID": "ses_child_1", "prompt": "continue"}),
                executed: Some(false),
            }));
            backend.push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                base: continuation,
                content: None,
                metadata: None,
                executed: None,
            }));
            backend.push(dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                inboxID: "msg_in_child".into(),
                sessionID: Some("ses_child_1".into()),
                item: Some(dto::InboxEventItem {
                    kind: Some("user".into()),
                    payload: Some(dto::InboxPayload {
                        text: Some("You are a subagent spawned by another session.\ngo".into()),
                        files: None,
                    }),
                }),
            }));
            backend.push(child_tool_started("call_c1"));
            backend.push(dto::SessionEvent::ToolCalled(dto::ToolCalled {
                base: dto::ToolRef {
                    sessionID: "ses_child_1".into(),
                    assistantMessageID: "msg_c1".into(),
                    id: "call_c1".into(),
                },
                input: serde_json::json!({ "pattern": "**/*.rs" }),
                executed: Some(false),
            }));
            backend.push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                base: dto::ToolRef {
                    sessionID: "ses_child_1".into(),
                    assistantMessageID: "msg_c1".into(),
                    id: "call_c1".into(),
                },
                content: None,
                metadata: None,
                executed: None,
            }));
            backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                sessionID: "ses_child_1".into(),
            }));
            backend.push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                base: dto::ToolRef {
                    sessionID: parent.clone(),
                    assistantMessageID: "msg_p1".into(),
                    id: "call_task_1".into(),
                },
                content: Some(vec![dto::ToolContent::Text { text: "found it".into() }]),
                metadata: None,
                executed: None,
            }));
            backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                sessionID: parent.clone(),
            }));

            let prompt_req = cx
                .send_request(PromptRequest::new(
                    sid.clone(),
                    vec![ContentBlock::Text(TextContent::new("use the subagent"))],
                ))
                .block_task()
                .await?;
            assert_eq!(prompt_req.stop_reason, acp::StopReason::EndTurn);
            Ok(())
        })
        .await;
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");

        let decl_idx = notifications
            .iter()
            .position(|n| {
                n.session_id.0.as_ref() == "ses_mock_1"
                    && matches!(
                        &n.update,
                        acp::SessionUpdate::ToolCall(c)
                            if c.tool_call_id.0.as_ref() == "call_task_1"
                    )
            })
            .expect("spawner card declaration on the parent session");
        let acp::SessionUpdate::ToolCall(decl) = &notifications[decl_idx].update else {
            unreachable!()
        };
        assert_eq!(
            decl.title, "List the repo",
            "the spawner card carries the dispatch description as title"
        );
        assert_eq!(decl.status, acp::ToolCallStatus::Pending);

        let announce_idx = notifications
            .iter()
            .position(|n| {
                n.session_id.0.as_ref() == "ses_mock_1"
                    && matches!(
                        &n.update,
                        acp::SessionUpdate::ToolCallUpdate(u)
                            if u.tool_call_id.0.as_ref() == "call_task_1"
                                && u.meta.as_ref().and_then(|m| m.get("subagent_session_info")).is_some()
                    )
            })
            .expect("announce meta update on the parent session");
        let first_child_idx = notifications
            .iter()
            .position(|n| n.session_id.0.as_ref() == "ses_child_1")
            .expect("child-addressed notifications exist");
        assert!(
            announce_idx < first_child_idx,
            "announce precedes any child traffic"
        );
        let child_announce_idx = notifications
            .iter()
            .position(|n| {
                n.session_id.0.as_ref() == "ses_mock_1"
                    && matches!(
                        &n.update,
                        acp::SessionUpdate::SubagentUpdate(u)
                            if u.session_id.0.as_ref() == "ses_child_1"
                    )
            })
            .expect("subagent_update announcement on the parent session");
        assert!(
            child_announce_idx < announce_idx,
            "child-session announce precedes the task-card meta"
        );
        assert!(
            child_announce_idx < first_child_idx,
            "child-session announce precedes any child traffic"
        );
        let acp::SessionUpdate::SubagentUpdate(child_announce) =
            &notifications[child_announce_idx].update
        else {
            unreachable!()
        };
        assert!(matches!(
            &child_announce.title,
            agent_client_protocol::schema::MaybeUndefined::Value(title)
                if title == "List the repo"
        ));
        assert!(matches!(
            child_announce.state,
            agent_client_protocol::schema::MaybeUndefined::Value(acp::StateUpdate::Running(_))
        ));
        let acp::SessionUpdate::ToolCallUpdate(announce) = &notifications[announce_idx].update
        else {
            unreachable!()
        };
        let info = announce.meta.as_ref().unwrap()["subagent_session_info"]
            .as_object()
            .unwrap();
        assert_eq!(info["session_id"], serde_json::json!("ses_child_1"));
        assert_eq!(info["message_start_index"], serde_json::json!(0));
        assert_eq!(info["message_end_index"], serde_json::Value::Null);

        let reference = serde_json::json!({"type": "session", "sessionId": "ses_child_1"});
        let card_contents: Vec<_> = notifications[announce_idx..]
            .iter()
            .filter(|n| n.session_id.0.as_ref() == "ses_mock_1")
            .map(|n| serde_json::to_value(&n.update).unwrap())
            .filter(|card| card["toolCallId"] == "call_task_1")
            .filter_map(|card| card["content"].as_array().cloned())
            .collect();
        assert_eq!(
            serde_json::to_value(announce).unwrap()["content"],
            serde_json::json!([reference]),
        );
        assert!(
            card_contents
                .iter()
                .all(|content| content.contains(&reference))
        );
        assert!(card_contents.contains(&vec![
            serde_json::json!({"type": "content", "content": {"type": "text", "text": "List the repo: grep"}}),
            reference.clone(),
        ]));
        assert!(
            notifications[child_announce_idx + 1..]
                .iter()
                .any(|notification| {
                    let wire = serde_json::to_value(notification).unwrap();
                    wire["sessionId"] == "ses_mock_1"
                        && wire["update"]["toolCallId"] == "call_continue"
                        && wire["update"]["content"] == serde_json::json!([reference])
                }),
            "a contentless continuation links to the child even before it emits output"
        );

        assert!(
            notifications
                .iter()
                .any(|n| n.session_id.0.as_ref() == "ses_child_1"),
            "child notifications exist"
        );
        assert!(
            notifications
                .iter()
                .filter(|n| n.session_id.0.as_ref() == "ses_child_1")
                .all(|n| !matches!(&n.update, acp::SessionUpdate::ToolCallUpdate(u) if u.tool_call_id.0.contains(':'))),
            "no namespaced ids remain"
        );
        let child_tools: Vec<_> = notifications
            .iter()
            .filter(|n| n.session_id.0.as_ref() == "ses_child_1")
            .filter_map(|n| match &n.update {
                acp::SessionUpdate::ToolCallUpdate(u) => Some((
                    u.tool_call_id.0.as_ref().to_string(),
                    u.fields.status.clone(),
                )),
                _ => None,
            })
            .collect();
        assert!(
            child_tools.iter().any(|(id, _)| id == "call_c1"),
            "plain child call id"
        );
        assert!(
            child_tools
                .iter()
                .any(|(_, s)| *s == Some(acp::ToolCallStatus::Pending))
        );
        assert!(
            child_tools
                .iter()
                .any(|(_, s)| *s == Some(acp::ToolCallStatus::InProgress))
        );
        assert!(
            child_tools
                .iter()
                .any(|(_, s)| *s == Some(acp::ToolCallStatus::Completed))
        );
        assert!(
            notifications
                .iter()
                .any(|n| n.session_id.0.as_ref() == "ses_child_1"
                    && matches!(&n.update, acp::SessionUpdate::UserMessageChunk(_)))
        );

        let completion = notifications
            .iter()
            .find(|n| {
                n.session_id.0.as_ref() == "ses_mock_1"
                    && matches!(
                        &n.update,
                        acp::SessionUpdate::ToolCallUpdate(u)
                            if u.tool_call_id.0.as_ref() == "call_task_1"
                                && u.fields.status == Some(acp::ToolCallStatus::Completed)
                                    && u.meta.as_ref().and_then(|m| m.get("subagent_session_info")).is_some()
                    )
            })
            .expect("spawner call completed");
        let acp::SessionUpdate::ToolCallUpdate(cu) = &completion.update else {
            unreachable!()
        };
        let info = cu.meta.as_ref().unwrap()["subagent_session_info"]
            .as_object()
            .unwrap();
        assert_eq!(info["session_id"], serde_json::json!("ses_child_1"));
        assert_eq!(info["message_start_index"], serde_json::json!(0));
        assert_eq!(info["message_end_index"], serde_json::json!(1));
        assert!(notifications.iter().any(|n| {
            n.session_id.0.as_ref() == "ses_mock_1"
                && matches!(
                    &n.update,
                    acp::SessionUpdate::ToolCallUpdate(u)
                        if u.tool_call_id.0.as_ref() == "call_task_1"
                            && u.fields.status == Some(acp::ToolCallStatus::Completed)
                            && u.fields.content.as_ref().is_some_and(|c| c.iter().any(|b| matches!(
                                b,
                                acp::ToolCallContent::Content(block) if matches!(
                                    &block.content,
                                    acp::ContentBlock::Text(t) if t.text == "found it"
                                )
                            )))
                )
        }));
        assert!(notifications.iter().any(|n| {
            n.session_id.0.as_ref() == "ses_mock_1"
                && matches!(
                    &n.update,
                    acp::SessionUpdate::SubagentUpdate(u)
                        if u.session_id.0.as_ref() == "ses_child_1"
                            && matches!(
                                &u.state,
                                agent_client_protocol::schema::MaybeUndefined::Value(
                                    acp::StateUpdate::Idle(idle)
                                ) if matches!(
                                    idle.stop_reason,
                                    Some(acp::IdleStopReason::EndTurn)
                                )
                            )
                )
        }));
    }

    #[tokio::test]
    async fn native_subagent_continuation_pairs_by_input_session_id() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let parent = sid.0.as_ref().to_string();

                backend.push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                    base: dto::ToolRef {
                        sessionID: parent.clone(),
                        assistantMessageID: "msg_p1".into(),
                        id: "call_task_1".into(),
                    },
                    name: "task".into(),
                }));
                backend.push(child_created(&parent));
                backend.push(dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                    inboxID: "msg_in_child".into(),
                    sessionID: Some("ses_child_1".into()),
                    item: Some(dto::InboxEventItem {
                        kind: Some("user".into()),
                        payload: Some(dto::InboxPayload {
                            text: Some("first task".into()),
                            files: None,
                        }),
                    }),
                }));
                backend.push(child_tool_started("call_c1"));
                backend.push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                    base: dto::ToolRef {
                        sessionID: "ses_child_1".into(),
                        assistantMessageID: "msg_c1".into(),
                        id: "call_c1".into(),
                    },
                    content: None,
                    metadata: None,
                    executed: None,
                }));
                backend.push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                    base: dto::ToolRef {
                        sessionID: parent.clone(),
                        assistantMessageID: "msg_p1".into(),
                        id: "call_task_1".into(),
                    },
                    content: None,
                    metadata: None,
                    executed: None,
                }));
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: parent.clone(),
                }));
                let resp = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("turn one"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(resp.stop_reason, acp::StopReason::EndTurn);

                backend.push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                    base: dto::ToolRef {
                        sessionID: parent.clone(),
                        assistantMessageID: "msg_p2".into(),
                        id: "call_task_2".into(),
                    },
                    name: "subagent".into(),
                }));
                backend.push(dto::SessionEvent::ToolCalled(dto::ToolCalled {
                    base: dto::ToolRef {
                        sessionID: parent.clone(),
                        assistantMessageID: "msg_p2".into(),
                        id: "call_task_2".into(),
                    },
                    input: serde_json::json!({
                        "agent": "explorer",
                        "prompt": "continue",
                        "sessionID": "ses_child_1"
                    }),
                    executed: Some(false),
                }));
                backend.push(dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                    inboxID: "msg_in_child2".into(),
                    sessionID: Some("ses_child_1".into()),
                    item: Some(dto::InboxEventItem {
                        kind: Some("user".into()),
                        payload: Some(dto::InboxPayload {
                            text: Some("continue".into()),
                            files: None,
                        }),
                    }),
                }));
                backend.push(child_tool_started("call_c2"));
                backend.push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                    base: dto::ToolRef {
                        sessionID: "ses_child_1".into(),
                        assistantMessageID: "msg_c2".into(),
                        id: "call_c2".into(),
                    },
                    content: None,
                    metadata: None,
                    executed: None,
                }));
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_child_1".into(),
                }));
                backend.push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                    base: dto::ToolRef {
                        sessionID: parent.clone(),
                        assistantMessageID: "msg_p2".into(),
                        id: "call_task_2".into(),
                    },
                    content: None,
                    metadata: None,
                    executed: None,
                }));
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: parent.clone(),
                }));
                let resp = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("turn two"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(resp.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        let announce: Vec<_> = notifications
            .iter()
            .filter(|n| {
                matches!(
                    &n.update,
                    acp::SessionUpdate::ToolCallUpdate(u)
                        if u.tool_call_id.0.as_ref() == "call_task_2"
                            && u.fields.status.is_none()
                            && u.meta.as_ref().and_then(|m| m.get("subagent_session_info")).is_some()
                )
            })
            .collect();
        assert_eq!(announce.len(), 1, "continuation announce, no re-announce");
        let acp::SessionUpdate::ToolCallUpdate(u) = &announce[0].update else {
            unreachable!()
        };
        let info = u.meta.as_ref().unwrap()["subagent_session_info"]
            .as_object()
            .unwrap()
            .clone();
        assert_eq!(info["session_id"], serde_json::json!("ses_child_1"));
        assert_eq!(info["message_start_index"], serde_json::json!(2));
        assert_eq!(info["message_end_index"], serde_json::Value::Null);
        let completion = notifications
            .iter()
            .find(|n| {
                matches!(
                    &n.update,
                    acp::SessionUpdate::ToolCallUpdate(x)
                        if x.tool_call_id.0.as_ref() == "call_task_2"
                            && x.fields.status == Some(acp::ToolCallStatus::Completed)
                )
            })
            .expect("continuation completes");
        let acp::SessionUpdate::ToolCallUpdate(cu) = &completion.update else {
            unreachable!()
        };
        let info = cu.meta.as_ref().unwrap()["subagent_session_info"]
            .as_object()
            .unwrap();
        assert_eq!(info["message_start_index"], serde_json::json!(2));
        assert_eq!(info["message_end_index"], serde_json::json!(3));
        assert!(
            notifications
                .iter()
                .all(|n| !matches!(&n.update, acp::SessionUpdate::SubagentUpdate(_))),
            "subagent_update is capability-gated"
        );
        assert!(
            notifications.iter().all(|n| {
                let wire = serde_json::to_value(n).unwrap();
                !wire["update"]["content"]
                    .as_array()
                    .is_some_and(|items| items.iter().any(|item| item["type"] == "session"))
            }),
            "session references are capability-gated"
        );
    }

    #[tokio::test]
    async fn child_permission_ask_targets_child_session_and_replies_to_child() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });
        let seen_requests = Arc::new(Mutex::new(Vec::new()));
        let reply_seen = backend.install_permission_seen();

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .on_receive_request(
                {
                    let seen_requests = Arc::clone(&seen_requests);
                    async move |req: acp::RequestPermissionRequest,
                                responder: Responder<acp::RequestPermissionResponse>,
                                _cx: ConnectionTo<Agent>| {
                        seen_requests.lock().expect("requests lock").push(req);
                        responder.respond(acp::RequestPermissionResponse::new(
                            acp::RequestPermissionOutcome::Selected(
                                acp::SelectedPermissionOutcome::new("once"),
                            ),
                        ))
                    }
                },
                on_receive_request!(),
            )
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();

                    backend.push(child_created("ses_mock_1"));
                    backend.push(dto::SessionEvent::PermissionAsked(dto::PermissionAsked {
                        id: "per_c1".into(),
                        sessionID: "ses_child_1".into(),
                        action: "shell".into(),
                        resources: vec!["echo hi".into()],
                        save: None,
                        metadata: None,
                        source: Some(dto::PermissionSource {
                            kind: Some("tool".into()),
                            messageID: Some("msg_c1".into()),
                            id: "call_c1".into(),
                        }),
                    }));
                    backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));

                    let prompt_req = cx
                        .send_request(PromptRequest::new(
                            sid.clone(),
                            vec![ContentBlock::Text(TextContent::new("run"))],
                        ))
                        .block_task()
                        .await?;
                    assert_eq!(prompt_req.stop_reason, acp::StopReason::EndTurn);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");

        {
            let requests = seen_requests.lock().expect("requests lock");
            assert_eq!(requests.len(), 1);
            assert_eq!(&*requests[0].session_id.0, "ses_child_1");
            assert_eq!(requests[0].tool_call.tool_call_id.0.as_ref(), "call_c1");
            assert_eq!(
                requests[0].tool_call.fields.title.as_deref(),
                Some("shell: echo hi")
            );
            assert_eq!(
                backend.recorded_replies(),
                vec![(
                    "ses_child_1".to_string(),
                    "per_c1".to_string(),
                    dto::PermissionReply::Once
                )]
            );
        }
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), reply_seen)
            .await
            .expect("child permission reply must reach the backend");
    }

    #[tokio::test]
    async fn load_replay_attaches_subagent_meta_to_spawner_calls() {
        let backend = MockBackend::new();
        let spawner_call: dto::MessageRecord = dto::MessageRecord {
            kind: "assistant".into(),
            id: "msg_p".into(),
            files: None,
            text: None,
            agent: Some("orchestrator".into()),
            model: None,
            content: Some(vec![dto::Part::Tool {
                id: "call_task_1".into(),
                name: "subagent".into(),
                executed: Some(true),
                state: dto::ToolState::Completed {
                    input: serde_json::json!({ "agent": "explorer" }),
                    content: Some(vec![dto::ToolContent::Text {
                        text: "child result".into(),
                    }]),
                    metadata: None,
                },
                time: None,
            }]),
            finish: Some("end_turn".into()),
            rawFinish: None,
            cost: None,
            tokens: None,
            time: None,
            status: None,
            summary: None,
            reason: None,
            error: None,
        };
        let user_msg = dto::MessageRecord {
            kind: "user".into(),
            id: "msg_u".into(),
            files: None,
            text: Some("use the subagent".into()),
            agent: None,
            model: None,
            content: None,
            finish: None,
            rawFinish: None,
            cost: None,
            tokens: None,
            time: None,
            status: None,
            summary: None,
            reason: None,
            error: None,
        };
        backend.set_messages(vec![spawner_call, user_msg]);
        backend.repeat_messages_on();
        backend.set_children(vec![dto::SessionInfo {
            id: "ses_child_1".into(),
            fork: None,
            projectID: None,
            title: Some("Explore".into()),
            version: None,
            subpath: None,
            parentID: None,
            location: None,
            agent: Some("explorer".into()),
            model: None,
            summary: None,
            cost: None,
            tokens: None,
            time: Some(serde_json::json!({ "created": 1000 })),
        }]);

        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |_backend, _collected, cx| async move {
                let _ = cx
                    .send_request(
                        InitializeRequest::new(ProtocolVersion::V1).client_capabilities(
                            ClientCapabilities::new().subagents(acp::SubagentCapabilities::new()),
                        ),
                    )
                    .block_task()
                    .await?;
                let resp = cx
                    .send_request(LoadSessionRequest::new("ses_mock_1", test_cwd()))
                    .block_task()
                    .await?;
                assert!(resp.modes.is_none());
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");

        assert_eq!(
            backend.recorded_child_list_calls(),
            vec!["ses_mock_1".to_string()],
            "children discovered via the parentID-filtered list"
        );
        let notifications = collected.lock().expect("collected lock");
        let n = notifications
            .iter()
            .find(|n| {
                matches!(
                    &n.update,
                    acp::SessionUpdate::ToolCall(t)
                        if t.tool_call_id.0.as_ref() == "call_task_1"
                )
            })
            .expect("spawner declaration replayed");
        assert_eq!(&*n.session_id.0, "ses_mock_1", "parent content only");
        let acp::SessionUpdate::ToolCall(call) = &n.update else {
            unreachable!()
        };
        let declaration_idx = notifications
            .iter()
            .position(|notification| std::ptr::eq(notification, n))
            .unwrap();
        let reference = serde_json::json!({"type": "session", "sessionId": "ses_child_1"});
        assert_eq!(
            serde_json::to_value(call).unwrap()["content"],
            serde_json::json!([reference]),
        );
        let info = call.meta.as_ref().unwrap()["subagent_session_info"]
            .as_object()
            .unwrap();
        assert_eq!(info["session_id"], serde_json::json!("ses_child_1"));
        assert_eq!(info["message_start_index"], serde_json::json!(0));
        assert_eq!(info["message_end_index"], serde_json::json!(2));
        let n = notifications
            .iter()
            .find(|n| {
                matches!(
                    &n.update,
                    acp::SessionUpdate::ToolCallUpdate(u)
                        if u.tool_call_id.0.as_ref() == "call_task_1"
                )
            })
            .expect("spawner terminal update replayed");
        assert_eq!(&*n.session_id.0, "ses_mock_1");
        let acp::SessionUpdate::ToolCallUpdate(u) = &n.update else {
            unreachable!()
        };
        let info = u.meta.as_ref().unwrap()["subagent_session_info"]
            .as_object()
            .unwrap();
        assert_eq!(info["message_end_index"], serde_json::json!(2));

        assert_eq!(
            serde_json::to_value(u).unwrap()["content"],
            serde_json::json!([
                {"type": "content", "content": {"type": "text", "text": "child result"}},
                reference
            ]),
        );

        let child_announce_idx = notifications
            .iter()
            .position(|n| {
                n.session_id.0.as_ref() == "ses_mock_1"
                    && matches!(
                        &n.update,
                        acp::SessionUpdate::SubagentUpdate(u)
                            if u.session_id.0.as_ref() == "ses_child_1"
                                && matches!(
                                    &u.title,
                                    agent_client_protocol::schema::MaybeUndefined::Value(title)
                                        if title == "Explore"
                                )
                    )
            })
            .expect("replayed child announced on the parent stream");
        assert!(child_announce_idx < declaration_idx);
        let acp::SessionUpdate::SubagentUpdate(replayed) =
            &notifications[child_announce_idx].update
        else {
            unreachable!()
        };
        assert!(
            matches!(
                replayed.state,
                agent_client_protocol::schema::MaybeUndefined::Undefined
            ),
            "history replay must not fabricate a current child state"
        );
        let first_child_idx = notifications
            .iter()
            .position(|n| n.session_id.0.as_ref() == "ses_child_1")
            .expect("child transcript replayed under its own session id");
        assert!(
            child_announce_idx < first_child_idx,
            "announcement precedes child traffic on replay"
        );
    }
    #[tokio::test]
    async fn load_replay_pairs_continuation_calls_to_existing_child() {
        let backend = MockBackend::new();
        let spawner = |call_id: &str, state: dto::ToolState| dto::MessageRecord {
            kind: "assistant".into(),
            id: format!("msg_{call_id}"),
            files: None,
            text: None,
            agent: Some("orchestrator".into()),
            model: None,
            content: Some(vec![dto::Part::Tool {
                id: call_id.into(),
                name: "subagent".into(),
                executed: Some(true),
                state,
                time: None,
            }]),
            finish: Some("tool-calls".into()),
            rawFinish: None,
            cost: None,
            tokens: None,
            time: None,
            status: None,
            summary: None,
            reason: None,
            error: None,
        };
        backend.set_messages(vec![
            spawner(
                "call_task_2",
                dto::ToolState::Running {
                    input: serde_json::json!({
                        "agent": "explorer",
                        "prompt": "continue",
                        "sessionID": "ses_child_1"
                    }),
                    metadata: None,
                },
            ),
            spawner(
                "call_task_1",
                dto::ToolState::Completed {
                    input: serde_json::json!({ "agent": "explorer", "description": "Worker" }),
                    content: None,
                    metadata: None,
                },
            ),
            dto::MessageRecord {
                kind: "assistant".into(),
                id: "msg_failed".into(),
                files: None,
                text: None,
                agent: Some("orchestrator".into()),
                model: None,
                content: Some(vec![dto::Part::Tool {
                    id: "call_task_failed".into(),
                    name: "subagent".into(),
                    executed: Some(true),
                    state: dto::ToolState::Error {
                        input: serde_json::json!({ "agent": "explorer" }),
                        error: dto::StructuredError {
                            kind: Some("tool.execution".into()),
                            message: Some("spawn failed".into()),
                        },
                        content: None,
                        metadata: None,
                    },
                    time: None,
                }]),
                finish: Some("tool-calls".into()),
                rawFinish: None,
                cost: None,
                tokens: None,
                time: None,
                status: None,
                summary: None,
                reason: None,
                error: None,
            },
            dto::MessageRecord {
                kind: "user".into(),
                id: "msg_u".into(),
                files: None,
                text: Some("use the subagent".into()),
                agent: None,
                model: None,
                content: None,
                finish: None,
                rawFinish: None,
                cost: None,
                tokens: None,
                time: None,
                status: None,
                summary: None,
                reason: None,
                error: None,
            },
        ]);
        let child = |id: &str, title: &str, created: u64| dto::SessionInfo {
            id: id.into(),
            fork: None,
            projectID: None,
            title: Some(title.into()),
            version: None,
            subpath: None,
            parentID: None,
            location: None,
            agent: Some("explorer".into()),
            model: None,
            summary: None,
            cost: None,
            tokens: None,
            time: Some(serde_json::json!({ "created": created })),
        };
        backend.set_children(vec![
            child("ses_child_1", "Explore", 1000),
            child("ses_child_2", "Middle", 1500),
            child("ses_child_3", "Worker", 2000),
        ]);

        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, collected, cx| async move {
                let _ = cx
                    .send_request(
                        InitializeRequest::new(ProtocolVersion::V1).client_capabilities(
                            ClientCapabilities::new().subagents(acp::SubagentCapabilities::new()),
                        ),
                    )
                    .block_task()
                    .await?;
                cx.send_request(LoadSessionRequest::new("ses_mock_1", test_cwd()))
                    .block_task()
                    .await?;
                wait_for_listener(&backend).await;
                backend.remote_push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                    base: dto::ToolRef {
                        sessionID: "ses_mock_1".into(),
                        assistantMessageID: "msg_call_task_2".into(),
                        id: "call_task_2".into(),
                    },
                    content: Some(vec![dto::ToolContent::Text {
                        text: "continued".into(),
                    }]),
                    metadata: None,
                    executed: None,
                }));
                wait_for(&collected, |notifications| {
                    notifications.iter().any(|n| {
                        matches!(
                            &n.update,
                            acp::SessionUpdate::ToolCallUpdate(u)
                                if u.tool_call_id.0.as_ref() == "call_task_2"
                                    && u.fields.status == Some(acp::ToolCallStatus::Completed)
                        )
                    })
                })
                .await;
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        for child_id in ["ses_child_1", "ses_child_3"] {
            assert!(
                notifications.iter().any(|n| matches!(
                    &n.update,
                    acp::SessionUpdate::SubagentUpdate(u)
                        if n.session_id.0.as_ref() == "ses_mock_1"
                            && u.session_id.0.as_ref() == child_id
                )),
                "{child_id} is announced on reload"
            );
        }
        for (call_id, expected_child) in [
            ("call_task_1", "ses_child_3"),
            ("call_task_2", "ses_child_1"),
        ] {
            let call = notifications
                .iter()
                .find_map(|n| match &n.update {
                    acp::SessionUpdate::ToolCall(call)
                        if call.tool_call_id.0.as_ref() == call_id =>
                    {
                        Some(call)
                    }
                    _ => None,
                })
                .unwrap_or_else(|| panic!("{call_id} replayed"));
            assert_eq!(
                call.meta
                    .as_ref()
                    .and_then(|m| m.get("subagent_session_info"))
                    .and_then(|m| m.get("session_id"))
                    .and_then(|v| v.as_str()),
                Some(expected_child),
                "{call_id} carries the right child meta"
            );
        }
        let failed = notifications
            .iter()
            .find_map(|n| match &n.update {
                acp::SessionUpdate::ToolCall(call)
                    if call.tool_call_id.0.as_ref() == "call_task_failed" =>
                {
                    Some(call)
                }
                _ => None,
            })
            .expect("failed spawner replayed");
        assert!(failed.meta.is_none(), "a failed spawn never claims a child");
        let completed = notifications
            .iter()
            .find_map(|n| match &n.update {
                acp::SessionUpdate::ToolCallUpdate(u)
                    if n.session_id.0.as_ref() == "ses_mock_1"
                        && u.tool_call_id.0.as_ref() == "call_task_2"
                        && u.fields.status == Some(acp::ToolCallStatus::Completed) =>
                {
                    Some(u)
                }
                _ => None,
            })
            .expect("the loaded card receives its live completion");
        assert_eq!(
            serde_json::to_value(completed).unwrap()["content"],
            serde_json::json!([
                {"type": "content", "content": {"type": "text", "text": "continued"}},
                {"type": "session", "sessionId": "ses_child_1"}
            ]),
        );
    }

    #[tokio::test]
    async fn load_replay_skips_ambiguous_child_pairing() {
        let backend = MockBackend::new();
        backend.set_messages(vec![dto::MessageRecord {
            kind: "assistant".into(),
            id: "msg_p".into(),
            files: None,
            text: None,
            agent: None,
            model: None,
            content: Some(vec![dto::Part::Tool {
                id: "call_task_1".into(),
                name: "subagent".into(),
                executed: Some(true),
                state: dto::ToolState::Completed {
                    input: serde_json::json!({ "agent": "explorer" }),
                    content: None,
                    metadata: None,
                },
                time: None,
            }]),
            finish: None,
            rawFinish: None,
            cost: None,
            tokens: None,
            time: None,
            status: None,
            summary: None,
            reason: None,
            error: None,
        }]);
        let child = |id: &str, created: i64| dto::SessionInfo {
            id: id.into(),
            fork: None,
            projectID: None,
            title: None,
            version: None,
            subpath: None,
            parentID: None,
            location: None,
            agent: None,
            model: None,
            summary: None,
            cost: None,
            tokens: None,
            time: Some(serde_json::json!({ "created": created })),
        };
        backend.set_children(vec![child("ses_child_a", 1), child("ses_child_b", 2)]);

        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |_backend, _collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let _resp = cx
                    .send_request(LoadSessionRequest::new("ses_mock_1", test_cwd()))
                    .block_task()
                    .await?;
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        let n = notifications
            .iter()
            .find(|n| {
                matches!(
                    &n.update,
                    acp::SessionUpdate::ToolCall(t)
                        if t.tool_call_id.0.as_ref() == "call_task_1"
                )
            })
            .expect("spawner declaration replayed");
        let acp::SessionUpdate::ToolCall(call) = &n.update else {
            unreachable!()
        };
        assert!(call.meta.is_none(), "ambiguous pairing attaches nothing");
    }

    #[tokio::test]
    async fn cancel_drain_abandons_still_open_tools() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });
        let collected = Arc::new(Mutex::new(Vec::<SessionNotification>::new()));

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .on_receive_notification(
                {
                    let collected = Arc::clone(&collected);
                    async move |notif: SessionNotification, _cx| {
                        collected.lock().expect("collected lock").push(notif);
                        Ok(())
                    }
                },
                on_receive_notification!(),
            )
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();

                    let prompt = cx.send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("run two"))],
                    ));
                    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                    for id in ["call_a", "call_b"] {
                        backend.push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                            base: dto::ToolRef {
                                sessionID: "ses_mock_1".into(),
                                assistantMessageID: "msg_mock_1".into(),
                                id: id.into(),
                            },
                            name: "bash".into(),
                        }));
                    }

                    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                    cx.send_notification(CancelNotification::new(sid.clone()))?;
                    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                    backend.push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                        base: dto::ToolRef {
                            sessionID: "ses_mock_1".into(),
                            assistantMessageID: "msg_mock_1".into(),
                            id: "call_a".into(),
                        },
                        content: None,
                        metadata: None,
                        executed: None,
                    }));
                    backend.push(dto::SessionEvent::ExecutionInterrupted(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));

                    let resp = prompt.block_task().await?;
                    assert_eq!(resp.stop_reason, acp::StopReason::Cancelled);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        let failed: Vec<(String, Option<String>)> = notifications
            .iter()
            .filter_map(|n| match &n.update {
                acp::SessionUpdate::ToolCallUpdate(u)
                    if u.fields.status == Some(acp::ToolCallStatus::Failed) =>
                {
                    Some((u.tool_call_id.0.to_string(), u.fields.title.clone()))
                }
                _ => None,
            })
            .collect();
        assert_eq!(failed.len(), 1, "only the still-open call is abandoned");
        assert_eq!(failed[0].0, "call_b");
        assert_eq!(failed[0].1.as_deref(), Some("Cancelled"));
        let completed = notifications.iter().any(|n| match &n.update {
            acp::SessionUpdate::ToolCallUpdate(u) => {
                u.tool_call_id.0.as_ref() == "call_a"
                    && u.fields.status == Some(acp::ToolCallStatus::Completed)
            }
            _ => false,
        });
        assert!(completed, "call_a completed during the drain");
    }

    #[tokio::test]
    async fn cancel_drain_stops_shell_terminal_pollers() {
        let backend = MockBackend::new();
        backend.set_shell_output("sh_z", vec![("z\n".to_string(), 12, 12)]);
        let svc = Arc::new(
            AgentService::new(Arc::clone(&backend) as Arc<dyn OpenCodeBackend>)
                .with_shell_terminal(true),
        );
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .on_receive_notification(
                |_notif: SessionNotification, _cx| async move { Ok(()) },
                on_receive_notification!(),
            )
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();

                    let prompt = cx.send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("run a shell"))],
                    ));
                    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                    backend.push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                        base: dto::ToolRef {
                            sessionID: "ses_mock_1".into(),
                            assistantMessageID: "msg_z".into(),
                            id: "call_z".into(),
                        },
                        name: "bash".into(),
                    }));
                    backend.push(dto::SessionEvent::ToolCalled(dto::ToolCalled {
                        base: dto::ToolRef {
                            sessionID: "ses_mock_1".into(),
                            assistantMessageID: "msg_z".into(),
                            id: "call_z".into(),
                        },
                        input: serde_json::json!({ "command": "sleep 30" }),
                        executed: Some(true),
                    }));
                    backend.push(dto::SessionEvent::ToolProgress(dto::ToolProgress {
                        base: dto::ToolRef {
                            sessionID: "ses_mock_1".into(),
                            assistantMessageID: "msg_z".into(),
                            id: "call_z".into(),
                        },
                        metadata: Some(dto::ToolProgressMeta {
                            sessionID: Some("ses_mock_1".into()),
                            status: Some("running".into()),
                            shellID: Some("sh_z".into()),
                        }),
                    }));

                    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                    cx.send_notification(CancelNotification::new(sid.clone()))?;
                    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                    backend.push(dto::SessionEvent::ExecutionInterrupted(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));

                    let resp = prompt.block_task().await?;
                    assert_eq!(resp.stop_reason, acp::StopReason::Cancelled);

                    let before = backend.recorded_shell_outputs().len();
                    tokio::time::sleep(std::time::Duration::from_millis(2200)).await;
                    let after = backend.recorded_shell_outputs().len();
                    assert!(
                        after <= before + 1,
                        "shell poller outlived the cancelled turn: {before} → {after} polls"
                    );
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn catalog_reload_pushes_full_config_option_state() {
        let backend = MockBackend::new();
        backend.set_agents(vec![
            wire_agent("orchestrator", "primary", false, None),
            wire_agent("build", "primary", false, None),
        ]);
        backend.set_models(catalog_models());
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _c, cx| async move {
                let _ = cx
                    .send_request(init_with_config_options())
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();

                backend.push(dto::SessionEvent::ModelUpdated(
                    dto::ModelOrProviderUpdated {},
                ));
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_mock_1".into(),
                }));

                let prompt_req = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("hi"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(prompt_req.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        let configs = config_option_pushes(&notifications);
        assert_eq!(configs.len(), 1, "one catalog reload push");
        let options = &configs[0].config_options;
        let agent = option_by_id(options, "agent");
        assert_eq!(agent.category, Some(acp::SessionConfigOptionCategory::Mode));
        assert_eq!(as_select(agent).current_value.0.as_ref(), "orchestrator");
        let model = option_by_id(options, "model");
        assert_eq!(
            model.category,
            Some(acp::SessionConfigOptionCategory::Model)
        );
        assert_eq!(as_select(model).current_value.0.as_ref(), "__default__");
        let groups = grouped(as_select(model));
        assert_eq!(groups[0].options[0].value.0.as_ref(), "__default__");
        assert_eq!(groups[0].options[0].name.as_str(), "Default");
    }

    fn wire_session(
        id: &str,
        title: Option<&str>,
        location: Option<&str>,
        updated_ms: Option<u64>,
    ) -> dto::SessionInfo {
        dto::SessionInfo {
            id: id.into(),
            fork: None,
            projectID: None,
            title: title.map(str::to_string),
            version: None,
            subpath: None,
            parentID: None,
            location: location.map(|d| dto::Location {
                directory: d.into(),
            }),
            agent: None,
            model: None,
            summary: None,
            cost: None,
            tokens: None,
            time: updated_ms.map(|ms| {
                serde_json::json!({
                    "created": ms,
                    "updated": ms,
                })
            }),
        }
    }

    async fn run_client<F, Fut>(
        svc: Arc<AgentService>,
        backend: Arc<MockBackend>,
        f: F,
    ) -> (Result<(), AcpError>, Arc<Mutex<Vec<SessionNotification>>>)
    where
        F: FnOnce(
                Arc<MockBackend>,
                Arc<Mutex<Vec<SessionNotification>>>,
                ConnectionTo<Agent>,
            ) -> Fut
            + Send
            + 'static,
        Fut: std::future::Future<Output = Result<(), AcpError>> + Send,
    {
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });
        let collected = Arc::new(Mutex::new(Vec::<SessionNotification>::new()));
        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .on_receive_notification(
                {
                    let collected = Arc::clone(&collected);
                    async move |notif: SessionNotification, _cx| {
                        collected.lock().expect("collected lock").push(notif);
                        Ok(())
                    }
                },
                on_receive_notification!(),
            )
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                let collected = Arc::clone(&collected);
                async move |cx| f(backend, collected, cx).await
            })
            .await;
        agent_task.abort();
        (outcome, collected)
    }

    async fn wait_for<F: Fn(&[SessionNotification]) -> bool>(
        collected: &Arc<Mutex<Vec<SessionNotification>>>,
        pred: F,
    ) {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if pred(&collected.lock().expect("collected lock")) {
                return;
            }
            if tokio::time::Instant::now() > deadline {
                panic!("notification did not arrive within 5s");
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    fn commands_pushes(collected: &[SessionNotification]) -> Vec<&acp::AvailableCommandsUpdate> {
        collected
            .iter()
            .filter_map(|n| match &n.update {
                acp::SessionUpdate::AvailableCommandsUpdate(u) => Some(u),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn steering_confirms_delivery_or_returns_input_to_the_client() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _) = run_client(svc, backend, |backend, _, cx| async move {
            let init = cx
                .send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            assert_eq!(
                init.meta.unwrap().get("steering"),
                Some(&serde_json::json!({"supported": true}))
            );
            let session = cx
                .send_request(acp::NewSessionRequest::new(std::env::temp_dir()))
                .block_task()
                .await?;
            let response = cx
                .send_request(agent_client_protocol::UntypedMessage::new(
                    "_session/steering",
                    serde_json::json!({
                        "sessionId": session.session_id,
                        "prompt": [{"type": "text", "text": "Adjust the plan"}],
                        "_meta": {"steering": {"idleBehavior": "promptRequired"}}
                    }),
                )?)
                .block_task()
                .await?;
            assert_eq!(
                response,
                serde_json::json!({"outcome": "promptRequired", "reason": "noRunningTurn"})
            );
            assert!(backend.prompt_bodies.lock().unwrap().is_empty());

            backend
                .active_sessions
                .lock()
                .unwrap()
                .insert(session.session_id.0.to_string());
            backend.set_prompt_inbox("msg_steer");
            backend.push(dto::SessionEvent::InboxDelivered(dto::InboxDelivered {
                sessionID: session.session_id.0.to_string(),
                inboxID: "msg_steer".into(),
            }));
            let prompt = acp::PromptRequest::new(
                session.session_id.clone(),
                vec![acp::ContentBlock::Text(acp::TextContent::new("Keep going"))],
            );
            let injected = cx
                .send_request(SteeringRequest(prompt.clone()))
                .block_task()
                .await?;
            assert_eq!(injected, serde_json::json!({"outcome": "injected"}));

            backend.set_prompt_inbox("msg_steer_race");
            backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                sessionID: session.session_id.0.to_string(),
            }));
            let prompt = prompt.meta(serde_json::Map::from_iter([(
                "steering".into(),
                serde_json::json!({"idleBehavior": "promptRequired"}),
            )]));
            let withdrawn = cx
                .send_request(SteeringRequest(prompt))
                .block_task()
                .await?;
            assert_eq!(withdrawn, response);
            assert_eq!(backend.prompt_bodies.lock().unwrap().len(), 2);
            Ok(())
        })
        .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn steering_started_new_turn_reports_failure_in_a_session_update() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(backend.clone()));
        let (outcome, _) = run_client(svc, backend, |backend, collected, cx| async move {
            cx.send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let session_id = cx
                .send_request(NewSessionRequest::new(test_cwd()))
                .block_task()
                .await?
                .session_id;
            backend.set_prompt_inbox("msg_steer_idle");
            backend.push(dto::SessionEvent::ExecutionFailed(dto::ExecutionFailed {
                session: dto::SessionRef {
                    sessionID: session_id.0.to_string(),
                },
                error: dto::StructuredError {
                    kind: Some("provider.auth".into()),
                    message: Some("previous turn failed".into()),
                },
            }));
            backend.push(dto::SessionEvent::InboxDelivered(dto::InboxDelivered {
                sessionID: session_id.0.to_string(),
                inboxID: "msg_steer_idle".into(),
            }));
            backend.push(dto::SessionEvent::ExecutionFailed(dto::ExecutionFailed {
                session: dto::SessionRef {
                    sessionID: session_id.0.to_string(),
                },
                error: dto::StructuredError {
                    kind: Some("provider.auth".into()),
                    message: Some("provider is not authenticated".into()),
                },
            }));

            let response = cx
                .send_request(SteeringRequest(acp::PromptRequest::new(
                    session_id.clone(),
                    vec![acp::ContentBlock::Text(acp::TextContent::new("Start work"))],
                )))
                .block_task()
                .await?;
            assert_eq!(response, serde_json::json!({"outcome": "startedNewTurn"}));
            wait_for(&collected, |updates| {
                updates.iter().any(|update| {
                    update.session_id == session_id
                        && matches!(&update.update, acp::SessionUpdate::SessionInfoUpdate(info)
                        if info.meta.as_ref().is_some_and(|meta| {
                                meta["opencode/steering"]["error"]["data"]["message"]
                                    == "provider is not authenticated"
                        }))
                })
            })
            .await;
            assert_eq!(backend.recorded_prompt_bodies().len(), 1);
            Ok(())
        })
        .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn initialize_negotiates_v1_when_client_requests_v2() {
        use agent_client_protocol::{
            Channel, RawJsonRpcId, RawJsonRpcMessage, RawJsonRpcResponse, TransportFrame,
        };

        let svc = Arc::new(AgentService::new(MockBackend::new()));
        let (mut client, agent) = Channel::duplex();
        let agent_task = tokio::spawn(async move { svc.serve(agent).await });
        let request = RawJsonRpcMessage::request(
            "initialize".into(),
            serde_json::json!({
                "protocolVersion": 2,
                "info": { "name": "test-client", "version": "1.0.0" },
                "capabilities": {}
            }),
            RawJsonRpcId::Number(1),
        )
        .expect("valid initialize request");
        client
            .tx
            .unbounded_send(TransportFrame::Single(request))
            .expect("send initialize request");

        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), client.rx.next())
            .await
            .expect("initialize response timed out")
            .expect("agent closed without an initialize response");
        agent_task.abort();

        let TransportFrame::Single(RawJsonRpcMessage::Response(RawJsonRpcResponse::Result {
            id,
            result,
            ..
        })) = frame
        else {
            panic!("expected a successful initialize response, got {frame:?}");
        };
        assert_eq!(id, RawJsonRpcId::Number(1));
        assert_eq!(result["protocolVersion"], 1);
    }

    #[tokio::test]
    async fn initialize_advertises_list_delete_resume_close_fork_capabilities() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |_backend, _collected, cx| async move {
                let init = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let caps = init.agent_capabilities;
                assert!(caps.load_session);
                assert!(
                    caps.session_capabilities.list.is_some(),
                    "session/list advertised"
                );
                assert!(
                    caps.session_capabilities.delete.is_some(),
                    "session/delete advertised"
                );
                assert!(
                    caps.session_capabilities.resume.is_some(),
                    "session/resume advertised"
                );
                assert!(
                    caps.session_capabilities.close.is_some(),
                    "session/close advertised"
                );
                assert!(
                    caps.session_capabilities.fork.is_some(),
                    "session/fork advertised"
                );
                assert!(caps.session_capabilities.additional_directories.is_none());
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn initialize_reports_a_failed_connection_setup_as_an_error() {
        let backend = MockBackend::new();
        backend.set_ensure_ready_error(
            "cannot reach the opencode server at http://127.0.0.1:47779: connection refused; \
             tried starting one (`opencode serve --service`) but: the `opencode` executable \
             was not found on PATH",
        );
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |_backend, _c, cx| async move {
                let err = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await
                    .expect_err("a failed connection setup must fail initialize");
                assert_eq!(err.code, agent_client_protocol::ErrorCode::INTERNAL_ERROR);
                let message = err.message;
                assert!(
                    message.contains("tried starting one"),
                    "the start attempt is part of the report: {message}"
                );
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn list_sessions_passes_cursor_and_maps_session_info() {
        let backend = MockBackend::new();
        backend.set_sessions(vec![
            wire_session(
                "ses_list_1",
                Some("checkout review"),
                Some("/tmp/elsewhere"),
                Some(1_791_023_018_226),
            ),
            wire_session("ses_list_2", None, None, None),
        ]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |_backend, _collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let resp = cx
                    .send_request(
                        acp::ListSessionsRequest::new()
                            .cwd(std::path::PathBuf::from(fixture_cwd()))
                            .cursor("tok-7"),
                    )
                    .block_task()
                    .await?;
                assert_eq!(resp.next_cursor.as_deref(), Some("tok-7"));
                assert_eq!(resp.sessions.len(), 2);
                let s1 = &resp.sessions[0];
                assert_eq!(s1.session_id.0.as_ref(), "ses_list_1");
                assert_eq!(s1.cwd.to_string_lossy().as_ref(), "/tmp/elsewhere");
                assert_eq!(s1.title.as_deref(), Some("checkout review"));
                assert_eq!(s1.updated_at.as_deref(), Some("2026-10-03T10:23:38Z"));
                let s2 = &resp.sessions[1];
                assert_eq!(s2.cwd.to_string_lossy().as_ref(), fixture_cwd());
                assert!(s2.title.is_none());
                assert!(s2.updated_at.is_none());
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        assert_eq!(
            backend.recorded_list_calls(),
            vec![(Some(fixture_cwd().into()), Some("tok-7".into()))]
        );
    }

    #[tokio::test]
    async fn resume_registers_without_replaying_and_prompt_works() {
        let backend = MockBackend::new();
        backend.set_messages(vec![]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let resp = cx
                    .send_request(acp::ResumeSessionRequest::new(
                        "ses_never_loaded",
                        fixture_cwd(),
                    ))
                    .block_task()
                    .await?;
                assert!(
                    resp.modes.is_none(),
                    "empty catalog omits the modes payload"
                );
                assert!(resp.config_options.is_none());
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_never_loaded".into(),
                }));
                let prompt = cx
                    .send_request(PromptRequest::new(
                        "ses_never_loaded",
                        vec![ContentBlock::Text(TextContent::new("hi"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        assert!(
            backend.messages_called.load(Ordering::SeqCst),
            "resume fetches messages for the mode metadata"
        );
        let notifications = collected.lock().expect("collected lock");
        assert!(
            notifications.is_empty(),
            "zero updates around resume (no replay, no push): got {}",
            notifications.len()
        );
    }

    #[tokio::test]
    async fn delete_calls_backend_and_unregisters() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |_backend, _collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let _ = cx
                    .send_request(acp::DeleteSessionRequest::new(sid.clone()))
                    .block_task()
                    .await?;
                let err = cx
                    .send_request(PromptRequest::new(
                        sid,
                        vec![ContentBlock::Text(TextContent::new("hi"))],
                    ))
                    .block_task()
                    .await
                    .expect_err("deleted session must be unknown");
                assert_eq!(err.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        assert_eq!(backend.recorded_deleted(), vec!["ses_mock_1".to_string()]);
    }

    #[tokio::test]
    async fn close_cancels_inflight_turn_and_unregisters() {
        let backend = MockBackend::new();
        backend.set_running_job_sequence(vec![
            vec![job("ses_mock_1", "job_close", "running")],
            Vec::new(),
        ]);
        let interrupt_seen = backend.install_interrupt_seen();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |_backend, _collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let _ = cx
                    .send_request(acp::CloseSessionRequest::new(sid.clone()))
                    .block_task()
                    .await?;
                let err = cx
                    .send_request(PromptRequest::new(
                        sid,
                        vec![ContentBlock::Text(TextContent::new("hi"))],
                    ))
                    .block_task()
                    .await
                    .expect_err("closed session must be unknown");
                assert_eq!(err.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        tokio::time::timeout(std::time::Duration::from_secs(5), interrupt_seen)
            .await
            .expect("close must interrupt opencode")
            .expect("interrupt oneshot fired");
        assert!(
            backend.interrupted.load(Ordering::SeqCst),
            "interrupt call observed"
        );
        assert_eq!(backend.recorded_cancelled_jobs(), vec!["job_close"]);
    }

    #[tokio::test]
    async fn close_unknown_session_is_noop_success() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) =
            run_client(svc, Arc::clone(&backend), move |_b, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let _ = cx
                    .send_request(acp::CloseSessionRequest::new("ses_never_opened"))
                    .block_task()
                    .await?;
                Ok(())
            })
            .await;
        outcome.expect("client run ok");
        assert!(
            !backend.interrupted.load(Ordering::SeqCst),
            "no interrupt without a tracked session"
        );
    }

    #[tokio::test]
    async fn remote_session_cursor_ids_match_replay_and_require_opt_in() {
        for opted_in in [false, true] {
            let backend = MockBackend::new();
            backend.repeat_messages.store(true, Ordering::SeqCst);
            backend.set_messages(
                serde_json::from_value(serde_json::json!([
                    {"id":"msg_end_2","type":"idle"},
                    {"id":"msg_second","type":"user","text":"msg_second"},
                    {"id":"msg_end_1","type":"idle"},
                    {"id":"msg_first","type":"user","text":"msg_first"}
                ]))
                .unwrap(),
            );
            let svc = Arc::new(AgentService::new(backend.clone()));
            let (outcome, _) = run_client(svc, backend, move |backend, collected, cx| async move {
                let mut initialize = InitializeRequest::new(ProtocolVersion::V1);
                if opted_in {
                    initialize = initialize.client_capabilities(
                        acp::ClientCapabilities::new().session(
                            acp::ClientSessionCapabilities::new()
                                .cursors(acp::SessionCursorsCapabilities::new()),
                        ),
                    );
                }
                cx.send_request(initialize).block_task().await?;
                let session = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?
                    .session_id;
                wait_for_listener(&backend).await;
                let session_ref = || dto::SessionRef {
                    sessionID: session.to_string(),
                };
                for (prompt, terminal) in [("msg_first", "msg_end_1"), ("msg_second", "msg_end_2")]
                {
                    backend.remote_push(dto::SessionEvent::ExecutionStarted(session_ref()));
                    backend.remote_push(dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                        inboxID: prompt.into(),
                        sessionID: Some(session.to_string()),
                        item: Some(dto::InboxEventItem {
                            kind: Some("user".into()),
                            payload: Some(dto::InboxPayload {
                                text: Some(prompt.into()),
                                files: None,
                            }),
                        }),
                    }));
                    backend.remote_deliver(&session.0, prompt);
                    backend.remote_push(dto::SessionEvent::TerminalRecord {
                        event: Box::new(dto::SessionEvent::ExecutionSucceeded(session_ref())),
                        message_id: terminal.into(),
                    });
                }
                wait_for(&collected, |updates| {
                    updates.iter().any(|notice| match &notice.update {
                        acp::SessionUpdate::CursorUpdate(cursor) if opted_in => {
                            cursor.cursor_id.0.ends_with("/msg_end_2")
                        }
                        acp::SessionUpdate::UserMessageChunk(chunk) if !opted_in => chunk
                            .message_id
                            .as_ref()
                            .is_some_and(|id| id.0.as_ref() == "msg_second"),
                        _ => false,
                    })
                })
                .await;
                let take_ids = || {
                    std::mem::take(&mut *collected.lock().unwrap())
                        .into_iter()
                        .filter_map(|notice| match notice.update {
                            acp::SessionUpdate::CursorUpdate(cursor) => Some(cursor.cursor_id),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                };
                let live = take_ids();
                assert_eq!(live.len(), if opted_in { 3 } else { 0 });
                cx.send_request(acp::LoadSessionRequest::new(session, fixture_cwd()))
                    .block_task()
                    .await?;
                assert_eq!(take_ids(), live);
                Ok(())
            })
            .await;
            outcome.expect("client run ok");
        }
    }

    #[tokio::test]
    async fn local_prompt_without_output_gets_an_end_cursor_only_after_replay() {
        let backend = MockBackend::new();
        backend.set_prompt_inbox("msg_own_prompt");
        backend.repeat_messages.store(true, Ordering::SeqCst);
        backend.set_messages(
            serde_json::from_value(serde_json::json!([
                {"id":"msg_end_1","type":"idle"},
                {"id":"msg_previous","type":"user","text":"Previous"}
            ]))
            .unwrap(),
        );
        let svc = Arc::new(AgentService::new(backend.clone()));
        let (outcome, collected) = run_client(svc, backend, |backend, collected, cx| async move {
            cx.send_request(
                InitializeRequest::new(ProtocolVersion::V1).client_capabilities(
                    acp::ClientCapabilities::new().session(
                        acp::ClientSessionCapabilities::new()
                            .cursors(acp::SessionCursorsCapabilities::new()),
                    ),
                ),
            )
            .block_task()
            .await?;
            let session = acp::SessionId::new("ses_mock_1");
            cx.send_request(acp::LoadSessionRequest::new(session.clone(), fixture_cwd()))
                .block_task()
                .await?;
            backend.set_messages(
                serde_json::from_value(serde_json::json!([
                    {"id":"msg_end_2","type":"idle"},
                    {"id":"msg_own_prompt","type":"user","text":"Own prompt"},
                    {"id":"msg_end_1","type":"idle"},
                    {"id":"msg_previous","type":"user","text":"Previous"}
                ]))
                .unwrap(),
            );
            let session_ref = || dto::SessionRef {
                sessionID: session.to_string(),
            };
            backend.push(dto::SessionEvent::ExecutionStarted(session_ref()));
            backend.push(dto::SessionEvent::InboxDelivered(dto::InboxDelivered {
                sessionID: session.to_string(),
                inboxID: "msg_own_prompt".into(),
            }));
            backend.push(dto::SessionEvent::TerminalRecord {
                event: Box::new(dto::SessionEvent::ExecutionSucceeded(session_ref())),
                message_id: "msg_end_2".into(),
            });
            cx.send_request(PromptRequest::new(
                session.clone(),
                vec![ContentBlock::Text(TextContent::new("Own prompt"))],
            ))
            .block_task()
            .await?;
            assert!(!collected.lock().unwrap().iter().any(|notice| matches!(&notice.update,
                acp::SessionUpdate::CursorUpdate(cursor) if cursor.cursor_id.0.ends_with("/after/msg_end_2"))));
            cx.send_request(acp::LoadSessionRequest::new(session, fixture_cwd()))
                .block_task()
                .await?;
            Ok(())
        })
        .await;
        outcome.expect("client run ok");
        let updates = collected.lock().unwrap();
        let before = updates.iter().find_map(|notice| match &notice.update {
            acp::SessionUpdate::CursorUpdate(cursor)
                if cursor.cursor_id.0.ends_with("/before/msg_own_prompt") =>
            {
                cursor.anchor.as_ref()
            }
            _ => None,
        });
        assert!(
            matches!(before, Some(acp::CursorAnchor::UserMessage(anchor))
            if anchor.message_id.0.as_ref() == "msg_previous"
                && anchor.position == acp::CursorAnchorPosition::After)
        );
        assert!(updates.iter().any(|notice| matches!(&notice.update,
            acp::SessionUpdate::CursorUpdate(cursor) if cursor.cursor_id.0.ends_with("/after/msg_end_2") && matches!(
                &cursor.anchor,
                Some(acp::CursorAnchor::UserMessage(anchor)) if anchor.message_id.0.as_ref() == "msg_own_prompt"
                    && anchor.position == acp::CursorAnchorPosition::After
            )
        )));
    }

    #[tokio::test]
    async fn session_cursors_fork_at_replayed_boundaries_only_in_their_session() {
        let backend = MockBackend::new();
        backend.repeat_messages.store(true, Ordering::SeqCst);
        backend.set_fork(wire_session("ses_fork_1", None, None, None));
        backend.set_messages(
            serde_json::from_value(serde_json::json!([
                {"id":"msg_end_2","type":"idle"},
                {"id":"msg_steer","type":"user","text":"Steer"},
                {"id":"msg_turn_2","type":"user","text":"Second"},
                {"id":"msg_model","type":"model-switched"},
                {"id":"msg_silent_end","type":"idle"},
                {"id":"msg_compaction","type":"compaction","status":"completed"},
                {"id":"msg_end_1","type":"idle"},
                {"id":"msg_turn_1","type":"user","text":"First"}
            ]))
            .unwrap(),
        );
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _) = run_client(svc, Arc::clone(&backend), |_, collected, cx| async move {
            cx.send_request(
                InitializeRequest::new(ProtocolVersion::V1).client_capabilities(
                    acp::ClientCapabilities::new().session(
                        acp::ClientSessionCapabilities::new()
                            .cursors(acp::SessionCursorsCapabilities::new()),
                    ),
                ),
            )
            .block_task()
            .await?;
            let session = acp::SessionId::new("ses_parent");
            cx.send_request(acp::LoadSessionRequest::new(session.clone(), fixture_cwd()))
                .block_task()
                .await?;
            let cursors: Vec<_> = collected
                .lock()
                .unwrap()
                .iter()
                .filter_map(|notice| match &notice.update {
                    acp::SessionUpdate::CursorUpdate(cursor) => Some(cursor.cursor_id.clone()),
                    _ => None,
                })
                .collect();
            assert_eq!(
                cursors.iter().map(|id| id.0.as_ref()).collect::<Vec<_>>(),
                [
                    "ses_parent/after/msg_end_1",
                    "ses_parent/before/msg_turn_2",
                    "ses_parent/after/msg_end_2",
                ]
            );
            for cursor in &cursors {
                cx.send_request(
                    acp::ForkSessionRequest::new(session.clone(), fixture_cwd())
                        .cursor_id(cursor.clone()),
                )
                .block_task()
                .await?;
            }
            for (session, cursor) in [
                ("ses_other", cursors[0].clone()),
                (
                    "ses_parent",
                    acp::CursorId::new("ses_parent/before/msg_steer"),
                ),
                (
                    "ses_parent",
                    acp::CursorId::new("ses_parent/before/msg_turn_1"),
                ),
                (
                    "ses_parent",
                    acp::CursorId::new("ses_parent/after/msg_silent_end"),
                ),
            ] {
                let error = cx
                    .send_request(
                        acp::ForkSessionRequest::new(session, fixture_cwd()).cursor_id(cursor),
                    )
                    .block_task()
                    .await
                    .unwrap_err();
                assert_eq!(error.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
            }
            Ok(())
        })
        .await;
        outcome.expect("client run ok");
        assert_eq!(
            *backend.fork_boundaries.lock().unwrap(),
            [
                Some(dto::ForkBoundary::Before("msg_compaction".into())),
                Some(dto::ForkBoundary::Before("msg_turn_2".into())),
                Some(dto::ForkBoundary::Through("msg_end_2".into())),
            ]
        );
    }

    #[tokio::test]
    async fn child_session_compaction_boundary_stays_unforkable() {
        let backend = MockBackend::new();
        backend.repeat_messages.store(true, Ordering::SeqCst);
        let mut child = wire_session("ses_child", None, Some(fixture_cwd().as_str()), None);
        child.parentID = Some("ses_root".into());
        backend.set_session(child);
        backend.set_fork(wire_session("ses_child_fork", None, None, None));
        backend.set_messages(
            serde_json::from_value(serde_json::json!([
                {"id":"msg_end_2","type":"idle"},
                {"id":"msg_compaction","type":"compaction","status":"completed"},
                {"id":"msg_end_1","type":"idle"},
                {"id":"msg_first","type":"user","text":"First"}
            ]))
            .unwrap(),
        );
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) =
            run_client(svc, Arc::clone(&backend), |_, collected, cx| async move {
                cx.send_request(
                    InitializeRequest::new(ProtocolVersion::V1).client_capabilities(
                        acp::ClientCapabilities::new().session(
                            acp::ClientSessionCapabilities::new()
                                .cursors(acp::SessionCursorsCapabilities::new())
                                .compaction(acp::CompactionCapabilities::new()),
                        ),
                    ),
                )
                .block_task()
                .await?;
                let session = acp::SessionId::new("ses_child");
                cx.send_request(acp::LoadSessionRequest::new(session.clone(), fixture_cwd()))
                    .block_task()
                    .await?;
                let cursors: Vec<_> = collected
                    .lock()
                    .unwrap()
                    .iter()
                    .filter_map(|notice| match &notice.update {
                        acp::SessionUpdate::CursorUpdate(cursor) => Some(cursor.cursor_id.clone()),
                        _ => None,
                    })
                    .collect();
                assert_eq!(
                    cursors.iter().map(|id| id.0.as_ref()).collect::<Vec<_>>(),
                    ["ses_child/after/msg_end_1"],
                    "a child replays compactions as markers, so its compaction-only turn gets no cursor"
                );
                cx.send_request(
                    acp::ForkSessionRequest::new(session.clone(), fixture_cwd())
                        .cursor_id(cursors[0].clone()),
                )
                .block_task()
                .await?;
                let error = cx
                    .send_request(
                        acp::ForkSessionRequest::new(session, fixture_cwd())
                            .cursor_id(acp::CursorId::new("ses_child/after/msg_end_2")),
                    )
                    .block_task()
                    .await
                    .unwrap_err();
                assert_eq!(error.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
                Ok(())
            })
            .await;
        outcome.expect("client run ok");
        assert_eq!(
            *backend.fork_boundaries.lock().unwrap(),
            [Some(dto::ForkBoundary::Before("msg_compaction".into()))]
        );
    }

    #[tokio::test]
    async fn fork_registers_new_session_and_prompt_routes() {
        let backend = MockBackend::new();
        let mut fork_info = wire_session("ses_fork_1", None, Some(fixture_cwd().as_str()), None);
        fork_info.agent = Some("orchestrator".into());
        backend.set_fork(fork_info);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let parent = ns.session_id.clone();
                let fork = cx
                    .send_request(acp::ForkSessionRequest::new(parent.clone(), fixture_cwd()))
                    .block_task()
                    .await?;
                assert_eq!(fork.session_id.0.as_ref(), "ses_fork_1");
                assert!(
                    fork.modes.is_none(),
                    "empty catalog omits the modes payload"
                );
                assert!(fork.config_options.is_none());
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_fork_1".into(),
                }));
                let prompt = cx
                    .send_request(PromptRequest::new(
                        fork.session_id,
                        vec![ContentBlock::Text(TextContent::new("hi"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        assert_eq!(
            backend.recorded_forked(),
            vec!["ses_mock_1".to_string()],
            "fork called on the parent session"
        );
    }

    #[tokio::test]
    async fn fork_inherits_agent_and_model_into_modes_and_config_options() {
        let backend = MockBackend::new();
        backend.set_agents(vec![wire_agent("orchestrator", "primary", false, None)]);
        backend.set_models(catalog_models());
        backend.set_fork({
            let mut info = wire_session("ses_fork_1", None, Some("/tmp"), None);
            info.agent = Some("orchestrator".into());
            info.model = Some(dto::ModelRef {
                id: "GLM-5.3-astra".into(),
                providerID: "astra".into(),
                variant: None,
            });
            info
        });
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |_backend, _collected, cx| async move {
                let _ = cx
                    .send_request(init_with_config_options())
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let fork = cx
                    .send_request(acp::ForkSessionRequest::new(ns.session_id, fixture_cwd()))
                    .block_task()
                    .await?;
                let modes = fork.modes.as_ref().expect("modes payload present");
                assert_eq!(modes.current_mode_id.0.as_ref(), "orchestrator");
                assert_eq!(modes.available_modes.len(), 1);
                let opts = fork
                    .config_options
                    .as_ref()
                    .expect("config options present");
                let agent = as_select(option_by_id(opts, "agent"));
                assert_eq!(agent.current_value.0.as_ref(), "orchestrator");
                let model = as_select(option_by_id(opts, "model"));
                assert_eq!(model.current_value.0.as_ref(), "astra/GLM-5.3-astra");
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn fork_backend_error_surfaces_as_internal_error() {
        let backend = MockBackend::new();
        backend.fail_fork();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |_backend, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let err = cx
                    .send_request(acp::ForkSessionRequest::new(ns.session_id, test_cwd()))
                    .block_task()
                    .await
                    .expect_err("backend fork failure must surface");
                assert_eq!(err.code, agent_client_protocol::ErrorCode::INTERNAL_ERROR);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn fork_rejects_relative_cwd_without_backend_call() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |_backend, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let err = cx
                    .send_request(acp::ForkSessionRequest::new("ses_any", "relative/path"))
                    .block_task()
                    .await
                    .expect_err("relative cwd must be rejected");
                assert_eq!(err.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        assert!(
            backend.recorded_forked().is_empty(),
            "a rejected fork must not reach the backend"
        );
    }

    #[tokio::test]
    async fn commands_push_after_new_session_not_gated_on_fetch() {
        let backend = MockBackend::new();
        backend.set_commands(vec![
            serde_json::json!({ "name": "review", "description": "review changes" }),
            serde_json::json!({ "name": "changelog" }),
        ]);
        let gate = backend.gate_commands();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |_backend, collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns_fut = cx.send_request(NewSessionRequest::new(test_cwd()));
                let ns =
                    tokio::time::timeout(std::time::Duration::from_secs(10), ns_fut.block_task())
                        .await
                        .expect(
                            "newSession response within 10s (must not wait for the command fetch)",
                        )
                        .expect("newSession ok");
                let sid = ns.session_id.clone();
                let _ = gate.send(());
                wait_for(&collected, |n| !commands_pushes(n).is_empty()).await;
                assert_eq!(sid.0.as_ref(), "ses_mock_1");
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let notifications = collected.lock().expect("collected lock");
        assert!(
            notifications
                .iter()
                .all(|n| &*n.session_id.0 == "ses_mock_1")
        );
        let pushes = commands_pushes(&notifications);
        assert_eq!(pushes.len(), 1, "one push per newSession");
        assert_eq!(pushes[0].available_commands.len(), 3);
        let c0 = &pushes[0].available_commands[0];
        assert_eq!(c0.name.as_str(), "review");
        assert_eq!(c0.description.as_str(), "review changes");
        assert!(c0.input.is_none());
        let c1 = &pushes[0].available_commands[1];
        assert_eq!(c1.name.as_str(), "changelog");
        assert_eq!(
            c1.description.as_str(),
            "",
            "missing wire description defaults to empty"
        );
        let c2 = &pushes[0].available_commands[2];
        assert_eq!(c2.name.as_str(), "compact");
        assert_eq!(c2.description.as_str(), "Compact the session");
    }

    #[tokio::test]
    async fn load_and_resume_trigger_commands_push() {
        let backend = MockBackend::new();
        backend.set_commands(vec![
            serde_json::json!({ "name": "commit", "description": "git commit" }),
        ]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |_backend, collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let _ = cx
                    .send_request(LoadSessionRequest::new("ses_mock_1", fixture_cwd()))
                    .block_task()
                    .await?;
                let resume = cx
                    .send_request(acp::ResumeSessionRequest::new("ses_mock_2", fixture_cwd()))
                    .block_task()
                    .await?;
                assert!(
                    resume.modes.is_none(),
                    "empty catalog omits the modes payload"
                );
                wait_for(&collected, |n| commands_pushes(n).len() >= 2).await;
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let notifications = collected.lock().expect("collected lock");
        let pushes = commands_pushes(&notifications);
        assert_eq!(pushes.len(), 2, "load and resume each push once");
        let sessions: std::collections::BTreeSet<&str> = notifications
            .iter()
            .filter_map(|n| {
                matches!(&n.update, acp::SessionUpdate::AvailableCommandsUpdate(_))
                    .then_some(&*n.session_id.0)
            })
            .collect();
        assert_eq!(
            sessions.into_iter().collect::<Vec<_>>(),
            vec!["ses_mock_1", "ses_mock_2"]
        );
        assert!(pushes.iter().all(|p| p.available_commands.len() == 2));
        assert_eq!(pushes[0].available_commands[0].name.as_str(), "commit");
        assert_eq!(pushes[0].available_commands[1].name.as_str(), "compact");
    }

    #[tokio::test]
    async fn commands_push_includes_skills_with_collisions_dropped() {
        let backend = MockBackend::new();
        backend.set_commands(vec![serde_json::json!({
            "name": "review",
            "description": "review changes"
        })]);
        backend.set_skills(vec![
            serde_json::json!({
                "id": "review",
                "name": "Review",
                "description": "collides with the command — dropped"
            }),
            serde_json::json!({
                "id": "git-release",
                "name": "Git Release",
                "description": "prepare a release"
            }),
            serde_json::json!({ "id": "no-desc", "name": "No Desc" }),
            serde_json::json!({
                "id": "compact",
                "name": "Compact",
                "description": "the builtin's name — dropped"
            }),
        ]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |_backend, collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let _ = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                wait_for(&collected, |n| !commands_pushes(n).is_empty()).await;
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let notifications = collected.lock().expect("collected lock");
        let pushes = commands_pushes(&notifications);
        assert_eq!(pushes.len(), 1);
        let names: Vec<&str> = pushes[0]
            .available_commands
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(names, vec!["review", "compact", "git-release", "no-desc"]);
        assert_eq!(
            pushes[0].available_commands[2].description.as_str(),
            "prepare a release"
        );
        assert_eq!(
            pushes[0].available_commands[3].description.as_str(),
            "No Desc",
            "a description-less skill falls back to its display name"
        );
        assert!(
            pushes[0]
                .available_commands
                .iter()
                .all(|c| c.input.is_none())
        );
        assert_eq!(
            backend.recorded_listed_directories(),
            vec![
                ("command".to_string(), test_cwd()),
                ("skill".to_string(), test_cwd()),
            ]
        );
    }

    #[tokio::test]
    async fn catalog_events_republish_on_change_and_skip_when_unchanged() {
        let backend = MockBackend::new();
        backend.set_commands(vec![serde_json::json!({
            "name": "review",
            "description": "review changes"
        })]);
        backend.set_skills(vec![serde_json::json!({
            "id": "git-release",
            "name": "Git Release",
            "description": "prepare a release"
        })]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let _ = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                wait_for(&collected, |n| !commands_pushes(n).is_empty()).await;
                assert_eq!(
                    commands_pushes(&collected.lock().expect("c"))[0]
                        .available_commands
                        .len(),
                    3
                );
                wait_for_listener(&backend).await;

                backend.set_skills(vec![serde_json::json!({
                    "id": "git-release",
                    "name": "Git Release",
                    "description": "changed"
                })]);
                backend.remote_push(dto::SessionEvent::CatalogUpdated(dto::CatalogUpdated {
                    kind: "skill.updated".to_string(),
                    location: Some(dto::Location {
                        directory: test_cwd(),
                    }),
                }));
                wait_for(&collected, |n| commands_pushes(n).len() >= 2).await;
                assert_eq!(
                    commands_pushes(&collected.lock().expect("c"))[1].available_commands[2]
                        .description
                        .as_str(),
                    "changed"
                );

                backend.set_skills(vec![serde_json::json!({
                    "id": "git-release",
                    "name": "Git Release",
                    "description": "changed"
                })]);
                backend.remote_push(dto::SessionEvent::CatalogUpdated(dto::CatalogUpdated {
                    kind: "command.updated".to_string(),
                    location: None,
                }));
                let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
                while backend.recorded_listed_directories().len() < 6 {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "the unchanged-catalog reload never ran"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                assert_eq!(
                    commands_pushes(&collected.lock().expect("c")).len(),
                    2,
                    "an unchanged catalog never republishes"
                );
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
    }

    #[test]
    fn epoch_ms_to_iso_formats_utc_timestamp() {
        assert_eq!(epoch_ms_to_iso(0), Some("1970-01-01T00:00:00Z".into()));
        assert_eq!(
            epoch_ms_to_iso(86_400_000),
            Some("1970-01-02T00:00:00Z".into())
        );
        assert_eq!(
            epoch_ms_to_iso(1_791_023_018_226),
            Some("2026-10-03T10:23:38Z".into())
        );
        assert_eq!(
            epoch_ms_to_iso(1_791_023_018_226 + 999),
            Some("2026-10-03T10:23:39Z".into())
        );
        assert_eq!(
            epoch_ms_to_iso(951_782_400_000),
            Some("2000-02-29T00:00:00Z".into())
        );
        assert_eq!(epoch_ms_to_iso(-1), Some("1969-12-31T23:59:59Z".into()));
    }

    fn wire_agent(id: &str, mode: &str, hidden: bool, description: Option<&str>) -> dto::AgentInfo {
        dto::AgentInfo {
            id: id.into(),
            name: id.into(),
            mode: Some(mode.into()),
            hidden,
            description: description.map(str::to_string),
            model: None,
        }
    }

    fn agent_selected(sid: &str, agent: &str) -> dto::SessionEvent {
        dto::SessionEvent::AgentSelected(dto::SessionAgentSelected {
            sessionID: sid.into(),
            agent: agent.into(),
        })
    }

    fn wire_msg(kind: &str, agent: Option<&str>) -> dto::MessageRecord {
        dto::MessageRecord {
            kind: kind.into(),
            id: format!("{kind}-rec"),
            files: None,
            text: None,
            agent: agent.map(str::to_string),
            model: None,
            content: None,
            finish: None,
            rawFinish: None,
            cost: None,
            tokens: None,
            time: None,
            status: None,
            summary: None,
            reason: None,
            error: None,
        }
    }

    fn mode_updates(n: &[SessionNotification]) -> Vec<&acp::CurrentModeUpdate> {
        n.iter()
            .filter_map(|n| match &n.update {
                acp::SessionUpdate::CurrentModeUpdate(u) => Some(u),
                _ => None,
            })
            .collect()
    }

    fn init_with_config_options() -> InitializeRequest {
        InitializeRequest::new(ProtocolVersion::V1).client_capabilities(
            ClientCapabilities::new().session(
                ClientSessionCapabilities::new()
                    .config_options(SessionConfigOptionsCapabilities::new()),
            ),
        )
    }

    fn catalog_models() -> Vec<dto::ModelInfo> {
        vec![
            dto::ModelInfo {
                id: "GLM-5.3-astra".into(),
                modelID: Some("GLM-5.3-astra".into()),
                providerID: "astra".into(),
                name: Some("GLM 5.3".into()),
                limit: Some(dto::ModelLimit {
                    context: Some(500_000),
                }),
                variants: vec![
                    dto::ModelVariant { id: "low".into() },
                    dto::ModelVariant {
                        id: "medium".into(),
                    },
                    dto::ModelVariant { id: "high".into() },
                ],
            },
            dto::ModelInfo {
                id: "deepseek_v4_flash_code".into(),
                modelID: None,
                providerID: "astra".into(),
                name: None,
                limit: None,
                variants: Vec::new(),
            },
            dto::ModelInfo {
                id: "gpt-6".into(),
                modelID: None,
                providerID: "openai".into(),
                name: Some("GPT-6".into()),
                limit: None,
                variants: vec![
                    dto::ModelVariant { id: "low".into() },
                    dto::ModelVariant { id: "high".into() },
                ],
            },
            dto::ModelInfo {
                id: "gpt-6-medium".into(),
                modelID: None,
                providerID: "openai".into(),
                name: Some("GPT-6 Medium".into()),
                limit: None,
                variants: vec![dto::ModelVariant {
                    id: "medium".into(),
                }],
            },
        ]
    }

    fn config_option_pushes(n: &[SessionNotification]) -> Vec<&acp::ConfigOptionUpdate> {
        n.iter()
            .filter_map(|n| match &n.update {
                acp::SessionUpdate::ConfigOptionUpdate(u) => Some(u),
                _ => None,
            })
            .collect()
    }

    fn option_by_id<'a>(
        options: &'a [acp::SessionConfigOption],
        id: &str,
    ) -> &'a acp::SessionConfigOption {
        options
            .iter()
            .find(|o| o.id.0.as_ref() == id)
            .unwrap_or_else(|| panic!("config option {id:?} missing"))
    }

    fn as_select(option: &acp::SessionConfigOption) -> &acp::SessionConfigSelect {
        match &option.kind {
            acp::SessionConfigKind::Select(s) => s,
            _ => panic!("expected a select option, got {:?}", option.kind),
        }
    }

    fn grouped(select: &acp::SessionConfigSelect) -> &[acp::SessionConfigSelectGroup] {
        match &select.options {
            acp::SessionConfigSelectOptions::Grouped(g) => g,
            _ => panic!("expected grouped options"),
        }
    }

    fn ungrouped(select: &acp::SessionConfigSelect) -> &[acp::SessionConfigSelectOption] {
        match &select.options {
            acp::SessionConfigSelectOptions::Ungrouped(o) => o,
            _ => panic!("expected ungrouped options"),
        }
    }

    fn model_selected(sid: &str, provider: &str, id: &str) -> dto::SessionEvent {
        dto::SessionEvent::ModelSelected(dto::SessionModelSelected {
            sessionID: sid.into(),
            model: dto::ModelRef {
                id: id.into(),
                providerID: provider.into(),
                variant: None,
            },
        })
    }

    fn wire_msg_model(
        kind: &str,
        agent: Option<&str>,
        model: Option<dto::ModelRef>,
    ) -> dto::MessageRecord {
        dto::MessageRecord {
            kind: kind.into(),
            id: format!("{kind}-rec"),
            files: None,
            text: None,
            agent: agent.map(str::to_string),
            model,
            content: None,
            finish: None,
            rawFinish: None,
            cost: None,
            tokens: None,
            time: None,
            status: None,
            summary: None,
            reason: None,
            error: None,
        }
    }

    #[tokio::test]
    async fn new_session_responds_with_filtered_modes_and_default_mode() {
        let backend = MockBackend::new();
        backend.set_agents(vec![
            wire_agent(
                "orchestrator",
                "primary",
                false,
                Some("plans and delegates"),
            ),
            wire_agent("build", "primary", false, None),
            wire_agent("explorer", "subagent", false, None),
            wire_agent("fixer", "subagent", false, None),
            wire_agent("compaction", "primary", true, None),
            wire_agent("title", "primary", true, None),
            wire_agent("dreamer-x", "all", false, None),
        ]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) =
            run_client(svc, Arc::clone(&backend), move |_b, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let modes = ns.modes.expect("newSession carries the mode state");
                assert_eq!(modes.current_mode_id.0.as_ref(), "orchestrator");
                let ids: Vec<&str> = modes
                    .available_modes
                    .iter()
                    .map(|m| m.id.0.as_ref())
                    .collect();
                assert_eq!(ids, vec!["orchestrator", "build", "dreamer-x"]);
                assert_eq!(
                    modes.available_modes[0].description.as_deref(),
                    Some("plans and delegates"),
                    "description passthrough"
                );
                assert_eq!(modes.available_modes[1].name.as_str(), "build");
                Ok(())
            })
            .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn set_mode_calls_wire_emits_single_update_and_rejects_unknown_session() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) =
            run_client(svc, Arc::clone(&backend), move |_b, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let err = cx
                    .send_request(acp::SetSessionModeRequest::new("ses_unknown", "build"))
                    .block_task()
                    .await
                    .expect_err("unknown session must be rejected");
                assert_eq!(err.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
                let _ = cx
                    .send_request(acp::SetSessionModeRequest::new(sid, "build"))
                    .block_task()
                    .await?;
                Ok(())
            })
            .await;
        outcome.expect("client run ok");
        assert_eq!(
            backend.recorded_set_agent_calls(),
            vec![("ses_mock_1".to_string(), "build".to_string())],
            "exactly one wire switch, for the known session"
        );
        let notifications = collected.lock().expect("collected lock");
        let updates = mode_updates(&notifications);
        assert_eq!(
            updates.len(),
            1,
            "exactly one current_mode_update on set_mode"
        );
        assert_eq!(updates[0].current_mode_id.0.as_ref(), "build");
    }

    #[tokio::test]
    async fn agent_selected_remote_switch_emits_update_then_echo_stays_suppressed() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                backend.push(dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                    sessionID: sid.0.to_string(),
                }));
                backend.push(agent_selected(&sid.0, "build"));
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: sid.0.to_string(),
                }));
                let prompt = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("hi"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                backend.push(dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                    sessionID: sid.0.to_string(),
                }));
                backend.push(agent_selected(&sid.0, "build"));
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: sid.0.to_string(),
                }));
                let prompt = cx
                    .send_request(PromptRequest::new(
                        sid,
                        vec![ContentBlock::Text(TextContent::new("hi"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let notifications = collected.lock().expect("collected lock");
        let updates = mode_updates(&notifications);
        assert_eq!(
            updates.len(),
            1,
            "remote switch emits once; the same-agent echo stays suppressed"
        );
        assert_eq!(updates[0].current_mode_id.0.as_ref(), "build");
    }

    #[tokio::test]
    async fn step_started_self_heals_desynced_tracked_mode() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let started = |agent: Option<&str>| {
                    dto::SessionEvent::StepStarted(dto::StepStarted {
                        session: dto::SessionRef {
                            sessionID: sid.0.to_string(),
                        },
                        agent: agent.map(str::to_string),
                        model: None,
                        assistantMessageID: "msg_x".into(),
                        snapshot: None,
                        started: None,
                    })
                };
                backend.push(dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                    sessionID: sid.0.to_string(),
                }));
                backend.push(started(Some("build")));
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: sid.0.to_string(),
                }));
                let prompt = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("hi"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                backend.push(dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                    sessionID: sid.0.to_string(),
                }));
                backend.push(started(Some("build")));
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: sid.0.to_string(),
                }));
                let prompt = cx
                    .send_request(PromptRequest::new(
                        sid,
                        vec![ContentBlock::Text(TextContent::new("hi"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let notifications = collected.lock().expect("collected lock");
        let updates = mode_updates(&notifications);
        assert_eq!(updates.len(), 1, "self-heal fires once on the desync");
        assert_eq!(updates[0].current_mode_id.0.as_ref(), "build");
    }

    #[tokio::test]
    async fn load_and_resume_use_last_assistant_agent_as_current_mode() {
        let backend = MockBackend::new();
        backend.set_agents(vec![
            wire_agent("orchestrator", "primary", false, None),
            wire_agent("build", "primary", false, None),
        ]);
        backend.set_messages(vec![
            wire_msg("user", None),
            wire_msg("assistant", Some("build")),
            wire_msg("idle", None),
        ]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let load = cx
                    .send_request(LoadSessionRequest::new("ses_mock_1", fixture_cwd()))
                    .block_task()
                    .await?;
                let modes = load.modes.expect("load carries the mode state");
                assert_eq!(modes.current_mode_id.0.as_ref(), "build");
                backend.set_messages(vec![
                    wire_msg("user", None),
                    wire_msg("assistant", Some("build")),
                    wire_msg("assistant", Some("orchestrator")),
                ]);
                let resume = cx
                    .send_request(acp::ResumeSessionRequest::new("ses_mock_1", fixture_cwd()))
                    .block_task()
                    .await?;
                let modes = resume.modes.expect("resume carries the mode state");
                assert_eq!(
                    modes.current_mode_id.0.as_ref(),
                    "orchestrator",
                    "newest assistant message wins"
                );
                backend.set_messages(vec![wire_msg("user", None)]);
                let resume = cx
                    .send_request(acp::ResumeSessionRequest::new("ses_mock_1", fixture_cwd()))
                    .block_task()
                    .await?;
                let modes = resume.modes.expect("resume carries the mode state");
                assert_eq!(
                    modes.current_mode_id.0.as_ref(),
                    "orchestrator",
                    "no assistant -> default"
                );
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
    }

    #[test]
    fn default_mode_id_follows_catalog_semantics() {
        let agents = vec![
            wire_agent("build", "primary", false, None),
            wire_agent("orchestrator", "primary", false, None),
        ];
        assert_eq!(default_mode_id(&agents).as_deref(), Some("build"));
        let agents = vec![
            wire_agent("compaction", "primary", true, None),
            wire_agent("build", "primary", false, None),
        ];
        assert_eq!(default_mode_id(&agents).as_deref(), Some("build"));
        let agents = vec![
            wire_agent("dreamer-x", "all", false, None),
            wire_agent("build", "all", false, None),
        ];
        assert_eq!(default_mode_id(&agents).as_deref(), Some("dreamer-x"));
        let agents = vec![
            wire_agent("explorer", "subagent", false, None),
            wire_agent("compaction", "primary", true, None),
        ];
        assert_eq!(default_mode_id(&agents), None);
    }

    #[tokio::test]
    async fn new_session_derives_default_from_catalog_without_orchestrator() {
        let backend = MockBackend::new();
        backend.set_agents(vec![
            wire_agent("explorer", "subagent", false, None),
            wire_agent("build", "primary", false, None),
            wire_agent("dreamer-x", "all", false, None),
            wire_agent("compaction", "primary", true, None),
        ]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) =
            run_client(svc, Arc::clone(&backend), move |_b, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let modes = ns.modes.expect("newSession carries the mode state");
                assert_eq!(modes.current_mode_id.0.as_ref(), "build");
                let ids: Vec<&str> = modes
                    .available_modes
                    .iter()
                    .map(|m| m.id.0.as_ref())
                    .collect();
                assert_eq!(ids, vec!["build", "dreamer-x"]);
                Ok(())
            })
            .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn new_session_without_pickable_modes_omits_the_modes_payload() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) =
            run_client(svc, Arc::clone(&backend), move |b, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                assert!(ns.modes.is_none(), "empty catalog omits the modes payload");
                b.fail_agents();
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                assert!(
                    ns.modes.is_none(),
                    "failed agents fetch omits the modes payload"
                );
                Ok(())
            })
            .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn load_and_resume_use_derived_default_without_orchestrator() {
        let backend = MockBackend::new();
        backend.set_agents(vec![
            wire_agent("build", "primary", false, None),
            wire_agent("explorer", "subagent", false, None),
        ]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) =
            run_client(svc, Arc::clone(&backend), move |_b, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let load = cx
                    .send_request(LoadSessionRequest::new("ses_mock_1", fixture_cwd()))
                    .block_task()
                    .await?;
                let modes = load.modes.expect("load carries the mode state");
                assert_eq!(modes.current_mode_id.0.as_ref(), "build");
                let resume = cx
                    .send_request(acp::ResumeSessionRequest::new("ses_mock_1", fixture_cwd()))
                    .block_task()
                    .await?;
                let modes = resume.modes.expect("resume carries the mode state");
                assert_eq!(modes.current_mode_id.0.as_ref(), "build");
                Ok(())
            })
            .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn new_session_config_options_both_pickers_capability_gated() {
        let backend = MockBackend::new();
        backend.set_agents(vec![
            wire_agent("orchestrator", "primary", false, None),
            wire_agent("build", "primary", false, None),
        ]);
        backend.set_models(catalog_models());
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) =
            run_client(svc, Arc::clone(&backend), move |_b, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                assert!(
                    ns.modes.is_some(),
                    "modes payload stays for non-declaring clients"
                );
                assert!(
                    ns.config_options.is_none(),
                    "no capability → no config options"
                );
                Ok(())
            })
            .await;
        outcome.expect("client run ok");

        let backend = MockBackend::new();
        backend.set_agents(vec![
            wire_agent("orchestrator", "primary", false, None),
            wire_agent("build", "primary", false, None),
        ]);
        backend.set_models(catalog_models());
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) =
            run_client(svc, Arc::clone(&backend), move |_b, _c, cx| async move {
                let _ = cx
                    .send_request(init_with_config_options())
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let options = ns.config_options.expect("config options present");
                assert_eq!(options.len(), 2, "agent + model options");

                let agent = option_by_id(&options, "agent");
                assert_eq!(agent.category, Some(acp::SessionConfigOptionCategory::Mode));
                assert_eq!(agent.name, "Agent");
                let select = as_select(agent);
                assert_eq!(select.current_value.0.as_ref(), "orchestrator");
                let acp::SessionConfigSelectOptions::Ungrouped(values) = &select.options else {
                    panic!("agent options must be ungrouped");
                };
                let ids: Vec<&str> = values.iter().map(|v| v.value.0.as_ref()).collect();
                assert_eq!(ids, vec!["orchestrator", "build"]);

                let model = option_by_id(&options, "model");
                assert_eq!(
                    model.category,
                    Some(acp::SessionConfigOptionCategory::Model)
                );
                assert_eq!(model.name, "Model");
                let select = as_select(model);
                assert_eq!(select.current_value.0.as_ref(), "__default__");
                let groups = grouped(select);
                assert_eq!(groups.len(), 2);
                assert_eq!(groups[0].group.0.as_ref(), "astra");
                assert_eq!(groups[0].name, "astra");
                assert_eq!(groups[1].group.0.as_ref(), "openai");
                assert_eq!(groups[1].name, "openai");
                let astra: Vec<(String, String)> = groups[0]
                    .options
                    .iter()
                    .map(|o| (o.value.0.as_ref().to_string(), o.name.clone()))
                    .collect();
                assert_eq!(
                    astra,
                    vec![
                        ("__default__".to_string(), "Default".to_string()),
                        ("astra/GLM-5.3-astra".to_string(), "GLM 5.3".to_string()),
                        (
                            "astra/deepseek_v4_flash_code".to_string(),
                            "deepseek_v4_flash_code".to_string()
                        ),
                    ]
                );
                assert_eq!(groups[1].options.len(), 2);
                assert_eq!(groups[1].options[0].value.0.as_ref(), "openai/gpt-6");
                assert_eq!(groups[1].options[0].name, "GPT-6");
                Ok(())
            })
            .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn new_session_agent_model_allows_restoring_effort_without_a_model_switch() {
        let backend = MockBackend::new();
        backend.set_agents(vec![
            serde_json::from_value(serde_json::json!({
                "id": "build", "name": "Build", "mode": "primary",
                "model": {"providerID": "openai", "id": "gpt-6", "variant": "low"}
            }))
            .unwrap(),
            wire_agent("plan", "primary", false, None),
        ]);
        backend.set_models(catalog_models());
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _) = run_client(svc, Arc::clone(&backend), |backend, _, cx| async move {
            cx.send_request(init_with_config_options())
                .block_task()
                .await?;
            let session = cx
                .send_request(NewSessionRequest::new(test_cwd()))
                .block_task()
                .await?;
            let options = session.config_options.unwrap();
            let model = as_select(option_by_id(&options, "model"));
            assert_eq!(model.current_value.0.as_ref(), "openai/gpt-6");
            let effort = as_select(option_by_id(&options, "reasoning_effort"));
            assert_eq!(effort.current_value.0.as_ref(), "low");
            assert!(backend.recorded_set_model_calls().is_empty());

            cx.send_request(acp::SetSessionConfigOptionRequest::new(
                session.session_id.clone(),
                "reasoning_effort",
                "high",
            ))
            .block_task()
            .await?;
            let switched = cx
                .send_request(acp::SetSessionConfigOptionRequest::new(
                    session.session_id,
                    "agent",
                    "plan",
                ))
                .block_task()
                .await?;
            let options = switched.config_options;
            let model = as_select(option_by_id(&options, "model"));
            assert_eq!(model.current_value.0.as_ref(), "openai/gpt-6");
            let effort = as_select(option_by_id(&options, "reasoning_effort"));
            assert_eq!(effort.current_value.0.as_ref(), "high");

            let session = cx
                .send_request(NewSessionRequest::new(test_cwd()))
                .block_task()
                .await?;
            let switched = cx
                .send_request(acp::SetSessionConfigOptionRequest::new(
                    session.session_id,
                    "model",
                    "astra/GLM-5.3-astra",
                ))
                .block_task()
                .await?;
            let effort = as_select(option_by_id(&switched.config_options, "reasoning_effort"));
            assert_eq!(effort.current_value.0.as_ref(), "low");
            Ok(())
        })
        .await;
        outcome.expect("client run ok");
        let calls = backend.recorded_set_model_calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].1.effort(), Some("high"));
        assert_eq!(calls[1].1.effort(), Some("low"));
    }

    #[tokio::test]
    async fn location_default_and_agent_override_are_available_without_the_catalog() {
        let backend = MockBackend::new();
        let mut plan = wire_agent("plan", "primary", false, None);
        plan.model = Some(dto::ModelRef {
            id: "custom".into(),
            providerID: "openai".into(),
            variant: Some("high".into()),
        });
        backend.set_agents(vec![wire_agent("build", "primary", false, None), plan]);
        *backend.default_model.lock().unwrap() = catalog_models().into_iter().next();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _) = run_client(svc, Arc::clone(&backend), |backend, _, cx| async move {
            cx.send_request(init_with_config_options())
                .block_task()
                .await?;
            let session = cx
                .send_request(NewSessionRequest::new(test_cwd()))
                .block_task()
                .await?;
            let options = session.config_options.unwrap();
            let model = as_select(option_by_id(&options, "model"));
            assert_eq!(model.current_value.0.as_ref(), "astra/GLM-5.3-astra");
            assert_eq!(grouped(model)[0].options[0].name, "GLM 5.3");
            let effort = as_select(option_by_id(&options, "reasoning_effort"));
            assert!(
                ungrouped(effort)
                    .iter()
                    .any(|option| option.value.0.as_ref() == "high")
            );

            let switched = cx
                .send_request(acp::SetSessionConfigOptionRequest::new(
                    session.session_id.clone(),
                    "agent",
                    "plan",
                ))
                .block_task()
                .await?;
            let model = as_select(option_by_id(&switched.config_options, "model"));
            assert_eq!(model.current_value.0.as_ref(), "openai/custom");
            let effort = as_select(option_by_id(&switched.config_options, "reasoning_effort"));
            assert_eq!(effort.current_value.0.as_ref(), "__default__");
            assert_eq!(ungrouped(effort).len(), 1);
            assert!(backend.recorded_set_model_calls().is_empty());

            backend.set_models(catalog_models());
            for (id, value) in [("model", "openai/gpt-6"), ("reasoning_effort", "high")] {
                cx.send_request(acp::SetSessionConfigOptionRequest::new(
                    session.session_id.clone(),
                    id,
                    value,
                ))
                .block_task()
                .await?;
            }
            let switched = cx
                .send_request(acp::SetSessionConfigOptionRequest::new(
                    session.session_id,
                    "agent",
                    "build",
                ))
                .block_task()
                .await?;
            let model = as_select(option_by_id(&switched.config_options, "model"));
            assert_eq!(model.current_value.0.as_ref(), "openai/gpt-6");
            let effort = as_select(option_by_id(&switched.config_options, "reasoning_effort"));
            assert_eq!(effort.current_value.0.as_ref(), "high");
            Ok(())
        })
        .await;
        outcome.expect("client run ok");
        assert_eq!(backend.recorded_set_model_calls().len(), 2);
    }

    #[tokio::test]
    async fn config_options_degrade_per_option_and_together() {
        let backend = MockBackend::new();
        backend.set_agents(vec![
            wire_agent("orchestrator", "primary", false, None),
            wire_agent("build", "primary", false, None),
        ]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) =
            run_client(svc, Arc::clone(&backend), move |_b, _c, cx| async move {
                let _ = cx
                    .send_request(init_with_config_options())
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let options = ns.config_options.expect("agent option present");
                assert_eq!(options.len(), 1);
                assert_eq!(options[0].id.0.as_ref(), "agent");
                Ok(())
            })
            .await;
        outcome.expect("client run ok");

        let backend = MockBackend::new();
        backend.set_models(catalog_models());
        backend.fail_agents();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) =
            run_client(svc, Arc::clone(&backend), move |_b, _c, cx| async move {
                let _ = cx
                    .send_request(init_with_config_options())
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let options = ns.config_options.expect("model option present");
                assert_eq!(options.len(), 1);
                let model = option_by_id(&options, "model");
                assert_eq!(as_select(model).current_value.0.as_ref(), "__default__");
                Ok(())
            })
            .await;
        outcome.expect("client run ok");

        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) =
            run_client(svc, Arc::clone(&backend), move |_b, _c, cx| async move {
                let _ = cx
                    .send_request(init_with_config_options())
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                assert!(
                    ns.config_options.is_none(),
                    "nothing to render → omit the field"
                );
                Ok(())
            })
            .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn set_config_option_model_calls_wire_and_tracks() {
        let backend = MockBackend::new();
        backend.set_agents(vec![
            wire_agent("orchestrator", "primary", false, None),
            wire_agent("build", "primary", false, None),
        ]);
        backend.set_models(catalog_models());
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) =
            run_client(svc, Arc::clone(&backend), move |_b, _c, cx| async move {
                let _ = cx
                    .send_request(init_with_config_options())
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let err = cx
                    .send_request(acp::SetSessionConfigOptionRequest::new(
                        "ses_unknown",
                        "model",
                        "astra/GLM-5.3-astra",
                    ))
                    .block_task()
                    .await
                    .expect_err("unknown session must be rejected");
                assert_eq!(err.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
                let resp = cx
                    .send_request(acp::SetSessionConfigOptionRequest::new(
                        sid.clone(),
                        "model",
                        "astra/GLM-5.3-astra",
                    ))
                    .block_task()
                    .await?;
                let model = option_by_id(&resp.config_options, "model");
                assert_eq!(
                    as_select(model).current_value.0.as_ref(),
                    "astra/GLM-5.3-astra"
                );
                let groups = grouped(as_select(model));
                let first = &groups[0].options[0];
                assert_ne!(
                    first.value.0.as_ref(),
                    "__default__",
                    "concrete model → Default option is gone"
                );
                Ok(())
            })
            .await;
        outcome.expect("client run ok");
        let calls = backend.recorded_set_model_calls();
        assert_eq!(calls.len(), 1, "exactly one wire model switch");
        assert_eq!(calls[0].0, "ses_mock_1");
        assert_eq!(calls[0].1.id, "GLM-5.3-astra");
        assert_eq!(calls[0].1.providerID, "astra");
        assert!(calls[0].1.variant.is_none());
        let notifications = collected.lock().expect("collected lock");
        let pushes = config_option_pushes(&notifications);
        assert_eq!(pushes.len(), 1, "one config_option_update after the switch");
    }

    #[tokio::test]
    async fn reasoning_effort_option_is_model_specific_and_switches_variant() {
        let backend = MockBackend::new();
        backend.set_agents(vec![
            wire_agent("orchestrator", "primary", false, None),
            wire_agent("build", "primary", false, None),
        ]);
        backend.set_models(catalog_models());
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) =
            run_client(svc, Arc::clone(&backend), move |_b, _c, cx| async move {
                let _ = cx
                    .send_request(init_with_config_options())
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                assert!(
                    ns.config_options
                        .expect("config options present")
                        .iter()
                        .all(|option| option.id.0.as_ref() != "reasoning_effort"),
                    "unknown model must not expose an effort option"
                );
                let err = cx
                    .send_request(acp::SetSessionConfigOptionRequest::new(
                        sid.clone(),
                        "reasoning_effort",
                        "high",
                    ))
                    .block_task()
                    .await
                    .expect_err("effort before the model is known must be rejected");
                assert_eq!(err.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);

                let resp = cx
                    .send_request(acp::SetSessionConfigOptionRequest::new(
                        sid.clone(),
                        "model",
                        "astra/GLM-5.3-astra",
                    ))
                    .block_task()
                    .await?;
                let effort = option_by_id(&resp.config_options, "reasoning_effort");
                assert_eq!(
                    effort.category,
                    Some(acp::SessionConfigOptionCategory::ThoughtLevel)
                );
                assert_eq!(effort.name, "Reasoning effort");
                let select = as_select(effort);
                assert_eq!(select.current_value.0.as_ref(), "__default__");
                let values: Vec<(&str, &str)> = ungrouped(select)
                    .iter()
                    .map(|o| (o.value.0.as_ref(), o.name.as_str()))
                    .collect();
                assert_eq!(
                    values,
                    vec![
                        ("__default__", "Default"),
                        ("low", "Low"),
                        ("medium", "Medium"),
                        ("high", "High"),
                    ]
                );

                let resp = cx
                    .send_request(acp::SetSessionConfigOptionRequest::new(
                        sid.clone(),
                        "reasoning_effort",
                        "high",
                    ))
                    .block_task()
                    .await?;
                assert_eq!(
                    as_select(option_by_id(&resp.config_options, "reasoning_effort"))
                        .current_value
                        .0
                        .as_ref(),
                    "high"
                );

                let err = cx
                    .send_request(acp::SetSessionConfigOptionRequest::new(
                        sid.clone(),
                        "reasoning_effort",
                        "max",
                    ))
                    .block_task()
                    .await
                    .expect_err("unsupported effort must be rejected");
                assert_eq!(err.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);

                let resp = cx
                    .send_request(acp::SetSessionConfigOptionRequest::new(
                        sid.clone(),
                        "reasoning_effort",
                        "__default__",
                    ))
                    .block_task()
                    .await?;
                assert_eq!(
                    as_select(option_by_id(&resp.config_options, "reasoning_effort"))
                        .current_value
                        .0
                        .as_ref(),
                    "__default__"
                );

                let _ = cx
                    .send_request(acp::SetSessionConfigOptionRequest::new(
                        sid.clone(),
                        "reasoning_effort",
                        "high",
                    ))
                    .block_task()
                    .await?;
                let resp = cx
                    .send_request(acp::SetSessionConfigOptionRequest::new(
                        sid.clone(),
                        "model",
                        "openai/gpt-6",
                    ))
                    .block_task()
                    .await?;
                let effort = option_by_id(&resp.config_options, "reasoning_effort");
                assert_eq!(as_select(effort).current_value.0.as_ref(), "high");
                let values: Vec<&str> = ungrouped(as_select(effort))
                    .iter()
                    .map(|o| o.value.0.as_ref())
                    .collect();
                assert_eq!(values, vec!["__default__", "low", "high"]);

                let resp = cx
                    .send_request(acp::SetSessionConfigOptionRequest::new(
                        sid.clone(),
                        "model",
                        "openai/gpt-6-medium",
                    ))
                    .block_task()
                    .await?;
                let effort = option_by_id(&resp.config_options, "reasoning_effort");
                assert_eq!(as_select(effort).current_value.0.as_ref(), "__default__");
                let values: Vec<&str> = ungrouped(as_select(effort))
                    .iter()
                    .map(|o| o.value.0.as_ref())
                    .collect();
                assert_eq!(values, vec!["__default__", "medium"]);

                let resp = cx
                    .send_request(acp::SetSessionConfigOptionRequest::new(
                        sid,
                        "model",
                        "astra/deepseek_v4_flash_code",
                    ))
                    .block_task()
                    .await?;
                assert!(
                    resp.config_options
                        .iter()
                        .all(|option| option.id.0.as_ref() != "reasoning_effort"),
                    "a model without variants offers no effort option"
                );
                Ok(())
            })
            .await;
        outcome.expect("client run ok");

        let calls = backend.recorded_set_model_calls();
        assert_eq!(calls.len(), 7, "model + effort switches each hit the wire");
        assert_eq!(
            (calls[0].1.id.as_str(), calls[0].1.variant.as_deref()),
            ("GLM-5.3-astra", None)
        );
        assert_eq!(
            (calls[1].1.id.as_str(), calls[1].1.variant.as_deref()),
            ("GLM-5.3-astra", Some("high"))
        );
        assert_eq!(
            (calls[2].1.id.as_str(), calls[2].1.variant.as_deref()),
            ("GLM-5.3-astra", None)
        );
        assert_eq!(
            (calls[3].1.id.as_str(), calls[3].1.variant.as_deref()),
            ("GLM-5.3-astra", Some("high"))
        );
        assert_eq!(
            (calls[4].1.id.as_str(), calls[4].1.variant.as_deref()),
            ("gpt-6", Some("high"))
        );
        assert_eq!(
            (calls[5].1.id.as_str(), calls[5].1.variant.as_deref()),
            ("gpt-6-medium", None)
        );
        assert_eq!(
            (calls[6].1.id.as_str(), calls[6].1.variant.as_deref()),
            ("deepseek_v4_flash_code", None)
        );

        let notifications = collected.lock().expect("collected lock");
        assert!(
            config_option_pushes(&notifications).iter().any(|push| push
                .config_options
                .iter()
                .any(|option| option.id.0.as_ref() == "reasoning_effort")),
            "effort changes push the full config-options state"
        );
    }

    #[tokio::test]
    async fn background_remote_effort_switch_updates_the_config_option() {
        let backend = MockBackend::new();
        backend.set_models(catalog_models());
        backend.set_agents(vec![wire_agent("build", "build", false, None)]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, collected, cx| async move {
                let _ = cx
                    .send_request(init_with_config_options())
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let _sid = ns.session_id;
                wait_for_listener(&backend).await;

                backend.remote_push(dto::SessionEvent::ModelSelected(
                    dto::SessionModelSelected {
                        sessionID: "ses_mock_1".into(),
                        model: dto::ModelRef {
                            id: "GLM-5.3-astra".into(),
                            providerID: "astra".into(),
                            variant: Some("high".into()),
                        },
                    },
                ));
                wait_for(&collected, |n| {
                    config_option_pushes(n).iter().any(|push| {
                        push.config_options
                            .iter()
                            .find(|option| option.id.0.as_ref() == "reasoning_effort")
                            .is_some_and(|option| {
                                as_select(option).current_value.0.as_ref() == "high"
                            })
                    })
                })
                .await;

                backend.remote_push(dto::SessionEvent::ModelSelected(
                    dto::SessionModelSelected {
                        sessionID: "ses_mock_1".into(),
                        model: dto::ModelRef {
                            id: "GLM-5.3-astra".into(),
                            providerID: "astra".into(),
                            variant: None,
                        },
                    },
                ));
                wait_for(&collected, |n| {
                    config_option_pushes(n).iter().any(|push| {
                        push.config_options
                            .iter()
                            .find(|option| option.id.0.as_ref() == "reasoning_effort")
                            .is_some_and(|option| {
                                as_select(option).current_value.0.as_ref() == "__default__"
                            })
                    })
                })
                .await;
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        let pushes = config_option_pushes(&notifications);
        assert_eq!(
            pushes.len(),
            2,
            "model selection + variant-only change each push once"
        );
    }

    #[test]
    fn build_config_options_keeps_a_current_variant_missing_from_the_catalog() {
        let models = catalog_models();
        let current = dto::ModelRef {
            id: "GLM-5.3-astra".into(),
            providerID: "astra".into(),
            variant: Some("max".into()),
        };
        let options = build_config_options(&[], &models, None, Some(&current), false);
        let select = as_select(option_by_id(&options, "reasoning_effort"));
        assert_eq!(select.current_value.0.as_ref(), "max");
        let values: Vec<(&str, &str)> = ungrouped(select)
            .iter()
            .map(|o| (o.value.0.as_ref(), o.name.as_str()))
            .collect();
        assert_eq!(
            values,
            vec![
                ("__default__", "Default"),
                ("max", "Max"),
                ("low", "Low"),
                ("medium", "Medium"),
                ("high", "High"),
            ],
            "the current variant is listed even when the catalog dropped it"
        );

        let no_variants = dto::ModelRef {
            id: "deepseek_v4_flash_code".into(),
            providerID: "astra".into(),
            variant: None,
        };
        let options = build_config_options(&[], &models, None, Some(&no_variants), false);
        assert!(
            options
                .iter()
                .all(|option| option.id.0.as_ref() != "reasoning_effort"),
            "a model without variants and no selected variant offers no effort option"
        );
    }

    #[tokio::test]
    async fn set_config_option_default_noop_and_invalid_values_push_state() {
        let backend = MockBackend::new();
        backend.set_agents(vec![
            wire_agent("orchestrator", "primary", false, None),
            wire_agent("build", "primary", false, None),
        ]);
        backend.set_models(catalog_models());
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) =
            run_client(svc, Arc::clone(&backend), move |_b, _c, cx| async move {
                let _ = cx
                    .send_request(init_with_config_options())
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let resp = cx
                    .send_request(acp::SetSessionConfigOptionRequest::new(
                        sid.clone(),
                        "model",
                        "__default__",
                    ))
                    .block_task()
                    .await?;
                let model = option_by_id(&resp.config_options, "model");
                assert_eq!(as_select(model).current_value.0.as_ref(), "__default__");
                assert_eq!(
                    grouped(as_select(model))[0].options[0].value.0.as_ref(),
                    "__default__"
                );
                let err = cx
                    .send_request(acp::SetSessionConfigOptionRequest::new(
                        sid.clone(),
                        "model",
                        "codebuddy/gpt-6-sol",
                    ))
                    .block_task()
                    .await
                    .expect_err("value not in the catalog must be rejected");
                assert_eq!(err.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
                let err = cx
                    .send_request(acp::SetSessionConfigOptionRequest::new(
                        sid.clone(),
                        "model",
                        "not-a-model-ref",
                    ))
                    .block_task()
                    .await
                    .expect_err("malformed value must be rejected");
                assert_eq!(err.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
                let err = cx
                    .send_request(acp::SetSessionConfigOptionRequest::new(
                        sid,
                        "bogus_config_id",
                        "x",
                    ))
                    .block_task()
                    .await
                    .expect_err("unknown config id must be rejected");
                assert_eq!(err.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
                Ok(())
            })
            .await;
        outcome.expect("client run ok");
        assert!(
            backend.recorded_set_model_calls().is_empty(),
            "__default__ is a no-op; invalid values never reach the wire"
        );
        let notifications = collected.lock().expect("collected lock");
        let pushes = config_option_pushes(&notifications);
        assert_eq!(
            pushes.len(),
            3,
            "no-op + two rejects each push the current state (self-correction)"
        );
    }

    #[tokio::test]
    async fn set_config_option_agent_reuses_set_mode_semantics() {
        let backend = MockBackend::new();
        backend.set_agents(vec![
            wire_agent("orchestrator", "primary", false, None),
            wire_agent("build", "primary", false, None),
        ]);
        backend.set_models(catalog_models());
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) =
            run_client(svc, Arc::clone(&backend), move |_b, _c, cx| async move {
                let _ = cx
                    .send_request(init_with_config_options())
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let resp = cx
                    .send_request(acp::SetSessionConfigOptionRequest::new(
                        sid, "agent", "build",
                    ))
                    .block_task()
                    .await?;
                let agent = option_by_id(&resp.config_options, "agent");
                assert_eq!(as_select(agent).current_value.0.as_ref(), "build");
                Ok(())
            })
            .await;
        outcome.expect("client run ok");
        assert_eq!(
            backend.recorded_set_agent_calls(),
            vec![("ses_mock_1".to_string(), "build".to_string())]
        );
        let notifications = collected.lock().expect("collected lock");
        let updates = mode_updates(&notifications);
        assert_eq!(
            updates.len(),
            1,
            "same current_mode_update semantics as set_mode"
        );
        assert_eq!(updates[0].current_mode_id.0.as_ref(), "build");
        assert_eq!(config_option_pushes(&notifications).len(), 1);
    }

    #[tokio::test]
    async fn set_model_failure_rejects_and_pushes_current_state() {
        let backend = MockBackend::new();
        backend.set_agents(vec![
            wire_agent("orchestrator", "primary", false, None),
            wire_agent("build", "primary", false, None),
        ]);
        backend.set_models(catalog_models());
        backend.fail_set_model();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) =
            run_client(svc, Arc::clone(&backend), move |_b, _c, cx| async move {
                let _ = cx
                    .send_request(init_with_config_options())
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let err = cx
                    .send_request(acp::SetSessionConfigOptionRequest::new(
                        sid,
                        "model",
                        "astra/GLM-5.3-astra",
                    ))
                    .block_task()
                    .await
                    .expect_err("wire failure must surface as an error");
                assert_eq!(err.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
                Ok(())
            })
            .await;
        outcome.expect("client run ok");
        assert_eq!(
            backend.recorded_set_model_calls().len(),
            1,
            "wire was attempted"
        );
        let notifications = collected.lock().expect("collected lock");
        let pushes = config_option_pushes(&notifications);
        assert_eq!(
            pushes.len(),
            1,
            "current state pushed after the failed switch"
        );
        let model = option_by_id(&pushes[0].config_options, "model");
        assert_eq!(as_select(model).current_value.0.as_ref(), "__default__");
    }

    #[tokio::test]
    async fn model_selected_and_step_started_track_and_push_with_echo_suppression() {
        let backend = MockBackend::new();
        backend.set_agents(vec![
            wire_agent("orchestrator", "primary", false, None),
            wire_agent("build", "primary", false, None),
        ]);
        backend.set_models(catalog_models());
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _c, cx| async move {
                let _ = cx
                    .send_request(init_with_config_options())
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let exec_started = || {
                    dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                        sessionID: sid.0.to_string(),
                    })
                };
                let exec_succeeded = || {
                    dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                        sessionID: sid.0.to_string(),
                    })
                };
                backend.push(exec_started());
                backend.push(dto::SessionEvent::StepStarted(dto::StepStarted {
                    session: dto::SessionRef {
                        sessionID: sid.0.to_string(),
                    },
                    agent: Some("orchestrator".into()),
                    model: Some(dto::ModelRef {
                        id: "GLM-5.3-astra".into(),
                        providerID: "astra".into(),
                        variant: None,
                    }),
                    assistantMessageID: "msg_1".into(),
                    snapshot: None,
                    started: None,
                }));
                backend.push(exec_succeeded());
                let prompt = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("hi"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                backend.push(exec_started());
                backend.push(dto::SessionEvent::StepStarted(dto::StepStarted {
                    session: dto::SessionRef {
                        sessionID: sid.0.to_string(),
                    },
                    agent: Some("orchestrator".into()),
                    model: Some(dto::ModelRef {
                        id: "GLM-5.3-astra".into(),
                        providerID: "astra".into(),
                        variant: None,
                    }),
                    assistantMessageID: "msg_2".into(),
                    snapshot: None,
                    started: None,
                }));
                backend.push(exec_succeeded());
                let prompt = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("hi"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                backend.push(exec_started());
                backend.push(model_selected(&sid.0, "openai", "gpt-6"));
                backend.push(exec_succeeded());
                let prompt = cx
                    .send_request(PromptRequest::new(
                        sid,
                        vec![ContentBlock::Text(TextContent::new("hi"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let notifications = collected.lock().expect("collected lock");
        let pushes = config_option_pushes(&notifications);
        assert_eq!(pushes.len(), 2, "turn 1 self-heal + turn 3 remote switch");
        let model = option_by_id(&pushes[0].config_options, "model");
        assert_eq!(
            as_select(model).current_value.0.as_ref(),
            "astra/GLM-5.3-astra"
        );
        let groups = grouped(as_select(model));
        assert_ne!(groups[0].options[0].value.0.as_ref(), "__default__");
        let model = option_by_id(&pushes[1].config_options, "model");
        assert_eq!(as_select(model).current_value.0.as_ref(), "openai/gpt-6");
    }

    #[tokio::test]
    async fn load_and_resume_use_session_record_agent_and_model() {
        let backend = MockBackend::new();
        backend.set_agents(vec![
            wire_agent("orchestrator", "primary", false, None),
            wire_agent("build", "primary", false, None),
        ]);
        backend.set_models(catalog_models());
        let mut info = wire_session("ses_mock_1", None, Some(fixture_cwd().as_str()), None);
        info.agent = Some("build".into());
        info.model = Some(dto::ModelRef {
            id: "GLM-5.3-astra".into(),
            providerID: "astra".into(),
            variant: None,
        });
        backend.set_session(info);
        backend.set_messages(vec![
            wire_msg("user", None),
            wire_msg("assistant", Some("orchestrator")),
        ]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) =
            run_client(svc, Arc::clone(&backend), move |_b, _c, cx| async move {
                let _ = cx
                    .send_request(init_with_config_options())
                    .block_task()
                    .await?;
                let load = cx
                    .send_request(LoadSessionRequest::new("ses_mock_1", fixture_cwd()))
                    .block_task()
                    .await?;
                let options = load.config_options.expect("config options present");
                let agent = option_by_id(&options, "agent");
                assert_eq!(as_select(agent).current_value.0.as_ref(), "build");
                let model = option_by_id(&options, "model");
                assert_eq!(
                    as_select(model).current_value.0.as_ref(),
                    "astra/GLM-5.3-astra"
                );
                let resume = cx
                    .send_request(acp::ResumeSessionRequest::new("ses_mock_1", fixture_cwd()))
                    .block_task()
                    .await?;
                let options = resume.config_options.expect("config options present");
                let agent = option_by_id(&options, "agent");
                assert_eq!(as_select(agent).current_value.0.as_ref(), "build");
                let model = option_by_id(&options, "model");
                assert_eq!(
                    as_select(model).current_value.0.as_ref(),
                    "astra/GLM-5.3-astra"
                );
                Ok(())
            })
            .await;
        outcome.expect("client run ok");
        assert_eq!(
            backend.recorded_get_session_calls(),
            vec!["ses_mock_1".to_string(), "ses_mock_1".to_string()],
            "load + resume each fetch the session record"
        );
    }

    #[tokio::test]
    async fn load_falls_back_to_last_assistant_model_and_omits_drifted_agent_option() {
        let backend = MockBackend::new();
        backend.set_agents(vec![
            wire_agent("orchestrator", "primary", false, None),
            wire_agent("build", "primary", false, None),
        ]);
        backend.set_models(catalog_models());
        backend.set_messages(vec![
            wire_msg("user", None),
            wire_msg_model(
                "assistant",
                Some("ghost-agent"),
                Some(dto::ModelRef {
                    id: "deepseek_v4_flash_code".into(),
                    providerID: "astra".into(),
                    variant: None,
                }),
            ),
        ]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) =
            run_client(svc, Arc::clone(&backend), move |_b, _c, cx| async move {
                let _ = cx
                    .send_request(init_with_config_options())
                    .block_task()
                    .await?;
                let load = cx
                    .send_request(LoadSessionRequest::new("ses_mock_1", fixture_cwd()))
                    .block_task()
                    .await?;
                let options = load.config_options.expect("model option present");
                let model = option_by_id(&options, "model");
                assert_eq!(
                    as_select(model).current_value.0.as_ref(),
                    "astra/deepseek_v4_flash_code",
                    "last assistant message's model"
                );
                assert!(
                    !options.iter().any(|o| o.id.0.as_ref() == "agent"),
                    "drifted current agent must omit the agent option"
                );
                backend.set_messages(vec![wire_msg("user", None)]);
                let resume = cx
                    .send_request(acp::ResumeSessionRequest::new("ses_mock_1", fixture_cwd()))
                    .block_task()
                    .await?;
                let options = resume.config_options.expect("options present");
                let model = option_by_id(&options, "model");
                assert_eq!(as_select(model).current_value.0.as_ref(), "__default__");
                assert_eq!(
                    grouped(as_select(model))[0].options[0].value.0.as_ref(),
                    "__default__"
                );
                Ok(())
            })
            .await;
        outcome.expect("client run ok");
    }

    fn push_turn_end(backend: &Arc<MockBackend>, sid: &str) {
        backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
            sessionID: sid.to_string(),
        }));
    }

    #[tokio::test]
    async fn prompt_resource_link_becomes_files_entry() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let link = acp::ResourceLink::new("opencode.jsonc", "file:///tmp/opencode.jsonc")
                    .mime_type(Some("application/json".to_string()));
                push_turn_end(&backend, &sid.0);
                let prompt = cx
                    .send_request(PromptRequest::new(
                        sid,
                        vec![acp::ContentBlock::ResourceLink(link)],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        assert_eq!(
            backend.recorded_prompt_bodies(),
            vec![(
                "ses_mock_1".to_string(),
                String::new(),
                vec![dto::PromptFile::new(
                    "file:///tmp/opencode.jsonc",
                    "opencode.jsonc",
                    "application/json",
                )],
                Vec::new(),
            )],
            "resource_link → files entry with the uri verbatim and its name"
        );
    }

    #[tokio::test]
    async fn prompt_resource_link_defaults_name_and_mime() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let link = acp::ResourceLink::new("", "file:///tmp/notes.md");
                push_turn_end(&backend, &sid.0);
                let prompt = cx
                    .send_request(PromptRequest::new(
                        sid,
                        vec![acp::ContentBlock::ResourceLink(link)],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let bodies = backend.recorded_prompt_bodies();
        assert_eq!(
            bodies[0].2,
            vec![dto::PromptFile::new(
                "file:///tmp/notes.md",
                "notes.md",
                "text/plain",
            )]
        );
    }

    #[tokio::test]
    async fn prompt_image_data_becomes_data_url_entry() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let img = acp::ImageContent::new("aGVsbG8=", "image/png")
                    .uri(Some("file:///tmp/shot.png".to_string()));
                push_turn_end(&backend, &sid.0);
                let prompt = cx
                    .send_request(PromptRequest::new(sid, vec![acp::ContentBlock::Image(img)]))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let bodies = backend.recorded_prompt_bodies();
        assert_eq!(
            bodies[0].2,
            vec![dto::PromptFile::new(
                "data:image/png;base64,aGVsbG8=",
                "shot.png",
                "image/png",
            )]
        );

        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let img = acp::ImageContent::new("", "image/png")
                    .uri(Some("https://example.com/a/b.png".to_string()));
                push_turn_end(&backend, &sid.0);
                let prompt = cx
                    .send_request(PromptRequest::new(sid, vec![acp::ContentBlock::Image(img)]))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let bodies = backend.recorded_prompt_bodies();
        assert_eq!(
            bodies[0].2,
            vec![dto::PromptFile::new(
                "https://example.com/a/b.png",
                "b.png",
                "image/png",
            )]
        );

        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let img = acp::ImageContent::new("", "image/png")
                    .uri(Some("ftp://example.com/x.png".to_string()));
                push_turn_end(&backend, &sid.0);
                let err = cx
                    .send_request(PromptRequest::new(sid, vec![acp::ContentBlock::Image(img)]))
                    .block_task()
                    .await
                    .expect_err("nothing mappable left → both-empty guard");
                assert_eq!(err.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        assert!(
            backend.recorded_prompt_bodies().is_empty(),
            "no wire call for a dropped-only prompt"
        );
    }

    #[tokio::test]
    async fn prompt_mixed_text_and_resource_link_use_both_surfaces() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let blocks = vec![
                    acp::ContentBlock::Text(TextContent::new("look at ")),
                    acp::ContentBlock::ResourceLink(acp::ResourceLink::new(
                        "notes.md",
                        "file:///tmp/notes.md",
                    )),
                ];
                push_turn_end(&backend, &sid.0);
                let prompt = cx
                    .send_request(PromptRequest::new(sid, blocks))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let bodies = backend.recorded_prompt_bodies();
        assert_eq!(bodies[0].0, "ses_mock_1");
        assert_eq!(bodies[0].1, "look at ");
        assert_eq!(
            bodies[0].2,
            vec![dto::PromptFile::new(
                "file:///tmp/notes.md",
                "notes.md",
                "text/plain"
            )]
        );
    }

    #[tokio::test]
    async fn prompt_file_only_empty_text_is_accepted_and_both_empty_rejected() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let link = acp::ResourceLink::new("opencode.jsonc", "file:///tmp/opencode.jsonc");
                push_turn_end(&backend, &sid.0);
                let prompt = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![acp::ContentBlock::ResourceLink(link)],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                let err = cx
                    .send_request(PromptRequest::new(sid.clone(), vec![]))
                    .block_task()
                    .await
                    .expect_err("empty prompt must be rejected");
                assert_eq!(err.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
                let err = cx
                    .send_request(PromptRequest::new(
                        sid,
                        vec![acp::ContentBlock::Text(TextContent::new("   "))],
                    ))
                    .block_task()
                    .await
                    .expect_err("whitespace-only prompt must be rejected");
                assert_eq!(err.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let bodies = backend.recorded_prompt_bodies();
        assert_eq!(
            bodies.len(),
            1,
            "only the file-only prompt reached the wire"
        );
        assert_eq!(bodies[0].1, "");
        assert_eq!(bodies[0].2.len(), 1);
    }

    #[tokio::test]
    async fn prompt_audio_is_dropped_with_warning_not_an_error() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let blocks = vec![
                    acp::ContentBlock::Audio(acp::AudioContent::new("QUJD", "audio/wav")),
                    acp::ContentBlock::Text(TextContent::new("transcribe this")),
                ];
                push_turn_end(&backend, &sid.0);
                let prompt = cx
                    .send_request(PromptRequest::new(sid, blocks))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let bodies = backend.recorded_prompt_bodies();
        assert_eq!(bodies.len(), 1);
        assert_eq!(bodies[0].1, "transcribe this");
        assert!(
            bodies[0].2.is_empty(),
            "audio must not produce a files entry"
        );
    }

    #[test]
    fn file_uri_fragments_carry_zed_mention_lines() {
        let path = || Some("/tmp/notes.md".to_string());
        assert_eq!(path_and_line("file:///tmp/notes.md"), (path(), None));
        assert_eq!(
            path_and_line("file:///tmp/notes.md#L42:42"),
            (path(), Some("42".into()))
        );
        assert_eq!(
            path_and_line("file:///tmp/notes.md#L10:20"),
            (path(), Some("10".into()))
        );
        assert_eq!(
            path_and_line("file:///tmp/notes.md?column=5#L10:20"),
            (path(), Some("10".into()))
        );
        assert_eq!(
            path_and_line("file:///tmp/notes.md#42"),
            (path(), Some("42".into()))
        );
        assert_eq!(path_and_line("file:///tmp/notes.md#symbol"), (path(), None));
        assert_eq!(path_and_line("data:text/plain,x"), (None, None));
    }

    #[tokio::test]
    async fn prompt_text_resource_folds_into_text_others_into_files() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let res = acp::EmbeddedResource::new(
                    acp::EmbeddedResourceResource::TextResourceContents(
                        acp::TextResourceContents::new("the file content", "file:///tmp/notes.md"),
                    ),
                );
                push_turn_end(&backend, &sid.0);
                let prompt = cx
                    .send_request(PromptRequest::new(
                        sid,
                        vec![acp::ContentBlock::Resource(res)],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let bodies = backend.recorded_prompt_bodies();
        assert_eq!(bodies[0].1, "[/tmp/notes.md] the file content");

        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let res = acp::EmbeddedResource::new(
                    acp::EmbeddedResourceResource::TextResourceContents(
                        acp::TextResourceContents::new(
                            "line 10..20",
                            "file:///tmp/notes.md?column=5#L10:20",
                        ),
                    ),
                );
                push_turn_end(&backend, &sid.0);
                let prompt = cx
                    .send_request(PromptRequest::new(
                        sid,
                        vec![acp::ContentBlock::Resource(res)],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let bodies = backend.recorded_prompt_bodies();
        assert_eq!(bodies[0].1, "[/tmp/notes.md:10] line 10..20");

        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();
                let blocks = vec![
                    acp::ContentBlock::Resource(acp::EmbeddedResource::new(
                        acp::EmbeddedResourceResource::TextResourceContents(
                            acp::TextResourceContents::new(
                                "dGV4dA==",
                                "data:text/plain;base64,dGV4dA==",
                            ),
                        ),
                    )),
                    acp::ContentBlock::Resource(acp::EmbeddedResource::new(
                        acp::EmbeddedResourceResource::BlobResourceContents(
                            acp::BlobResourceContents::new("QUJD", "file:///tmp/blob.bin"),
                        ),
                    )),
                ];
                push_turn_end(&backend, &sid.0);
                let prompt = cx
                    .send_request(PromptRequest::new(sid, blocks))
                    .block_task()
                    .await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let bodies = backend.recorded_prompt_bodies();
        assert!(bodies[0].1.is_empty());
        assert_eq!(
            bodies[0].2,
            vec![
                dto::PromptFile::new("data:text/plain;base64,dGV4dA==", "file", "text/plain"),
                dto::PromptFile::new(
                    "file:///tmp/blob.bin",
                    "blob.bin",
                    "application/octet-stream"
                ),
            ]
        );
    }

    fn question_form() -> dto::SessionEvent {
        dto::SessionEvent::FormCreated(dto::FormCreated {
            form: dto::FormInfo {
                id: "frm_ask_1".into(),
                sessionID: "ses_mock_1".into(),
                title: "Questions".into(),
                metadata: Some(
                    serde_json::json!({
                        "kind": "question",
                        "tool": { "messageID": "msg_mock_1", "id": "call_question_1" },
                    })
                    .as_object()
                    .unwrap()
                    .clone(),
                ),
                fields: serde_json::from_value(serde_json::json!([
                    {
                        "key": "q0",
                        "title": "Preferred path",
                        "description": "Which approach do you want?",
                        "type": "string",
                        "options": [
                            { "value": "fast", "label": "Fast" },
                            { "value": "safe", "label": "Safe" },
                        ],
                        "custom": true,
                    },
                    {
                        "key": "q1",
                        "title": "Pick many",
                        "type": "multiselect",
                        "options": [
                            { "value": "x", "label": "X" },
                            { "value": "y", "label": "Y" },
                        ],
                        "custom": true,
                    },
                ]))
                .expect("question fields parse"),
            },
        })
    }

    fn init_with_form_elicitation() -> InitializeRequest {
        InitializeRequest::new(ProtocolVersion::V1).client_capabilities(
            ClientCapabilities::new().elicitation(
                acp::ElicitationCapabilities::new().form(acp::ElicitationFormCapabilities::new()),
            ),
        )
    }

    #[derive(Clone)]
    enum ElicitReply {
        Accept(std::collections::BTreeMap<String, acp::ElicitationContentValue>),
        Decline,
        HandlerError,
    }

    #[tokio::test]
    async fn form_created_elicits_and_replies() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let responses = Arc::new(Mutex::new(std::collections::VecDeque::from([
            ElicitReply::Accept(std::collections::BTreeMap::from([
                (
                    "q0".to_string(),
                    acp::ElicitationContentValue::String("safe".into()),
                ),
                (
                    "q1".to_string(),
                    acp::ElicitationContentValue::StringArray(vec!["x".into()]),
                ),
                (
                    "q1_custom".to_string(),
                    acp::ElicitationContentValue::String("z".into()),
                ),
            ])),
        ])));
        let seen_requests = Arc::new(Mutex::new(Vec::new()));
        let reply_seen = backend.install_form_reply_seen();

        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .on_receive_request(
                {
                    let seen_requests = Arc::clone(&seen_requests);
                    let responses = Arc::clone(&responses);
                    async move |req: acp::CreateElicitationRequest,
                                responder: Responder<acp::CreateElicitationResponse>,
                                _cx: ConnectionTo<Agent>| {
                        seen_requests.lock().expect("requests lock").push(req);
                        match responses.lock().expect("responses lock").pop_front() {
                            Some(ElicitReply::Accept(content)) => {
                                responder.respond(acp::CreateElicitationResponse::new(
                                    acp::ElicitationAction::Accept(
                                        acp::ElicitationAcceptAction::new().content(Some(content)),
                                    ),
                                ))
                            }
                            Some(ElicitReply::Decline) => {
                                responder.respond(acp::CreateElicitationResponse::new(
                                    acp::ElicitationAction::Decline,
                                ))
                            }
                            Some(ElicitReply::HandlerError) => Err(AcpError::internal_error()),
                            None => panic!("elicitation request with no queued client reply"),
                        }
                    }
                },
                on_receive_request!(),
            )
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(init_with_form_elicitation())
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();

                    backend.push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                        base: dto::ToolRef {
                            sessionID: "ses_mock_1".into(),
                            assistantMessageID: "msg_mock_1".into(),
                            id: "call_question_1".into(),
                        },
                        name: "question".into(),
                    }));
                    backend.push(question_form());
                    backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));

                    let prompt_req = cx
                        .send_request(PromptRequest::new(
                            sid.clone(),
                            vec![ContentBlock::Text(TextContent::new("ask me"))],
                        ))
                        .block_task()
                        .await?;
                    assert_eq!(prompt_req.stop_reason, acp::StopReason::EndTurn);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");

        let seen: Vec<acp::CreateElicitationRequest> =
            seen_requests.lock().expect("requests lock").clone();
        assert_eq!(seen.len(), 1, "one elicitation/create per form");
        let req = &seen[0];
        let acp::ElicitationMode::Form(form_mode) = &req.mode else {
            panic!("form mode expected")
        };
        let acp::ElicitationScope::Session(scope) = &form_mode.scope else {
            panic!("session scope expected")
        };
        assert_eq!(scope.session_id.0.as_ref(), "ses_mock_1");
        assert_eq!(
            scope.tool_call_id.as_ref().map(|t| t.0.as_ref()),
            Some("call_question_1"),
            "toolCallId rides the projected tool call"
        );
        assert_eq!(req.message, "Questions");
        let props = &form_mode.requested_schema.properties;
        assert_eq!(
            props.keys().map(String::as_str).collect::<Vec<_>>(),
            vec!["q0", "q0_custom", "q1", "q1_custom"]
        );
        let q0 = serde_json::to_value(&props["q0"]).expect("q0 serializes");
        assert_eq!(q0["oneOf"].as_array().expect("oneOf").len(), 2);

        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), reply_seen)
            .await
            .expect("form reply must reach the backend");
        let replies = backend.recorded_form_replies();
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0].0, "ses_mock_1");
        assert_eq!(replies[0].1, "frm_ask_1");
        assert_eq!(replies[0].2.get("q0"), Some(&serde_json::json!("safe")));
        assert_eq!(replies[0].2.get("q1"), Some(&serde_json::json!(["x", "z"])));
        assert!(backend.recorded_form_cancels().is_empty());
    }

    #[tokio::test]
    async fn form_decline_and_failure_cancel() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });

        let responses = Arc::new(Mutex::new(std::collections::VecDeque::from([
            ElicitReply::Decline,
            ElicitReply::HandlerError,
        ])));
        let seen_requests = Arc::new(Mutex::new(Vec::new()));
        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .on_receive_request(
                {
                    let seen_requests = Arc::clone(&seen_requests);
                    let responses = Arc::clone(&responses);
                    async move |req: acp::CreateElicitationRequest,
                                responder: Responder<acp::CreateElicitationResponse>,
                                _cx: ConnectionTo<Agent>| {
                        seen_requests.lock().expect("requests lock").push(req);
                        match responses.lock().expect("responses lock").pop_front() {
                            Some(ElicitReply::Decline) => {
                                responder.respond(acp::CreateElicitationResponse::new(
                                    acp::ElicitationAction::Decline,
                                ))
                            }
                            Some(ElicitReply::HandlerError) => Err(AcpError::internal_error()),
                            _ => panic!("unexpected reply queue"),
                        }
                    }
                },
                on_receive_request!(),
            )
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(init_with_form_elicitation())
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();

                    backend.push(question_form());
                    backend.push(question_form());
                    backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));

                    let prompt_req = cx
                        .send_request(PromptRequest::new(
                            sid.clone(),
                            vec![ContentBlock::Text(TextContent::new("ask twice"))],
                        ))
                        .block_task()
                        .await?;
                    assert_eq!(prompt_req.stop_reason, acp::StopReason::EndTurn);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");

        assert_eq!(seen_requests.lock().expect("requests lock").len(), 2);
        assert!(
            backend.recorded_form_replies().is_empty(),
            "no replies on decline/failure"
        );
        assert_eq!(backend.recorded_form_cancels().len(), 2);
        assert_eq!(backend.recorded_form_cancels()[0].0, "ses_mock_1");
        assert_eq!(backend.recorded_form_cancels()[0].1, "frm_ask_1");
        assert_eq!(
            backend.recorded_form_cancels()[0].2,
            None,
            "no cancel message"
        );
    }

    #[tokio::test]
    async fn form_without_capability_is_cancelled() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });
        let outcome: Result<(), AcpError> = Client
            .v1()
            .name("acp-test-client")
            .on_receive_request(
                {
                    async move |req: acp::CreateElicitationRequest,
                                _responder: Responder<acp::CreateElicitationResponse>,
                                _cx: ConnectionTo<Agent>|
                                -> Result<(), AcpError> {
                        Err(AcpError::internal_error().data(serde_json::json!({
                            "message": format!(
                                "elicitation/create without the capability: {}",
                                req.message
                            )
                        })))
                    }
                },
                on_receive_request!(),
            )
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();

                    backend.push(question_form());
                    backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));

                    let prompt_req = cx
                        .send_request(PromptRequest::new(
                            sid.clone(),
                            vec![ContentBlock::Text(TextContent::new(
                                "ask but no capability",
                            ))],
                        ))
                        .block_task()
                        .await?;
                    assert_eq!(prompt_req.stop_reason, acp::StopReason::EndTurn);
                    Ok(())
                }
            })
            .await;

        agent_task.abort();
        outcome.expect("client run ok");

        assert!(backend.recorded_form_replies().is_empty());
        let cancels = backend.recorded_form_cancels();
        assert_eq!(cancels.len(), 1, "capability-less form is cancelled");
        assert_eq!(cancels[0].1, "frm_ask_1");
    }

    #[tokio::test]
    async fn permission_asked_carries_diff_previews_kind_and_locations() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
        let agent_task = tokio::spawn({
            let svc = Arc::clone(&svc);
            async move {
                let _ = svc.serve(agent_side).await;
            }
        });
        let seen_requests = Arc::new(Mutex::new(Vec::new()));
        let outcome: Result<(), AcpError> = Client.v1()
            .name("acp-test-client")
            .on_receive_request(
                {
                    let seen_requests = Arc::clone(&seen_requests);
                    async move |req: acp::RequestPermissionRequest,
                                responder: Responder<acp::RequestPermissionResponse>,
                                _cx: ConnectionTo<Agent>| {
                        seen_requests.lock().expect("requests lock").push(req);
                        responder.respond(acp::RequestPermissionResponse::new(
                            acp::RequestPermissionOutcome::Selected(
                                acp::SelectedPermissionOutcome::new("once"),
                            ),
                        ))
                    }
                },
                on_receive_request!(),
            )
            .connect_with(client_side, {
                let backend = Arc::clone(&backend);
                async move |cx| {
                    let _ = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    let ns = cx
                        .send_request(NewSessionRequest::new(test_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();

                    let preview_path = fixture_file("a.txt");
                    backend.push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                        base: dto::ToolRef {
                            sessionID: "ses_mock_1".into(),
                            assistantMessageID: "msg_w".into(),
                            id: "call_w".into(),
                        },
                        name: "write".into(),
                    }));
                    backend.push(dto::SessionEvent::PermissionAsked(dto::PermissionAsked {
                        id: "per_p".into(),
                        sessionID: "ses_mock_1".into(),
                        action: "write".into(),
                        resources: vec!["/etc/hosts".into()],
                        save: None,
                        metadata: Some(
                            serde_json::json!({
                                "files": [{
                                    "filePath": preview_path.clone(),
                                    "relativePath": "a.txt",
                                    "type": "add",
                                    "patch": format!("Index: {preview_path}\n===.\n@@ -0,0 +1 @@\n+hello\n"),
                                    "additions": 1,
                                    "deletions": 0,
                                }],
                            })
                            .as_object()
                            .unwrap()
                            .clone(),
                        ),
                        source: Some(dto::PermissionSource {
                            kind: Some("tool".into()),
                            messageID: Some("msg_w".into()),
                            id: "call_w".into(),
                        }),
                    }));
                    backend.push(dto::SessionEvent::PermissionAsked(dto::PermissionAsked {
                        id: "per_x".into(),
                        sessionID: "ses_mock_1".into(),
                        action: "custom-tool".into(),
                        resources: vec!["*".into(), "echo hi".into()],
                        save: None,
                        metadata: None,
                        source: None,
                    }));
                    backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));
                    let prompt_req = cx
                        .send_request(PromptRequest::new(
                            sid.clone(),
                            vec![ContentBlock::Text(TextContent::new("do it"))],
                        ))
                        .block_task()
                        .await?;
                    assert_eq!(prompt_req.stop_reason, acp::StopReason::EndTurn);
                    Ok(())
                }
            })
            .await;
        agent_task.abort();
        outcome.expect("client run ok");

        let requests = seen_requests.lock().expect("requests lock");
        assert_eq!(requests.len(), 2);
        let tc = &requests[0].tool_call;
        assert_eq!(tc.fields.kind, Some(acp::ToolKind::Edit));
        let blocks = tc.fields.content.as_ref().expect("preview content");
        let acp::ToolCallContent::Diff(d) = &blocks[0] else {
            panic!("diff preview block expected")
        };
        let preview_path = fixture_file("a.txt");
        assert_eq!(
            d.path.to_string_lossy(),
            preview_path,
            "preview path from metadata.files"
        );
        assert!(
            d.new_text.contains("hello"),
            "preview newText from the patch"
        );
        let locs = tc.fields.locations.as_ref().expect("locations");
        assert_eq!(locs.len(), 1);
        assert_eq!(locs[0].path.to_string_lossy(), preview_path);
        let tc = &requests[1].tool_call;
        assert!(tc.fields.content.is_none());
        let locs = tc.fields.locations.as_ref().expect("locations");
        assert_eq!(locs.len(), 1);
        assert_eq!(locs[0].path.to_string_lossy(), "echo hi");
    }

    #[tokio::test]
    async fn shell_terminal_streams_output_then_exits() {
        let backend = MockBackend::new();
        backend.set_shell_output("sh_9", vec![("hello world\n".to_string(), 12, 12)]);
        let svc = Arc::new(
            AgentService::new(Arc::clone(&backend) as Arc<dyn OpenCodeBackend>)
                .with_shell_terminal(true),
        );
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();

                backend.push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                    base: dto::ToolRef {
                        sessionID: "ses_mock_1".into(),
                        assistantMessageID: "msg_1".into(),
                        id: "call_s1".into(),
                    },
                    name: "bash".into(),
                }));
                backend.push(dto::SessionEvent::ToolCalled(dto::ToolCalled {
                    base: dto::ToolRef {
                        sessionID: "ses_mock_1".into(),
                        assistantMessageID: "msg_1".into(),
                        id: "call_s1".into(),
                    },
                    input: serde_json::json!({ "command": "echo hi" }),
                    executed: Some(true),
                }));
                backend.push(dto::SessionEvent::ToolProgress(dto::ToolProgress {
                    base: dto::ToolRef {
                        sessionID: "ses_mock_1".into(),
                        assistantMessageID: "msg_1".into(),
                        id: "call_s1".into(),
                    },
                    metadata: Some(dto::ToolProgressMeta {
                        sessionID: Some("ses_mock_1".into()),
                        status: Some("running".into()),
                        shellID: Some("sh_9".into()),
                    }),
                }));
                backend.push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                    base: dto::ToolRef {
                        sessionID: "ses_mock_1".into(),
                        assistantMessageID: "msg_1".into(),
                        id: "call_s1".into(),
                    },
                    content: Some(vec![dto::ToolContent::Text {
                        text: "echo hi".into(),
                    }]),
                    metadata: Some(dto::ToolMetadata {
                        status: Some("completed".into()),
                        exit: Some(0),
                        signal: None,
                        shellID: Some("sh_9".into()),
                        ..Default::default()
                    }),
                    executed: Some(true),
                }));
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_mock_1".into(),
                }));

                let prompt_req = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("run it"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(prompt_req.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        let decl = notifications
            .iter()
            .find_map(|n| match &n.update {
                acp::SessionUpdate::ToolCall(t)
                    if t.tool_call_id.0.as_ref() == "call_s1"
                        && t.status == acp::ToolCallStatus::Pending =>
                {
                    Some(t)
                }
                _ => None,
            })
            .expect("shell declaration");
        let info = decl
            .meta
            .as_ref()
            .and_then(|m| m.get("terminal_info"))
            .expect("terminal_info meta");
        assert_eq!(
            info.get("terminal_id"),
            Some(&serde_json::json!("term_call_s1"))
        );
        assert_eq!(info.get("cwd"), Some(&serde_json::json!(test_cwd())));
        let acp::ToolCallContent::Terminal(term) = &decl.content[0] else {
            panic!("terminal content on the declaration")
        };
        assert_eq!(term.terminal_id.0.as_ref(), "term_call_s1");

        assert!(notifications.iter().any(|n| matches!(
            &n.update,
            acp::SessionUpdate::ToolCallUpdate(u)
                if u.tool_call_id.0.as_ref() == "call_s1"
                    && u.fields.title.as_deref() == Some("echo hi")
        )));

        let positions: Vec<usize> = notifications
            .iter()
            .enumerate()
            .filter_map(|(i, n)| match &n.update {
                acp::SessionUpdate::ToolCallUpdate(u)
                    if u.tool_call_id.0.as_ref() == "call_s1"
                        && u.meta
                            .as_ref()
                            .and_then(|m| m.get("terminal_output"))
                            .is_some() =>
                {
                    Some(i)
                }
                _ => None,
            })
            .collect();
        assert!(!positions.is_empty(), "terminal_output chunks streamed");
        let completed_idx = notifications
            .iter()
            .position(|n| {
                matches!(
                    &n.update,
                    acp::SessionUpdate::ToolCallUpdate(u)
                        if u.tool_call_id.0.as_ref() == "call_s1"
                            && u.fields.status == Some(acp::ToolCallStatus::Completed)
                )
            })
            .expect("completed update");
        assert!(
            positions.iter().all(|&i| i < completed_idx),
            "all output chunks precede the completed update"
        );
        let first = &notifications[positions[0]];
        let acp::SessionUpdate::ToolCallUpdate(u) = &first.update else {
            unreachable!()
        };
        let out = u.meta.as_ref().unwrap().get("terminal_output").unwrap();
        assert_eq!(
            out.get("terminal_id"),
            Some(&serde_json::json!("term_call_s1"))
        );
        assert_eq!(out.get("data"), Some(&serde_json::json!("hello world\n")));

        let completed = notifications
            .iter()
            .find(|n| {
                matches!(
                    &n.update,
                    acp::SessionUpdate::ToolCallUpdate(u)
                        if u.tool_call_id.0.as_ref() == "call_s1"
                            && u.fields.status == Some(acp::ToolCallStatus::Completed)
                )
            })
            .expect("completed");
        let acp::SessionUpdate::ToolCallUpdate(completed) = &completed.update else {
            unreachable!()
        };
        let exit = completed
            .meta
            .as_ref()
            .and_then(|m| m.get("terminal_exit"))
            .expect("terminal_exit");
        assert_eq!(
            exit.get("terminal_id"),
            Some(&serde_json::json!("term_call_s1"))
        );
        assert_eq!(exit.get("exit_code"), Some(&serde_json::json!(0)));
        assert_eq!(backend.recorded_shell_outputs(), vec!["sh_9".to_string()]);
    }

    #[tokio::test]
    async fn shell_terminal_stays_off_without_the_flag() {
        let backend = MockBackend::new();
        backend.set_shell_output("sh_9", vec![("secret\n".to_string(), 12, 12)]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();

                backend.push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                    base: dto::ToolRef {
                        sessionID: "ses_mock_1".into(),
                        assistantMessageID: "msg_s2".into(),
                        id: "call_s2".into(),
                    },
                    name: "bash".into(),
                }));
                backend.push(dto::SessionEvent::ToolCalled(dto::ToolCalled {
                    base: dto::ToolRef {
                        sessionID: "ses_mock_1".into(),
                        assistantMessageID: "msg_s2".into(),
                        id: "call_s2".into(),
                    },
                    input: serde_json::json!({ "command": "echo secret" }),
                    executed: Some(true),
                }));
                backend.push(dto::SessionEvent::ToolProgress(dto::ToolProgress {
                    base: dto::ToolRef {
                        sessionID: "ses_mock_1".into(),
                        assistantMessageID: "msg_s2".into(),
                        id: "call_s2".into(),
                    },
                    metadata: Some(dto::ToolProgressMeta {
                        sessionID: Some("ses_mock_1".into()),
                        status: Some("running".into()),
                        shellID: Some("sh_9".into()),
                    }),
                }));
                backend.push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                    base: dto::ToolRef {
                        sessionID: "ses_mock_1".into(),
                        assistantMessageID: "msg_s2".into(),
                        id: "call_s2".into(),
                    },
                    content: Some(vec![dto::ToolContent::Text {
                        text: "done\n".into(),
                    }]),
                    metadata: Some(dto::ToolMetadata {
                        status: Some("completed".into()),
                        exit: Some(0),
                        signal: None,
                        ..Default::default()
                    }),
                    executed: Some(true),
                }));
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_mock_1".into(),
                }));

                let prompt_req = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("run a shell"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(prompt_req.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");

        assert!(
            backend.recorded_shell_outputs().is_empty(),
            "no shell output polling without the flag"
        );
        let notifications = collected.lock().expect("collected lock");
        let decl = notifications
            .iter()
            .find_map(|n| match &n.update {
                acp::SessionUpdate::ToolCall(c) if c.tool_call_id.0.as_ref() == "call_s2" => {
                    Some(c)
                }
                _ => None,
            })
            .expect("the shell call was declared");
        assert!(
            decl.meta
                .as_ref()
                .and_then(|m| m.get("terminal_info"))
                .is_none()
        );
        assert!(decl.content.is_empty());
    }

    #[tokio::test]
    async fn slash_commands_route_compact_command_and_prompt() {
        let backend = MockBackend::new();
        backend.set_commands(vec![serde_json::json!({
            "name": "mycmd",
            "description": "MYCMD-DESC",
        })]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();

                backend.push(dto::SessionEvent::CompactionStarted(
                    dto::CompactionStarted {
                        sessionID: "ses_mock_1".into(),
                        inputID: Some("msg_compact".into()),
                        reason: Some("requested".into()),
                        recent: None,
                    },
                ));
                backend.push(dto::SessionEvent::CompactionEnded(dto::CompactionEnded {
                    sessionID: "ses_mock_1".into(),
                    inputID: Some("msg_compact".into()),
                    reason: Some("requested".into()),
                    text: None,
                }));
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_mock_1".into(),
                }));
                let compact_req = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("/compact"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(compact_req.stop_reason, acp::StopReason::EndTurn);

                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_mock_1".into(),
                }));
                let cmd_req = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("/mycmd   arg1  arg2"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(cmd_req.stop_reason, acp::StopReason::EndTurn);

                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_mock_1".into(),
                }));
                let plain_req = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("/nope just text"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(plain_req.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");

        assert_eq!(
            backend.recorded_compact_calls(),
            vec!["ses_mock_1".to_string()]
        );
        let commands = backend.recorded_command_calls();
        assert_eq!(commands.len(), 1);
        assert_eq!(
            (
                &commands[0].0,
                commands[0].1.as_str(),
                commands[0].2.as_str()
            ),
            (&"ses_mock_1".to_string(), "mycmd", "arg1 arg2")
        );
        assert!(commands[0].3.is_empty(), "no files in the command args");
        let prompts = backend.recorded_prompt_bodies();
        assert_eq!(prompts.len(), 1);
        assert_eq!(prompts[0].1, "/nope just text");
    }

    #[tokio::test]
    async fn slash_skill_route_attaches_the_skill_and_keeps_the_text() {
        let backend = MockBackend::new();
        backend.set_commands(vec![serde_json::json!({
            "name": "mycmd",
            "description": "MYCMD-DESC"
        })]);
        backend.set_skills(vec![
            serde_json::json!({
                "id": "git-release",
                "name": "Git Release",
                "description": "prepare a release"
            }),
            serde_json::json!({
                "id": "mycmd",
                "name": "Collides",
                "description": "dropped from the push"
            }),
        ]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _c, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id.clone();

                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_mock_1".into(),
                }));
                let skill_req = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new(
                            "/git-release   summarize",
                        ))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(skill_req.stop_reason, acp::StopReason::EndTurn);
                assert!(backend.recorded_command_calls().is_empty());

                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_mock_1".into(),
                }));
                let cmd_req = cx
                    .send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("/mycmd arg"))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(cmd_req.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");

        let prompts = backend.recorded_prompt_bodies();
        assert_eq!(prompts.len(), 1);
        assert_eq!(prompts[0].1, "/git-release   summarize");
        assert_eq!(
            backend.recorded_prompt_skills(),
            vec![vec!["git-release".to_string()]]
        );

        let commands = backend.recorded_command_calls();
        assert_eq!(commands.len(), 1);
        assert_eq!(commands[0].1, "mycmd");
        assert_eq!(commands[0].2, "arg");

        let listed = backend.recorded_listed_directories();
        assert!(listed.contains(&("skill".to_string(), test_cwd())));
        assert!(listed.contains(&("command".to_string(), test_cwd())));
    }

    #[test]
    fn detect_slash_command_cases() {
        assert_eq!(
            detect_slash_command("  /compact  "),
            Some(("compact".to_string(), String::new()))
        );
        assert_eq!(
            detect_slash_command("/cmd   a  b"),
            Some(("cmd".to_string(), "a b".to_string()))
        );
        assert_eq!(detect_slash_command("/"), None);
        assert_eq!(detect_slash_command("plain text"), None);
        assert_eq!(detect_slash_command("  "), None);
        assert_eq!(
            detect_slash_command("/nospace/"),
            Some(("nospace/".to_string(), String::new()))
        );
    }

    #[tokio::test]
    async fn catalog_reload_burst_converges_to_the_freshest_list() {
        let backend = MockBackend::new();
        backend.set_commands(vec![serde_json::json!({
            "name": "review",
            "description": "review changes"
        })]);
        backend.set_skills(vec![serde_json::json!({
            "id": "git-release",
            "name": "Git Release",
            "description": "prepare a release"
        })]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let _ = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                wait_for(&collected, |n| !commands_pushes(n).is_empty()).await;
                wait_for_listener(&backend).await;

                let gate = backend.gate_commands();
                backend.remote_push(dto::SessionEvent::CatalogUpdated(dto::CatalogUpdated {
                    kind: "skill.updated".to_string(),
                    location: Some(dto::Location {
                        directory: test_cwd(),
                    }),
                }));
                let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
                while backend.recorded_listed_directories().len() < 3 {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "reload A never reached its command fetch"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }

                backend.set_commands(vec![
                    serde_json::json!({ "name": "review", "description": "review changes" }),
                    serde_json::json!({ "name": "newcmd", "description": "added later" }),
                ]);
                backend.remote_push(dto::SessionEvent::CatalogUpdated(dto::CatalogUpdated {
                    kind: "command.updated".to_string(),
                    location: None,
                }));

                let _ = gate.send(());
                wait_for(&collected, |n| commands_pushes(n).len() >= 2).await;
                let notifications = collected.lock().expect("c").clone();
                let pushes = commands_pushes(&notifications);
                let last = pushes.last().expect("a reload push happened");
                let names: Vec<&str> = last
                    .available_commands
                    .iter()
                    .map(|c| c.name.as_str())
                    .collect();
                assert_eq!(
                    names,
                    vec!["review", "newcmd", "compact", "git-release"],
                    "the freshest catalog wins the burst"
                );
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
    }

    #[tokio::test]
    async fn background_projects_full_remote_turn() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, collected, cx| async move {
                backend.set_models(catalog_models());
                let _ = cx
                    .send_request(init_with_config_options())
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let _sid = ns.session_id;
                wait_for_listener(&backend).await;

                backend.remote_push(dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                    inboxID: "msg_remote_1".into(),
                    sessionID: Some("ses_mock_1".into()),
                    item: Some(dto::InboxEventItem {
                        kind: Some("user".into()),
                        payload: Some(dto::InboxPayload {
                            text: Some("do the thing remotely".into()),
                            files: None,
                        }),
                    }),
                }));
                backend.remote_push(dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                    sessionID: "ses_mock_1".into(),
                }));
                backend.remote_deliver("ses_mock_1", "msg_remote_1");
                backend.remote_push(dto::SessionEvent::ModelSelected(
                    dto::SessionModelSelected {
                        sessionID: "ses_mock_1".into(),
                        model: dto::ModelRef {
                            id: "GLM-5.3-astra".into(),
                            providerID: "astra".into(),
                            variant: None,
                        },
                    },
                ));
                let base = dto::ToolRef {
                    sessionID: "ses_mock_1".into(),
                    assistantMessageID: "msg_remote_1".into(),
                    id: "call_remote_1".into(),
                };
                backend.remote_push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                    base: base.clone(),
                    name: "read".into(),
                }));
                backend.remote_push(dto::SessionEvent::ToolCalled(dto::ToolCalled {
                    base: base.clone(),
                    input: serde_json::json!({ "path": "/tmp/x" }),
                    executed: Some(true),
                }));
                backend.remote_push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                    base: base.clone(),
                    content: Some(vec![dto::ToolContent::Text {
                        text: "file contents".into(),
                    }]),
                    metadata: None,
                    executed: Some(true),
                }));
                backend.remote_push(dto::SessionEvent::TextDelta(dto::TextDelta {
                    base: dto::OrdinalRef {
                        sessionID: "ses_mock_1".into(),
                        assistantMessageID: "msg_remote_1".into(),
                        ordinal: Some(0),
                    },
                    delta: "remote reply".into(),
                }));
                backend.remote_push(dto::SessionEvent::StepEnded(dto::StepEnded {
                    session: dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    },
                    assistantMessageID: "msg_remote_1".into(),
                    finish: Some("stop".into()),
                    rawFinish: None,
                    cost: None,
                    tokens: Some(dto::Usage {
                        input: Some(7),
                        output: Some(3),
                        reasoning: None,
                        cache: None,
                    }),
                    snapshot: None,
                    files: None,
                }));
                backend.remote_push(dto::SessionEvent::UsageUpdated(dto::UsageUpdated {
                    session: dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    },
                    cost: None,
                    tokens: Some(dto::Usage {
                        input: Some(77),
                        output: Some(33),
                        reasoning: None,
                        cache: None,
                    }),
                }));
                backend.remote_push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_mock_1".into(),
                }));
                wait_for(&collected, |n| {
                    n.iter().any(
                        |x| matches!(&x.update, acp::SessionUpdate::UsageUpdate(u) if u.used == 10),
                    )
                })
                .await;
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        assert!(
            notifications
                .iter()
                .all(|n| &*n.session_id.0 == "ses_mock_1")
        );
        let user_chunks: Vec<&acp::ContentChunk> = notifications
            .iter()
            .filter_map(|n| match &n.update {
                acp::SessionUpdate::UserMessageChunk(c) => Some(c),
                _ => None,
            })
            .collect();
        assert_eq!(
            user_chunks.len(),
            1,
            "the remote user message projects once"
        );
        assert!(matches!(
            &user_chunks[0].content,
            acp::ContentBlock::Text(t) if t.text == "do the thing remotely"
        ));
        assert_eq!(
            user_chunks[0].message_id.as_ref().map(|m| m.0.as_ref()),
            Some("msg_remote_1"),
            "user chunk carries the inbox id as message id"
        );
        assert!(notifications.iter().any(|n| matches!(
            &n.update,
            acp::SessionUpdate::AgentMessageChunk(c)
                if matches!(&c.content, acp::ContentBlock::Text(t) if t.text == "remote reply")
        )));
        let decl_idx = notifications.iter().position(|n| {
            matches!(
                &n.update,
                acp::SessionUpdate::ToolCall(t) if t.tool_call_id.0.as_ref() == "call_remote_1"
            )
        });
        let first_update_idx = notifications.iter().position(|n| matches!(
            &n.update,
            acp::SessionUpdate::ToolCallUpdate(u) if u.tool_call_id.0.as_ref() == "call_remote_1"
        ));
        let (Some(decl_idx), Some(first_update_idx)) = (decl_idx, first_update_idx) else {
            panic!("tool call declared and updated by the background path");
        };
        assert!(
            decl_idx < first_update_idx,
            "declaration precedes the first update"
        );
        assert!(notifications.iter().any(|n| matches!(
            &n.update,
            acp::SessionUpdate::ToolCallUpdate(u)
                if u.tool_call_id.0.as_ref() == "call_remote_1"
                    && u.fields.status == Some(acp::ToolCallStatus::Completed)
        )));
        assert!(notifications.iter().any(|n| matches!(
            &n.update,
            acp::SessionUpdate::UsageUpdate(u) if u.used == 10 && u.size == 500_000
        )));
    }

    #[tokio::test]
    async fn background_remote_prompt_with_attachments_projects_resource_links() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let _sid = ns.session_id;
                wait_for_listener(&backend).await;

                backend.remote_push(dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                    inboxID: "msg_remote_att".into(),
                    sessionID: Some("ses_mock_1".into()),
                    item: Some(dto::InboxEventItem {
                        kind: Some("user".into()),
                        payload: Some(dto::InboxPayload {
                            text: Some("read the attached file".into()),
                            files: Some(vec![
                                dto::AttachmentFile {
                                    name: Some("notes.txt".into()),
                                    mime: Some("text/plain".into()),
                                    source: Some(dto::AttachmentSource {
                                        kind: Some("uri".into()),
                                        uri: Some(
                                            "file:///tmp/opencode/acp-v072-live/notes.txt".into(),
                                        ),
                                    }),
                                },
                                dto::AttachmentFile {
                                    name: Some("broken.md".into()),
                                    mime: None,
                                    source: None,
                                },
                            ]),
                        }),
                    }),
                }));
                backend.remote_deliver("ses_mock_1", "msg_remote_att");
                backend.remote_push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_mock_1".into(),
                }));
                wait_for(&collected, |n| {
                    n.iter()
                        .filter(|x| matches!(&x.update, acp::SessionUpdate::UserMessageChunk(_)))
                        .count()
                        == 2
                })
                .await;
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        let user_chunks: Vec<&acp::ContentChunk> = notifications
            .iter()
            .filter_map(|n| match &n.update {
                acp::SessionUpdate::UserMessageChunk(c) => Some(c),
                _ => None,
            })
            .collect();
        assert_eq!(user_chunks.len(), 2, "text chunk + one usable link chunk");
        assert!(matches!(
            &user_chunks[0].content,
            acp::ContentBlock::Text(t) if t.text == "read the attached file"
        ));
        let acp::ContentBlock::ResourceLink(link) = &user_chunks[1].content else {
            panic!("second user chunk is a resource link");
        };
        assert_eq!(link.name, "notes.txt");
        assert_eq!(link.uri, "file:///tmp/opencode/acp-v072-live/notes.txt");
        assert_eq!(link.mime_type.as_deref(), Some("text/plain"));
        for c in &user_chunks {
            assert_eq!(
                c.message_id.as_ref().map(|m| m.0.as_ref()),
                Some("msg_remote_att"),
                "text and links share the inbox id as message id"
            );
        }
    }

    #[tokio::test]
    async fn prompt_marks_only_its_own_confirmed_terminal_as_viewed() {
        let backend = MockBackend::new();
        backend.set_prompt_inbox("msg_own_prompt");
        let svc = Arc::new(AgentService::new(backend.clone()));
        let (outcome, _) = run_client(svc, backend, |backend, _, cx| async move {
            cx.send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let sid = cx
                .send_request(NewSessionRequest::new(test_cwd()))
                .block_task()
                .await?
                .session_id;

            for (saw_start, delivery_id, terminal_id) in [
                (true, "msg_other_prompt", "msg_other_terminal"),
                (false, "msg_own_prompt", "msg_already_running"),
                (true, "msg_own_prompt", "msg_own_terminal"),
            ] {
                if terminal_id == "msg_own_terminal" {
                    backend.push(dto::SessionEvent::TerminalRecord {
                        event: Box::new(dto::SessionEvent::ExecutionInterrupted(dto::SessionRef {
                            sessionID: sid.0.to_string(),
                        })),
                        message_id: "msg_buffered_foreign_terminal".into(),
                    });
                }
                if saw_start {
                    backend.push(dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                        sessionID: sid.0.to_string(),
                    }));
                }
                backend.push(dto::SessionEvent::InboxDelivered(dto::InboxDelivered {
                    inboxID: delivery_id.into(),
                    sessionID: sid.0.to_string(),
                }));
                if terminal_id == "msg_own_terminal" {
                    backend.push(dto::SessionEvent::StreamDisconnected);
                }
                backend.push(dto::SessionEvent::TerminalRecord {
                    event: Box::new(dto::SessionEvent::ExecutionInterrupted(dto::SessionRef {
                        sessionID: sid.0.to_string(),
                    })),
                    message_id: terminal_id.into(),
                });
                let submission = if terminal_id == "msg_own_terminal" {
                    let (release, submitted) = oneshot::channel();
                    *backend.prompt_release.lock().expect("prompt release lock") = Some(submitted);
                    Some((release, backend.install_interrupt_seen()))
                } else {
                    None
                };
                let prompt = cx.send_request(PromptRequest::new(
                    sid.clone(),
                    vec![ContentBlock::Text(TextContent::new("local prompt"))],
                ));
                if let Some((release, interrupt_seen)) = submission {
                    tokio::time::timeout(std::time::Duration::from_secs(1), async {
                        while backend.recorded_prompt_bodies().len() < 3 {
                            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                        }
                        cx.send_notification(CancelNotification::new(sid.clone()))?;
                        interrupt_seen.await.expect("interrupt observed");
                        release.send(()).expect("prompt waiting for release");
                        Ok::<(), AcpError>(())
                    })
                    .await
                    .expect("cancel while prompt submission is pending")?;
                }
                let response = prompt.block_task().await?;
                assert_eq!(response.stop_reason, acp::StopReason::Cancelled);
            }

            tokio::time::timeout(std::time::Duration::from_secs(1), async {
                while backend
                    .viewed_terminals
                    .lock()
                    .expect("viewed terminals lock")
                    .is_empty()
                {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("viewed terminal received");
            assert_eq!(
                *backend
                    .viewed_terminals
                    .lock()
                    .expect("viewed terminals lock"),
                vec![(sid.0.to_string(), "msg_own_terminal".to_owned())]
            );
            Ok(())
        })
        .await;
        outcome.expect("client run");
    }

    #[tokio::test]
    async fn local_turn_shows_external_prompt_once_at_delivery() {
        let backend = MockBackend::new();
        backend.set_prompt_inbox("msg_own_prompt");
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(svc, Arc::clone(&backend), move |backend, collected, cx| async move {
            let _ = cx
                .send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let ns = cx
                .send_request(NewSessionRequest::new(test_cwd()))
                .block_task()
                .await?;
            let sid = ns.session_id;
            wait_for_listener(&backend).await;

            let pending = cx.send_request(PromptRequest::new(
                sid.clone(),
                vec![ContentBlock::Text(TextContent::new("local prompt"))],
            ));
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while backend.recorded_prompt_bodies().is_empty() {
                assert!(std::time::Instant::now() < deadline, "prompt never recorded");
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            let enqueue = |id: &str, text: &str| {
                dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                    inboxID: id.into(),
                    sessionID: Some("ses_mock_1".into()),
                    item: Some(dto::InboxEventItem {
                        kind: Some("user".into()),
                        payload: Some(dto::InboxPayload {
                            text: Some(text.into()),
                            files: None,
                        }),
                    }),
                })
            };
            backend.remote_push(enqueue("msg_own_prompt", "local prompt"));
            backend.push(enqueue("msg_own_prompt", "local prompt"));
            backend.remote_deliver("ses_mock_1", "msg_own_prompt");
            backend.push(dto::SessionEvent::InboxDelivered(dto::InboxDelivered {
                inboxID: "msg_own_prompt".into(),
                sessionID: "ses_mock_1".into(),
            }));
            backend.remote_push(enqueue("msg_remote_queued", "queued until after local"));
            backend.push(enqueue("msg_remote_queued", "queued until after local"));
            backend.remote_push(dto::SessionEvent::TextDelta(dto::TextDelta {
                base: dto::OrdinalRef {
                    sessionID: "ses_mock_1".into(),
                    assistantMessageID: "msg_remote_during".into(),
                    ordinal: Some(0),
                },
                delta: "remote-during-local text".into(),
            }));
            backend.remote_push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                sessionID: "ses_mock_1".into(),
            }));
            backend.push(dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                sessionID: "ses_mock_1".into(),
            }));
            backend.push(dto::SessionEvent::TextDelta(dto::TextDelta {
                base: dto::OrdinalRef {
                    sessionID: "ses_mock_1".into(),
                    assistantMessageID: "msg_local_1".into(),
                    ordinal: Some(0),
                },
                delta: "local text".into(),
            }));
            wait_for(&collected, |notifications| {
                notifications.iter().any(|notification| matches!(
                    &notification.update,
                    acp::SessionUpdate::AgentMessageChunk(chunk)
                        if matches!(&chunk.content, acp::ContentBlock::Text(text) if text.text == "local text")
                ))
            })
            .await;
            assert!(!collected.lock().expect("collected lock").iter().any(|notification| {
                matches!(notification.update, acp::SessionUpdate::UserMessageChunk(_))
            }));

            backend.push(dto::SessionEvent::InboxDelivered(dto::InboxDelivered {
                inboxID: "msg_remote_during".into(),
                sessionID: "ses_mock_1".into(),
            }));
            backend.push(dto::SessionEvent::TextDelta(dto::TextDelta {
                base: dto::OrdinalRef {
                    sessionID: "ses_mock_1".into(),
                    assistantMessageID: "msg_local_1".into(),
                    ordinal: Some(0),
                },
                delta: "response to external prompt".into(),
            }));
            let early_response = tokio::time::timeout(
                std::time::Duration::from_millis(50),
                wait_for(&collected, |notifications| {
                    notifications.iter().any(|notification| matches!(
                        &notification.update,
                        acp::SessionUpdate::AgentMessageChunk(chunk)
                            if matches!(&chunk.content, acp::ContentBlock::Text(text) if text.text == "response to external prompt")
                    ))
                }),
            ).await;
            assert!(early_response.is_err(), "response overtook the background enqueue");
            backend.remote_push(enqueue("msg_remote_during", "remote during local"));
            backend.remote_deliver("ses_mock_1", "msg_remote_during");
            backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                sessionID: "ses_mock_1".into(),
            }));
            let prompt = pending.block_task().await?;
            assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
            backend.remote_deliver("ses_mock_1", "msg_remote_queued");
            backend.remote_push(dto::SessionEvent::TextDelta(dto::TextDelta {
                base: dto::OrdinalRef {
                    sessionID: "ses_mock_1".into(),
                    assistantMessageID: "msg_remote_after".into(),
                    ordinal: Some(0),
                },
                delta: "remote-after text".into(),
            }));
            wait_for(&collected, |n| {
                n.iter().any(|x| matches!(
                    &x.update,
                    acp::SessionUpdate::AgentMessageChunk(c)
                        if matches!(&c.content, acp::ContentBlock::Text(t) if t.text == "remote-after text")
                ))
            })
            .await;
            Ok(())
        })
        .await;
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        let remote_text = |n: &SessionNotification| match &n.update {
            acp::SessionUpdate::AgentMessageChunk(c) => match &c.content {
                acp::ContentBlock::Text(t) => t.text.contains("remote-during-local"),
                _ => false,
            },
            _ => false,
        };
        assert!(
            !notifications.iter().any(remote_text),
            "the background stream must not project assistant output during the local turn"
        );
        let user_chunks: Vec<_> = notifications
            .iter()
            .enumerate()
            .filter_map(|(index, n)| match &n.update {
                acp::SessionUpdate::UserMessageChunk(chunk) => Some((index, chunk)),
                _ => None,
            })
            .collect();
        assert_eq!(user_chunks.len(), 2, "{user_chunks:?}");
        for ((prompt_index, chunk), (id, prompt, response)) in user_chunks.into_iter().zip([
            (
                "msg_remote_during",
                "remote during local",
                "response to external prompt",
            ),
            (
                "msg_remote_queued",
                "queued until after local",
                "remote-after text",
            ),
        ]) {
            assert_eq!(chunk.message_id.as_ref().unwrap().0.as_ref(), id);
            assert!(matches!(&chunk.content, acp::ContentBlock::Text(text) if text.text == prompt));
            let response_index = notifications.iter().position(|n| matches!(
                &n.update,
                acp::SessionUpdate::AgentMessageChunk(chunk)
                    if matches!(&chunk.content, acp::ContentBlock::Text(text) if text.text == response)
            )).expect("external prompt response");
            assert!(prompt_index < response_index);
        }
        let local_chunks: Vec<&acp::ContentChunk> = notifications
            .iter()
            .filter_map(|n| match &n.update {
                acp::SessionUpdate::AgentMessageChunk(c)
                    if matches!(&c.content, acp::ContentBlock::Text(t) if t.text == "local text") =>
                {
                    Some(c)
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            local_chunks.len(),
            1,
            "local turn text delivered exactly once"
        );
    }

    #[tokio::test]
    async fn background_drops_child_events_during_local_turn() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let sid = ns.session_id;
                wait_for_listener(&backend).await;

                let pending = cx.send_request(PromptRequest::new(
                    sid.clone(),
                    vec![ContentBlock::Text(TextContent::new("local"))],
                ));
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                while backend.recorded_prompt_bodies().is_empty() {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "prompt never recorded"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                backend.remote_push(child_created("ses_mock_1"));
                backend.remote_push(child_tool_started("call_remote_child"));
                backend.remote_push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                    base: dto::ToolRef {
                        sessionID: "ses_child_1".into(),
                        assistantMessageID: "msg_c1".into(),
                        id: "call_remote_child".into(),
                    },
                    content: None,
                    metadata: None,
                    executed: None,
                }));
                backend.push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                    base: dto::ToolRef {
                        sessionID: "ses_mock_1".into(),
                        assistantMessageID: "msg_p".into(),
                        id: "call_task_1".into(),
                    },
                    name: "subagent".into(),
                }));
                backend.push(child_created("ses_mock_1"));
                backend.push(child_tool_started("call_c1"));
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_child_1".into(),
                }));
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_mock_1".into(),
                }));
                let prompt = pending.block_task().await?;
                assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        let child_updates: Vec<&SessionNotification> = notifications
            .iter()
            .filter(|n| {
                matches!(
                    &n.update,
                    acp::SessionUpdate::ToolCallUpdate(u) if u.tool_call_id.0.as_ref() == "call_c1"
                )
            })
            .collect();
        assert!(
            !child_updates.is_empty(),
            "the local turn projects its child"
        );
        assert!(
            child_updates
                .iter()
                .all(|n| n.session_id.0.as_ref() == "ses_child_1"),
            "child updates addressed to the child session"
        );
        assert!(
            notifications.iter().all(|n| !matches!(
                &n.update,
                acp::SessionUpdate::ToolCallUpdate(u)
                    if u.tool_call_id.0.as_ref() == "call_remote_child"
            )),
            "no listener projection of child events during the local turn"
        );
    }

    #[tokio::test]
    async fn background_projects_child_to_its_own_session() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, collected, cx| async move {
                let _ = cx
                    .send_request(
                        InitializeRequest::new(ProtocolVersion::V1).client_capabilities(
                            ClientCapabilities::new().subagents(acp::SubagentCapabilities::new()),
                        ),
                    )
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let _sid = ns.session_id;
                wait_for_listener(&backend).await;

                backend.remote_push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                    base: dto::ToolRef {
                        sessionID: "ses_mock_1".into(),
                        assistantMessageID: "msg_p".into(),
                        id: "call_task_1".into(),
                    },
                    name: "subagent".into(),
                }));
                backend.remote_push(child_created("ses_mock_1"));
                backend.remote_push(dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                    inboxID: "msg_in_child".into(),
                    sessionID: Some("ses_child_1".into()),
                    item: Some(dto::InboxEventItem {
                        kind: Some("user".into()),
                        payload: Some(dto::InboxPayload {
                            text: Some("remote child prompt".into()),
                            files: None,
                        }),
                    }),
                }));
                backend.remote_push(child_tool_started("call_c1"));
                backend.remote_push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                    base: dto::ToolRef {
                        sessionID: "ses_child_1".into(),
                        assistantMessageID: "msg_c1".into(),
                        id: "call_c1".into(),
                    },
                    content: None,
                    metadata: None,
                    executed: None,
                }));
                backend.remote_push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_child_1".into(),
                }));
                backend.remote_push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                    base: dto::ToolRef {
                        sessionID: "ses_mock_1".into(),
                        assistantMessageID: "msg_p".into(),
                        id: "call_task_1".into(),
                    },
                    content: Some(vec![dto::ToolContent::Text {
                        text: "remote done".into(),
                    }]),
                    metadata: None,
                    executed: None,
                }));
                backend.remote_push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_mock_1".into(),
                }));
                wait_for(&collected, |n| {
                    n.iter().any(|x| {
                        matches!(
                            &x.update,
                            acp::SessionUpdate::ToolCallUpdate(u)
                                if u.tool_call_id.0.as_ref() == "call_task_1"
                                    && u.fields.status == Some(acp::ToolCallStatus::Completed)
                        )
                    })
                })
                .await;
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        let decl_idx = notifications
            .iter()
            .position(|n| {
                n.session_id.0.as_ref() == "ses_mock_1"
                    && matches!(
                        &n.update,
                        acp::SessionUpdate::ToolCall(c)
                            if c.tool_call_id.0.as_ref() == "call_task_1"
                    )
            })
            .expect("the announce declares the spawner card");
        let acp::SessionUpdate::ToolCall(decl) = &notifications[decl_idx].update else {
            unreachable!()
        };
        assert_eq!(
            decl.title, "subagent",
            "no description on hand → tool name fallback"
        );
        assert_eq!(decl.status, acp::ToolCallStatus::Pending);
        let announce_idx = notifications
            .iter()
            .position(|n| {
                n.session_id.0.as_ref() == "ses_mock_1"
                    && matches!(
                        &n.update,
                        acp::SessionUpdate::ToolCallUpdate(u)
                            if u.tool_call_id.0.as_ref() == "call_task_1"
                                && u.meta.as_ref().and_then(|m| m.get("subagent_session_info")).is_some()
                    )
            })
            .expect("announce on the parent stream");
        assert!(
            decl_idx < announce_idx,
            "the card is declared before the announce"
        );
        let child_announce_idx = notifications
            .iter()
            .position(|n| {
                n.session_id.0.as_ref() == "ses_mock_1"
                    && matches!(
                        &n.update,
                        acp::SessionUpdate::SubagentUpdate(u)
                            if u.session_id.0.as_ref() == "ses_child_1"
                    )
            })
            .expect("background child announcement");
        assert!(
            child_announce_idx < announce_idx,
            "background child announce precedes the card meta"
        );
        let first_child_idx = notifications
            .iter()
            .position(|n| n.session_id.0.as_ref() == "ses_child_1")
            .expect("child-addressed notifications");
        assert!(
            announce_idx < first_child_idx,
            "announce precedes child traffic"
        );
        assert!(
            child_announce_idx < first_child_idx,
            "background child announce precedes child traffic"
        );
        assert!(notifications.iter().any(|n| {
            n.session_id.0.as_ref() == "ses_mock_1"
                && matches!(
                    &n.update,
                    acp::SessionUpdate::SubagentUpdate(u)
                        if u.session_id.0.as_ref() == "ses_child_1"
                            && matches!(
                                &u.state,
                                agent_client_protocol::schema::MaybeUndefined::Value(
                                    acp::StateUpdate::Idle(idle)
                                ) if idle.stop_reason == Some(acp::IdleStopReason::EndTurn)
                            )
                )
        }));
        assert!(notifications.iter().any(|n| {
            n.session_id.0.as_ref() == "ses_child_1"
                && matches!(&n.update, acp::SessionUpdate::ToolCallUpdate(u) if u.tool_call_id.0.as_ref() == "call_c1")
        }));
        assert!(notifications.iter().any(|n| {
            n.session_id.0.as_ref() == "ses_child_1"
                && matches!(&n.update, acp::SessionUpdate::UserMessageChunk(c)
                    if matches!(&c.content, acp::ContentBlock::Text(t) if t.text == "remote child prompt"))
        }));
        let completion = notifications
            .iter()
            .find(|n| {
                n.session_id.0.as_ref() == "ses_mock_1"
                    && matches!(
                        &n.update,
                        acp::SessionUpdate::ToolCallUpdate(u)
                            if u.tool_call_id.0.as_ref() == "call_task_1"
                                && u.fields.status == Some(acp::ToolCallStatus::Completed)
                    )
            })
            .expect("remote spawner call completed");
        let acp::SessionUpdate::ToolCallUpdate(cu) = &completion.update else {
            unreachable!()
        };
        let info = cu.meta.as_ref().unwrap()["subagent_session_info"]
            .as_object()
            .unwrap();
        assert_eq!(info["message_start_index"], serde_json::json!(0));
        assert_eq!(info["message_end_index"], serde_json::json!(1));
    }

    #[tokio::test]
    async fn background_child_outliving_turn_projects_to_child_id() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(svc, Arc::clone(&backend), move |backend, collected, cx| async move {
            let _ = cx
                .send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let ns = cx.send_request(NewSessionRequest::new(test_cwd())).block_task().await?;
            let sid = ns.session_id;
            wait_for_listener(&backend).await;

            backend.push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                base: dto::ToolRef {
                    sessionID: "ses_mock_1".into(),
                    assistantMessageID: "msg_p".into(),
                    id: "call_task_1".into(),
                },
                name: "subagent".into(),
            }));
            backend.push(child_created("ses_mock_1"));
            backend.remote_push(child_created("ses_mock_1"));
            backend.push(child_tool_started("call_c1"));
            backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                sessionID: "ses_mock_1".into(),
            }));
            let prompt = cx
                .send_request(PromptRequest::new(
                    sid.clone(),
                    vec![ContentBlock::Text(TextContent::new("spawn background"))],
                ))
                .block_task()
                .await?;
            assert_eq!(prompt.stop_reason, acp::StopReason::EndTurn);
            backend.remote_push(dto::SessionEvent::TextDelta(dto::TextDelta {
                base: dto::OrdinalRef {
                    sessionID: "ses_child_1".into(),
                    assistantMessageID: "msg_c1".into(),
                    ordinal: Some(0),
                },
                delta: "still working".into(),
            }));
            backend.remote_push(child_tool_started("call_c2"));
            backend.remote_push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                base: dto::ToolRef {
                    sessionID: "ses_child_1".into(),
                    assistantMessageID: "msg_c1".into(),
                    id: "call_c2".into(),
                },
                content: None,
                metadata: None,
                executed: None,
            }));
            backend.remote_push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                sessionID: "ses_child_1".into(),
            }));
            backend.remote_push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                base: dto::ToolRef {
                    sessionID: "ses_mock_1".into(),
                    assistantMessageID: "msg_p".into(),
                    id: "call_task_1".into(),
                },
                content: None,
                metadata: None,
                executed: None,
            }));
            wait_for(&collected, |n| {
                n.iter().any(|x| {
                    x.session_id.0.as_ref() == "ses_child_1"
                        && matches!(
                            &x.update,
                            acp::SessionUpdate::AgentMessageChunk(c)
                                if matches!(&c.content, acp::ContentBlock::Text(t) if t.text == "still working")
                        )
                }) && n.iter().any(|x| matches!(
                    &x.update,
                    acp::SessionUpdate::ToolCallUpdate(u)
                        if u.tool_call_id.0.as_ref() == "call_task_1"
                            && u.fields.status == Some(acp::ToolCallStatus::Completed)
                ))
            })
            .await;
            Ok(())
        })
        .await;
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        assert!(notifications.iter().any(|n| {
            n.session_id.0.as_ref() == "ses_child_1"
                && matches!(&n.update, acp::SessionUpdate::AgentMessageChunk(c)
                    if matches!(&c.content, acp::ContentBlock::Text(t) if t.text == "still working"))
        }));
        assert!(notifications.iter().any(|n| {
            n.session_id.0.as_ref() == "ses_child_1"
                && matches!(&n.update, acp::SessionUpdate::ToolCallUpdate(u) if u.tool_call_id.0.as_ref() == "call_c2")
        }));
        let completion = notifications
            .iter()
            .find(|n| {
                n.session_id.0.as_ref() == "ses_mock_1"
                    && matches!(
                        &n.update,
                        acp::SessionUpdate::ToolCallUpdate(u)
                            if u.tool_call_id.0.as_ref() == "call_task_1"
                                && u.fields.status == Some(acp::ToolCallStatus::Completed)
                    )
            })
            .expect("spawner call completed by the listener");
        let acp::SessionUpdate::ToolCallUpdate(cu) = &completion.update else {
            unreachable!()
        };
        let info = cu.meta.as_ref().unwrap()["subagent_session_info"]
            .as_object()
            .unwrap();
        assert_eq!(info["message_start_index"], serde_json::json!(0));
        assert_eq!(info["message_end_index"], serde_json::json!(2));
    }

    #[tokio::test]
    async fn background_projector_fresh_per_remote_turn() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(svc, Arc::clone(&backend), move |backend, collected, cx| async move {
            let _ = cx
                .send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let ns = cx
                .send_request(NewSessionRequest::new(test_cwd()))
                .block_task()
                .await?;
            let _sid = ns.session_id;
            wait_for_listener(&backend).await;
            for _ in 0..2 {
                let base = dto::ToolRef {
                    sessionID: "ses_mock_1".into(),
                    assistantMessageID: format!("msg_turn_{}", rand_suffix()).into(),
                    id: "call_reused".into(),
                };
                backend.remote_push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                    base: base.clone(),
                    name: "read".into(),
                }));
                backend.remote_push(dto::SessionEvent::ToolCalled(dto::ToolCalled {
                    base: base.clone(),
                    input: serde_json::json!({}),
                    executed: None,
                }));
                backend.remote_push(dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                    base,
                    content: None,
                    metadata: None,
                    executed: None,
                }));
                backend.remote_push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_mock_1".into(),
                }));
            }
            wait_for(&collected, |n| {
                n.iter()
                    .filter(|x| matches!(
                        &x.update,
                        acp::SessionUpdate::ToolCall(t) if t.tool_call_id.0.as_ref() == "call_reused"
                    ))
                    .count()
                    >= 2
            })
            .await;
            Ok(())
        })
        .await;
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        let declarations: Vec<&acp::ToolCall> = notifications
            .iter()
            .filter_map(|n| match &n.update {
                acp::SessionUpdate::ToolCall(t) if t.tool_call_id.0.as_ref() == "call_reused" => {
                    Some(t)
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            declarations.len(),
            2,
            "each remote turn declares its tool calls fresh (projector cleared at terminal)"
        );
    }

    #[tokio::test]
    async fn background_remote_model_switch_pushes_config_options_gated() {
        let backend = MockBackend::new();
        backend.set_models(catalog_models());
        backend.set_agents(vec![wire_agent("build", "build", false, None)]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, collected, cx| async move {
                let _ = cx
                    .send_request(init_with_config_options())
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let _sid = ns.session_id;
                wait_for_listener(&backend).await;
                backend.remote_push(dto::SessionEvent::ModelSelected(
                    dto::SessionModelSelected {
                        sessionID: "ses_mock_1".into(),
                        model: dto::ModelRef {
                            id: "GLM-5.3-astra".into(),
                            providerID: "astra".into(),
                            variant: None,
                        },
                    },
                ));
                wait_for(&collected, |n| {
                    n.iter()
                        .any(|x| matches!(&x.update, acp::SessionUpdate::ConfigOptionUpdate(_)))
                })
                .await;
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let notifications = collected.lock().expect("collected lock");
        let pushes = config_option_pushes(&notifications);
        assert_eq!(
            pushes.len(),
            1,
            "one config_option_update on the remote switch"
        );
        let model_option = as_select(option_by_id(&pushes[0].config_options, "model"));
        assert_eq!(
            model_option.current_value.0.as_ref(),
            "astra/GLM-5.3-astra",
            "the remote switch drives the model option's current value"
        );
        drop(notifications);

        let backend = MockBackend::new();
        backend.set_models(catalog_models());
        backend.set_agents(vec![wire_agent("build", "build", false, None)]);
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let _sid = ns.session_id;
                wait_for_listener(&backend).await;
                backend.remote_push(dto::SessionEvent::ModelSelected(
                    dto::SessionModelSelected {
                        sessionID: "ses_mock_1".into(),
                        model: dto::ModelRef {
                            id: "GLM-5.3-astra".into(),
                            providerID: "astra".into(),
                            variant: None,
                        },
                    },
                ));
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                backend.remote_push(dto::SessionEvent::ModelSelected(
                    dto::SessionModelSelected {
                        sessionID: "ses_mock_1".into(),
                        model: dto::ModelRef {
                            id: "GLM-5.3-astra".into(),
                            providerID: "astra".into(),
                            variant: None,
                        },
                    },
                ));
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let notifications = collected.lock().expect("collected lock");
        assert!(
            config_option_pushes(&notifications).is_empty(),
            "config_option_update is capability-gated"
        );
    }

    #[tokio::test]
    async fn background_ignores_unregistered_sessions() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                wait_for_listener(&backend).await;
                backend.remote_push(dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                    inboxID: "msg_other".into(),
                    sessionID: Some("ses_other_frontend".into()),
                    item: Some(dto::InboxEventItem {
                        kind: Some("user".into()),
                        payload: Some(dto::InboxPayload {
                            text: Some("stranger".into()),
                            files: None,
                        }),
                    }),
                }));
                backend.remote_push(dto::SessionEvent::TextDelta(dto::TextDelta {
                    base: dto::OrdinalRef {
                        sessionID: "ses_other_frontend".into(),
                        assistantMessageID: "msg_other".into(),
                        ordinal: Some(0),
                    },
                    delta: "stranger text".into(),
                }));
                backend.remote_push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: "ses_other_frontend".into(),
                }));
                tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        assert!(
            collected.lock().expect("collected lock").is_empty(),
            "unregistered sessions produce no notifications"
        );
    }

    #[tokio::test]
    async fn background_listener_terminates_with_connection() {
        let backend = MockBackend::new();
        let svc = Arc::new(AgentService::new(
            Arc::clone(&backend) as Arc<dyn OpenCodeBackend>
        ));
        let (outcome, _collected) = run_client(
            svc,
            Arc::clone(&backend),
            move |backend, _collected, cx| async move {
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                let _sid = ns.session_id;
                wait_for_listener(&backend).await;
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while backend.remote_subscription_count() > 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "listener subscription did not terminate with the connection"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    async fn wait_for_listener(backend: &Arc<MockBackend>) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while backend.remote_subscription_count() == 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "listener never subscribed"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    fn rand_suffix() -> u64 {
        use std::time::{SystemTime, UNIX_EPOCH};
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos() as u64
    }
}
