//! ACP agent assembly.
//!
//! Protocol surface: initialize / newSession / loadSession / resume / list /
//! delete / close / fork / prompt / cancel (Wave 6a closed the
//! session-management ring — `session/list`, `session/resume`, `session/delete`
//! + the `available_commands_update` initial push; Release 0.4.0 added
//! `session/close` (bridge-local cleanup — opencode has no close concept) and
//! `session/fork` (the `unstable_session_fork` wire, backed by opencode's
//! native `POST /api/session/{id}/fork`)). The ACP ↔ opencode wiring runs
//! through the [`OpenCodeBackend`] trait (implemented by the HTTP/SSE lane),
//! which keeps this module fully mock-testable.
//!
//! Concurrency note: the prompt turn is **spawned** (`ConnectionTo::spawn`)
//! rather than awaited inline, so the dispatch loop stays free to process
//! `session/cancel` while a turn streams. Cancel sets a per-session flag the
//! turn loop polls between events; the loop then calls
//! [`OpenCodeBackend::interrupt`] and answers `StopReason::Cancelled`
//! (ACP v1 requirement for `session/cancel`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use agent_client_protocol::v1::schema as acp;
use agent_client_protocol::v1::{ConnectionTo, Responder};
use agent_client_protocol::{
    Agent, Client, ConnectTo, Error as AcpError, on_receive_notification, on_receive_request,
};
use futures_util::{Stream, StreamExt};

use crate::dto;

use super::{replay, updates};

/// Convenience aliases for backend implementors.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type EventStream = Pin<Box<dyn Stream<Item = dto::SessionEvent> + Send>>;

/// Wave 6a: a session list — (sessions, next-page token).
/// (Kept in the `list_sessions` fallible signature to stay readable.)
pub type SessionList = (Vec<dto::SessionInfo>, Option<String>);

/// The opencode-facing capabilities Lane B needs (implemented by the HTTP/SSE
/// lane in Wave 2). The event stream is the session-tagged SSE stream:
/// implementors MUST deliver every `session.*` event emitted during a turn —
/// subscribe before calling [`prompt`](OpenCodeBackend::prompt) when possible,
/// and treat this as a continuous stream (events before the prompt call for
/// the same turn still appear once the prompt begins).
pub trait OpenCodeBackend: Send + Sync + 'static {
    /// Create a new opencode session; returns its `ses_*` id.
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
    ) -> BoxFuture<'_, Result<Option<String>, anyhow::Error>>;

    /// Interrupt a running turn (`session/cancel`).
    fn interrupt(&self, session_id: &str) -> BoxFuture<'_, Result<(), anyhow::Error>>;

    /// Release 0.8.5: run a catalog agent command (`POST .../command`,
    /// official `session.command` delivery `steer`) — the slash-command
    /// route for `/foo` when `foo` is in the command catalog. Same
    /// shape/return as [`Self::prompt`] (the enqueued inbox id).
    fn command(
        &self,
        session_id: &str,
        name: &str,
        text: &str,
        files: &[dto::PromptFile],
    ) -> BoxFuture<'_, Result<Option<String>, anyhow::Error>>;

    /// Release 0.8.5: request session compaction (`POST .../compact`, the
    /// `/compact` slash route). Returns the enqueued inbox id like the
    /// prompt; the turn plays out on the same event stream.
    fn compact(&self, session_id: &str) -> BoxFuture<'_, Result<Option<String>, anyhow::Error>>;

    /// Persisted messages of a session, newest-first (as the wire hands them).
    fn messages(
        &self,
        session_id: &str,
    ) -> BoxFuture<'_, Result<Vec<dto::MessageRecord>, anyhow::Error>>;

    /// The session-tagged event stream (see trait docs for the contract).
    fn event_stream(&self, session_id: &str) -> BoxFuture<'_, Result<EventStream, anyhow::Error>>;

    /// Release 0.5.0: the SERVER-WIDE event stream — every session's events,
    /// regardless of which frontend started the turn (the background
    /// remote-turn listener subscribes once per connection and keeps the
    /// subscription alive). The live impl shares the wire with
    /// [`Self::event_stream`] (both are `GET /api/event`, the server
    /// broadcasts); the default is unavailable so mocks can model the two
    /// consumers separately.
    fn event_stream_global(&self) -> BoxFuture<'_, Result<EventStream, anyhow::Error>> {
        Box::pin(async {
            Err(anyhow::anyhow!(
                "event_stream_global not available on this backend"
            ))
        })
    }

    /// Bring the connection up before first use: resolve → probe → (when the
    /// connection source allows it) start the opencode server. `Err` means
    /// there is NO usable server; callers surface the classified reason to
    /// the ACP client. Default: already ready (in-memory mocks).
    fn ensure_ready(&self) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        Box::pin(async { Ok(()) })
    }

    fn recover_turn(&self, _error: &anyhow::Error) -> BoxFuture<'_, Result<bool, anyhow::Error>> {
        Box::pin(async { Ok(false) })
    }

    fn turn_backend(&self) -> Option<Arc<dyn OpenCodeBackend>> {
        None
    }

    /// Answer an opencode permission prompt (Wave 3). Called once the ACP
    /// client has decided on a `session/request_permission`; the decision is
    /// forwarded verbatim to the server's reply endpoint.
    fn permission_reply(
        &self,
        session_id: &str,
        request_id: &str,
        decision: dto::PermissionReply,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>>;

    /// Release 0.8.5: answer an opencode form (`POST .../form/{id}/reply`,
    /// body `{answer}`). Called once the ACP client accepted an
    /// `elicitation/create`; an Err that is a settled/not-found response is
    /// tolerated by the caller (the form is already gone).
    fn form_reply(
        &self,
        session_id: &str,
        form_id: &str,
        req: &dto::FormReplyRequest,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>>;

    /// Release 0.8.5: cancel an opencode form (`DELETE .../form/{id}`, with
    /// an optional reason message). The anti-hang fallback: declining,
    /// cancelling, or failing to represent a form always ends here.
    fn form_cancel(
        &self,
        session_id: &str,
        form_id: &str,
        message: Option<&str>,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>>;

    /// Release 0.8.5: page a shell's captured output by absolute byte
    /// cursor (`GET /api/shell/{id}/output`) — the display-only terminal
    /// poller's data source.
    fn shell_output(
        &self,
        shell_id: &str,
        cwd: &str,
        cursor: Option<u64>,
        limit: Option<u64>,
    ) -> BoxFuture<'_, Result<crate::opencode::api::ShellOutput, anyhow::Error>>;

    /// Background jobs still running for this session and all descendants.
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

    /// Cancel one background job.
    fn cancel_job(&self, job_id: &str) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        let _ = job_id;
        Box::pin(async { Ok(()) })
    }

    /// Wave 4 catalog fetch: the model list backing `config_option_update`
    /// pushes on catalog reload. Default: unavailable — the live bridge
    /// (`HttpBackend`) does not override yet, so the push is skipped until
    /// the fetch lands in a follow-up wave (the wave boundary keeps
    /// `src/bridge/**` untouched); mocks override to exercise the push path.
    fn list_models(&self, _directory: &str) -> BoxFuture<'_, Option<Vec<dto::ModelInfo>>> {
        Box::pin(async { None })
    }

    fn default_model(&self, _directory: &str) -> BoxFuture<'_, Option<dto::ModelInfo>> {
        Box::pin(async { None })
    }

    /// Wave 4 slash-command catalog for `available_commands_update` pushes.
    /// Same default-unavailable contract as [`Self::list_models`]. Scoped to
    /// the session cwd (Release 0.9.0: the wire `location[directory]` filter,
    /// official `command.list({location})` parity).
    fn list_commands(&self, directory: &str) -> BoxFuture<'_, Option<Vec<serde_json::Value>>> {
        let _ = directory;
        Box::pin(async { None })
    }

    /// Release 0.9.0: the skill catalog backing the skill slash commands
    /// (wire `Skill.Info[]`, `GET /api/skill?location[directory]=<cwd>`).
    /// Same default-unavailable contract as [`Self::list_commands`].
    fn list_skills(&self, directory: &str) -> BoxFuture<'_, Option<Vec<serde_json::Value>>> {
        let _ = directory;
        Box::pin(async { None })
    }

    /// Wave 6: list opencode sessions for a directory (`session/list`
    /// backend). `cursor` is the ACP opaque page token, forwarded verbatim
    /// (as the `next` token). Returns (sessions, next-page token — the wire
    /// envelope's `next` cursor, if any). Default: unavailable — same wave
    /// boundary as [`Self::list_models`]; the live override lands in a
    /// follow-up wave.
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

    /// Wave 6: delete a session (`session/delete` backend). Default:
    /// unavailable — same wave boundary as [`Self::list_models`].
    fn delete_session(&self, _session_id: &str) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        Box::pin(async {
            Err(anyhow::anyhow!(
                "delete_session not available on this backend"
            ))
        })
    }

    /// Release 0.4.0: fork a session (`session/fork` backend) — `POST
    /// /api/session/{id}/fork` at the LATEST boundary (`before: null`; the
    /// ACP fork request has no boundary field). Returns the NEW session's
    /// wire record — its `agent`/`model` are authoritative for the forked
    /// session's mode/config-option current values (wire-verified: a fork
    /// inherits the parent's agent + model). Default: unavailable.
    fn fork_session(
        &self,
        _session_id: &str,
    ) -> BoxFuture<'_, Result<dto::SessionInfo, anyhow::Error>> {
        Box::pin(async {
            Err(anyhow::anyhow!(
                "fork_session not available on this backend"
            ))
        })
    }

    /// Wave 6b: the agent catalog for a directory (`GET /api/agent` with
    /// the deepObject `location[directory]` filter — the ACP mode list
    /// source). Default: unavailable (wave boundary); the live override
    /// landed on `HttpBackend` this wave.
    fn agents(
        &self,
        _directory: &str,
    ) -> BoxFuture<'_, Result<Vec<dto::AgentInfo>, anyhow::Error>> {
        Box::pin(async { Err(anyhow::anyhow!("agents not available on this backend")) })
    }

    /// Wave 6b: switch the agent running a session (`POST
    /// /api/session/{id}/agent`, the `session/set_mode` wire). Default:
    /// unavailable (wave boundary); live override on `HttpBackend`.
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

    /// Release 0.3.0: the session record (`GET /api/session/{id}`) — the
    /// authoritative `agent` / `model` fields for load/resume config-option
    /// current values (includes post-switch state). Default: unavailable
    /// (mock override + live `HttpBackend`); a failure degrades to the
    /// last-assistant-message / catalog fallbacks, never fails the lifecycle.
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

    /// Release 0.6.0: the child (subagent) sessions of a parent session
    /// (`GET /api/session?parentID=<id>` — verified against the live 2.0.21
    /// server). Used at `session/load` replay time to discover the children
    /// and attach their pairing meta to the replayed task calls. Default:
    /// unavailable — replay then replays parent content only (no subagent
    /// card discovery).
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

    /// Release 0.3.0: switch the model running a session (`POST
    /// /api/session/{id}/model` → 204 — the model config-option wire for
    /// `session/set_config_option`). Default: unavailable; live override on
    /// `HttpBackend`.
    fn set_model(
        &self,
        _session_id: &str,
        _model: &dto::ModelRef,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        Box::pin(async { Err(anyhow::anyhow!("set_model not available on this backend")) })
    }
}

/// The ACP agent service: state + handler wiring.
pub struct AgentService {
    backend: Arc<dyn OpenCodeBackend>,
    sessions: Mutex<HashMap<acp::SessionId, Arc<SessionEntry>>>,
    /// How long the turn loop keeps draining in-flight events after a
    /// `session/cancel` before abandoning still-open tool calls (official
    /// wind-down, ~5s).
    drain_window: std::time::Duration,
    /// `--no-aft`: disable the aft hoist adaptations (File/image content
    /// passthrough). Diff extraction stays (dialect-neutral).
    no_aft: bool,
    /// Release 0.7.0: `--zed-git-add` — turn-scoped staging of the agent's
    /// write/edit/apply_patch outputs at each user prompt (`git add --`
    /// per ROOT session). Off by default; when off, no tracking happens and
    /// no git subprocess is ever spawned (leak-free gating — every staging
    /// entry point checks this flag first).
    zed_git_add: bool,
    /// Release 0.8.1: `--show-synthetic` — render SYSTEM-INJECTED
    /// ('synthetic') inbox messages (background bash completions,
    /// subagent-completion notifications) as user message chunks, live and
    /// on replay. Off by default — they are never rendered. Whatever the
    /// flag, synthetic/compaction/move inbox items NEVER trigger
    /// turn-scoped staging.
    show_synthetic: bool,
    /// Release 0.8.6: `--shell-terminal` — mount the display-only terminal
    /// card for bash/shell calls (declaration attachments + a ~1s output
    /// poller until the call ends). Off by default — the card takes
    /// vertical space.
    shell_terminal: bool,
    /// Release 0.3.0: whether the client declared the session config-options
    /// capability (`clientCapabilities.session.configOptions` non-null) in
    /// its initialize request. Gates the `config_options` payload in
    /// lifecycle responses AND every `config_option_update` push. The
    /// service is per-connection (one stdio ACP session), so a single flag
    /// is the per-connection store.
    config_options_supported: AtomicBool,
    /// Release 0.8.5: whether the client declared the elicitation form
    /// capability (`clientCapabilities.elicitation.form` non-null) in its
    /// initialize request. Gates whether `form.created` events elicit via
    /// `elicitation/create`; without it every form is cancelled (the asker
    /// would otherwise hang forever — opencode forms have no TTL).
    form_elicitation_supported: AtomicBool,
    /// Release 0.9.0: whether the client declared the ACP v1 `subagents`
    /// capability (`clientCapabilities.subagents` non-null) in its initialize
    /// request. Gates `subagent_update` announcements — clients without it
    /// keep the legacy `_meta.subagent_session_info` card only.
    subagent_supported: AtomicBool,
    /// Issue #3: whether the client declared the ACP v1 `session.compaction`
    /// capability in its initialize request. Gates the native
    /// `compaction_update` / `compaction_summary_chunk` updates (spec: MUST
    /// NOT be sent without the advertisement, live OR replay) — clients
    /// without it keep the legacy `_meta["opencode/compaction"]` marker.
    /// Child sessions always keep the marker (official parity).
    compaction_supported: AtomicBool,
}

/// Release 0.9.0: one child session discovered for `session/load` — its
/// history is fetched once and reused for the slice count and the replay.
struct DiscoveredChild {
    session_id: String,
    title: String,
    records: Vec<dto::MessageRecord>,
    /// One meta per paired spawner call (continuations map several calls to
    /// the same child).
    metas: Vec<replay::ReplayChildMeta>,
}

struct SessionEntry {
    /// Set by `session/cancel`; polled by the turn loop between events.
    cancel: AtomicBool,
    background_cancel_done: AtomicBool,
    active_jobs: Mutex<HashSet<String>>,
    /// The working directory of the ACP session (`newSession.cwd` /
    /// `loadSession.cwd`), used as the tool-call location on permission
    /// prompts (mirrors the official adapter's `cwd` for shell tools).
    cwd: String,
    /// Release 0.8.4: the current model's context-window size (tokens),
    /// cached from the model catalog by `current_config_options` (only when
    /// the catalog is available; an unknown model/limit leaves `None`).
    /// Consumed by the usage mapping — a `None` skips `usage_update`
    /// (official parity).
    context_limit: Mutex<Option<u64>>,
    /// Tracked ACP mode (the opencode agent id). Established by the
    /// lifecycle responses (newSession → the derived default — the first
    /// visible primary agent; load/resume → the last assistant message's
    /// agent, or the derived default); updated by `session/set_mode`, the
    /// `session.agent.selected` SSE event and (self-heal) mismatched
    /// `step.started` agents. `current_mode_update` fires only when this
    /// value actually changes — which is what suppresses the own-switch
    /// SSE echo.
    mode: Mutex<Option<String>>,
    /// Release 0.3.0: tracked session model (the `ModelRef` the server runs
    /// the session with). Loaded from the session or its last assistant
    /// message; updated by `session/set_config_option`, the
    /// `session.model.selected` SSE event and (self-heal) mismatched
    /// `step.started` models. `config_option_update` pushes fire only on an
    /// ACTUAL change — which suppresses the own-switch SSE echo.
    model: Mutex<Option<dto::ModelRef>>,
    model_defaults: SessionModelDefaults,
    /// Serializes agent/model/effort switches: the handler reads the tracked model,
    /// awaits `set_model`, then writes the tracked value back. Concurrent
    /// switches would otherwise leave the server and the picker disagreeing.
    switch_lock: tokio::sync::Mutex<()>,
    /// Release 0.5.0: a LOCAL turn (`session/prompt`) is in flight. Set by
    /// the turn loop around its full lifecycle (including the cancel drain);
    /// the background remote-turn listener drops this session's events while
    /// set — the per-turn loop's own subscription already delivers them, and
    /// a second projection would duplicate every notification.
    in_turn: AtomicBool,
    /// Inbox ID reported by the local submission, used for cancellation.
    local_inbox_id: Mutex<Option<String>>,
    remote_inbox: Mutex<RemoteInbox>,
    inbox_changed: tokio::sync::Notify,
    /// Release 0.6.0: the subagent tracker of this (parent) session — pairs
    /// the session's spawner tool calls (`task`/`subagent`) with their child
    /// sessions and holds the persistent per-child state (entry counts,
    /// card lines, pending buffers). Entry counts feed the
    /// `message_end_index = count - 1` slice. Shared between the turn loop and the
    /// background listener; serialized by the mutex.
    subagents: Mutex<updates::SubagentTracker>,
    /// Release 0.7.0: parent session id — present only when this session
    /// was loaded as a CHILD (subagent) session. A child's own prompt must
    /// NEVER trigger staging; its edits accumulate under the ROOT session.
    parent_id: Option<String>,
    is_known_root: bool,
    open_compaction: Arc<Mutex<Option<String>>>,
    /// Release 0.9.0: the last pushed `available_commands` list — the
    /// change gate for watch-driven republishes (a push only goes out when
    /// the freshly built list differs). `None` until the first push.
    pushed_commands: Mutex<Option<Vec<acp::AvailableCommand>>>,
    /// Serializes catalog fetches so concurrent `skill.updated` /
    /// `command.updated` events (and a racing lifecycle push) can never
    /// interleave fetches and push a stale list over a newer one. A reload
    /// holds the permit across fetch+compare+push, so a burst of events
    /// collapses into sequential fresh fetches whose LAST state is always
    /// the current one.
    catalog_reload: tokio::sync::Mutex<()>,
    /// Release 0.7.0 (`--zed-git-add`): this ROOT session's turn-scoped
    /// staging state — paths the agent's write/edit/apply_patch tools
    /// touched (from this session AND its children, resolved via the
    /// subagent maps) since the last staging. Drained only on a root user
    /// prompt; retained on any staging failure.
    git_add: Mutex<crate::git_add::GitAddState>,
}

/// Release 0.5.0: scope guard clearing a session's `in_turn` flag on drop —
/// the local turn's full lifecycle (including the cancel drain and every
/// early-return path) keeps the background listener from projecting the
/// turn's events a second time.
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
        session_id: &acp::SessionId,
        cx: &ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        for id in self.delivered.clone() {
            if let Some(payload) = self.take_delivered(&id) {
                publish_inbox_message(&payload, &id, session_id, cx)?;
            }
        }
        Ok(())
    }
}

fn publish_inbox_message(
    payload: &dto::InboxPayload,
    id: &str,
    session_id: &acp::SessionId,
    cx: &ConnectionTo<Client>,
) -> Result<(), AcpError> {
    if let Some(text) = &payload.text {
        let chunk = acp::ContentChunk::new(acp::ContentBlock::Text(acp::TextContent::new(text)))
            .message_id(id);
        cx.send_notification(acp::SessionNotification::new(
            session_id.clone(),
            acp::SessionUpdate::UserMessageChunk(chunk),
        ))?;
    }
    for file in payload.files.iter().flatten() {
        if let Some(update) = replay::user_file_link(file, id) {
            cx.send_notification(acp::SessionNotification::new(session_id.clone(), update))?;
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
        self.entry.in_turn.store(false, Ordering::Release);
        let _ = inbox.publish_ready(self.session_id, self.cx);
    }
}

impl AgentService {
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
            form_elicitation_supported: AtomicBool::new(false),
            subagent_supported: AtomicBool::new(false),
            compaction_supported: AtomicBool::new(false),
        }
    }

    /// Derive a service with `--zed-git-add` (Release 0.7.0): stage the
    /// previous turn's tracked tool writes at each next user prompt.
    pub fn with_zed_git_add(mut self, zed_git_add: bool) -> Self {
        self.zed_git_add = zed_git_add;
        self
    }

    /// Derive a service with `--show-synthetic` (Release 0.8.1): render
    /// system-injected inbox messages as user chunks (live and replay).
    pub fn with_show_synthetic(mut self, show_synthetic: bool) -> Self {
        self.show_synthetic = show_synthetic;
        self
    }

    /// Derive a service with `--shell-terminal` (Release 0.8.6): mount
    /// the display-only terminal card for bash/shell calls.
    pub fn with_shell_terminal(mut self, shell_terminal: bool) -> Self {
        self.shell_terminal = shell_terminal;
        self
    }

    /// Release 0.8.0 (`--zed-git-add`): merge ONE `step.ended` snapshot
    /// diff's paths (RAW worktree-TOP-relative strings — resolved against
    /// the LOCAL worktree top at staging time; the bridge and the server
    /// may run on different machines) into the ROOT session's pending set.
    /// Interrupted steps carry no `files` (server-side boundary, accepted)
    /// — nothing to collect. No-op unless the flag is on.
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

    /// Release 0.8.0 (`--zed-git-add`): stage the ROOT session's pending
    /// set — called BEFORE each local prompt POST and on each REMOTE user
    /// inbox (background listener), so Zed's unstaged-changes view shows
    /// only the in-progress turn's changes. Idempotent: the set clears on
    /// success; any failure (pre-check or git) retains it for the next
    /// prompt (no data loss).
    ///
    /// Only a USER-initiated prompt stages. A CHILD session's own prompt
    /// never does (its steps accumulate under the ROOT's set) — childhood
    /// via the registry entry's `parent_id` (a child loaded from its
    /// subagent card) OR the child map the background listener keeps
    /// (`child_parents`, learned from `session.created`); a registered
    /// child's LATER continuation dispatch (input `sessionID`, no
    /// `session.created`) would otherwise look like a root prompt.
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
        // A CHILD session's own prompt never stages (its steps accumulate
        // under the ROOT's set, not its own).
        if entry.parent_id.is_some()
            || child_parents.is_some_and(|m| m.contains_key(root_sid.0.as_ref()))
        {
            return;
        }
        let paths = {
            let pending = entry.git_add.lock().expect("git_add lock");
            if pending.is_empty() {
                return; // turn with no tracked writes → nothing staged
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

    /// Derive a service with `--no-aft`: the aft tool-call hoist adaptations
    /// (File/image content passthrough) are disabled. Diff extraction stays —
    /// `filediff`/`diff` are dialect-neutral.
    pub fn with_no_aft(mut self, no_aft: bool) -> Self {
        self.no_aft = no_aft;
        self
    }

    /// Override the cancel-drain window (default 5s, official behavior).
    #[allow(dead_code)]
    pub fn with_drain_window(mut self, drain_window: std::time::Duration) -> Self {
        self.drain_window = drain_window;
        self
    }

    /// Run the agent over the given transport until the connection closes.
    pub async fn serve(
        self: Arc<Self>,
        transport: impl ConnectTo<Agent> + 'static,
    ) -> Result<(), AcpError> {
        Agent
            .v1()
            .name("opencode")
            // ---------- initialize ----------
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::InitializeRequest, responder, _cx| {
                        svc.initialize(req, responder).await
                    }
                },
                on_receive_request!(),
            )
            // ---------- newSession ----------
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::NewSessionRequest, responder, cx| {
                        svc.new_session(req, responder, cx).await
                    }
                },
                on_receive_request!(),
            )
            // ---------- listSession ----------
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
            // ---------- resumeSession ----------
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::ResumeSessionRequest, responder, cx| {
                        svc.resume_session(req, responder, cx).await
                    }
                },
                on_receive_request!(),
            )
            // ---------- deleteSession ----------
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::DeleteSessionRequest, responder, _cx| {
                        svc.delete_session(req, responder).await
                    }
                },
                on_receive_request!(),
            )
            // ---------- closeSession (Release 0.4.0) ----------
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::CloseSessionRequest, responder, _cx| {
                        svc.close_session(req, responder).await
                    }
                },
                on_receive_request!(),
            )
            // ---------- forkSession (Release 0.4.0, unstable_session_fork) ----------
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::ForkSessionRequest, responder, cx| {
                        svc.fork_session(req, responder, cx).await
                    }
                },
                on_receive_request!(),
            )
            // ---------- setMode ----------
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::SetSessionModeRequest, responder, cx| {
                        svc.set_mode(req, responder, cx).await
                    }
                },
                on_receive_request!(),
            )
            // ---------- setConfigOption (Release 0.3.0) ----------
            // `session/set_config_option` — the model/agent pickers (Zed
            // renders these via configOptions, mutually exclusive with the
            // modes dropdown). Shares `set_mode`'s wire for the agent id;
            // the model id routes to `POST /api/session/{id}/model`.
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::SetSessionConfigOptionRequest, responder, cx| {
                        svc.set_config_option(req, responder, cx).await
                    }
                },
                on_receive_request!(),
            )
            // ---------- loadSession ----------
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::LoadSessionRequest, responder, cx| {
                        svc.load_session(req, responder, cx).await
                    }
                },
                on_receive_request!(),
            )
            // ---------- prompt ----------
            .on_receive_request(
                {
                    let svc = Arc::clone(&self);
                    async move |req: acp::PromptRequest, responder, cx| {
                        if let Some(entry) = svc
                            .sessions
                            .lock()
                            .expect("sessions lock")
                            .get(&req.session_id)
                            .cloned()
                        {
                            entry.cancel.store(false, Ordering::Release);
                            entry.background_cancel_done.store(true, Ordering::Release);
                        }
                        // Spawn the turn: the dispatch loop must stay free to
                        // process `session/cancel` while the turn streams.
                        let svc = Arc::clone(&svc);
                        let cx_task = cx.clone();
                        cx.spawn(async move {
                            let session_id = req.session_id.clone();
                            let mut terminal_to_view = None;
                            svc.run_prompt(req, responder, cx_task, &mut terminal_to_view)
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
            // ---------- cancel (notification) ----------
            .on_receive_notification(
                {
                    let svc = Arc::clone(&self);
                    async move |notif: acp::CancelNotification, cx| {
                        svc.cancel(notif.session_id, cx).await
                    }
                },
                on_receive_notification!(),
            )
            // Release 0.5.0: connect_with — the default main_fn
            // (`incoming_closed` + `drain_outgoing`) plus the background
            // remote-turn listener, which lives for the whole connection:
            // one server-wide SSE subscription per connection, started when
            // the message loop starts, torn down with it.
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

    // ============================================================
    // handlers
    // ============================================================

    async fn initialize(
        &self,
        req: acp::InitializeRequest,
        responder: Responder<acp::InitializeResponse>,
    ) -> Result<(), AcpError> {
        // Wave 6a: advertise the session-management ring. Each sub-capability
        // is a marker struct — `{}` on the wire (schema 1.5.0 stable; only
        // `fork` is unstable-feature-gated, which the `unstable` umbrella
        // enables — so the bridge advertises and serves `session/fork`).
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
                    // Release 0.4.0: close (bridge-local cleanup — see the
                    // handler docs) + fork (unstable_session_fork).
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
        tracing::debug!(config_options_supported, "initialize: client capabilities");
        // Release 0.8.5: the elicitation capability gate — the client must
        // declare `clientCapabilities.elicitation.form` for form
        // elicitation; else every form is cancelled (never hangs).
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
        // Release 0.9.0: the ACP v1 subagent-session opt-in. An agent MUST
        // NOT send `subagent_update` unless the client advertised it.
        let subagent_supported = req.client_capabilities.subagents.is_some();
        self.subagent_supported
            .store(subagent_supported, Ordering::SeqCst);
        tracing::debug!(subagent_supported, "initialize: subagents capability");
        // Issue #3: the ACP v1 compaction opt-in. The native
        // `compaction_update` / `compaction_summary_chunk` updates (live AND
        // replay) require `clientCapabilities.session.compaction`; Zed
        // (≥1.25.2) and JetBrains advertise it.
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
        // The connection (resolve / probe / daemon auto-start) is established
        // here — the first client-visible moment — so a failed startup
        // surfaces as an initialize error instead of a silent process exit.
        if let Err(e) = self.backend.ensure_ready().await {
            tracing::error!(error = %e, "connection setup failed");
            return responder.respond_with_error(AcpError::new(
                agent_client_protocol::ErrorCode::INTERNAL_ERROR,
                e.to_string(),
            ));
        }
        let response = acp::InitializeResponse::new(req.protocol_version)
            .agent_capabilities(caps)
            .agent_info(info);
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
        // Wave 6b: the mode list from the agent catalog (degraded to empty
        // on failure — session creation must not fail on metadata), and the
        // derived default agent as the initial mode.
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
                cancel: AtomicBool::new(false),
                background_cancel_done: AtomicBool::new(true),
                active_jobs: Mutex::new(HashSet::new()),
                cwd: cwd.clone(),
                context_limit: Mutex::new(None),
                mode: Mutex::new(current.clone()),
                model: Mutex::new(None),
                model_defaults,
                switch_lock: tokio::sync::Mutex::new(()),
                in_turn: AtomicBool::new(false),
                local_inbox_id: Mutex::new(None),
                remote_inbox: Mutex::default(),
                inbox_changed: tokio::sync::Notify::new(),
                subagents: Mutex::new(updates::SubagentTracker::default()),
                // A brand-new session is a ROOT by construction — the ACP
                // client never creates subagent (child) sessions.
                parent_id: None,
                is_known_root: true,
                open_compaction: Default::default(),
                git_add: Mutex::new(crate::git_add::GitAddState::default()),
                pushed_commands: Mutex::new(None),
                catalog_reload: tokio::sync::Mutex::new(()),
            }),
        );
        tracing::info!(%session_id, modes = %modes.len(), current_mode = ?current, "ACP newSession -> opencode session");
        let mut response = match &current {
            // The derived default is in the filtered list by construction.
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
        // Wave 6a: initial `available_commands_update` push, AFTER the
        // response, spawned so the fetch can never gate session creation.
        self.spawn_commands_push(&session_id, &cwd, &cx);
        Ok(())
    }

    /// Wave 6a `session/list`: list the sessions of a directory, mapping
    /// each opencode session into ACP [`acp::SessionInfo`]. The ACP cursor is
    /// opaque — forwarded verbatim, and the wire envelope's `next` token
    /// comes back as `nextCursor`.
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

    /// Wave 6b: the raw agent catalog for a session's directory (the ACP
    /// mode list + derived default source). Degraded to an empty list on
    /// fetch failure (a lifecycle response must not fail on metadata).
    async fn fetch_agents(&self, cwd: &str) -> Vec<dto::AgentInfo> {
        match self.backend.agents(cwd).await {
            Ok(agents) => agents,
            Err(e) => {
                tracing::warn!(error = %e, "agents fetch failed — empty mode list");
                Vec::new()
            }
        }
    }

    /// Wave 6a `session/resume`: like `session/load` (register the session
    /// so a later prompt works) but WITHOUT replaying history — the response
    /// carries only modes/configOptions (both populated modes here; no
    /// configOptions). Messages are fetched for the currentModeId metadata
    /// only; nothing is replayed.
    async fn resume_session(
        self: &Arc<Self>,
        req: acp::ResumeSessionRequest,
        responder: Responder<acp::ResumeSessionResponse>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        // Metadata pass: last assistant message's agent → current mode.
        // A fetch failure degrades to the derived default (resume must not
        // fail).
        let records = match self.backend.messages(&req.session_id.0).await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, session = %req.session_id, "resume: messages fetch failed (mode falls back to the default)");
                Vec::new()
            }
        };
        let agents = self.fetch_agents(&req.cwd.to_string_lossy()).await;
        // Release 0.3.0: the session record carries the authoritative
        // current agent + model (includes post-switch state); a fetch
        // failure or absent fields fall back to the message/catalog data
        // (never fails the lifecycle).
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
        // The honest last-assistant agent wins even when it drifted out of
        // the catalog (step.started self-heals); otherwise the derived
        // default (first visible primary in wire order). The session record's
        // agent is authoritative over both.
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
        // Register unconditionally — the client may resume a session this
        // bridge never loaded, and the next prompt must still route.
        self.sessions.lock().expect("sessions lock").insert(
            req.session_id.clone(),
            Arc::new(SessionEntry {
                cancel: AtomicBool::new(false),
                background_cancel_done: AtomicBool::new(true),
                active_jobs: Mutex::new(HashSet::new()),
                cwd: req.cwd.to_string_lossy().to_string(),
                context_limit: Mutex::new(None),
                mode: Mutex::new(current.clone()),
                model: Mutex::new(current_model.clone()),
                model_defaults: SessionModelDefaults::default(),
                switch_lock: tokio::sync::Mutex::new(()),
                in_turn: AtomicBool::new(false),
                local_inbox_id: Mutex::new(None),
                remote_inbox: Mutex::default(),
                inbox_changed: tokio::sync::Notify::new(),
                subagents: Mutex::new(updates::SubagentTracker::default()),
                parent_id: session_info.as_ref().and_then(|i| i.parentID.clone()),
                is_known_root: session_info.as_ref().is_some_and(|i| i.parentID.is_none()),
                open_compaction: Default::default(),
                git_add: Mutex::new(crate::git_add::GitAddState::default()),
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
        // Release 0.3.0: config options (agent, model, effort pickers), capability
        // gated and per-option degraded exactly like newSession.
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
        // Wave 6a: initial `available_commands_update` push, after the
        // response (spawned — never gate the resume).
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

    /// Release 0.3.0 `session/set_config_option`: the model/agent/effort
    /// pickers.
    ///
    /// `config_id "model"` — value `"<provider>/<model>"` (split on the
    /// FIRST `/`): looked up in the model catalog, switched via the existing
    /// `POST /api/session/{id}/model` wire, then the tracked model is updated
    /// and the full config-options state goes into the response AND a
    /// `config_option_update` push. A selected effort variant is preserved
    /// when the target model offers it. `"__default__"` is a no-op success
    /// (there is no server API to unset a model) that echoes the current
    /// state. A value not in the catalog (e.g. a stale Zed-persisted default
    /// like `codebuddy/gpt-6-sol`) or a failed switch is an invalid-value
    /// error followed by a current-state push — the client self-corrects.
    ///
    /// `config_id "reasoning_effort"` — value = a variant id from the CURRENT
    /// model's catalog (or `"__default__"` to clear it): the same model is
    /// re-sent with `ModelRef.variant` set, then the tracked model and the
    /// config options update like a model switch.
    ///
    /// `config_id "agent"` — value = agent id: the EXACT `set_mode` path
    /// (`set_agent` + tracked mode + remote-echo suppression), with the
    /// response/push carrying the full config-options state.
    ///
    /// Unknown config ids are invalid-params errors.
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
                    // Catalog lookup: the value is a verbatim echo of what
                    // we pushed, so it must be present.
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
                    // Preserve the selected effort when the new model offers
                    // the same variant; otherwise fall back to the provider
                    // default (no variant). Serialize with other switches so
                    // the tracked value follows the last server write.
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
                    // Track BEFORE responding: the server's own-switch echo
                    // (`session.model.selected`) then diffs to zero against
                    // the tracked model and stays suppressed.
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
                // "__default__" clears the variant (provider default). Any
                // other value must be one of the current model's variants.
                let variant = (value != "__default__" && value != dto::DEFAULT_VARIANT)
                    .then(|| value.to_string());
                if let Some(variant) = &variant {
                    let supported = models
                        .iter()
                        .find(|m| m.providerID == current.providerID && m.id == current.id)
                        .is_some_and(|m| m.variants.iter().any(|v| v.id == *variant));
                    // A catalog-dropped current variant stays selectable (the
                    // option lists it), so re-selecting it is a valid no-op.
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
                // Same semantics as set_mode: current_mode_update for the
                // modes surface + the config-options push for the pickers.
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

    /// Error response for an invalid config-option value, followed by a
    /// current-state push — the client self-corrects (e.g. a stale
    /// Zed-persisted default no longer in the catalog renders its value
    /// again instead of leaving the picker stuck).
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

    /// Wave 6a `session/delete`: drop the registry entry and delete the
    /// opencode session. Empty response `{}` on success.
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
        // Cancel semantics of `session/cancel`: flag the in-flight turn
        // loop, then interrupt opencode best-effort (the spawned prompt task
        // holds its own Arc to the entry, so removing the registry entry
        // does not strand it — the drained turn still answers its prompt
        // with Cancelled).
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
        let info = match self.backend.fork_session(&req.session_id.0).await {
            Ok(info) => info,
            Err(e) => {
                tracing::error!(error = %e, session = %req.session_id, "backend fork_session failed");
                return responder
                    .respond_with_internal_error(format!("opencode session fork failed: {e}"));
            }
        };
        let new_id = acp::SessionId::from(info.id.clone());
        let cwd = req.cwd.to_string_lossy().to_string();
        // Modes + derived default from the catalog for the client-declared
        // cwd; the forked session's own agent (inherited from the parent) is
        // authoritative for the current mode when present.
        let agents = self.fetch_agents(&cwd).await;
        let current = info.agent.clone().or_else(|| default_mode_id(&agents));
        // Same as load/resume: the new session's model from the wire record
        // (inherited from the parent), else UNKNOWN -> "__default__".
        let current_model = info.model.clone();
        let modes = to_session_modes(&agents);
        // Register the fork so a subsequent prompt routes (like load/resume:
        // unconditional — the wire session exists server-side).
        self.sessions.lock().expect("sessions lock").insert(
            new_id.clone(),
            Arc::new(SessionEntry {
                cancel: AtomicBool::new(false),
                background_cancel_done: AtomicBool::new(true),
                active_jobs: Mutex::new(HashSet::new()),
                cwd: cwd.clone(),
                context_limit: Mutex::new(None),
                mode: Mutex::new(current.clone()),
                model: Mutex::new(current_model.clone()),
                model_defaults: SessionModelDefaults::default(),
                switch_lock: tokio::sync::Mutex::new(()),
                in_turn: AtomicBool::new(false),
                local_inbox_id: Mutex::new(None),
                remote_inbox: Mutex::default(),
                inbox_changed: tokio::sync::Notify::new(),
                subagents: Mutex::new(updates::SubagentTracker::default()),
                parent_id: info.parentID.clone(),
                is_known_root: info.parentID.is_none(),
                open_compaction: Default::default(),
                git_add: Mutex::new(crate::git_add::GitAddState::default()),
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
        // Same session-establishment push as new/load/resume (spawned — it
        // must never gate the fork).
        self.spawn_commands_push(&new_id, &cwd, &cx);
        Ok(())
    }

    async fn load_session(
        self: &Arc<Self>,
        req: acp::LoadSessionRequest,
        responder: Responder<acp::LoadSessionResponse>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        // ACP hard contract: replay the full transcript BEFORE responding.
        let records = match self.backend.messages(&req.session_id.0).await {
            Ok(r) => r,
            Err(e) => {
                tracing::error!(error = %e, session = %req.session_id, "load: messages fetch failed");
                return responder
                    .respond_with_internal_error(format!("failed to load session messages: {e}"));
            }
        };
        // Release 0.6.0: discover the session's children (subagents) and
        // match them to the replayed spawner calls — the replayed task call
        // declarations then carry `_meta.subagent_session_info`. Release
        // 0.9.0 also announces each child session with `subagent_update` and
        // replays its history, so the card can be opened. Best-effort: a
        // failure or an ambiguous match degrades to parent-only replay.
        let session_info = self.backend.get_session(&req.session_id.0).await
            .inspect_err(|e| tracing::warn!(error = %e, session = %req.session_id, "load: get_session failed"))
            .ok();
        let children = self.discover_children(&req.session_id.0, &records).await;
        let child_metas: Vec<replay::ReplayChildMeta> = children
            .iter()
            .flat_map(|child| child.metas.iter().cloned())
            .collect();
        // Release 0.9.0: announce each child session before any of its
        // traffic. Zed creates the child thread from `subagent_update`; the
        // legacy task-card meta alone leaves it unopenable. Announces go on
        // the PARENT stream; the child's own history follows below.
        if self.subagent_supported.load(Ordering::SeqCst) {
            let cwd = req.cwd.to_string_lossy();
            for child in &children {
                cx.send_notification(acp::SessionNotification::new(
                    req.session_id.clone(),
                    updates::subagent_announce(&child.session_id, &child.title, &cwd, false),
                ))?;
            }
        }
        for update in replay::replay_updates(
            &records,
            self.no_aft,
            // Issue #3: compaction records replay natively only for
            // capability-advertised clients (spec gates replay too); child
            // histories below always pass `false` (marker parity).
            self.compaction_supported.load(Ordering::SeqCst)
                && session_info
                    .as_ref()
                    .is_some_and(|info| info.parentID.is_none()),
            &child_metas,
            self.show_synthetic,
            Some(req.cwd.to_string_lossy().as_ref()),
        ) {
            cx.send_notification(acp::SessionNotification::new(
                req.session_id.clone(),
                update,
            ))?;
        }
        // Release 0.9.0: after the parent transcript (which declares the
        // spawner cards), replay each child's own history addressed to the
        // child session id. The records were fetched once during discovery;
        // a failed fetch leaves the announced child empty rather than
        // failing the load.
        if self.subagent_supported.load(Ordering::SeqCst) {
            for child in &children {
                let child_session = acp::SessionId::from(child.session_id.clone());
                for update in replay::replay_updates(
                    &child.records,
                    self.no_aft,
                    // Issue #3: child compactions always keep the marker
                    // (official parity — see `to_child_updates`).
                    false,
                    &[],
                    self.show_synthetic,
                    Some(req.cwd.to_string_lossy().as_ref()),
                ) {
                    cx.send_notification(acp::SessionNotification::new(
                        child_session.clone(),
                        update,
                    ))?;
                }
            }
        }
        // Wave 6b: current mode = the last assistant message's agent
        // (wire fact: assistant messages carry `agent`); no assistant
        // message yet → the derived default (first visible primary in wire
        // order). Mode list + default both come from the one catalog fetch.
        let agents = self.fetch_agents(&req.cwd.to_string_lossy()).await;
        // Release 0.3.0: the session record's agent/model are authoritative
        // (post-switch state); failures/absent fields fall back to the
        // message/catalog data (never fails the lifecycle).
        let models = if self.config_options_supported.load(Ordering::SeqCst) {
            self.backend.list_models(&req.cwd.to_string_lossy()).await
        } else {
            None
        };
        // The honest last-assistant agent wins even when it drifted out of
        // the catalog (step.started self-heals); otherwise the derived
        // default.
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
        // Refresh state so a subsequent prompt on this session works.
        self.sessions.lock().expect("sessions lock").insert(
            req.session_id.clone(),
            Arc::new(SessionEntry {
                cancel: AtomicBool::new(false),
                background_cancel_done: AtomicBool::new(true),
                active_jobs: Mutex::new(HashSet::new()),
                cwd: req.cwd.to_string_lossy().to_string(),
                context_limit: Mutex::new(None),
                mode: Mutex::new(current.clone()),
                model: Mutex::new(current_model.clone()),
                model_defaults: SessionModelDefaults::default(),
                switch_lock: tokio::sync::Mutex::new(()),
                in_turn: AtomicBool::new(false),
                local_inbox_id: Mutex::new(None),
                remote_inbox: Mutex::default(),
                inbox_changed: tokio::sync::Notify::new(),
                subagents: Mutex::new(updates::SubagentTracker::default()),
                parent_id: session_info.as_ref().and_then(|i| i.parentID.clone()),
                is_known_root: session_info.as_ref().is_some_and(|i| i.parentID.is_none()),
                open_compaction: Default::default(),
                git_add: Mutex::new(crate::git_add::GitAddState::default()),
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
        // Release 0.3.0: config options (agent, model, effort pickers), capability
        // gated and per-option degraded exactly like newSession.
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
        // Wave 6a: initial `available_commands_update` push, after the
        // response (spawned — never gate the load).
        self.spawn_commands_push(&req.session_id, req.cwd.to_string_lossy().as_ref(), &cx);
        Ok(())
    }

    /// The ongoing turn: forwards mapped updates, answers the prompt at
    /// execution end. Runs inside a spawned task (see module docs).
    async fn run_prompt(
        self: Arc<Self>,
        req: acp::PromptRequest,
        responder: Responder<acp::PromptResponse>,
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
        // Release 0.8.7: a `session/cancel` latches on the entry until a turn
        // observes it (`cancel()` sets it; the loop consumes it while
        // draining). Clear any LEFTOVER latch from an earlier turn FIRST: a
        // cancel that predates this prompt request belongs to a turn that
        // already ended, and leaving it set made every later prompt on the
        // session answer Cancelled locally without ever reaching the backend.
        // Release 0.5.0: mark the local turn in flight for the background
        // remote-turn listener — its per-session events are dropped while
        // this is set (the per-turn loop's own subscription delivers them).
        // The guard clears the flag on EVERY exit path, including the
        // cancel drain.
        let _in_turn = InTurnGuard::new(Arc::clone(&entry), &req.session_id, &cx);

        // ACP prompt block → opencode prompt body mapping (official 2.0.21
        // adapter semantics): Text appends to `text`; Image / ResourceLink /
        // blob Resource become `files[]` entries; text file:// Resources
        // append `[path] content` to `text`; anything unmappable (Audio,
        // future variants) is dropped with a warning — a mappable block must
        // never kill the turn.
        let mut text = String::new();
        let mut files: Vec<dto::PromptFile> = Vec::new();
        for block in &req.prompt {
            match block {
                acp::ContentBlock::Text(t) => text.push_str(&t.text),
                acp::ContentBlock::Image(img) => {
                    // Base64 data wins → a `data:` URL entry; otherwise the
                    // uri passes through only for data:/http(s): schemes.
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
            return responder.respond_with_error(AcpError::invalid_params());
        }

        // A cancel that raced in before the turn started wins immediately.
        if entry.cancel.load(Ordering::Acquire) {
            return responder.respond(acp::PromptResponse::new(acp::StopReason::Cancelled));
        }

        // Release 0.7.0 (`--zed-git-add`): stage the previous turn's
        // tracked tool writes BEFORE the prompt POST — Zed's
        // unstaged-changes view then shows only the in-progress turn's
        // changes. Idempotent; child prompts never stage.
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
            .publish_ready(&req.session_id, &cx)?;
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
                    )
                    .await
            } else {
                backend.prompt(&req.session_id.0, &text, &files, &[]).await
            }
        };
        if entry.cancel.load(Ordering::Acquire) {
            return responder.respond(acp::PromptResponse::new(acp::StopReason::Cancelled));
        }
        let mut submitted = submit(turn_backend.as_ref()).await;
        if let Err(error) = &submitted
            && !recovered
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
                    if entry.cancel.load(Ordering::Acquire) {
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
        if let Some(id) = &inbox_id {
            entry
                .remote_inbox
                .lock()
                .expect("remote inbox lock")
                .finish(id);
        }
        *entry.local_inbox_id.lock().expect("inbox lock") = inbox_id.clone();
        let mut execution_observed = false;
        let mut own_delivery = false;
        let mut completed_record = None;
        let cancelled_during_submit = entry.cancel.load(Ordering::Acquire);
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

        // Release 0.8.5: terminal pollers must never outlive the turn —
        // the drop guard stops them on EVERY exit path (drain, cancel,
        // stream loss); the pollers die after their final drain. The guard
        // holds the SHARED registry (not a snapshot): streams registered
        // after this point (the first `progress` event spawns the poller)
        // are still stopped when the turn ends.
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
        // Release 0.6.0: per-CHILD mapping states (fresh per turn — a
        // child's call ids are unique per child session, so each turn's
        // declarations are its own). The pairing tracker + the persistent
        // per-child state (entry counts, card lines, pending buffers) live
        // on the SessionEntry — shared with the background listener.
        let mut child_states: HashMap<String, updates::MappingState> = HashMap::new();
        // Cancel drain: after `session/cancel` the loop keeps consuming the
        // stream for up to `drain_window` (official ~5s wind-down), then
        // abandons still-open tool calls as failed.
        let mut draining = cancelled_during_submit;
        let mut drain_deadline = std::time::Instant::now()
            + self.drain_window.min(std::time::Duration::from_millis(500));
        let parent_sid: &str = req.session_id.0.as_ref();
        let mut parent_finished = false;
        let mut job_poll_deadline: Option<std::time::Instant> = None;
        let mut empty_job_checks = 0u8;
        let mut descendant_sessions = HashSet::new();
        loop {
            // Next event. Drain mode bounds the wait so a silent server
            // cannot hang the cancel forever.
            let event = if draining {
                let remaining = drain_deadline.saturating_duration_since(std::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match tokio::time::timeout(remaining, stream.next()).await {
                    Ok(Some(event)) => event,
                    _ => break,
                }
            } else if let Some(deadline) = job_poll_deadline {
                let remaining = deadline
                    .saturating_duration_since(std::time::Instant::now())
                    .max(std::time::Duration::from_millis(1));
                match tokio::time::timeout(remaining, stream.next()).await {
                    Ok(Some(event)) => event,
                    Ok(None) => break,
                    Err(_) => {
                        if entry.cancel.load(Ordering::Acquire) {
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
                                if entry.cancel.load(Ordering::Acquire) {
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
                                            if entry.cancel.load(Ordering::Acquire) {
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
                        if entry.cancel.load(Ordering::Acquire) {
                            draining = true;
                            drain_deadline = std::time::Instant::now() + self.drain_window;
                        }
                        continue;
                    }
                }
            };
            if !draining && entry.cancel.load(Ordering::Acquire) {
                draining = true;
                drain_deadline = std::time::Instant::now() + self.drain_window;
            }
            if matches!(event, dto::SessionEvent::StreamDisconnected) {
                execution_observed = false;
                own_delivery = false;
                completed_record = None;
                if !draining && state.has_open_compaction() {
                    empty_job_checks = 0;
                    job_poll_deadline =
                        Some(std::time::Instant::now() + std::time::Duration::from_millis(500));
                }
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
                    dto::SessionEvent::ExecutionStarted(_) => {
                        execution_observed = true;
                        own_delivery = false;
                        completed_record = None;
                    }
                    dto::SessionEvent::InboxDelivered(delivery) => {
                        if inbox_id.as_deref() == Some(delivery.inboxID.as_str()) {
                            own_delivery = true;
                        } else {
                            execution_observed = false;
                        }
                    }
                    _ if outcome.is_some() => {
                        completed_record =
                            terminal_record.filter(|_| execution_observed && own_delivery);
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

            // ---------- session filter ----------
            // `session.created` owns its own handling: children of THIS
            // session are paired with their spawner calls (FIFO over the
            // observed `task`/`subagent` calls) and the open-slice meta is
            // announced BEFORE any child traffic. Nothing else maps from
            // this event.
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
                            meta,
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
            // Then drop other sessions' traffic — except TRACKED children,
            // whose events ride the same stream under their own (child)
            // sessionID (wire-verified in the subagent fixtures).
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

            if event_sid.as_deref() == Some(parent_sid)
                || is_child_event
                || is_known_descendant
                || is_relevant_job
            {
                empty_job_checks = 0;
            }

            if let dto::SessionEvent::JobUpdated(j) = &event {
                // Issue #18: a subagent job's terminal status is one of the
                // CHILD-end observations — settle a still-open card from it
                // before the job bookkeeping consumes the event.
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

            // ---------- cancel → drain ----------
            // `session/cancel` won (the interrupt call itself was already
            // made by the cancel handler): keep consuming in-flight events
            // within the drain window instead of cutting the stream.
            if !draining && entry.cancel.load(Ordering::Acquire) {
                draining = true;
                drain_deadline = std::time::Instant::now() + self.drain_window;
                tracing::info!(
                    session = %req.session_id,
                    window_ms = self.drain_window.as_millis(),
                    "turn cancelled via session/cancel — draining in-flight events"
                );
            }

            // ---------- mode/model tracking (Wave 6b + 0.3.0) ----------
            // `session.agent.selected` / `session.model.selected` (own-switch
            // echo + remote switches) and `step.started.agent` /
            // `step.started.model` (self-heal: the server ran a different
            // agent/model than tracked — e.g. a config default change) drive
            // the tracked values; `current_mode_update` fires only on an
            // ACTUAL agent change and the `config_option_update` push fires
            // only on an actual change of either. Own-switch echo
            // suppression falls out of this: set_mode/set_config_option
            // updated the tracked values first, so the echo diffs to zero.
            // Only the parent session's events are tracked (children's ride
            // their own sessionID and are dropped by the session filter
            // above; during the cancel drain pushes are muted).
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
                    // Full config-options push (all options, current
                    // values) so the model/agent pickers stay honest.
                    self.push_config_options(&req.session_id, &entry, &cx).await;
                }
                // `AgentSelected` / `ModelSelected` have no ACP update
                // mapping — consume them here; `StepStarted` continues to
                // the mapping below (retry-clear bookkeeping).
                if matches!(
                    event,
                    dto::SessionEvent::AgentSelected(_) | dto::SessionEvent::ModelSelected(_)
                ) {
                    continue;
                }
            }

            // ---------- permission bridging (Wave 3) ----------
            // `permission.asked` is a turn-level signal, not an update: ask
            // the ACP client and forward the decision before the turn can
            // resume. The server holds the execution until we reply. A child
            // ask carries the CHILD's sessionID (wire-verified) — Release
            // 0.6.0 native mode: the client request is addressed to the CHILD
            // session (Zed loaded it via the subagent card; plain ids, no
            // namespace) and the reply still goes to the ask's own sessionID.
            // During the cancel drain asks are auto-rejected: the user
            // already cancelled, and the client would auto-cancel the prompt
            // anyway — but the server reply must still be sent
            // (uninterruptible reply rule).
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
                        self.forward_permission(
                            asked,
                            child.as_deref(),
                            &req.session_id,
                            &mut state,
                            &entry.cwd,
                            &cx,
                        )
                        .await;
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
                    // A representable form on a live PARENT turn elicits;
                    // everything else (no capability, unrepresentable,
                    // draining, child session) cancels so the asker never
                    // hangs.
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

            // ---------- Release 0.8.5: shell terminal poller start ----------
            // `session.tool.progress` with metadata.shellID reveals the
            // shell behind a bash/shell call: spawn the display-only
            // terminal output poller (1s cadence, TUI parity). Child-session
            // shells stay out of scope — their events ride the child
            // routing below (no poller, reported as a follow-up).
            if let dto::SessionEvent::ToolProgress(p) = &event
                && !is_child_event
                && self.shell_terminal
                && let (Some(shell_id), Some(name)) = (
                    p.metadata.as_ref().and_then(|m| m.shellID.as_ref()),
                    state.tool_name(&p.base.id),
                )
            {
                // One poller per call — later progress events for the same
                // shell must not double-spawn.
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
                // Also feeds the tracker (spawner linkage) below.
            }

            // ---------- Release 0.6.0: subagent pairing bookkeeping ----------
            // Parent events feed the tracker: spawner calls (`task` /
            // `subagent`) join the pairing queue; a direct linkage (input
            // `sessionID` continuation, `tool.progress` metadata) pairs
            // immediately; the spawner's terminal event produces the closing
            // meta (attached to the mapped update below).
            let tracker_outcome = {
                let mut tracker = entry.subagents.lock().expect("subagents lock");
                updates::track_event(&mut tracker, &event, parent_sid)
            };
            if let Some((child_id, call_id, meta)) = tracker_outcome.announce {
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
                // `complete` only fires after the child's end was observed.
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
            // Issue #18: the CHILD ended while the card was still open —
            // settle it now (its spawner's dispatch-time terminal held the
            // card at in_progress).
            if let Some(settle) = tracker_outcome.settle {
                self.settle_subagent_card(&req.session_id, &settle, &entry, &cx)?;
            }
            let hold_terminal = tracker_outcome.hold_terminal;

            // ---------- child events: native child-id addressing ----------
            // Child events project as `session/update` notifications
            // addressed to the CHILD's own session id (Zed routes them into
            // the embedded transcript of the subagent card); tool boundaries
            // refresh the PARENT's task card content; entries accumulate on
            // the persistent track.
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
                && outcome.is_some()
                && (draining || !matches!(outcome, Some(updates::TurnEnd::EndTurn)))
            {
                *terminal_to_view = completed_record
                    .take()
                    .map(|id| (Arc::clone(&turn_backend), id));
            }

            // ---------- turn end ----------
            // While draining, the first parent terminal event ends the drain
            // — the cancel already won, the response is Cancelled either way.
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
                    // `session.execution.interrupted` (official cancellation
                    // path) or an `aborted`-kind failure.
                    tracing::info!(session = %req.session_id, "turn cancelled (interrupted)");
                    self.wait_for_background_cancel(&entry).await;
                    self.abandon_open_tools(&req, &mut state, &cx)?;
                    return responder
                        .respond(self.stop_response(acp::StopReason::Cancelled, &state));
                }
                Some(updates::TurnEnd::MaxTokens) => {
                    // `length` failure — official mapping to max_tokens.
                    tracing::info!(session = %req.session_id, "turn ended (max_tokens)");
                    return responder
                        .respond(self.stop_response(acp::StopReason::MaxTokens, &state));
                }
                Some(updates::TurnEnd::Refusal) => {
                    // `content-filter` failure — official mapping to refusal.
                    tracing::info!(session = %req.session_id, "turn ended (refusal)");
                    return responder.respond(self.stop_response(acp::StopReason::Refusal, &state));
                }
                Some(updates::TurnEnd::AuthRequired { message }) => {
                    // `provider.auth` failure — the ACP JSON-RPC contract has
                    // an exact code for this (authRequired, -32000); attach
                    // the opencode message as data.
                    let mut err = AcpError::auth_required();
                    if let Some(msg) = message {
                        err = err.data(serde_json::json!({ "message": msg }));
                    }
                    tracing::info!(session = %req.session_id, "turn failed (auth required)");
                    return responder.respond_with_error(err);
                }
                Some(updates::TurnEnd::Error { message }) => {
                    // ACP v1 has no error stop reason — fail the request.
                    // Note: `ExecutionFailed` itself maps to no update, so
                    // everything the client needs to see has already been sent.
                    let msg = message.unwrap_or_else(|| "execution failed".to_string());
                    tracing::info!(session = %req.session_id, error = %msg, "turn failed");
                    return responder.respond_with_internal_error(msg);
                }
                None => {
                    // Wave 4: catalog reload pushes. `model.updated` /
                    // `provider.updated` carry no session (`{}`) and reach
                    // every active turn loop; the push targets the client's
                    // active session.
                    if matches!(
                        &event,
                        dto::SessionEvent::ModelUpdated(_) | dto::SessionEvent::ProviderUpdated(_)
                    ) {
                        self.push_config_options(&req.session_id, &entry, &cx).await;
                    }
                    // Wave 4: step-level error taxonomy (log-only — v1 has
                    // no per-step failure update; the turn outcome arrives
                    // via `session.execution.failed`).
                    if let Some(outcome) = updates::step_failed_outcome(&event) {
                        tracing::info!(
                            session = %req.session_id,
                            step_outcome = ?outcome,
                            "step failed"
                        );
                    }
                    // Release 0.6.0: the spawner call's terminal update
                    // carries the closing `subagent_session_info` meta.
                    // Release 0.8.4: the usage mapping needs the current
                    // model's context size (stashed by the config-options
                    // refresh; unknown → the usage update is skipped).
                    if matches!(&event, dto::SessionEvent::UsageUpdated(_)) {
                        state.context_limit =
                            *entry.context_limit.lock().expect("context_limit lock");
                    }
                    // Release 0.8.5: a shell call's terminal event — stop
                    // the output poller and wait (bounded) for its final
                    // drain so the last output chunk is sent BEFORE the
                    // completed update the mapping emits below.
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
                    // Issue #18: the spawner completed at DISPATCH (the
                    // child job still runs) — hold the card at in_progress
                    // so Zed keeps the spinner until the child's own end.
                    if let Some(hold) = &hold_terminal {
                        for update in &mut updates {
                            if let acp::SessionUpdate::ToolCallUpdate(t) = update
                                && t.tool_call_id.0.as_ref() == hold
                            {
                                t.fields.status = Some(acp::ToolCallStatus::InProgress);
                            }
                        }
                    }
                    // Release 0.8.0 (`--zed-git-add`): the step's snapshot
                    // diff joins the ROOT session's pending set.
                    self.collect_step_files(parent_sid, &event, &entry);
                    for update in updates {
                        cx.send_notification(acp::SessionNotification::new(
                            req.session_id.clone(),
                            update,
                        ))?;
                    }
                }
            }
            if parent_finished && job_poll_deadline.is_none() {
                job_poll_deadline = Some(std::time::Instant::now());
            }
        }

        // Stream ended without a terminal event: connection lost, the
        // backend did not emit execution.succeeded/failed — or the cancel
        // drain window elapsed. Both end cancelled when draining.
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

    /// Release 0.6.0: announce a subagent pairing on the PARENT session's
    /// task card (`tool_call_update` carrying `_meta.subagent_session_info`
    /// with the open slice) — BEFORE any child traffic — then flush the
    /// child's pending events in order (events buffered while the pairing
    /// was unresolved). Release 0.9.0 additionally announces the CHILD
    /// SESSION with `subagent_update` (capability-gated) so Zed creates the
    /// thread behind the card. Never re-announced by the tracker when the
    /// values are unchanged.
    async fn announce_subagent(
        self: &Arc<Self>,
        child_id: &str,
        call_id: &str,
        meta: serde_json::Map<String, serde_json::Value>,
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
        if self.subagent_supported.load(Ordering::SeqCst) {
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
        let update =
            acp::ToolCallUpdate::new(call_id.to_string(), acp::ToolCallUpdateFields::new())
                .meta(meta);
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

    /// Issue #18: settle a subagent task card from the CHILD's observed end
    /// (its execution terminal / its `subagent` job's terminal status): the
    /// idle `subagent_update` (capability-gated) followed by the settled
    /// card update — terminal status + closed-slice meta, built at send time
    /// so the slice covers the whole flushed transcript.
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

    /// Release 0.6.0: project one CHILD-session event in native subagent
    /// mode: updates are addressed to the CHILD's own session id (Zed
    /// routes them into the embedded transcript); tool boundaries refresh
    /// the PARENT's task card content (throttled at call boundaries);
    /// transcript entries accumulate on the persistent track. Children
    /// whose pairing is unresolved buffer their events (cap 256,
    /// drop-oldest) — the announce must precede any child traffic.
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
        // Release 0.8.0 (`--zed-git-add`): a CHILD's step snapshot diffs
        // accumulate under the ROOT (this prompt's session) pending set —
        // the child's own prompt never stages, the parent's next prompt
        // stages the child's edits together with its own.
        self.collect_step_files(&req.session_id.0, event, entry);
        let (child_updates, card) = {
            let mut tracker = entry.subagents.lock().expect("subagents lock");
            match tracker.child_mut(child_id) {
                Some(track) if track.parent_call.is_some() => {
                    updates::to_child_updates(event, child_state, track)
                }
                // Pairing unresolved: buffer — flushed in order when the
                // pairing lands.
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
        if let Some((call_id, content)) = card {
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
                        return publish_inbox_message(&payload, id, session_id, cx);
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
                publish_inbox_message(&payload, id, session_id, cx)?;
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
    ) {
        // Tool-call identity: `source.id` (the call_* id of the triggering
        // tool call); fall back to the permission request id. Plain ids in
        // native mode (the child's own stream owns them).
        let tool_call_id = asked
            .source
            .as_ref()
            .map(|s| s.id.clone())
            .unwrap_or_else(|| asked.id.clone());
        // Title: "<action>: <first resource>" — e.g. "shell: echo hi".
        let title = match asked.resources.first() {
            Some(resource) => format!("{}: {}", asked.action, resource),
            None => asked.action.clone(),
        };
        // state.input = metadata merged over the cached tool input (tool
        // input cached from tool.input.ended / tool.called by the mapping).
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
        // kind + locations (official `permissionLocations`): preview paths
        // deduped → `tool_locations` → resources minus "*".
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
            // A child ask targets the CHILD session (the client loaded it
            // via the subagent card); parent asks target the parent.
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

        // Block on the client's answer. A client that cancels the prompt turn
        // MUST answer the pending request with `Cancelled`; a dead connection
        // surfaces as a transport error. Both reject — official "race cancel
        // → reject" semantics. The opencode reply is then sent unconditionally.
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
                // The protocol's outcome enum is non-exhaustive: unknown
                // outcomes reject too (safe default).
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
        if let Err(e) = self
            .backend
            .permission_reply(&asked.sessionID, &asked.id, decision)
            .await
        {
            tracing::warn!(
                error = %e,
                session = %asked.sessionID,
                request = %asked.id,
                "permission reply to opencode failed"
            );
        }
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

        // Block on the client's answer. Only `accept` with decodable content
        // replies; decline/cancel/invalid content/transport failure all
        // cancel (official `answer(...) ?? "cancel"`).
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
                    // Official: a failed reply falls back to cancelling —
                    // except when the form is already settled/gone (then
                    // nothing more is needed; official `settle()` void).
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

    /// Release 0.8.5: cancel a form; when the server rejects that too (or
    /// transport fails), interrupt the session so the asker never hangs
    /// (official `cancel()`'s interrupt fallback). AlreadySettled/NotFound
    /// count as success and skip the interrupt — the form is already gone
    /// (official `settle()` voids them).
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

    /// Release 0.8.5: spawn the display-only terminal output poller for a
    /// shell call (1s cadence — TUI parity). The poller reads shell output
    /// pages by absolute cursor, streams each non-empty page as a
    /// `_meta.terminal_output` ToolCallUpdate, stops on the stream's stop
    /// flag (tool terminal state / turn end, set by the mapping or the
    /// guard), does one final drain, then signals its drained channel. Any
    /// API error stops the poller with a log — it never panics.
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
            // Final drain: one last poll catches bytes that landed between
            // the last poll and the stop signal.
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
    /// cancel-drain behavior. No-op when nothing is open. Must run before
    /// the prompt response so the client sees the terminal updates first.
    /// Abandon still-open tool calls as failed ("Cancelled") — official
    /// cancel-drain behavior. No-op when nothing is open. Must run before
    /// the prompt response so the client sees the terminal updates first.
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

    /// The prompt response for a turn end — folds a pending retry into the
    /// `_meta` (`{"opencode/retry": …}`), official behavior: the retry is
    /// announced so the client can reflect "will retry" even if the turn
    /// ended before the retry fired.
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

    /// Release 0.6.0: discover the CHILDREN of a loaded parent session and
    /// match them to the parent's replayed spawner tool calls. Returns one
    /// entry per child, with every call that addressed it (a continuation
    /// call maps back to an existing child) and the child's history fetched
    /// ONCE for both the slice count and the replay.
    ///
    /// Pairing rule: a call whose persisted input carries `sessionID` is a
    /// continuation — it pairs directly with that child. The remaining
    /// spawner calls zip with the remaining children in creation order
    /// (confident-only: unequal counts pair none of the remaining calls).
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
        // The parent's spawner calls in chronological order (records are
        // newest-first), each with its continuation target, if any.
        let calls: Vec<(String, Option<String>)> = records
            .iter()
            .rev()
            .filter(|r| r.kind == "assistant")
            .flat_map(|r| r.content.iter().flatten())
            .filter_map(|p| match p {
                // Only an executed call can have created a child. A failed
                // (Error) or streaming spawner must not consume a child slot
                // in the pairing below.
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
        // Children by creation time (the wire `time.created` epoch ms).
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
                    // A continuation to an archived/deleted child is not a
                    // creating call — skip it rather than shifting the
                    // fresh-call/child pairing.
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
        // Each child has exactly ONE creating call; continuation calls map
        // to the same child in addition to it. Compaction can drop an older
        // creating call while its continuation survives: with continuation
        // evidence on hand, the surviving creating calls pair with the
        // NEWEST children. Without it, a count mismatch stays ambiguous.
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

    /// Wave 6a (Release 0.9.0 reworked): one cwd-scoped catalog fetch +
    /// `available_commands_update` push (full-replacement semantics) for a
    /// session — the initial push after a lifecycle response AND the
    /// `skill.updated` / `command.updated` watch reloads share this entry
    /// point. Spawned so the caller is never gated on the fetch.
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

    /// The push itself: fetch the cwd-scoped command + skill catalogs and
    /// send one `available_commands_update` (full replacement) — skipped
    /// when the built list equals the last pushed one (watch reloads fire on
    /// every catalog event; only a real change reaches the client).
    ///
    /// Reloads serialize on the session's `catalog_reload` permit (held
    /// across fetch+compare+push), so concurrent events — or a watch reload
    /// racing a lifecycle push — can never interleave fetches and push a
    /// stale list over a newer one: the LAST reload of a burst always
    /// carries the current catalog. Degrades gracefully: both fetches
    /// failing → warn/skip, never an error (session establishment and the
    /// listener are unaffected).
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
            // Fetch failures surface as `None` (the trait's Option return
            // cannot express the error distantly); warn per the
            // drop-degradation contract so the skip is visible in logs.
            tracing::warn!(session = %session_id, "commands push skipped: no command catalog");
            return;
        };
        let available = build_available_commands(&commands, &skills);
        let mut pushed = entry.pushed_commands.lock().expect("pushed lock");
        // Wave 6a: nothing to advertise and nothing ever pushed → no push
        // (session establishment is unaffected). Once a list HAS gone out,
        // an empty rebuild is a real change (the last command/skill was
        // deleted) and must clear the editor's stale menu.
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

    /// Release 0.3.0: fetch the catalogs (agents for the session's cwd +
    /// the model catalog) and build the full config-options state — all
    /// options with their current values. Capability-gated; per-option
    /// degrade: a catalog that failed to fetch or came back empty omits its
    /// option (never a blank/unmatched current value).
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
        // Release 0.8.4: cache the current model's context-window size for
        // the usage mapping (match key mirrors the official adapter:
        // providerID + id). Only when the catalog is available — a failed
        // fetch keeps the previous value.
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

    /// Release 0.3.0: push `config_option_update` (the FULL state — all
    /// options with current values) after any tracked-value change:
    /// catalog reloads (`model.updated` / `provider.updated` — both carry
    /// `{}`; the catalogs are re-fetched), `session.model.selected` remote
    /// switches, `step.started` self-heals and set_mode / set_config_option.
    /// Skipped when the capability is absent, both catalogs are unavailable
    /// or the current agent drifted out of the visible list (the option
    /// would render "Unknown").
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
        entry.cancel.store(true, Ordering::Release);
        entry.background_cancel_done.store(false, Ordering::Release);
        tracing::info!(session = %session_id, "session/cancel received");
        self.cancel_session_work(&session_id.0, &entry).await;
        entry.background_cancel_done.store(true, Ordering::Release);
        Ok(())
    }

    // ============================================================
    // Release 0.5.0: the background remote-turn listener
    // ============================================================

    /// Spawn the one-per-connection background listener on the client's
    /// task pool. The task owns a server-wide SSE subscription and projects
    /// turns started in OTHER frontends into the connected ACP client. The
    /// task ends when the connection tears down (the task-tracking future is
    /// dropped) or when a notification send fails (the client is gone).
    fn spawn_background_listener(
        self: &Arc<Self>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let svc = Arc::clone(self);
        let task_cx = cx.clone();
        cx.spawn(async move { svc.background_listener_loop(task_cx).await })
    }

    /// The listener loop. The stream reconnects internally after the first
    /// successful connect; the FIRST connect is eager and retried here with
    /// the same backoff. Events route through
    /// [`Self::handle_background_event`]; a send failure (client gone) ends
    /// the loop quietly — it must never panic and never block the serve
    /// loop (the serve loop only ever sends notifications, so a blocked
    /// listener cannot block it either).
    async fn background_listener_loop(
        self: Arc<Self>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let mut attempt = 0u32;
        let mut stream = loop {
            match self.backend.event_stream_global().await {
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
        // Session-scoped projector state: created on demand when a remote
        // turn's activity starts, cleared at that turn's terminal event —
        // each remote turn gets a fresh declaration set.
        let mut projectors: HashMap<acp::SessionId, updates::MappingState> = HashMap::new();
        // Release 0.6.0: globally learned children — child session id →
        // (parent session id, title). Populated from every `session.created`
        // carrying a parentID; used to route child events to their own id
        // (never registered sessions) and gate them on the PARENT's turn.
        let mut child_parents: HashMap<String, (String, String)> = HashMap::new();
        while let Some(event) = stream.next().await {
            let event = match &event {
                dto::SessionEvent::TerminalRecord { event, .. } => event.as_ref(),
                event => event,
            };
            if matches!(event, dto::SessionEvent::StreamDisconnected) {
                continue;
            }
            if !self
                .handle_background_event(event, &mut projectors, &mut child_parents, &cx)
                .await
            {
                tracing::debug!("background listener ending: client connection gone");
                break;
            }
        }
        Ok(())
    }

    /// Route one server-wide event through the background projection.
    ///
    /// Returns `false` when the client connection is gone (a notification
    /// send failed) — the listener then ends quietly.
    async fn handle_background_event(
        self: &Arc<Self>,
        event: &dto::SessionEvent,
        projectors: &mut HashMap<acp::SessionId, updates::MappingState>,
        child_parents: &mut HashMap<String, (String, String)>,
        cx: &ConnectionTo<Client>,
    ) -> bool {
        // Release 0.9.0: a skill/command catalog source changed — reload the
        // cwd-scoped catalogs of the affected sessions and republish only
        // when the built list differs (`reload_and_push_commands` gates on
        // the last pushed list). The payload is empty; the scoping directory
        // rides the envelope (decoded into the variant). A directory that
        // matches NO session (the server may normalize the path) falls back
        // to reloading every session — the change gate keeps the redundant
        // fetches invisible to the client.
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
        // Release 0.6.0: learn children globally (`session.created` carries
        // no session id — handled before the routability gate). Only
        // parented sessions are children; root sessions are ignored here.
        // A REGISTERED idle parent's spawner call is ALSO paired here (the
        // announce lands on its stream like the turn loop would).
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
                // Pair with the parent's spawner calls (remote turns — the
                // local turn loop does its own pairing when in flight).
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
                            meta,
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

        // Catalog reloads carry no session: push the full config-options
        // state to every registered session WITHOUT a local turn in flight
        // (the per-turn loop pushes for its own in-turn session on the same
        // event — a second push here would duplicate it, hence the filter).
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

        // Everything else must be routable to a session; future id-less
        // kinds are not projectable.
        let Some(session_id) = updates::event_session_id(event) else {
            return true;
        };

        // Release 0.6.0: CHILD-events route via their PARENT (children are
        // never registered themselves unless Zed loaded them via the
        // subagent card). The parent's local-turn gate decides ownership:
        // a local turn in flight on the parent → the turn loop owns the
        // child's stream, drop here.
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
        // Only sessions the client asked to see (created/loaded/resumed
        // through this connection). Unregistered traffic is ignored.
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
            }
            let mut inbox = entry.remote_inbox.lock().expect("remote inbox lock");
            if !entry.in_turn.load(Ordering::Acquire)
                && let Some(payload) = inbox.take_delivered(id)
            {
                return publish_inbox_message(&payload, id, &session_id, cx).is_ok();
            }
            return true;
        }

        // A local turn owns the session's stream: the per-turn loop already
        // delivers these events. Drop — never project (a projection here
        // would duplicate the turn loop's notifications).
        if entry.in_turn.load(Ordering::Acquire) {
            return true;
        }

        // Release 0.6.0: subagent pairing bookkeeping for the (registered)
        // parent session — remote turns' spawner calls pair and announce
        // like local ones; the spawner's terminal closes the slice.
        let tracker_outcome = {
            let mut tracker = entry.subagents.lock().expect("subagents lock");
            updates::track_event(&mut tracker, event, session_id.0.as_ref())
        };
        if let Some((child_id, call_id, meta)) = tracker_outcome.announce {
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
            // `complete` only fires after the child's end was observed.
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
        // Issue #18: the CHILD ended while the card was still open — settle
        // it now (its spawner's dispatch-time terminal held the card).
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
                return publish_inbox_message(payload, &inbox.inboxID, &session_id, cx).is_ok();
            }
            return true;
        }

        // Remote agent/model switches (own-switch echo suppression falls out
        // of the tracked-first comparison; the config-option push is
        // capability-gated inside push_config_options). `AgentSelected` /
        // `ModelSelected` are consumed; `step.started` continues below.
        match self
            .track_background_agent_model(&session_id, event, &entry, cx)
            .await
        {
            BgTrackOutcome::Consumed => return true,
            BgTrackOutcome::Stop => return false,
            BgTrackOutcome::Continue => {}
        }

        // Terminal events close the session's projector window: the next
        // remote turn starts with fresh declaration state.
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
                    return cx
                        .send_notification(acp::SessionNotification::new(session_id, update))
                        .is_ok();
                }
            }
            return true;
        }

        // Project through the SAME machinery as the turn loop
        // (`to_updates` + `to_tool_updates`; tool declarations are
        // introduce-on-first-sight, so a tool first seen after a frozen
        // window gets a synthesized declaration from its own fields).
        // Release 0.6.0: the spawner's terminal update carries the closing
        // `subagent_session_info` meta.
        let state = projectors.entry(session_id.clone()).or_insert_with(|| {
            updates::MappingState::new()
                .with_no_aft(self.no_aft)
                .with_cwd(entry.cwd.clone())
                .with_shell_terminal(self.shell_terminal)
                .with_compaction(
                    entry.is_known_root && self.compaction_supported.load(Ordering::SeqCst),
                )
        });
        state.open_compaction = Arc::clone(&entry.open_compaction);
        // Release 0.8.0 (`--zed-git-add`): REMOTE turns' step snapshot diffs
        // join the session's pending set too (staged on the session's next
        // user prompt — local or remote).
        self.collect_step_files(&session_id.0, event, &entry);
        // Release 0.8.4: the usage mapping needs the current model's
        // context size (stashed by the config-options refresh; unknown →
        // the usage update is skipped).
        if matches!(event, dto::SessionEvent::UsageUpdated(_)) {
            state.context_limit = *entry.context_limit.lock().expect("context_limit lock");
        }
        let mut updates = if completion_meta.is_some() {
            updates::to_updates_annotated(event, state, completion_meta.as_ref().map(|(_, _, m)| m))
        } else {
            updates::to_updates(event, state)
        };
        // Issue #18: hold a dispatch-time spawner terminal at in_progress
        // until the child's own end settles the card.
        if let Some(hold) = &hold_terminal {
            for update in &mut updates {
                if let acp::SessionUpdate::ToolCallUpdate(t) = update
                    && t.tool_call_id.0.as_ref() == hold
                {
                    t.fields.status = Some(acp::ToolCallStatus::InProgress);
                }
            }
        }
        for update in updates {
            if cx
                .send_notification(acp::SessionNotification::new(session_id.clone(), update))
                .is_err()
            {
                return false;
            }
        }
        true
    }

    /// Release 0.6.0: project one CHILD-session event through the
    /// background listener (the parent has NO local turn in flight — a
    /// remote turn's child, or a background subagent outliving the parent
    /// turn). Updates are addressed to the child's OWN session id; tool
    /// boundaries refresh the parent's task card when the call is still
    /// tracked (declared in the listener's parent projector); terminal
    /// events close the child's projector window (fresh declaration state
    /// for its next turn). Children whose pairing is unresolved buffer
    /// their events (cap 256, drop-oldest). Returns `false` when the client
    /// connection is gone.
    async fn route_background_child(
        self: &Arc<Self>,
        event: &dto::SessionEvent,
        child_id: &str,
        parent_entry: &Arc<SessionEntry>,
        projectors: &mut HashMap<acp::SessionId, updates::MappingState>,
        cx: &ConnectionTo<Client>,
    ) -> bool {
        let child_sid = acp::SessionId::from(child_id.to_string());
        // Terminal events close the child's projector window. Issue #18:
        // they are also the CHILD-end observation — settle a still-open
        // parent card from them.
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
                .with_no_aft(self.no_aft)
                .with_cwd(parent_entry.cwd.clone())
                .with_shell_terminal(self.shell_terminal)
        });
        // Release 0.8.0 (`--zed-git-add`): a background CHILD's step
        // snapshot diffs accumulate under the ROOT parent's pending set
        // (the card branch below resolves the parent session id — do the
        // same for the pending, only when the flag is on).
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
        if let Some((call_id, content)) = card {
            // The parent's task card — only when the client already knows
            // the call (declared in the listener's parent projector). The
            // parent session id: the entry's OWNER in the sessions map.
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

    /// Release 0.6.0: send the subagent announce update on the parent
    /// stream (background path). The task call is declared first when the
    /// pairing landed before the input stream ended (Release 0.7.1 —
    /// synthetic orderings; the real wire delivers the input first) so the
    /// update never targets an unknown card. Release 0.9.0 also announces
    /// the child session (`subagent_update`) before the card meta. Returns
    /// `false` when the client is gone.
    fn background_announce(
        &self,
        parent_sid: &acp::SessionId,
        entry: &SessionEntry,
        child_id: &str,
        call_id: &str,
        meta: serde_json::Map<String, serde_json::Value>,
        projectors: &mut HashMap<acp::SessionId, updates::MappingState>,
        cx: &ConnectionTo<Client>,
    ) -> bool {
        // The parent may not have a projector yet when the listener joins
        // mid-turn. Create it here — returning early would flush child
        // traffic without the announcement Zed needs to open the card.
        let state = projectors.entry(parent_sid.clone()).or_insert_with(|| {
            updates::MappingState::new()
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
        if self.subagent_supported.load(Ordering::SeqCst) {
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
        let update =
            acp::ToolCallUpdate::new(call_id.to_string(), acp::ToolCallUpdateFields::new())
                .meta(meta);
        cx.send_notification(acp::SessionNotification::new(
            parent_sid.clone(),
            acp::SessionUpdate::ToolCallUpdate(update),
        ))
        .is_ok()
    }

    /// Mirror of the turn loop's mode/model tracking, for the background
    /// listener: `session.agent.selected`, `session.model.selected` and
    /// `step.started` agent/model drive the tracked values (own-switch echo
    /// suppression falls out of the tracked-first comparison) and push the
    /// full config-options state on an actual change.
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
            // Full config-options push (all options, current values) so
            // the model/agent pickers stay honest.
            self.push_config_options(session_id, entry, cx).await;
        }
        // `AgentSelected` / `ModelSelected` have no ACP update mapping —
        // consumed here; `step.started` continues (retry-clear bookkeeping).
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

/// Outcome of [`AgentService::track_background_agent_model`]: the event was
/// consumed (no generic mapping), the client connection is gone (stop the
/// listener), or the event continues into the generic projection.
enum BgTrackOutcome {
    Consumed,
    Stop,
    Continue,
}

/// Release 0.8.5: stop every shell terminal poller on drop — the turn
/// loop's exit paths (drain, cancel, stream loss) never outlive their
/// pollers. Holds the SHARED registry arc (poller registrations happen
/// after construction, on the first `progress` event), so the guard
/// observes every stream that was ever registered; the lock is only taken
/// at drop and tolerant of poisoning (a panicked thread must not double-
/// panic in Drop).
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

/// Release 0.8.5: official `detectSlashCommand` (2.0.21 service.ts) — the
/// trimmed prompt starts with "/", the first whitespace token (slash
/// stripped) is the command name, the remainder (rejoined with single
/// spaces, trimmed) the args. A bare "/" yields nothing.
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

// ============================================================
// Wave 6a mapping helpers (session/list)
// ============================================================

/// Release 0.8.5: is the error the server saying the form is ALREADY
/// settled or not found — the tolerant case (official
/// `isFormAlreadySettledError` / `isFormNotFoundError`): nothing more is
/// needed, no cancel/interrupt fallback. Everything else (a 400 answer
/// rejection, transport failure) is a real failure that must fall back.
fn form_already_settled_or_gone(err: &anyhow::Error) -> bool {
    matches!(
        err.downcast_ref::<crate::opencode::api::ApiError>(),
        Some(crate::opencode::api::ApiError::Http {
            status: 404 | 409,
            ..
        })
    )
}

/// Map one opencode wire session into ACP `SessionInfo`.
///
/// - `session_id` / `cwd`: the wire `id` + `location.directory` (the ACP
///   type requires a cwd; sessions returned for a filtered list fall back to
///   the request filter, then to empty — the wire always carries a location
///   for real sessions).
/// - `title`: passthrough.
/// - `updated_at`: the wire `time.updated` (epoch **milliseconds**) converted
///   to ISO 8601 UTC (`YYYY-MM-DDTHH:MM:SSZ`); absent → `None`.
/// - `additional_directories`: not modeled on the wire — stays empty
///   (omitted from the response via the crate's skip-serialization).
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

/// Epoch milliseconds → RFC 3339 UTC `YYYY-MM-DDTHH:MM:SSZ` (no sub-second
/// precision), via Howard Hinnant's civil-from-days algorithm. No `chrono`/
/// `time` dependency on purpose (both are absent from Cargo.toml and the
/// wave may not touch it); the 40-line algorithm is fully unit-tested.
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

/// Wave 6b: filter the wire agent catalog into the ACP mode list. Wire
/// rules (2.0.21): modes are `mode ∈ {primary, all}` (subagents are
/// `subagent`), and `hidden == false` (compaction/title/dreamer-* are
/// hidden internals). Sorted by wire order (the server returns them in
/// config order: orchestrator, build, …).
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

/// The default agent id, derived from the wire catalog (opencode semantics:
/// the first visible `primary` agent in wire order; the stock 2.0.21 catalog
/// lists `orchestrator` first). Falls back to the first agent that would
/// surface as a mode ([`to_session_modes`]'s filter: `mode ∈ {primary, all}`
/// && `!hidden`), and to `None` when the catalog yields no modes at all.
///
/// `None` ⇒ callers must omit the ACP `modes` payload entirely, so clients
/// (Zed) render no mode picker instead of an unmatched "Unknown" current
/// mode when the server's catalog differs from the stock one.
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

/// Wave 6b: the last assistant message's `agent` field (the currentModeId
/// source for load/resume), or `None` when the session has no assistant
/// message yet (callers fall back to the derived default agent).
fn last_assistant_agent(records: &[dto::MessageRecord]) -> Option<String> {
    records
        .iter()
        .rev()
        .find(|r| r.kind == "assistant")
        .and_then(|r| r.agent.clone())
}

/// Release 0.3.1: basename of a URI for the `files[].filename` field —
/// strips the query/fragment, then the `file://` scheme, and takes the part
/// after the last `/`. `None` for `data:` content or scheme-less uris
/// (callers fall back to their default name: "image"/"file"). Mirrors the
/// official adapter's `basename(new URL(url).pathname)`.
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

/// Release 0.3.0: the last assistant message's `model` field (the model
/// config-option current value source for load/resume when the session
/// record carried none), or `None` when the session has no assistant message
/// yet.
fn last_assistant_model(records: &[dto::MessageRecord]) -> Option<dto::ModelRef> {
    records
        .iter()
        .rev()
        .find(|r| r.kind == "assistant")
        .and_then(|r| r.model.clone())
}

/// Release 0.3.0: build the ACP `config_options` payload — the agent picker
/// (category Mode, ungrouped, the same visible-agent filter as
/// [`to_session_modes`], current = the tracked agent id), the model
/// picker (category Model, grouped by provider, value scheme
/// `<provider>/<model>`, current = the tracked model), and the current
/// model's reasoning-effort picker (category ThoughtLevel, its catalog
/// variants plus a synthetic Default).
///
/// Degrade contract (mirrors the modes payload): an empty agents catalog —
/// fetch failure or no pickable agents — omits the agent option; an empty
/// models catalog omits the model and reasoning-effort options; neither
/// present → empty vec
/// (callers omit the field). A config option is NEVER emitted with a
/// blank/unmatched current value: the agent option additionally requires the
/// current agent to be among the listed values.
///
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

    // ---- agent option (category Mode) ----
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

    // ---- model option (category Model) ----
    if !models.is_empty() {
        // Grouped by providerID, first-seen order (the catalog is ordered).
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

    // ---- reasoning effort option (category ThoughtLevel) ----
    // Derived strictly from the CURRENT model's variants: a different model
    // may offer a different set. An unset variant means the provider default,
    // surfaced as the synthetic `__default__` value. A current variant that
    // has dropped out of the catalog is kept so the picker never shows an
    // unknown value.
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

/// Human-readable label for a variant id (`low` → `Low`, `xhigh` → `Xhigh`).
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

    // ---------------- mock backend ----------------

    /// One recorded form reply (Release 0.8.5) — (session, form, answer).
    type FormReplyRecord = (String, String, serde_json::Map<String, serde_json::Value>);

    /// One recorded prompt route (Release 0.3.1; `skills` appended in
    /// Release 0.9.0) — (session, text, files, skill ids).
    type PromptRecord = (String, String, Vec<dto::PromptFile>, Vec<String>);

    /// One recorded slash-command run (Release 0.8.5) — (session, name, args, files).
    type CommandCallRecord = (String, String, String, Vec<dto::PromptFile>);

    /// Canned shell-output pages (Release 0.8.5) — shell id → (data, end
    /// cursor, size) pages.
    type ShellPages = HashMap<String, Vec<(String, u64, u64)>>;

    struct MockBackend {
        /// Wave 6b: event bus for the turn loop. A broadcast sender carries
        /// mid-turn pushes to the LIVE stream; pushes made while no stream is
        /// subscribed (between turns) land in `pending` for the next prompt's
        /// stream. Multi-turn tests get exact per-turn delivery: no loss, no
        /// stale replay.
        events_tx: Mutex<broadcast::Sender<dto::SessionEvent>>,
        pending: Mutex<Vec<dto::SessionEvent>>,
        /// Release 0.5.0: event bus for the BACKGROUND listener (the
        /// server-wide stream). Deliberately separate from the turn bus:
        /// `push()` models the per-turn loop's own subscription while
        /// `remote_push()` models the server-wide broadcast the background
        /// listener subscribes to — the live wire is one broadcast the two
        /// consumers both hear, but the per-turn path must never be driven
        /// by remote pushes (the turn loop has its own subscription), so
        /// the mock keeps exact per-consumer delivery.
        remote_tx: Mutex<broadcast::Sender<dto::SessionEvent>>,
        messages_out: Mutex<Option<Vec<dto::MessageRecord>>>,
        /// Wave 6a: set by `messages()` — resume must never call it.
        messages_called: AtomicBool,
        interrupted: AtomicBool,
        interrupt_seen: Mutex<Option<oneshot::Sender<()>>>,
        /// Recorded (session_id, request_id, decision) of permission replies.
        permission_replies: Mutex<Vec<(String, String, dto::PermissionReply)>>,
        permission_seen: Mutex<Option<oneshot::Sender<()>>>,
        /// Release 0.8.5: recorded (session_id, form_id, answer) of form
        /// replies, plus a one-shot gate for turn-loop sync.
        form_replies: Mutex<Vec<FormReplyRecord>>,
        form_reply_seen: Mutex<Option<oneshot::Sender<()>>>,
        /// Release 0.8.5: recorded (session_id, form_id, message) of form
        /// cancels.
        form_cancels: Mutex<Vec<(String, String, Option<String>)>>,
        /// Wave 4: canned model catalog for `config_option_update` pushes.
        models: Mutex<Option<Vec<dto::ModelInfo>>>,
        default_model: Mutex<Option<dto::ModelInfo>>,
        /// Wave 6a: canned session list for `session/list`.
        sessions_out: Mutex<Option<Vec<dto::SessionInfo>>>,
        /// Wave 6a: every (directory, cursor) pair handed to `list_sessions`.
        list_calls: Mutex<Vec<(Option<String>, Option<String>)>>,
        /// Wave 6a: session ids passed to `delete_session`.
        deleted: Mutex<Vec<String>>,
        /// Wave 6a: canned command catalog for `available_commands_update`.
        commands: Mutex<Option<Vec<serde_json::Value>>>,
        /// Release 0.9.0: canned skill catalog for the skill slash routes.
        skills: Mutex<Option<Vec<serde_json::Value>>>,
        /// Release 0.9.0: every (kind, directory) passed to
        /// `list_commands`/`list_skills` — the cwd-scoping assertions.
        listed_directories: Mutex<Vec<(String, String)>>,
        /// Wave 6a: optional gate — `list_commands` blocks until released
        /// (proves the lifecycle response is not gated on the catalog fetch).
        commands_gate: Mutex<Option<oneshot::Receiver<()>>>,
        /// Wave 6b: canned agent catalog (the ACP mode list source).
        agents_out: Mutex<Option<Vec<dto::AgentInfo>>>,
        /// Wave 6b: force `agents()` to fail (proves the degrade path).
        agents_fail: AtomicBool,
        /// Wave 6b: every (session_id, agent) passed to `set_agent`.
        set_agent_calls: Mutex<Vec<(String, String)>>,
        /// Release 0.3.0: canned session record for `get_session` (the
        /// authoritative agent/model sources for load/resume).
        session_out: Mutex<Option<dto::SessionInfo>>,
        /// Release 0.3.0: session ids passed to `get_session`.
        get_session_calls: Mutex<Vec<String>>,
        /// Release 0.3.1: every (session_id, text, files, skills) passed to
        /// `prompt`.
        prompt_bodies: Mutex<Vec<PromptRecord>>,
        prompt_inbox: Mutex<Option<String>>,
        prompt_release: Mutex<Option<oneshot::Receiver<()>>>,
        viewed_terminals: Mutex<Vec<(String, String)>>,
        cancelled_inboxes: Mutex<Vec<(String, String)>>,
        /// Release 0.8.5: every (session_id, name, text, files) passed to
        /// `command` (the slash-command route).
        command_calls: Mutex<Vec<CommandCallRecord>>,
        /// Release 0.8.5: session ids passed to `compact` (the /compact
        /// route).
        compact_calls: Mutex<Vec<String>>,
        /// Release 0.8.5: canned shell-output pages for `shell_output`, keyed
        /// by shell id; each entry is (output, cursor, size). The poller
        /// reads them in order and sees the cursor advance.
        shell_pages: Mutex<ShellPages>,
        shell_output_calls: Mutex<Vec<String>>,
        /// Release 0.3.0: every (session_id, model) passed to `set_model`.
        set_model_calls: Mutex<Vec<(String, dto::ModelRef)>>,
        /// Release 0.3.0: force `set_model` to fail (proves the error+push
        /// degrade path).
        set_model_fail: AtomicBool,
        /// Release 0.4.0: canned fork result (the NEW session's wire record).
        fork_out: Mutex<Option<dto::SessionInfo>>,
        /// Release 0.4.0: session ids passed to `fork_session`.
        forked: Mutex<Vec<String>>,
        /// Connection-setup failure (the `ensure_ready` override): `Some`
        /// makes initialize report a failed startup as its error response.
        ensure_ready_error: Mutex<Option<String>>,
        /// Release 0.4.0: force `fork_session` to fail (proves the error path).
        fork_fail: AtomicBool,
        /// Release 0.6.0: canned child-session list for `list_children`.
        children_out: Mutex<Option<Vec<dto::SessionInfo>>>,
        /// Release 0.6.0: parent ids passed to `list_children`.
        child_list_calls: Mutex<Vec<String>>,
        /// Release 0.6.0: when set, `messages()` serves the same records on
        /// EVERY call instead of taking them (the load path fetches the
        /// parent's records AND each child's history).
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
                set_model_calls: Mutex::new(Vec::new()),
                set_model_fail: AtomicBool::new(false),
                fork_out: Mutex::new(None),
                forked: Mutex::new(Vec::new()),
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

        /// Make `ensure_ready` fail with this message (initialize then
        /// responds with a connection-setup error).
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
            // Both copies, deliberately: `pending` is drained by the next
            // stream (events pushed between turns, or while the previous
            // stream's drop is still settling), the broadcast reaches a
            // mid-turn push to the running stream. A push consumed by a
            // live stream leaves a pending copy that only matters if
            // another turn starts before it is drained — no test does that.
            self.pending
                .lock()
                .expect("pending lock")
                .push(event.clone());
            let _ = self.events_tx.lock().expect("tx lock").send(event);
        }

        /// Release 0.5.0: push an event onto the background (server-wide)
        /// bus only — the remote-turn listener's sole input. Turn-loop
        /// subscriptions never see it.
        fn remote_push(&self, event: dto::SessionEvent) {
            let _ = self.remote_tx.lock().expect("tx lock").send(event);
        }

        fn remote_deliver(&self, session_id: &str, inbox_id: &str) {
            self.remote_push(dto::SessionEvent::InboxDelivered(dto::InboxDelivered {
                sessionID: session_id.into(),
                inboxID: inbox_id.into(),
            }));
        }

        /// Release 0.5.0: how many live background subscriptions exist
        /// right now — proves the listener connects at serve start and
        /// terminates with the connection.
        fn remote_subscription_count(&self) -> usize {
            self.remote_tx.lock().expect("tx lock").receiver_count()
        }

        fn set_messages(&self, records: Vec<dto::MessageRecord>) {
            *self.messages_out.lock().expect("messages lock") = Some(records);
        }

        fn set_sessions(&self, sessions: Vec<dto::SessionInfo>) {
            *self.sessions_out.lock().expect("sessions lock") = Some(sessions);
        }

        /// Release 0.6.0: canned child-session list for `list_children`.
        fn set_children(&self, children: Vec<dto::SessionInfo>) {
            *self.children_out.lock().expect("children lock") = Some(children);
        }

        /// Release 0.6.0: parent ids passed to `list_children`.
        fn recorded_child_list_calls(&self) -> Vec<String> {
            self.child_list_calls
                .lock()
                .expect("child list lock")
                .clone()
        }

        /// Release 0.6.0: serve the same `messages_out` on every call.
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

        /// Release 0.9.0: canned skill catalog (wire `Skill.Info[]`).
        fn set_skills(&self, skills: Vec<serde_json::Value>) {
            *self.skills.lock().expect("skills lock") = Some(skills);
        }

        fn set_agents(&self, agents: Vec<dto::AgentInfo>) {
            *self.agents_out.lock().expect("agents lock") = Some(agents);
        }

        /// Make the next `agents()` calls fail (the lifecycle responses must
        /// degrade to an omitted modes payload, not fail).
        fn fail_agents(&self) {
            self.agents_fail.store(true, Ordering::SeqCst);
        }

        fn recorded_set_agent_calls(&self) -> Vec<(String, String)> {
            self.set_agent_calls.lock().expect("set_agent lock").clone()
        }

        fn recorded_prompt_bodies(&self) -> Vec<PromptRecord> {
            self.prompt_bodies.lock().expect("prompt lock").clone()
        }

        /// Release 0.9.0: skill ids recorded with the prompt route (one
        /// element when a skill slash attached a skill, else empty).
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

        /// Release 0.8.5: recorded (session_id, name, text, files) of
        /// slash-command runs.
        fn recorded_command_calls(&self) -> Vec<CommandCallRecord> {
            self.command_calls.lock().expect("command lock").clone()
        }

        /// Release 0.8.5: recorded session ids of /compact runs.
        fn recorded_compact_calls(&self) -> Vec<String> {
            self.compact_calls.lock().expect("compact lock").clone()
        }

        /// Release 0.8.5: canned shell-output pages for the terminal poller
        /// (shell id → pages, consumed in order by cursor).
        fn set_shell_output(&self, shell_id: &str, pages: Vec<(String, u64, u64)>) {
            self.shell_pages
                .lock()
                .expect("shell lock")
                .insert(shell_id.to_string(), pages);
        }

        /// Release 0.8.5: shell ids the poller asked for.
        fn recorded_shell_outputs(&self) -> Vec<String> {
            self.shell_output_calls.lock().expect("shell lock").clone()
        }

        /// Release 0.9.0: (kind, directory) pairs the catalog fetches ran with.
        fn recorded_listed_directories(&self) -> Vec<(String, String)> {
            self.listed_directories.lock().expect("listed lock").clone()
        }

        /// Block the next `list_commands` call until the returned sender
        /// fires — used to prove the lifecycle response is sent before the
        /// catalog fetch runs.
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

        /// Release 0.8.5: gate — the form reply reaching the backend frees
        /// the receiver (turn-loop sync in the elicitation tests).
        fn install_form_reply_seen(&self) -> oneshot::Receiver<()> {
            let (tx, rx) = oneshot::channel();
            *self.form_reply_seen.lock().expect("form lock") = Some(tx);
            rx
        }

        /// Release 0.8.5: recorded (session_id, form_id, answer) of form
        /// replies.
        fn recorded_form_replies(&self) -> Vec<FormReplyRecord> {
            self.form_replies.lock().expect("form lock").clone()
        }

        /// Release 0.8.5: recorded (session_id, form_id, message) of form
        /// cancels.
        fn recorded_form_cancels(&self) -> Vec<(String, String, Option<String>)> {
            self.form_cancels.lock().expect("form lock").clone()
        }

        fn set_models(&self, models: Vec<dto::ModelInfo>) {
            *self.models.lock().expect("models lock") = Some(models);
        }

        fn set_session(&self, info: dto::SessionInfo) {
            *self.session_out.lock().expect("session lock") = Some(info);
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

        /// Make every `set_model` call fail (the set_config_option error
        /// path must still push the current state).
        fn fail_set_model(&self) {
            self.set_model_fail.store(true, Ordering::SeqCst);
        }

        /// Canned fork result: the NEW session's wire record.
        fn set_fork(&self, info: dto::SessionInfo) {
            *self.fork_out.lock().expect("fork lock") = Some(info);
        }

        fn recorded_forked(&self) -> Vec<String> {
            self.forked.lock().expect("fork lock").clone()
        }

        /// Make the next `fork_session` call fail (the error path).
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
                // The cursor picks the first page whose range starts at or
                // after the requested cursor: the mock pages are (data,
                // end_cursor, size) with absolute cursors.
                let idx = match cursor {
                    Some(c) => pages
                        .iter()
                        .position(|(_, end, _)| *end > c)
                        .unwrap_or(pages.len().saturating_sub(1)),
                    None => 0,
                };
                // Caught up (cursor >= every page end): an empty page — the
                // real API returns no bytes past `size`.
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
            // One stream per prompt. Events pushed between turns were parked
            // in `pending`; the fresh subscription only sees pushes that
            // happen after it (tokio broadcast semantics).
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

        /// Release 0.5.0: the background listener's server-wide stream —
        /// the remote bus, live only (no pending replay: the listener
        /// subscribes once at serve start and stays subscribed).
        fn event_stream_global(&self) -> BoxFuture<'_, Result<EventStream, anyhow::Error>> {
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
                    // Test gate: block until the client releases. A bounded
                    // wait keeps a broken implementation from hanging CI.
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
            // Echo the request cursor back as the next token: proves the
            // opaque token round-trips through the handler untouched.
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
        ) -> BoxFuture<'_, Result<dto::SessionInfo, anyhow::Error>> {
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

    // ---------------- client harness ----------------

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
                    // 1. initialize
                    let init = cx
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    assert!(init.agent_capabilities.load_session);
                    // Release 0.8.7: prompt capabilities mirror the official
                    // adapter — `embeddedContext` is what makes Zed send the
                    // mention as a resource (the only carrier of its line
                    // range), `image` what makes it send image blocks.
                    assert!(init.agent_capabilities.prompt_capabilities.embedded_context);
                    assert!(init.agent_capabilities.prompt_capabilities.image);
                    assert_eq!(
                        init.agent_info.as_ref().map(|i| i.name.as_str()),
                        Some("opencode-acp-bridge")
                    );

                    // 2. newSession
                    let ns = cx
                        .send_request(NewSessionRequest::new(fixture_cwd()))
                        .block_task()
                        .await?;
                    let sid = ns.session_id.clone();
                    assert_eq!(sid.0.as_ref(), "ses_mock_1");

                    // 3. prompt — events are pushed through the mock's channel
                    //    BEFORE the request: the agent's turn task consumes them
                    //    from the channel buffer while the client awaits.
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

        agent_task.abort(); // drop the agent connection
        outcome.expect("client run ok");

        let notifications = collected.lock().expect("collected lock");
        // TextDelta → AgentMessageChunk, forwarded under the session id.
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
        // Reuse the persisted fixture: user msg + assistant tool turn.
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
                // Load must replay the transcript BEFORE the response arrives.
                let _ = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let resp = cx
                    .send_request(LoadSessionRequest::new("ses_mock_1", fixture_cwd()))
                    .block_task()
                    .await?;
                // Wave 6b: the mock has no agent catalog → the modes payload
                // is omitted (no picker) instead of a "Unknown" current mode.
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
        // Order: oldest user message first, then the tool call, completed
        // update, and the final assistant text with its persisted id.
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

                // Turn starts; we never push a terminal event.
                let prompt = cx.send_request(PromptRequest::new(
                    sid.clone(),
                    vec![ContentBlock::Text(TextContent::new("do something"))],
                ));

                // Client cancels; the agent must interrupt opencode immediately.
                cx.send_notification(CancelNotification::new(sid.clone()))?;

                // Barrier: arrived only after the cancel handler ran
                // (flag set + interrupt called).
                let _ = tokio::time::timeout(std::time::Duration::from_secs(5), interrupt_seen)
                    .await
                    .expect("cancel handler must trigger backend.interrupt");
                assert!(
                    backend.interrupted.load(Ordering::SeqCst),
                    "backend interrupt must have been called"
                );

                // One more event lets the turn loop observe the cancel flag
                // and enter the drain; the interrupted event then ends the
                // drain (the cancel already won).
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

    /// Regression: a `session/cancel` latches on the session entry until a
    /// turn observes it. Before the fix the latch was never cleared, so once
    /// a turn was cancelled EVERY later prompt on that session answered
    /// `Cancelled` locally without ever reaching the backend — the
    /// "interrupt the turn, then send a new message → no response" report.
    #[tokio::test]
    async fn cancel_latch_does_not_poison_the_next_turn() {
        /// Bounded wait for `n` recorded prompt bodies. Never asserts: a panic
        /// inside the client closure leaves the connection open and hangs the
        /// test instead of failing it.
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
                // Short drain: the cancelled turn ends on the window — no
                // terminal event needed.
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

                    // Turn one: cancel it mid-flight.
                    let p1 = cx.send_request(PromptRequest::new(
                        sid.clone(),
                        vec![ContentBlock::Text(TextContent::new("turn one"))],
                    ));
                    wait_for_prompts(&backend, 1).await;
                    cx.send_notification(CancelNotification::new(sid.clone()))?;
                    // Barrier: the cancel handler ran (latch set, interrupt
                    // called) — only then is the push below certain to be
                    // seen as a cancel instead of an ordinary event.
                    let _ = tokio::time::timeout(std::time::Duration::from_secs(5), interrupt_seen)
                        .await;
                    // Wake the blocked loop so it observes the latch; the
                    // short drain window then answers Cancelled.
                    backend.push(step_ended("ses_mock_1", "msg_cancel", None));
                    let r1 = p1.block_task().await?;

                    // Turn two: only a cleared latch lets this reach the
                    // backend and end on its own terminal event.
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

        // Outer bound: a stuck turn loop must fail the test, not hang it.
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

    // ======================= Wave 3: permission bridging =======================

    /// One fixture-faithful `permission.asked` frame.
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

    /// What the client should answer to each incoming `requestPermission`.
    #[derive(Clone)]
    enum ClientReply {
        /// Respond with this outcome.
        Outcome(acp::RequestPermissionOutcome),
        /// Handler failure — simulates a dismissed/failed client request.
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

                    // Tool input streams, then two asks; the first reuses the
                    // cached input, the second carries only metadata.
                    backend.push(dto::SessionEvent::ToolInputEnded(dto::ToolInputEnded {
                        base: dto::ToolRef {
                            sessionID: "ses_mock_1".into(),
                            assistantMessageID: "msg_mock_1".into(),
                            id: "call_42b2e3814e6a4745a9d2aa1e".into(),
                        },
                        text: r#"{"command": "echo hi"}"#.into(),
                    }));
                    backend.push(asked_frame(
                        "per_0fb5ca336001m94Lbqk9xdVFcC",
                        "call_42b2e3814e6a4745a9d2aa1e",
                        "echo hi",
                    ));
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

        // Reply routing table: once → Once · always → Always, targeting the
        // exact requestIDs of the asks.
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

        // The reply forwarding completed before the turn could resume.
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), reply_seen)
            .await
            .expect("permission replies must reach the backend");

        // Option set construction (official pattern): 3 options, stable ids.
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

        // Tool-call construction: id from source.id, title "shell: <cmd>",
        // state.input = metadata + cached tool input, cwd in locations.
        let tc = &requests[0].tool_call;
        assert_eq!(tc.tool_call_id.0.as_ref(), "call_42b2e3814e6a4745a9d2aa1e");
        assert_eq!(tc.fields.title.as_deref(), Some("shell: echo hi"));
        assert_eq!(tc.fields.status, Some(acp::ToolCallStatus::Pending));
        assert_eq!(
            tc.fields.raw_input,
            Some(serde_json::json!({ "command": "echo hi" }))
        );
        let locations = tc.fields.locations.as_ref().expect("locations set");
        assert_eq!(locations.len(), 1);
        assert_eq!(locations[0].path.to_string_lossy(), fixture_cwd());
        // Second ask: metadata-only input (no cached input for call_2).
        let tc2 = &requests[1].tool_call;
        assert_eq!(tc2.tool_call_id.0.as_ref(), "call_2");
        assert_eq!(tc2.fields.title.as_deref(), Some("shell: echo bye"));
        assert_eq!(
            tc2.fields.raw_input,
            Some(serde_json::json!({ "confirm": true }))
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
            // Client cancelled the prompt turn → the request answers Cancelled.
            ClientReply::Outcome(acp::RequestPermissionOutcome::Cancelled),
            // Client-side failure (dismissed transport/UI error) → Err.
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

        // Official semantics: cancelled AND dismissed both reject; the server
        // reply is uninterruptible.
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

    // ======================= Wave 3: stopReason refinement =======================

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

    // ======================= Wave 4 =======================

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

    /// Issue #18 reproduction: the opencode 2.4.5 dispatch order — the
    /// spawner's `tool.success` completes AT DISPATCH while the child keeps
    /// working as a background job. The card must not settle (Completed +
    /// idle) until the child's own work actually ends.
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

                // The prompt is buffered behind the events: the turn loop
                // consumes the whole wire in order, dispatch-success FIRST.
                let prompt_task = cx
                    .send_request(PromptRequest::new(
                        ns.session_id.clone(),
                        vec![ContentBlock::Text(TextContent::new("use the subagent"))],
                    ))
                    .block_task();

                // The 2.4.5 background dispatch: the spawner tool call
                // completes while the child job continues.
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
                // THE DISPATCH-TIME SUCCESS — the child is still running.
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
                // Parent execution succeeds while the job runs (2.4.5).
                backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                    sessionID: parent.clone(),
                }));

                // The child keeps streaming AFTER the spawner completed.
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
                // Give the turn loop a beat to settle the card.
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
        // While the child was still working, the card must NOT be settled:
        // no Completed tool_call_update for the spawner, no idle subagent_update.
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
        // And after the child's own work ends, the card settles: Completed
        // spawner update + idle subagent_update, in that order or together.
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

    /// Issue #18, the OTHER real-world shape: the parent turn RETURNS while
    /// the child job still runs (quiet-probe end), and the child's own end
    /// arrives afterwards — the background listener settles the card. Also
    /// proves the held dispatch-time terminal never produced a Completed
    /// update during the turn.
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
                // The turn returned while the child still ran: no settle yet.
                assert!(
                    !collected.lock().expect("collected lock").iter().any(|n| matches!(
                        &n.update,
                        acp::SessionUpdate::ToolCallUpdate(u)
                            if u.tool_call_id.0.as_ref() == "call_task_1"
                                && u.fields.status == Some(acp::ToolCallStatus::Completed)
                    )),
                    "the dispatch-time terminal must not settle the card"
                );

                // The child's run ends AFTER the turn — the listener settles.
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

    // ======================= Release 0.7.0: --zed-git-add =======================

    /// A temp git repo for staging tests (+ a file-creation convenience).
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

    /// The write-tool event triple (started/called/success) for one tracked
    /// write on any session, with `name` as the wire tool name.
    /// A `session.step.ended` with the snapshot-diff `files` lane (Release
    /// 0.8.0 — the `--zed-git-add` data source; None = interrupted step /
    /// failed capture, nothing collected).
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

                // Turn 1: the agent's step snapshots list notes.txt (twice —
                // two steps touching the same file; the pending set dedups).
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

                // The FIRST prompt stages nothing — nothing was pending before
                // the turn (the set drains at prompt time, not at turn end).
                assert!(
                    staged_files(&repo).is_empty(),
                    "nothing staged before the second prompt"
                );

                // A user's manual edit, never touched by a tool — untouched.
                std::fs::write(repo.join("unrelated.txt"), "user manual edit").unwrap();

                // Turn 2's prompt stages EXACTLY the tracked file.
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

                // An INTERRUPTED step (no finish/failure) carries no `files`
                // (server-side boundary, accepted) — nothing is collected, even
                // though the payload of the step touched the file.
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

                // Parent spawns a subagent; the CHILD writes child.txt.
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

                // The PARENT's next prompt stages the child's edit.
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
        // NO with_zed_git_add — the flag defaults to OFF.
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
                // With the flag OFF the identical traffic stages NOTHING — no
                // tracking, no git invocations (leak-free gating).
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

                // A concurrent process holds .git/index.lock during prompt 2:
                // staging retries and FAILS — the turn must still complete and
                // the pending set is RETAINED.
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

                // Lock removed → the NEXT prompt stages the retained paths.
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

    /// Release 0.8.1 (`--show-synthetic`): a SYSTEM-INJECTED ('synthetic')
    /// inbox item is never treated as a user prompt — with the flag OFF it
    /// is not rendered and staging is never triggered for it, and a
    /// PROVABLE no-stage check: when the synthetic item lands while the
    /// pending set holds a file that is then DELETED before the next real
    /// user prompt, the pending set must survive the synthetic item — the
    /// later user prompt's pre-check failure retains the whole set. If the
    /// synthetic item had triggered staging, the file would already sit in
    /// the index (staged) — the assertion below would catch it.
    #[tokio::test]
    async fn synthetic_inbox_default_off_skips_rendering_and_never_stages() {
        let (_guard, repo) = make_git_repo("zed-git-add-8");
        // a.txt lands in the pending set via a step snapshot diff BEFORE
        // the synthetic item arrives.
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

            // A synthetic completion notification (the wire shape verified
            // 2026-10-03: item {type:"synthetic", payload:{text,
            // description?, metadata?}, delivery}). Flag OFF → MUST NOT
            // render, MUST NOT stage.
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
            // Let the listener process the synthetic item.
            backend.remote_push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                sessionID: "ses_mock_1".into(),
            }));
            std::thread::sleep(std::time::Duration::from_millis(150));
            assert!(
                staged_files(&repo).is_empty(),
                "a synthetic item never triggers staging (a.txt must still be unstaged)"
            );

            // Now DELETE the pending file: the next REAL user prompt hits
            // the pre-check failure and must retain the set — proving the
            // synthetic item above never consumed it. If staging HAD run on
            // the synthetic item, a.txt would already be in the index.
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

    /// Release 0.8.1: with `--show-synthetic` the SAME synthetic item
    /// renders as a user chunk (its own inbox id), while compaction/move
    /// items never render — and staging STILL never reacts to any of them.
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

            // synthetic (renders with the flag), then a compaction and a
            // move (never render — control plane), then a real user prompt.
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
            // The real user prompt stages the pending set as usual.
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
            // flag on: synthetic renders; compaction/move never do.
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

    /// The v0.8.0 guard that makes staging USER-initiated-only: a CHILD
    /// session registered via `session/load` from its subagent card (the
    /// registry entry carries `parent_id`) is later re-dispatched by a
    /// CONTINUATION (input `sessionID`, NO `session.created`) — the
    /// listener never learned it is a child, its step snapshot diff lands
    /// in its OWN registry entry's pending set, and the continuation
    /// inbox would look like a root user prompt. It must NOT stage:
    /// without the parent_id guard, c.txt WOULD be staged.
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
            // The CLIENT session (used to keep the connection open).
            let _ns = cx
                .send_request(NewSessionRequest::new(&cwd2))
                .block_task()
                .await?;
            // Register the CHILD via `session/load`: `get_session` reports
            // the parent id → the registry entry knows childhood.
            backend.set_session(dto::SessionInfo {
                id: "ses_child_1".into(),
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

            // A REMOTE continuation turn ON the child: the step snapshot
            // diff collects under the CHILD's registry entry (the listener
            // never saw a `session.created` — continuation dispatch does
            // not emit one).
            backend.remote_push(step_ended("ses_child_1", "msg_c1", Some(vec!["c.txt"])));
            backend.remote_push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                sessionID: "ses_child_1".into(),
            }));
            // The agent-initiated continuation DISPATCH arrives as an inbox
            // user item for the child — with the child registered, the
            // listener's dispatch lookup HITS; the parent_id guard must
            // veto the staging.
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
            // Release 0.9.0: current Zed advertises the v1 subagent
            // capability, so the bridge must announce the child session.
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
            // The parent's spawner call (wire name `subagent`), the child
            // session.created, then the child's traffic, then the spawner's
            // terminal success, then the parent turn end.
            backend.push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                base: dto::ToolRef {
                    sessionID: parent.clone(),
                    assistantMessageID: "msg_p1".into(),
                    id: "call_task_1".into(),
                },
                name: "subagent".into(),
            }));
            // Release 0.7.1: the deferred declaration happens at
            // `input.ended` (the input carries the dispatch description the
            // card's title comes from).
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
            // The child's prompt + tool events (child's own sessionID).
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
            // The CHILD turn ends — must NOT stop the parent turn.
            backend.push(dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                sessionID: "ses_child_1".into(),
            }));
            // The spawner call completes (final output) — the closing meta
            // rides this update.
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

        // 0. Release 0.7.1: the spawner card DECLARES with the dispatch
        //    description as title (not the tool name), and the declaration
        //    precedes the announce.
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

        // 1. The announce: a parent-addressed tool_call_update for the
        //    spawner call carrying the open subagent meta — landing BEFORE
        //    any child-addressed notification.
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
        // 1b. Release 0.9.0: the CHILD SESSION announcement — the update Zed
        //     needs to create the subagent thread behind the card. It must
        //     precede both the card meta and any child traffic, else the card
        //     renders without a thread and cannot be opened.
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

        // 2. Child events are addressed to the CHILD session with PLAIN ids
        //    (no `${child}:` namespace) and the user prompt projects as a
        //    user chunk.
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

        // 3. Card content: a parent-addressed content update on the spawner
        //    call (title-prefixed boundary lines).
        assert!(notifications.iter().any(|n| {
            n.session_id.0.as_ref() == "ses_mock_1"
                && matches!(&n.update, acp::SessionUpdate::ToolCallUpdate(u)
                    if u.tool_call_id.0.as_ref() == "call_task_1"
                        && u.fields.content.as_ref().is_some_and(|c| !c.is_empty())
                        && u.meta.is_none())
        }));

        // 4. Completion: the CHILD's own end settles the card — the closed
        //    meta rides the settle update (end = the child's transcript
        //    entries: prompt + tool = 2), and the spawner's mapped terminal
        //    follows with the final output (the settle's meta is sticky).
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
        // The final output rides the spawner's mapped terminal update.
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
        // Release 0.9.0: the child's idle snapshot rides a parent
        // `subagent_update`, so the card settles on a completed indicator.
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

    /// Continuation: the spawner call's input carries `sessionID` — paired
    /// DIRECTLY (no session.created); the announce re-slices from the
    /// accumulated entry count; the completion closes the new slice.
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

                // Turn 1: fresh spawn + child traffic.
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

                // Turn 2: continuation — the call input carries sessionID; NO
                // session.created fires. The child does one more tool call, the
                // spawner completes, the parent turn ends.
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
                // Wire-faithful (both captures): the child's run ends BEFORE
                // the spawner terminal — its end settles the card.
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
        // The continuation announce: start = turn-1 entries (prompt + tool = 2).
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
        // The completion meta closes [2, 4] (two more entries this turn).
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
        // Release 0.9.0: this client did NOT advertise `subagents`, so no
        // `subagent_update` may be sent (ACP v1 requires the opt-in).
        assert!(
            notifications
                .iter()
                .all(|n| !matches!(&n.update, acp::SessionUpdate::SubagentUpdate(_))),
            "subagent_update is capability-gated"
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

                    // A permission ask from INSIDE the child session (its
                    // sessionID on the wire — the #48232 routing trap).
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

        // Native subagents: the ask is addressed to the CHILD session (Zed
        // loaded it via the subagent card) with the PLAIN toolCallId and a
        // plain title.
        {
            let requests = seen_requests.lock().expect("requests lock");
            assert_eq!(requests.len(), 1);
            assert_eq!(&*requests[0].session_id.0, "ses_child_1");
            assert_eq!(requests[0].tool_call.tool_call_id.0.as_ref(), "call_c1");
            assert_eq!(
                requests[0].tool_call.fields.title.as_deref(),
                Some("shell: echo hi")
            );
            // …and the decision went to the ask's sessionID — the CHILD
            // (#48232: replies must be addressed to the child session).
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

    /// Release 0.6.0: loading a PARENT with children — the replayed
    /// spawner declaration carries `_meta.subagent_session_info` so Zed's
    /// view-creation scan discovers + loads the child; the end index is the
    /// child's total transcript entries. Children discovery goes through
    /// `list_children` (the `parentID`-filtered session list).
    #[tokio::test]
    async fn load_replay_attaches_subagent_meta_to_spawner_calls() {
        let backend = MockBackend::new();
        // Parent history: one user message + one assistant message owning a
        // COMPLETED spawner tool call.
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
                    content: None,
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
        backend.set_messages(vec![spawner_call, user_msg]); // newest-first
        // The load path fetches the parent's records AND the child's
        // history — serve the same records on both calls.
        backend.repeat_messages_on();
        // Child discovery: one child, created at t=1000.
        backend.set_children(vec![dto::SessionInfo {
            id: "ses_child_1".into(),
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
        // The spawner declaration carries the meta (closed slice: 0..2 =
        // user + assistant + tool, with end = count - 1).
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
        let info = call.meta.as_ref().unwrap()["subagent_session_info"]
            .as_object()
            .unwrap();
        assert_eq!(info["session_id"], serde_json::json!("ses_child_1"));
        assert_eq!(info["message_start_index"], serde_json::json!(0));
        assert_eq!(info["message_end_index"], serde_json::json!(2));
        // The terminal update carries it too.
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

        // Release 0.9.0: the replayed child is announced on the parent
        // stream (title from the child session record) BEFORE its own
        // replayed transcript is addressed to the child session.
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
    /// pairing only).
    /// Release 0.9.0: a continuation call carries `sessionID` in its
    /// persisted input. On load it must pair with the EXISTING child instead
    /// of making the call/child counts differ and dropping every meta.
    #[tokio::test]
    async fn load_replay_pairs_continuation_calls_to_existing_child() {
        let backend = MockBackend::new();
        let spawner = |call_id: &str, input: serde_json::Value| dto::MessageRecord {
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
                state: dto::ToolState::Completed {
                    input,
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
        };
        // Newest-first: a continuation to the OLDEST child, the surviving
        // spawn for the NEWEST child (the middle child's creating call was
        // compacted away), a failed spawn, a user msg.
        backend.set_messages(vec![
            spawner(
                "call_task_2",
                serde_json::json!({
                    "agent": "explorer",
                    "prompt": "continue",
                    "sessionID": "ses_child_1"
                }),
            ),
            spawner(
                "call_task_1",
                serde_json::json!({ "agent": "explorer", "description": "Worker" }),
            ),
            // A failed spawn must not consume a child slot.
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
            move |_backend, _collected, cx| async move {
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
            // The surviving spawn creates the NEWEST child; the continuation
            // maps to the oldest child whose creating call was compacted
            // away. "Oldest unclaimed" would wrongly pick child_2.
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
    }

    /// Ambiguous replay pairing (2 children vs 1 spawner call — e.g. a
    /// partial transcript): unmatched fresh calls get NO meta (confident
    /// pairing only).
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

                    // Two tools start (pushed while the turn is in flight —
                    // the mock stream only delivers to an active turn)…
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

                    // …then the client cancels. In-flight events keep flowing
                    // during the wind-down: call_a completes, call_b stays
                    // open; the interrupted event ends the drain.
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

        // Exactly the still-open call is abandoned, Failed + "Cancelled";
        // the call that completed during the drain is untouched.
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

    /// Release 0.8.5 (registry fix): a shell poller spawned mid-turn must
    /// not outlive a CANCELLED turn. The turn keeps one call open (started
    /// + called + progress with a shellID → poller spawned), the client
    /// cancels, and the interrupted event ends the drain as Cancelled.
    /// Without the shared-registry drop guard, the poller keeps polling the
    /// shell endpoint every second until the connection drops — the poll
    /// counter keeps growing. With the guard, at most the poller's final
    /// drain (one last call) lands after cancellation. The mock returns
    /// Ok pages forever so a zombie poller does NOT self-stop on api
    /// errors (that would mask the bug).
    #[tokio::test]
    async fn cancel_drain_stops_shell_terminal_pollers() {
        let backend = MockBackend::new();
        // One known shell: every poll (cursor 12 caught up) returns an
        // empty Ok page — never an error.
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
                    // The progress event spawns the output poller.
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

                    // The call stays open; the client cancels and the
                    // interrupted event ends the drain.
                    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                    cx.send_notification(CancelNotification::new(sid.clone()))?;
                    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                    backend.push(dto::SessionEvent::ExecutionInterrupted(dto::SessionRef {
                        sessionID: "ses_mock_1".into(),
                    }));

                    let resp = prompt.block_task().await?;
                    assert_eq!(resp.stop_reason, acp::StopReason::Cancelled);

                    // Sample the poll counter while BOTH sides are alive
                    // (an aborted connection would kill a zombie poller
                    // and mask the bug): a zombie polls every second (≥2
                    // calls in the window); the fixed guard allows at most
                    // the poller's final drain (+1).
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

                // Catalog reload signal (wire shape: `{}`) arrives mid-turn; the
                // catalogs are re-fetched and the FULL state (all options with
                // real current values) is pushed.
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

        // Exactly ONE ConfigOptionUpdate: the catalog-reload push (the
        // lifecycle response carries the state, it is not a push).
        let notifications = collected.lock().expect("collected lock");
        let configs = config_option_pushes(&notifications);
        assert_eq!(configs.len(), 1, "one catalog reload push");
        let options = &configs[0].config_options;
        // Both options, real current values (no blank "" anywhere).
        let agent = option_by_id(options, "agent");
        assert_eq!(agent.category, Some(acp::SessionConfigOptionCategory::Mode));
        assert_eq!(as_select(agent).current_value.0.as_ref(), "orchestrator");
        let model = option_by_id(options, "model");
        assert_eq!(
            model.category,
            Some(acp::SessionConfigOptionCategory::Model)
        );
        // The tracked model is still UNKNOWN (no step yet) → the synthetic
        // Default option is listed and the current value is "__default__".
        assert_eq!(as_select(model).current_value.0.as_ref(), "__default__");
        let groups = grouped(as_select(model));
        assert_eq!(groups[0].options[0].value.0.as_ref(), "__default__");
        assert_eq!(groups[0].options[0].name.as_str(), "Default");
    }

    // ======================= Wave 6a: session management =======================

    /// One-session wire shape for list tests (matches the session-create
    /// fixture: `time` is `{created, updated}` epoch **milliseconds**).
    fn wire_session(
        id: &str,
        title: Option<&str>,
        location: Option<&str>,
        updated_ms: Option<u64>,
    ) -> dto::SessionInfo {
        dto::SessionInfo {
            id: id.into(),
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

    /// Shared duplex harness: agent on one end, a notification-collecting
    /// client on the other; `f` runs the client script. Aborts the agent
    /// task when the script completes and returns (outcome, notifications).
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

    /// Wait until `pred` holds over the collected notifications (bounded).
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
                // Wave 6a: list/delete/resume are marker structs — `{}` on the wire.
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
                // Release 0.4.0: close (stable) + fork (unstable_session_fork,
                // enabled by the `unstable` umbrella) are advertised too.
                assert!(
                    caps.session_capabilities.close.is_some(),
                    "session/close advertised"
                );
                assert!(
                    caps.session_capabilities.fork.is_some(),
                    "session/fork advertised"
                );
                // Not advertised: additionalDirectories.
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
                // The opaque token round-trips: request cursor → backend → response.
                assert_eq!(resp.next_cursor.as_deref(), Some("tok-7"));
                assert_eq!(resp.sessions.len(), 2);
                let s1 = &resp.sessions[0];
                assert_eq!(s1.session_id.0.as_ref(), "ses_list_1");
                assert_eq!(s1.cwd.to_string_lossy().as_ref(), "/tmp/elsewhere");
                assert_eq!(s1.title.as_deref(), Some("checkout review"));
                // time.updated (epoch ms, live wire shape) → ISO 8601 UTC.
                assert_eq!(s1.updated_at.as_deref(), Some("2026-10-03T10:23:38Z"));
                // No wire location → the list filter's cwd; no time → updated_at None.
                let s2 = &resp.sessions[1];
                assert_eq!(s2.cwd.to_string_lossy().as_ref(), fixture_cwd());
                assert!(s2.title.is_none());
                assert!(s2.updated_at.is_none());
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        // The backend saw the directory filter AND the cursor.
        assert_eq!(
            backend.recorded_list_calls(),
            vec![(Some(fixture_cwd().into()), Some("tok-7".into()))]
        );
    }

    #[tokio::test]
    async fn resume_registers_without_replaying_and_prompt_works() {
        let backend = MockBackend::new();
        // A replayer would fetch history — make the mock notice.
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
                // Resume a session this bridge never loaded.
                let resp = cx
                    .send_request(acp::ResumeSessionRequest::new(
                        "ses_never_loaded",
                        fixture_cwd(),
                    ))
                    .block_task()
                    .await?;
                // Wave 6b: no assistant message + empty catalog → the modes
                // payload is omitted entirely (Zed renders no picker).
                assert!(
                    resp.modes.is_none(),
                    "empty catalog omits the modes payload"
                );
                assert!(resp.config_options.is_none());
                // No command catalog → no push; the resumed session is registered,
                // so a prompt must route (and end) normally.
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
        // Wave 6b: resume fetches messages for the currentModeId metadata
        // (nothing else — the replay path stays closed).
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
                // Empty response `{}` on success.
                let _ = cx
                    .send_request(acp::DeleteSessionRequest::new(sid.clone()))
                    .block_task()
                    .await?;
                // The registry entry is gone: a prompt must fail as unknown.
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
                // Empty response `{}` on success.
                let _ = cx
                    .send_request(acp::CloseSessionRequest::new(sid.clone()))
                    .block_task()
                    .await?;
                // The registry entry is gone: a prompt must fail as unknown.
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
        // Close cancels ongoing work exactly like `session/cancel`: the
        // turn loop is flagged AND opencode is interrupted (best-effort).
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
                // Nothing to free for a session this bridge never tracked: `{}`.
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
    async fn fork_registers_new_session_and_prompt_routes() {
        let backend = MockBackend::new();
        // The fork answer mirrors the live wire: the NEW session's record,
        // with the parent's agent+model inherited (wire-verified).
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
                // No catalog → empty modes → the modes payload is omitted
                // (same degrade as newSession/load/resume).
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
                // The forked session is registered: a prompt must route
                // (and end) on the NEW id.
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
        // The fork record's agent/model are authoritative (inherited from
        // the parent — the exact real-wire shape).
        backend.set_fork({
            let mut info = wire_session("ses_fork_1", None, Some("/tmp"), None);
            info.agent = Some("orchestrator".into());
            info.model = Some(dto::ModelRef {
                id: "GLM-5.3-astra".into(),
                providerID: "astra".into(),
                // The wire's `"default"` sentinel is normalized to `None` by
                // `ModelRef` deserialization; this mock bypasses the wire.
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
                // Modes: current = the forked session's inherited agent.
                let modes = fork.modes.as_ref().expect("modes payload present");
                assert_eq!(modes.current_mode_id.0.as_ref(), "orchestrator");
                assert_eq!(modes.available_modes.len(), 1);
                // Config options: current values from the fork record, NOT
                // "__default__" (the fork knows the model — unlike newSession).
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
            // Wire shape: a command may carry no description (
            // `changelog` on the live probe) — ACP requires one.
            serde_json::json!({ "name": "changelog" }),
        ]);
        // Gate the catalog fetch: the newSession response must arrive while
        // the push is still blocked — proving the response is not gated on it.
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
                // Release the fetch; the push then completes.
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
        // Full replacement shape: every command (wire order) + the compact
        // builtin, name+description; `input` omitted (opencode has no input
        // schema).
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
                // Wave 6b: empty catalog → the modes payload is omitted (no
                // picker); the load/resume must still succeed and push.
                assert!(
                    resume.modes.is_none(),
                    "empty catalog omits the modes payload"
                );
                // Both pushes are spawned after their responses — wait for both.
                wait_for(&collected, |n| commands_pushes(n).len() >= 2).await;
                Ok(())
            },
        )
        .await;
        outcome.expect("client run ok");
        let notifications = collected.lock().expect("collected lock");
        let pushes = commands_pushes(&notifications);
        assert_eq!(pushes.len(), 2, "load and resume each push once");
        // Each push is targeted at its own lifecycle session.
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

    /// Release 0.9.0: skills join the push as bare-id commands; a skill id
    /// colliding with a listed command or the `/compact` builtin is dropped
    /// (official-adapter parity), and both fetches run cwd-scoped.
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
            // Wire shape: description is OPTIONAL (Skill.Info) — the display
            // name is the ACP description fallback.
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
        // review (command) → compact (builtin) → git-release → no-desc; the
        // colliding skill and the compact-named skill are dropped. No input
        // on any entry.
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
        // Both catalogs were fetched with the session cwd (deepObject
        // location filter, official `command.list`/`skill.list` parity).
        assert_eq!(
            backend.recorded_listed_directories(),
            vec![
                ("command".to_string(), test_cwd()),
                ("skill".to_string(), test_cwd()),
            ]
        );
    }

    /// Release 0.9.0: `skill.updated` / `command.updated` events reload the
    /// catalogs and republish ONLY when the built list differs. Scoped by
    /// the envelope location; a non-matching directory reloads everything
    /// (the server may normalize the path).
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
                // The server-wide listener must be subscribed before an event is
                // pushed (the broadcast has no replay).
                wait_for_listener(&backend).await;

                // A skill change → one republish with the new list.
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

                // An UNCHANGED catalog (same content, re-set) → the reload runs
                // but no push goes out. The deterministic gate is the fetch
                // count: it grows to 6 (two kinds × three reloads) while the
                // push count stays at 2.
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
        // The live fixture value (session-create.json time.updated).
        assert_eq!(
            epoch_ms_to_iso(1_791_023_018_226),
            Some("2026-10-03T10:23:38Z".into())
        );
        // Sub-second precision is truncated (the schema wants seconds).
        assert_eq!(
            epoch_ms_to_iso(1_791_023_018_226 + 999),
            Some("2026-10-03T10:23:39Z".into())
        );
        // Leap day, pre-epoch, and epoch boundaries.
        assert_eq!(
            epoch_ms_to_iso(951_782_400_000),
            Some("2000-02-29T00:00:00Z".into())
        );
        assert_eq!(epoch_ms_to_iso(-1), Some("1969-12-31T23:59:59Z".into()));
    }

    // ======================= Wave 6b: modes =======================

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

    // ============ Release 0.3.0: config options helpers ============

    /// `initialize` declaring `clientCapabilities.session.configOptions` —
    /// exactly what Zed sends (the config-options capability gate).
    fn init_with_config_options() -> InitializeRequest {
        InitializeRequest::new(ProtocolVersion::V1).client_capabilities(
            ClientCapabilities::new().session(
                ClientSessionCapabilities::new()
                    .config_options(SessionConfigOptionsCapabilities::new()),
            ),
        )
    }

    /// The canned model catalog used across the config-options tests: two
    /// providers, one model without a display name (falls back to id).
    /// Release 0.8.4: the GLM entry carries a context limit (usage size).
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
            // subagents must not surface as modes…
            wire_agent("explorer", "subagent", false, None),
            wire_agent("fixer", "subagent", false, None),
            // …nor hidden internals…
            wire_agent("compaction", "primary", true, None),
            wire_agent("title", "primary", true, None),
            // …but `all` counts as a mode.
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
                // 2.0.21 default agent.
                assert_eq!(modes.current_mode_id.0.as_ref(), "orchestrator");
                // Filtered: primary/all + !hidden, wire order preserved.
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
                // Unknown session → invalid_params, no wire call.
                let err = cx
                    .send_request(acp::SetSessionModeRequest::new("ses_unknown", "build"))
                    .block_task()
                    .await
                    .expect_err("unknown session must be rejected");
                assert_eq!(err.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
                // Known session → empty response.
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
                // Turn 1: a REMOTE switch to build (agent differs from the
                // tracked default) → one current_mode_update.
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
                // Turn 2: the own-switch echo (same agent) → suppressed.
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
                // Turn 1: the server runs `build` although the tracked mode is
                // the default (config default agent) → self-heal update.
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
                // Turn 2: still build → the tracked value matches, no update.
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
        // A stock catalog so the modes payload is present (the current mode
        // assertions below are about the last-assistant-agent rule, not
        // about the empty-catalog omitted-payload path).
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
                // Load: the LAST assistant message's agent.
                let load = cx
                    .send_request(LoadSessionRequest::new("ses_mock_1", fixture_cwd()))
                    .block_task()
                    .await?;
                let modes = load.modes.expect("load carries the mode state");
                assert_eq!(modes.current_mode_id.0.as_ref(), "build");
                // Resume: same rule (fresh message fetch — the load consumed the
                // mock store, so set it again; newest assistant wins).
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
                // No assistant messages at all → default.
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
        // First visible primary in wire order wins (no hardcoded name).
        let agents = vec![
            wire_agent("build", "primary", false, None),
            wire_agent("orchestrator", "primary", false, None),
        ];
        assert_eq!(default_mode_id(&agents).as_deref(), Some("build"));
        // Hidden primaries never win.
        let agents = vec![
            wire_agent("compaction", "primary", true, None),
            wire_agent("build", "primary", false, None),
        ];
        assert_eq!(default_mode_id(&agents).as_deref(), Some("build"));
        // No primary at all → the first mode-eligible agent (`all`).
        let agents = vec![
            wire_agent("dreamer-x", "all", false, None),
            wire_agent("build", "all", false, None),
        ];
        assert_eq!(default_mode_id(&agents).as_deref(), Some("dreamer-x"));
        // Nothing eligible → None (callers omit the modes payload).
        let agents = vec![
            wire_agent("explorer", "subagent", false, None),
            wire_agent("compaction", "primary", true, None),
        ];
        assert_eq!(default_mode_id(&agents), None);
    }

    #[tokio::test]
    async fn new_session_derives_default_from_catalog_without_orchestrator() {
        // The user's server: no "orchestrator" agent, "build" is the first
        // visible primary → newSession must not hardcode "orchestrator".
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
                // Empty catalog (no set_agents) → no modes payload at all.
                let ns = cx
                    .send_request(NewSessionRequest::new(test_cwd()))
                    .block_task()
                    .await?;
                assert!(ns.modes.is_none(), "empty catalog omits the modes payload");
                // A failing agents fetch degrades the same way (warn + omit).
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
        // No "orchestrator" in the catalog: the derived default is "build".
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
                // No assistant messages → the derived default, not "orchestrator".
                let load = cx
                    .send_request(LoadSessionRequest::new("ses_mock_1", fixture_cwd()))
                    .block_task()
                    .await?;
                let modes = load.modes.expect("load carries the mode state");
                assert_eq!(modes.current_mode_id.0.as_ref(), "build");
                // Resume follows the same rule.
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

    // ================ Release 0.3.0: config options ================

    #[tokio::test]
    async fn new_session_config_options_both_pickers_capability_gated() {
        // Capability NOT declared → no config_options in the lifecycle
        // response (the modes payload keeps working for other clients).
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

        // Capability declared (Zed) → both pickers, real current values.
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

                // Agent option: category Mode, ungrouped visible agents, current
                // = the derived default (first visible primary).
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

                // Model option: category Model, grouped by provider (first-seen
                // order), value scheme <provider>/<model>, display name falls
                // back to modelID then id. newSession model is UNKNOWN →
                // current "__default__" with Default PREPENDED to the first
                // group.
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
        // Model catalog unavailable (fetch failed/absent) → agent option
        // only.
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

        // Agents fetch failed → model option only (Default listed: unknown
        // current model).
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

        // Both unavailable → no config_options field at all.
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
                // Unknown session → invalid_params, no wire call.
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
                // "astra/GLM-5.3-astra" → set_model wire; the response carries the
                // full state with the concrete current model and NO Default
                // option anymore (once concrete, Default is not listed).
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
        // The handler pushes the full state (all options).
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
                // The session model is unknown before its first turn → no effort
                // option, because no variant list can be derived yet.
                assert!(
                    ns.config_options
                        .expect("config options present")
                        .iter()
                        .all(|option| option.id.0.as_ref() != "reasoning_effort"),
                    "unknown model must not expose an effort option"
                );
                // The handler also rejects an effort switch while the model is
                // still unknown.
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

                // Selecting GLM surfaces exactly that model's variants.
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

                // Selecting an effort re-sends the SAME model with the variant.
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

                // A variant the current model does not offer is rejected.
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

                // Default clears the variant.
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

                // Re-select high, then switch models: a shared variant is kept...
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

                // A target model with a different non-empty variant set resets
                // the effort to the provider default.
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

                // ...and a model with no variants drops the option entirely.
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

                // A remote client selects the model with an effort variant.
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

                // Changing ONLY the variant (same provider/model) must also update
                // the tracked model and push the option.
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
                // "__default__" → success no-op (no set-model wire), current
                // state echoed (Default still listed while unknown).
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
                // Unmatched value (stale Zed-persisted default) → invalid-params
                // error, but the current state is still pushed (self-corrects).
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
                // Malformed value (no '/') → same reject path.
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
                // Unknown config id → invalid_params.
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
        // The tracked model stayed UNKNOWN → Default still listed.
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
                // Turn 1: step.started carries a model different from the
                // tracked UNKNOWN → self-heal push (agent matches the tracked
                // default, so no mode noise).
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
                // Turn 2: same model again → no change, no push (echo suppressed).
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
                // Turn 3: `session.model.selected` remote switch → one push with
                // the new current value, Default gone again (concrete model).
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
        // Turn 1 push: concrete model tracked from the step, Default listed
        // no more.
        let model = option_by_id(&pushes[0].config_options, "model");
        assert_eq!(
            as_select(model).current_value.0.as_ref(),
            "astra/GLM-5.3-astra"
        );
        let groups = grouped(as_select(model));
        assert_ne!(groups[0].options[0].value.0.as_ref(), "__default__");
        // Turn 3 push: the remote model won.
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
        // The session record is authoritative (includes post-switch state):
        // agent build (not the derived default orchestrator) + a model.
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
        // get_session unconfigured → mock failure; the fallback chain is the
        // last assistant message's agent + model.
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
                // The last assistant agent drifted out of the visible list: the
                // agent option is omitted (never an unmatched current value).
                assert!(
                    !options.iter().any(|o| o.id.0.as_ref() == "agent"),
                    "drifted current agent must omit the agent option"
                );
                // No model in the messages at all → UNKNOWN → __default__ +
                // Default option.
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

    // ================= Release 0.3.1: prompt block mapping =================

    /// Canned turn completion so a prompt send resolves (the events are
    /// buffered before the prompt call; the loop consumes them).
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
                // (a) THE bug: Zed @-mention — ResourceLink with explicit
                // name + mime.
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
                // Empty name + no mime → basename(uri) + "text/plain".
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
                // (b) base64 data → `data:<mime>;base64,<data>` entry; the
                // filename falls back to the uri basename.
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

        // uri-only image with a supported scheme (http) → the uri verbatim.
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

        // Unsupported uri scheme (ftp) → dropped, still a clean turn with
        // empty text AND no files → the both-empty guard rejects it (this is
        // the emptiness guard, not a per-block error: nothing at all would
        // be sent).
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
                // (c) text + link → text appended AND a files entry.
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
                // (d) file-only mention: EMPTY text is legitimate with files.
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
                // (e) both surfaces empty → still invalid params (also for
                // whitespace-only text).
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
                // (f) audio has no official mapping: dropped, the turn survives.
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
        // Zed encodes a mention's line/range ONLY in the fragment.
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
        // A bare digit fragment stays accepted; junk carries no line.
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
                // (g) text file:// resource → `[path] content` appended.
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

        // Line fragment → `[path:line]`.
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
                        // Zed's real range shape (start:end, optional ?column).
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

        // data: text resource → files entry; blob file:// resource → files
        // entry (mime defaults).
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

    // ============ Release 0.8.5: form → elicitation bridging ============

    /// One `question`-tool `form.created` event (wire shape from the
    /// synthetic fixture): a string+options+custom field and a multiselect,
    /// with the tool-call source in metadata.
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

    /// `initialize` declaring `clientCapabilities.elicitation.form` — what
    /// a form-capable client sends.
    fn init_with_form_elicitation() -> InitializeRequest {
        InitializeRequest::new(ProtocolVersion::V1).client_capabilities(
            ClientCapabilities::new().elicitation(
                acp::ElicitationCapabilities::new().form(acp::ElicitationFormCapabilities::new()),
            ),
        )
    }

    /// What the client should answer to each incoming `CreateElicitation`.
    #[derive(Clone)]
    enum ElicitReply {
        /// Respond `accept` with this content map.
        Accept(std::collections::BTreeMap<String, acp::ElicitationContentValue>),
        /// Respond `decline` (also covers cancel/unknown actions).
        Decline,
        /// Handler failure — simulates a dead/dismissed client request.
        HandlerError,
    }

    /// The full form → elicitation → reply flow: the event arrives mid-turn,
    /// the client gets an `elicitation/create` with the translated schema
    /// and session/toolCall ids, and the accepted answer reaches the form
    /// reply endpoint.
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

                    // The question tool's call streams, then the form it
                    // raised, then the turn ends.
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

        // The requested shape: form mode, session-scoped, toolCallId rides
        // BECAUSE the call was already projected, message = form title.
        // (Captured BEFORE the reply wait — the guard must not cross an
        // await; the reply assertions below re-take the lock.)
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

        // The accepted answer reached the form reply endpoint, with the
        // free-text custom appended to the multiselect.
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

    /// Decline, cancel, invalid content and client failure all cancel the
    /// form (official `answer(...) ?? "cancel"` + the race-cancel rule).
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

    /// Without the `elicitation.form` capability (or with an unrepresentable
    /// form), the form is cancelled outright — the asker never hangs.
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
                        // No capability → the bridge must never ask; answering
                        // with an error makes the bridge cancel the form.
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
                    // NO form elicitation capability in initialize.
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

    /// Release 0.8.5: the permission request's tool call carries diff
    /// previews built from the ask's `metadata.files` (via the existing
    /// diff chain — no disk reads), the official kind, and
    /// `permissionLocations` parity: preview paths (deduped) win, then
    /// tool_locations, then resources minus "*".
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
                    // Ask 1: write with metadata.files → diff preview + edit
                    // kind + preview-path locations.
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
                    // Ask 2: an unknown action with a "*"-led resource list —
                    // no previews, no tool_locations → resources minus "*".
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
        // Ask 1: kind = Edit (official), content = the diff preview, and
        // locations = the deduped preview path (permissionLocations first
        // tier — the cwd no longer overrides it).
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
        // Ask 2: no previews, unknown tool → resources minus "*".
        let tc = &requests[1].tool_call;
        assert!(tc.fields.content.is_none());
        let locs = tc.fields.locations.as_ref().expect("locations");
        assert_eq!(locs.len(), 1);
        assert_eq!(locs[0].path.to_string_lossy(), "echo hi");
    }

    // ============ Release 0.8.5: shell terminal + slash commands ============

    /// The full shell terminal flow: the bash declaration mounts the
    /// display-only terminal (terminal_info meta + terminal content), the
    /// running title is the command, the progress-revealed shell streams
    /// terminal_output chunks (poller, 1s cadence) BEFORE the completed
    /// update, and the completed update carries terminal_exit from
    /// metadata.exit.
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
        // 1. The declaration mounts the terminal (info meta + content).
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

        // 2. The running update's title is the command (terminal header).
        assert!(notifications.iter().any(|n| matches!(
            &n.update,
            acp::SessionUpdate::ToolCallUpdate(u)
                if u.tool_call_id.0.as_ref() == "call_s1"
                    && u.fields.title.as_deref() == Some("echo hi")
        )));

        // 3. Output chunks streamed from the poller (the mock's shell page),
        //    and they PRECEDE the completed update.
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
        // The chunk carries the SAME terminal id.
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

        // 4. The completed update carries the exit meta.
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
        // The poller actually called the shell endpoint.
        assert_eq!(backend.recorded_shell_outputs(), vec!["sh_9".to_string()]);
    }

    /// Release 0.8.6 (default-off gate): a service WITHOUT
    /// `--shell-terminal` never mounts the card and never polls — the
    /// shell's declaration stays plain, recorded_shell_outputs stays
    /// empty (the mock would happily serve pages).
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
                // A progress event with a shellID would spawn the poller
                // under the flag — without it, nothing starts.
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

        // No poller ever ran.
        assert!(
            backend.recorded_shell_outputs().is_empty(),
            "no shell output polling without the flag"
        );
        // The declaration stayed plain: no terminal_info, no terminal part.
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

    /// Release 0.8.5: slash-command routing — official `detectSlashCommand`
    /// + catalog: /compact → session.compact; catalog name → session.command
    /// (args detached); anything else prompts normally. Commands share the
    /// normal turn wait (execution events gate the response).
    #[tokio::test]
    async fn slash_commands_route_compact_command_and_prompt() {
        // The mock's canned command catalog: one registered command.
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

                // 1. /compact: no execution turn on the wire — compaction events
                //    plus the closing execution.succeeded gate the response like
                //    any turn.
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

                // 2. Catalog hit: /mycmd with args. The command ALSO runs a
                //    real turn (execution events stream like a prompt).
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

                // 3. Catalog miss: a normal prompt, text untouched.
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

        // Routing recorded on the backend.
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
        // The miss fell through to the normal prompt with the text verbatim.
        let prompts = backend.recorded_prompt_bodies();
        assert_eq!(prompts.len(), 1);
        assert_eq!(prompts[0].1, "/nope just text");
    }

    /// Release 0.9.0: `/skill args` attaches the skill over a NORMAL prompt
    /// with the text verbatim (official parity: "as an @skill mention does
    /// elsewhere"); a slash name that collides with a command routes to the
    /// command API (the same winner the push advertises).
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
            // Collides with the command — the command wins the route too.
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

                // 1. Skill route: the skill runs a real turn (execution
                //    events stream like any prompt).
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
                // The skill route is a PROMPT — nothing on the command wire.
                assert!(backend.recorded_command_calls().is_empty());

                // 2. Collision route: /mycmd is a command, not the skill.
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

        // The skill route: text verbatim, skill attached.
        let prompts = backend.recorded_prompt_bodies();
        assert_eq!(prompts.len(), 1);
        assert_eq!(prompts[0].1, "/git-release   summarize");
        assert_eq!(
            backend.recorded_prompt_skills(),
            vec![vec!["git-release".to_string()]]
        );

        // The collision: the command API ran with the args.
        let commands = backend.recorded_command_calls();
        assert_eq!(commands.len(), 1);
        assert_eq!(commands[0].1, "mycmd");
        assert_eq!(commands[0].2, "arg");

        // Both routing fetches ran cwd-scoped (plus the lifecycle push's two).
        let listed = backend.recorded_listed_directories();
        assert!(listed.contains(&("skill".to_string(), test_cwd())));
        assert!(listed.contains(&("command".to_string(), test_cwd())));
    }

    /// The official `detectSlashCommand` port: trim, leading "/", first
    /// whitespace token as the name, rest rejoined+trimmed as args.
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

    /// Release 0.9.0: the advertised list merges commands and skills —
    /// bare skill ids, description fallbacks, collision drops.
    #[test]
    fn build_available_commands_merges_skills_with_collisions_dropped() {
        let commands = vec![
            serde_json::json!({ "name": "review", "description": "review changes" }),
            // Wire shape: a command may carry no description.
            serde_json::json!({ "name": "changelog" }),
        ];
        let skills = vec![
            serde_json::json!({
                "id": "review",
                "name": "Review",
                "description": "collides with the command"
            }),
            serde_json::json!({
                "id": "git-release",
                "name": "Git Release",
                "description": "prepare a release"
            }),
            serde_json::json!({ "id": "compact", "name": "Compact" }),
            serde_json::json!({ "id": "no-desc", "name": "No Desc" }),
            serde_json::json!({ "id": "no-name" }),
        ];
        let built = build_available_commands(&commands, &skills);
        let pairs: Vec<(String, String)> = built
            .iter()
            .map(|c| (c.name.to_string(), c.description.to_string()))
            .collect();
        assert_eq!(
            pairs,
            vec![
                ("review".to_string(), "review changes".to_string()),
                ("changelog".to_string(), String::new()),
                // The builtin rides between commands and skills.
                ("compact".to_string(), "Compact the session".to_string()),
                ("git-release".to_string(), "prepare a release".to_string()),
                ("no-desc".to_string(), "No Desc".to_string()),
                // No display name either → the id itself.
                ("no-name".to_string(), "no-name".to_string()),
            ]
        );
        assert!(built.iter().all(|c| c.input.is_none()));
    }

    /// Release 0.9.0: the reload serialization guard — a burst of catalog
    /// events collapses into sequential fresh fetches, so the LAST pushed
    /// list is always the CURRENT one. Reload A blocks on the gate (it
    /// cloned the OLD catalog at call entry); reload B queues on the
    /// session's permit; after release A's stale-but-unchanged list is
    /// change-gated away and B pushes the fresh one. Without the permit the
    /// order would invert and the stale list would win.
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

                // Reload A starts and blocks INSIDE its list_commands call (the
                // gate fires after the canned value was cloned).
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

                // The catalog changes NOW; reload B arrives while A still holds
                // the session's permit.
                backend.set_commands(vec![
                    serde_json::json!({ "name": "review", "description": "review changes" }),
                    serde_json::json!({ "name": "newcmd", "description": "added later" }),
                ]);
                backend.remote_push(dto::SessionEvent::CatalogUpdated(dto::CatalogUpdated {
                    kind: "command.updated".to_string(),
                    location: None,
                }));

                // Release A: its stale clone equals the pushed list (change gate
                // skips it), then B fetches fresh and pushes `newcmd`.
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

    /// Release 0.8.5 (registry fix): the shared terminal registry holds
    /// ONE entry per call id — the map entry decides, re-registration just
    /// returns the same Arc (the drop guard must not double-stop).
    #[test]
    fn terminal_registry_keeps_one_stream_per_call_id() {
        let registry = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut state = updates::MappingState::new().with_terminal_registry(Arc::clone(&registry));
        let a = state.terminal_stream("call_1", "term_call_1".into());
        let b = state.terminal_stream("call_1", "term_call_1".into());
        assert!(Arc::ptr_eq(&a, &b), "same call id → the same stream Arc");
        assert_eq!(
            registry.lock().expect("registry lock").len(),
            1,
            "re-registration must not duplicate the registry entry"
        );
        let c = state.terminal_stream("call_2", "term_call_2".into());
        assert_eq!(registry.lock().expect("registry lock").len(), 2);
        assert!(
            !Arc::ptr_eq(&a, &c),
            "a different call id → a different stream"
        );
    }

    /// Release 0.8.5 (registry fix): dropping the guard stops EVERY stream
    /// the registry saw — including streams registered after the guard was
    /// constructed, which the old map snapshot could never reach.
    #[test]
    fn terminal_guard_stops_every_registered_stream_on_drop() {
        let registry = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut state = updates::MappingState::new().with_terminal_registry(Arc::clone(&registry));
        // Register BEFORE and AFTER the guard construction (the poller
        // registers on the first progress event, well after turn start).
        let early = state.terminal_stream("call_1", "term_call_1".into());
        let guard = TerminalStopGuard(Arc::clone(&registry));
        let late = state.terminal_stream("call_2", "term_call_2".into());
        assert!(!early.stop.load(Ordering::SeqCst));
        assert!(!late.stop.load(Ordering::SeqCst));
        drop(guard);
        assert!(
            early.stop.load(Ordering::SeqCst),
            "pre-guard stream stopped"
        );
        assert!(
            late.stop.load(Ordering::SeqCst),
            "post-guard stream stopped too"
        );
    }

    // ============ Release 0.5.0: background remote-turn listener ============

    /// A full remote (other-frontend) turn driven through the mock's
    /// server-wide bus: the user message surfaces as a user chunk, text as
    /// agent chunks, the tool call is declared BEFORE its first update, and
    /// the terminal event closes the turn.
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
                // Release 0.8.4: the usage mapping needs the model catalog (for
                // the context size) — declare the config-options capability AND
                // seed the mock's catalog so the limit lookup succeeds.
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
                // Wait until the listener's server-wide subscription is live
                // before pushing (broadcast events before subscribe are lost).
                wait_for_listener(&backend).await;

                // The remote frontend's prompt text (session.inbox.enqueued).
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
                // Release 0.8.4: make the remote session's model KNOWN so the
                // config-options refresh caches its context limit (the usage
                // update below is gated on it).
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
                // Release 0.8.6: usage.updated is CUMULATIVE — `used`
                // comes from the LAST STEP's own tokens (this step: 7+3).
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
                // Wait for the LAST projected notification (the usage update
                // precedes the terminal event in stream order): everything
                // before it has been processed and pushed in order.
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
        // The remote user message: exactly one user chunk, its text + the
        // inbox id as the message id.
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
        // Agent text chunk.
        assert!(notifications.iter().any(|n| matches!(
            &n.update,
            acp::SessionUpdate::AgentMessageChunk(c)
                if matches!(&c.content, acp::ContentBlock::Text(t) if t.text == "remote reply")
        )));
        // Tool: declaration BEFORE the first update (the v0.3.2 invariant),
        // then in-progress and completed updates.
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
        // Usage summary (Release 0.8.4: gated on the known model limit —
        // the size now rides the update).
        assert!(notifications.iter().any(|n| matches!(
            &n.update,
            acp::SessionUpdate::UsageUpdate(u) if u.used == 10 && u.size == 500_000
        )));
    }

    /// Release 0.7.2: a REMOTE prompt with @-attachments — the server
    /// FORWARDS the prompt's `files` in the inbox payload (live-verified
    /// 2026-10-03) — projects the text chunk AND one ResourceLink chunk per
    /// usable file (same inbox id → Zed merges both into one user message).
    /// Files without a usable uri project nothing.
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
                                // Degenerate: no source at all → no link chunk.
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
        // Text first, then the link — deterministic order.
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

    /// While a LOCAL turn is in flight on a session, the background
    /// listener drops that session's server-wide events (the per-turn loop
    /// already delivers them) — no double push. After the turn, the
    /// listener is alive again and projects fresh events.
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

            // Start a LOCAL turn; its events ride the per-turn bus.
            let pending = cx.send_request(PromptRequest::new(
                sid.clone(),
                vec![ContentBlock::Text(TextContent::new("local prompt"))],
            ));
            // Wait until the turn loop recorded the prompt: the in-turn
            // flag is set before the prompt POST, so this is the guarantee
            // that the local turn is in flight.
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
            // The local turn's own events (turn bus) + terminal.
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
        // The LOCAL turn streamed exactly its own text once.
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

    /// Release 0.6.0: a LOCAL turn on the parent with a child in flight —
    /// the turn loop projects the child (native child-id notifications + the
    /// announce on the parent card), while the LISTENER drops the child
    /// events it also receives on the server-wide stream (the parent's
    /// in-turn gate). No double projection.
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

                // Start a LOCAL turn; wait until the in-turn flag is set.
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
                // A child session created while the parent turn is in flight +
                // its events — pushed on the REMOTE bus (a second frontend's
                // turn, or the server broadcast): the listener must drop them.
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
                // The LOCAL turn's own child (turn bus): the loop projects it.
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
        // The child's tool call projects EXACTLY ONCE (the turn loop's
        // child-id notifications), with the plain call id — never twice.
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
        // The REMOTE child's call never appears (dropped by the in-turn gate).
        assert!(
            notifications.iter().all(|n| !matches!(
                &n.update,
                acp::SessionUpdate::ToolCallUpdate(u)
                    if u.tool_call_id.0.as_ref() == "call_remote_child"
            )),
            "no listener projection of child events during the local turn"
        );
    }

    /// Release 0.6.0: child events with NO local turn in flight — the
    /// listener routes them to the child's OWN session id and drives the
    /// parent's task card (a remote TUI turn's subagent becomes visible,
    /// plus the completion meta on the remote spawner call).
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
                // Release 0.9.0: exercise the background/remote path with the
                // subagents capability enabled (the real Zed v1 client).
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

                // A remote turn on the REGISTERED parent: the spawner call, the
                // child's session.created, the child's traffic, the spawner's
                // success, the parent's terminal.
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
                // Wait for the last event's projection (the parent's terminal
                // closes the projector; everything before it is processed).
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
        // Release 0.7.1: the pairing landed before any input event, so the
        // announce DECLARES the card itself — the fallback title (the tool
        // name — no input/description is on hand) on a Pending declaration.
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
        // The announce rode the parent's stream BEFORE any child traffic.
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
        // Release 0.9.0: the background path announces the child SESSION
        // before the card meta and before any child traffic, then reports
        // its idle state when the spawner completes.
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
        // Child content is addressed to the CHILD id with plain tool ids.
        assert!(notifications.iter().any(|n| {
            n.session_id.0.as_ref() == "ses_child_1"
                && matches!(&n.update, acp::SessionUpdate::ToolCallUpdate(u) if u.tool_call_id.0.as_ref() == "call_c1")
        }));
        assert!(notifications.iter().any(|n| {
            n.session_id.0.as_ref() == "ses_child_1"
                && matches!(&n.update, acp::SessionUpdate::UserMessageChunk(c)
                    if matches!(&c.content, acp::ContentBlock::Text(t) if t.text == "remote child prompt"))
        }));
        // The completion meta closed the slice on the parent's spawner
        // call: entries = prompt + tool = 2.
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

    /// Release 0.6.0: a BACKGROUND subagent outliving the parent turn — the
    /// local turn ends (parent execution.succeeded) while the child is
    /// still working; the LISTENER then projects the child's later events
    /// to its own session id (the v0.5.0 gap: they used to vanish).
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

            // The LOCAL turn: spawner call + child created + child start,
            // then the parent turn ends BEFORE the child finishes.
            backend.push(dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                base: dto::ToolRef {
                    sessionID: "ses_mock_1".into(),
                    assistantMessageID: "msg_p".into(),
                    id: "call_task_1".into(),
                },
                name: "subagent".into(),
            }));
            backend.push(child_created("ses_mock_1"));
            // The server broadcasts `session.created` to every subscriber —
            // the listener learns the child from its own copy (the mock's
            // turn bus and remote bus are separate by design).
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
            // The child keeps working AFTER the parent turn: a text delta
            // + a tool call + its completion. Now the LISTENER routes them
            // (the parent has no local turn any more).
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
            // The spawner call eventually completes (background job done) —
            // the listener attaches the closing meta.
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
        // The child's post-turn events reached the client (child id).
        assert!(notifications.iter().any(|n| {
            n.session_id.0.as_ref() == "ses_child_1"
                && matches!(&n.update, acp::SessionUpdate::AgentMessageChunk(c)
                    if matches!(&c.content, acp::ContentBlock::Text(t) if t.text == "still working"))
        }));
        assert!(notifications.iter().any(|n| {
            n.session_id.0.as_ref() == "ses_child_1"
                && matches!(&n.update, acp::SessionUpdate::ToolCallUpdate(u) if u.tool_call_id.0.as_ref() == "call_c2")
        }));
        // The closing meta on the spawner call: the full slice (entries
        // include the post-turn child traffic: 1 tool + 1 tool = 2 tools
        // + the text message = 3).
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
        // call_c1 + text message + call_c2 = 3 entries.
        assert_eq!(info["message_end_index"], serde_json::json!(2));
    }

    /// The session-scoped projector is cleared at the turn's terminal
    /// event: the NEXT remote turn re-declares its tool calls (a fresh
    /// declaration set, never deduped against the previous turn).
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
            // Two remote turns, deliberately reusing the SAME call id: a
            // surviving projector would suppress the second declaration.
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
            // Wait for BOTH declarations (the second proves the projector
            // was cleared at the first turn's terminal event).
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

    /// A REMOTE model switch drives the tracked model and pushes the full
    /// config-options state (capability-gated: without the client's
    /// configOptions declaration, no push).
    #[tokio::test]
    async fn background_remote_model_switch_pushes_config_options_gated() {
        // ---- capability declared: the push fires ----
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

        // ---- no capability: the tracked model updates, no push ----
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
                // Echo suppression must NOT fire a push either: push the same
                // switch again after a beat (the tracked value is unchanged).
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

    /// Events for sessions this connection never registered are ignored.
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

    /// The listener's server-wide subscription is opened when the
    /// connection starts and torn down with it (no leak).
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
        // The client connection ended (run_client aborted the serve task):
        // the listener task is dropped with it, so its subscription must go.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while backend.remote_subscription_count() > 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "listener subscription did not terminate with the connection"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    /// Wait until the background listener's server-wide subscription is
    /// live (its mock stream is created inside `event_stream_global`, which
    /// the listener calls at serve start and keeps for the connection).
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
