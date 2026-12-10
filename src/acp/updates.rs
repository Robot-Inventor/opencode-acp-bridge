//! Word of caution on the wire: opencode's `session.*` events do NOT carry
//! ACP-style part IDs, only `{assistantMessageID, ordinal}`. ACP chunks need a
//! `messageId` — the official adapter emits `${assistantMessageID}:reasoning:`
//! `<ordinal>` for thought chunks (text keeps the bare assistant message id);
//! the bridge mirrors that exactly (Release 0.8.5).

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use agent_client_protocol::v1::schema::{
    CompactionStatus, CompactionSummaryChunk, CompactionUpdate, ContentBlock, ContentChunk, Cost,
    ErrorStopReason, IdleStateUpdate, IdleStopReason, ImageContent, MessageId, RunningStateUpdate,
    SessionInfoUpdate, SessionUpdate, StateUpdate, SubagentUpdate, Terminal, TerminalId,
    TextContent, ToolCall, ToolCallContent, ToolCallLocation, ToolCallStatus, ToolCallUpdate,
    ToolCallUpdateFields, ToolKind, UsageUpdate,
};
use tokio::sync::oneshot;

use crate::dto::{self, ToolContent, ToolMetadata};

use super::diff;

/// Per-session bookkeeping for the event → update mapping.
///
/// The only cross-event state the wire forces on us: opencode tool call ids
/// (`call_*`) carry no display title after `input.started`, so the name seen
/// there is indexed for later update stages. Everything else (message ids,
/// ordinals) is carried inside each event payload.
#[derive(Debug, Default)]
pub struct MappingState {
    tool_titles: HashMap<String, String>,
    pub(crate) tool_inputs: HashMap<String, serde_json::Value>,
    open_tools: HashSet<String>,
    /// ToolCallIds already DECLARED to the client as an initial `ToolCall`
    /// (Release 0.3.2). ACP requires the declaration before any
    /// `ToolCallUpdate` — Zed otherwise renders a "Tool call not found"
    /// placeholder card. Filled on the FIRST emission for each id; keyed by
    /// the FINAL (namespaced) id like `open_tools`, so child projections
    /// declare their own calls.
    introduced_tools: HashSet<String>,
    retry: Option<serde_json::Value>,
    no_aft: bool,
    pub cwd: String,
    pub context_limit: Option<u64>,
    pub terminal_streams: HashMap<String, Arc<TerminalStream>>,
    pub terminal_registry: Arc<std::sync::Mutex<Vec<Arc<TerminalStream>>>>,
    shell_terminal: bool,
    pub last_step_used: Option<u64>,
    /// Issue #3: whether the client advertised the ACP v1 `session.compaction`
    /// capability in its initialize request. Gates the NATIVE
    /// `compaction_update` / `compaction_summary_chunk` updates — without it
    /// the compaction events keep the legacy `_meta["opencode/compaction"]`
    /// marker (the official adapter's fallback; ACP forbids the native
    /// updates to a client that did not advertise). Child sessions always
    /// keep the marker (official parity — see `to_child_updates`).
    compaction_supported: bool,
    pub(super) open_compaction: Arc<Mutex<Option<String>>>,
}

#[derive(Debug, Default)]
pub struct TerminalStream {
    pub terminal_id: String,
    pub stop: AtomicBool,
    pub streamed: AtomicBool,
    drained_rx: Mutex<Option<oneshot::Receiver<()>>>,
}

impl TerminalStream {
    pub fn take_drained(&self) -> Option<oneshot::Receiver<()>> {
        self.drained_rx.lock().expect("drained lock").take()
    }

    pub fn set_drained(&self, rx: oneshot::Receiver<()>) {
        *self.drained_rx.lock().expect("drained lock") = Some(rx);
    }
}

impl MappingState {
    pub fn knows_tool(&self, id: &str) -> bool {
        self.tool_titles.contains_key(id)
    }

    pub fn tool_name(&self, id: &str) -> Option<&str> {
        self.tool_titles.get(id).map(String::as_str)
    }

    pub fn with_terminal_registry(
        mut self,
        registry: Arc<std::sync::Mutex<Vec<Arc<TerminalStream>>>>,
    ) -> Self {
        self.terminal_registry = registry;
        self
    }

    pub fn terminal_stream(&mut self, call_id: &str, terminal_id: String) -> Arc<TerminalStream> {
        let registry = Arc::clone(&self.terminal_registry);
        self.terminal_streams
            .entry(call_id.to_string())
            .or_insert_with(|| {
                let stream = Arc::new(TerminalStream {
                    terminal_id,
                    stop: AtomicBool::new(false),
                    streamed: AtomicBool::new(false),
                    drained_rx: Mutex::new(None),
                });
                registry
                    .lock()
                    .expect("terminal registry lock")
                    .push(Arc::clone(&stream));
                stream
            })
            .clone()
    }

    pub fn stop_terminal(&self, call_id: &str) -> bool {
        match self.terminal_streams.get(call_id) {
            Some(stream) => {
                stream.stop.store(true, Ordering::SeqCst);
                true
            }
            None => false,
        }
    }

    pub fn remove_terminal(&mut self, call_id: &str) {
        self.terminal_streams.remove(call_id);
    }

    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_no_aft(mut self, no_aft: bool) -> Self {
        self.no_aft = no_aft;
        self
    }

    pub fn with_cwd(mut self, cwd: impl Into<String>) -> Self {
        self.cwd = cwd.into();
        self
    }

    pub fn with_context_limit(mut self, limit: Option<u64>) -> Self {
        self.context_limit = limit;
        self
    }

    pub fn with_shell_terminal(mut self, shell_terminal: bool) -> Self {
        self.shell_terminal = shell_terminal;
        self
    }

    pub fn with_compaction(mut self, compaction_supported: bool) -> Self {
        self.compaction_supported = compaction_supported;
        self
    }

    fn open_compaction_id(&self, wire_id: Option<&String>) -> String {
        let mut open = self.open_compaction.lock().expect("compaction lock");
        open.get_or_insert_with(|| wire_id.cloned().unwrap_or_else(Self::new_compaction_id))
            .clone()
    }

    pub(super) fn has_open_compaction(&self) -> bool {
        self.open_compaction
            .lock()
            .expect("compaction lock")
            .is_some()
    }

    fn take_compaction_id(&self, wire_id: Option<&String>) -> (String, bool) {
        let open = self.open_compaction.lock().expect("compaction lock").take();
        let had_progress = open.is_some();
        let id = open
            .or_else(|| wire_id.cloned())
            .unwrap_or_else(Self::new_compaction_id);
        (id, had_progress)
    }

    fn new_compaction_id() -> String {
        static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        format!("cmp-{}", NEXT_ID.fetch_add(1, Ordering::Relaxed))
    }

    pub(super) fn settle_compaction(&mut self, status: CompactionStatus) -> Option<SessionUpdate> {
        let id = self
            .open_compaction
            .lock()
            .expect("compaction lock")
            .take()?;
        Some(SessionUpdate::CompactionUpdate(
            CompactionUpdate::new(id, status).summary(Vec::new()),
        ))
    }

    pub fn tool_input(&self, tool_call_id: &str) -> Option<&serde_json::Value> {
        self.tool_inputs.get(tool_call_id)
    }

    pub(crate) fn tool_title(&self, tool_call_id: &str) -> Option<&str> {
        self.tool_titles.get(tool_call_id).map(String::as_str)
    }

    pub(crate) fn is_introduced(&self, tool_call_id: &str) -> bool {
        self.introduced_tools.contains(tool_call_id)
    }

    pub(crate) fn open_tool(&mut self, id: impl Into<String>) {
        self.open_tools.insert(id.into());
    }

    pub(crate) fn close_tool(&mut self, id: &str) {
        self.open_tools.remove(id);
        self.stop_terminal(id);
    }

    pub fn abandon_open_tools(&self) -> Vec<SessionUpdate> {
        self.open_tools
            .iter()
            .map(|id| {
                tool_update(
                    id,
                    ToolCallUpdateFields::new()
                        .status(ToolCallStatus::Failed)
                        .title("Cancelled"),
                )
            })
            .collect()
    }

    /// Release 0.3.2: declare a tool call to the client on its FIRST
    /// emission — ACP requires the initial `ToolCall` before any
    /// `ToolCallUpdate` (the live path historically pushed updates only,
    /// which Zed renders as a "Tool call not found" placeholder). Returns
    /// the initial `ToolCall` update, or `None` when the id was already
    /// introduced.
    ///
    /// Release 0.8.5: `terminal` — when the call is a shell tool, the first
    /// declaration ALSO mounts the display-only terminal: `_meta.terminal_info`
    /// (snake_case, Zed reads it ONLY from the initial ToolCall) plus a
    /// `content: [{type: "terminal", terminalId}]` part (camelCase — without
    /// it the terminal never mounts and the whole update is dropped).
    pub(crate) fn introduce_tool(
        &mut self,
        id: &str,
        title: String,
        kind: ToolKind,
        status: ToolCallStatus,
        raw_input: Option<serde_json::Value>,
        terminal: Option<TerminalAttach>,
    ) -> Option<SessionUpdate> {
        if !self.introduced_tools.insert(id.to_string()) {
            return None;
        }
        if matches!(status, ToolCallStatus::Pending | ToolCallStatus::InProgress) {
            self.open_tool(id);
        }
        let mut call = ToolCall::new(id.to_string(), title)
            .kind(kind)
            .status(status);
        if let Some(name) = self.tool_name(id) {
            call = call.name(name);
        }
        if let Some(input) = raw_input {
            call = call.raw_input(input);
        }
        if let Some(term) = terminal {
            let mut info = serde_json::Map::new();
            info.insert(
                "terminal_id".into(),
                serde_json::Value::String(term.terminal_id.clone()),
            );
            info.insert("cwd".into(), serde_json::Value::String(term.cwd));
            let mut meta = serde_json::Map::new();
            meta.insert("terminal_info".into(), serde_json::Value::Object(info));
            call = call
                .meta(meta)
                .content(vec![ToolCallContent::Terminal(Terminal::new(
                    TerminalId::new(term.terminal_id),
                ))]);
        }
        Some(SessionUpdate::ToolCall(call))
    }

    pub fn retry_meta(&self) -> Option<&serde_json::Value> {
        self.retry.as_ref()
    }

    fn take_retry(&mut self) -> Option<serde_json::Value> {
        self.retry.take()
    }
}

fn usage_total(u: &dto::Usage) -> u64 {
    u.input.unwrap_or(0)
        + u.output.unwrap_or(0)
        + u.reasoning.unwrap_or(0)
        + u.cache.as_ref().map_or(0, |c| c.read.unwrap_or(0))
        + u.cache.as_ref().map_or(0, |c| c.write.unwrap_or(0))
}

pub fn to_updates(event: &dto::SessionEvent, state: &mut MappingState) -> Vec<SessionUpdate> {
    match event {
        dto::SessionEvent::TextDelta(d) => vec![SessionUpdate::AgentMessageChunk(
            ContentChunk::new(ContentBlock::Text(TextContent::new(d.delta.clone())))
                .message_id(d.base.assistantMessageID.as_str()),
        )],

        dto::SessionEvent::ReasoningDelta(d) => vec![SessionUpdate::AgentThoughtChunk(
            ContentChunk::new(ContentBlock::Text(TextContent::new(d.delta.clone()))).message_id(
                MessageId::new(format!(
                    "{}:reasoning:{}",
                    d.base.assistantMessageID,
                    d.base.ordinal.unwrap_or(0)
                )),
            ),
        )],

        dto::SessionEvent::ToolInputStarted(_)
        | dto::SessionEvent::ToolInputEnded(_)
        | dto::SessionEvent::ToolCalled(_)
        | dto::SessionEvent::ToolSuccess(_)
        | dto::SessionEvent::ToolFailed(_) => to_tool_updates(event, state, None),
        dto::SessionEvent::ToolProgress(_) => {
            vec![]
        }
        dto::SessionEvent::RetryScheduled(r) => {
            let mut obj = serde_json::Map::new();
            if let Some(attempt) = r.attempt {
                obj.insert("attempt".into(), serde_json::Value::from(attempt));
            }
            if let Some(next) = &r.nextRetryAt {
                obj.insert("nextRetryAt".into(), next.clone());
            }
            if let Some(err) = &r.error {
                obj.insert("error".into(), error_value(err));
            }
            let obj = serde_json::Value::Object(obj);
            state.retry = Some(obj.clone());
            vec![info_update_with_meta("opencode/retry", &obj)]
        }
        dto::SessionEvent::StepStarted(_) => state.take_retry().map_or_else(Vec::new, |_| {
            vec![info_update_with_meta(
                "opencode/retry",
                &serde_json::Value::Null,
            )]
        }),
        dto::SessionEvent::CompactionStarted(c) => {
            if state.compaction_supported {
                let id = state.open_compaction_id(c.inputID.as_ref());
                vec![SessionUpdate::CompactionUpdate(CompactionUpdate::new(
                    id,
                    CompactionStatus::InProgress,
                ))]
            } else {
                vec![compaction_marker(
                    "started",
                    c.inputID.as_ref(),
                    c.reason.as_ref(),
                    None,
                )]
            }
        }
        dto::SessionEvent::CompactionDelta(d) => {
            if state.compaction_supported && !d.text.is_empty() {
                let id = state.open_compaction_id(None);
                vec![SessionUpdate::CompactionSummaryChunk(
                    CompactionSummaryChunk::new(
                        id,
                        ContentBlock::Text(TextContent::new(d.text.clone())),
                    ),
                )]
            } else {
                vec![]
            }
        }
        dto::SessionEvent::CompactionEnded(c) => {
            if state.compaction_supported {
                let (id, had_progress) = state.take_compaction_id(c.inputID.as_ref());
                let mut update = CompactionUpdate::new(id, CompactionStatus::Completed);
                if let Some(text) = c.text.as_deref().filter(|t| !t.is_empty()) {
                    update = update
                        .summary(vec![ContentBlock::Text(TextContent::new(text.to_string()))]);
                } else if had_progress {
                    update = update.summary(Vec::new());
                }
                vec![SessionUpdate::CompactionUpdate(update)]
            } else {
                vec![compaction_marker(
                    "ended",
                    c.inputID.as_ref(),
                    c.reason.as_ref(),
                    None,
                )]
            }
        }
        dto::SessionEvent::CompactionFailed(c) => {
            if state.compaction_supported {
                let (id, had_progress) = state.take_compaction_id(c.inputID.as_ref());
                let mut update = CompactionUpdate::new(id, CompactionStatus::Failed);
                if had_progress {
                    update = update.summary(Vec::new());
                }
                if let Some(message) = c.error.as_ref().and_then(|e| e.message.as_deref()) {
                    update = update.error(message.to_string());
                }
                vec![SessionUpdate::CompactionUpdate(update)]
            } else {
                vec![compaction_marker(
                    "failed",
                    c.inputID.as_ref(),
                    c.reason.as_ref(),
                    c.error.as_ref(),
                )]
            }
        }

        dto::SessionEvent::StepEnded(s) => {
            // Release 0.8.6: `usage.updated` carries CUMULATIVE session
            // tokens — the official `used` is the LAST STEP's total
            // (turn.ts `recordStep` on step.ended / step.failed). Record
            // the step's own tokens here; the next usage.updated maps it.
            // No ACP update of its own (v1 has no per-step surface).
            if let Some(t) = &s.tokens {
                state.last_step_used = Some(usage_total(t));
            }
            vec![]
        }
        dto::SessionEvent::StepFailed(s) => {
            if let Some(t) = &s.tokens {
                state.last_step_used = Some(usage_total(t));
            }
            vec![]
        }

        dto::SessionEvent::ModelUpdated(_) | dto::SessionEvent::ProviderUpdated(_) => {
            vec![]
        }

        dto::SessionEvent::UsageUpdated(u) => {
            // Release 0.8.4: mirror the official adapter's usage gate — the
            // update is dropped when nothing was used or the current model's
            // context size is unknown (the agent layer stashes it on the
            // state from the model catalog).
            // Release 0.8.6: `used` is the LAST STEP's total token count
            // (recorded on step.ended/step.failed) — the wire's own tokens
            // are CUMULATIVE session totals (usage#2 = usage#1 + step#1;
            // verified on the fixture) and would inflate the context gauge.
            // `None` until the first step boundary → no update (official
            // `used == 0 → return` parity).
            let used = state.last_step_used;
            let size = state.context_limit;
            if used.is_none() || used == Some(0) || size.is_none() || size == Some(0) {
                return vec![];
            }
            let mut usage = UsageUpdate::new(used.unwrap_or(0), size.unwrap_or(0));
            if let Some(cost) = u.cost {
                usage = usage.cost(Cost::new(cost, "USD"));
            }
            vec![SessionUpdate::UsageUpdate(usage)]
        }
        dto::SessionEvent::Renamed(r) => vec![SessionUpdate::SessionInfoUpdate(
            SessionInfoUpdate::new().title(r.title.clone()),
        )],

        _ => vec![],
    }
}

// Wire facts the pairing relies on (live capture):
// - The spawner tool is named `subagent` (aliased) or `task` (stock); its
//   input events precede the child's `session.created {parentID, title}`.
// - `session.tool.progress` on the PARENT's spawner call carries
//   `metadata: {"sessionID": "<child>", "status": "running"}` — the direct
//   child linkage, also echoed on the spawner's `tool.success` metadata.
// - Continuation calls carry `sessionID` inside the tool input (`called` /
//   `input.ended`) and fire NO `session.created` (the child already exists).

pub const SUBAGENT_META_KEY: &str = "subagent_session_info";

pub fn is_spawner_name(name: &str) -> bool {
    matches!(name.to_ascii_lowercase().as_str(), "task" | "subagent")
}

/// Release 0.7.1: the display title for a subagent-SPAWNER tool call.
///
/// Zed's own `spawn_agent` card labels itself with the dispatch
/// `description`; the bridge aligns the spawner card title to the same
/// convention: the input's `description` (trimmed), truncated to 80
/// characters + "…" on the wire (the renderer truncates via CSS too, but
/// the wire must not carry unbounded strings), falling back to the tool
/// name.
pub(crate) fn spawner_display_title(name: &str, input: Option<&serde_json::Value>) -> String {
    let description = input
        .and_then(|i| i.get("description"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    match description {
        Some(d) => truncate_title(d),
        None => name.to_string(),
    }
}

fn truncate_title(s: &str) -> String {
    let count = s.chars().count();
    if count <= 80 {
        s.to_string()
    } else {
        let mut out: String = s.chars().take(80).collect();
        out.push('…');
        out
    }
}

/// Release 0.9.0: the ACP v1 subagent-session announcement
/// (`session/update` `subagent_update` on the PARENT session). Zed creates
/// the child thread from this update and only then links the parent's task
/// card to a real transcript — without it the card renders but cannot be
/// opened. Must precede any update addressed to the child's session id.
pub fn subagent_announce(child_id: &str, title: &str, cwd: &str, running: bool) -> SessionUpdate {
    let mut update = SubagentUpdate::new(child_id.to_string()).title(title.to_string());
    if running {
        update = update.state(StateUpdate::Running(RunningStateUpdate::new()));
    }
    if !cwd.is_empty() {
        update = update.cwd(std::path::PathBuf::from(cwd));
    }
    SessionUpdate::SubagentUpdate(update)
}

/// How one child (subagent) run ended — observed from the CHILD's own
/// execution terminal or its `experimental.job.updated` terminal status,
/// never inferred from the spawner's tool call (on opencode 2.4.5 the
/// spawner completes at DISPATCH while the child job keeps running).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildEnd {
    Succeeded,
    Failed,
    Cancelled,
}

impl ChildEnd {
    fn stop_reason(self) -> IdleStopReason {
        match self {
            ChildEnd::Succeeded => IdleStopReason::EndTurn,
            ChildEnd::Cancelled => IdleStopReason::Cancelled,
            ChildEnd::Failed => IdleStopReason::Error(ErrorStopReason::new()),
        }
    }
}

pub(crate) fn child_end_of(event: &dto::SessionEvent) -> Option<ChildEnd> {
    match event {
        dto::SessionEvent::ExecutionSucceeded(_) => Some(ChildEnd::Succeeded),
        dto::SessionEvent::ExecutionFailed(_) => Some(ChildEnd::Failed),
        dto::SessionEvent::ExecutionInterrupted(_) => Some(ChildEnd::Cancelled),
        dto::SessionEvent::JobUpdated(j) => match j.info.status.as_str() {
            "completed" => Some(ChildEnd::Succeeded),
            "error" => Some(ChildEnd::Failed),
            "cancelled" => Some(ChildEnd::Cancelled),
            _ => None,
        },
        _ => None,
    }
}

/// Release 0.9.0: the child's work ended — report the idle snapshot on the
/// parent's `subagent_update` so the card settles on a completed/failed
/// indicator instead of spinning forever. Issue #18: the trigger is the
/// CHILD's observed end ([`child_end_of`]), not the spawner's tool terminal
/// — on opencode 2.4.5 the spawner completes at dispatch while the child
/// keeps working as a background job.
pub fn subagent_idle(child_id: &str, end: ChildEnd) -> SessionUpdate {
    SessionUpdate::SubagentUpdate(SubagentUpdate::new(child_id.to_string()).state(
        StateUpdate::Idle(IdleStateUpdate::new().stop_reason(end.stop_reason())),
    ))
}

/// The deferred card settlement: the spawner call's terminal status + the
/// closed-slice meta, sent when the CHILD's work actually ends (issue #18).
/// The tool call itself already returned at dispatch, so the card settles
/// from the child's outcome — Failed/Cancelled both read as failures on the
/// legacy card (v1 has no cancelled tool status; the idle state carries the
/// distinction and Zed's card follows the reported outcome).
pub fn subagent_card_settle(
    call_id: &str,
    meta: &serde_json::Map<String, serde_json::Value>,
    end: ChildEnd,
) -> SessionUpdate {
    let status = match end {
        ChildEnd::Succeeded => ToolCallStatus::Completed,
        ChildEnd::Failed | ChildEnd::Cancelled => ToolCallStatus::Failed,
    };
    SessionUpdate::ToolCallUpdate(
        ToolCallUpdate::new(
            call_id.to_string(),
            ToolCallUpdateFields::new().status(status),
        )
        .meta(meta.clone()),
    )
}

pub fn subagent_meta(
    session_id: &str,
    start: usize,
    end: Option<usize>,
) -> serde_json::Map<String, serde_json::Value> {
    let mut info = serde_json::Map::new();
    info.insert("session_id".into(), serde_json::Value::from(session_id));
    info.insert("message_start_index".into(), serde_json::Value::from(start));
    info.insert(
        "message_end_index".into(),
        end.map_or(serde_json::Value::Null, serde_json::Value::from),
    );
    let mut meta = serde_json::Map::new();
    meta.insert(SUBAGENT_META_KEY.into(), serde_json::Value::Object(info));
    meta
}

const PENDING_CAP: usize = 256;
pub const MAX_CARD_LINES: usize = 6;

#[derive(Debug, Default)]
pub struct ChildTrack {
    pub child_id: String,
    pub title: String,
    pub parent_call: Option<String>,
    active_call: Option<String>,
    announced_start: Option<usize>,
    pub entries: usize,
    counted_messages: HashSet<String>,
    counted_tools: HashSet<String>,
    card_lines: Vec<String>,
    pending: VecDeque<dto::SessionEvent>,
    /// How the CURRENT run ended, observed from the child itself
    /// (`session.execution.*` / its `subagent` job's terminal status).
    /// `None` while the child may still be working. Reset by the next
    /// continuation announce (a new run begins). Issue #18: this — NOT the
    /// spawner's tool terminal — decides when the card settles, because on
    /// opencode 2.4.5 the spawner completes at dispatch.
    finished: Option<ChildEnd>,
    card_settled: bool,
}

impl ChildTrack {
    fn new(child_id: impl Into<String>, title: impl Into<String>) -> Self {
        Self {
            child_id: child_id.into(),
            title: title.into(),
            ..Self::default()
        }
    }

    pub fn record_message(&mut self, id: &str) -> usize {
        if self.counted_messages.insert(id.to_string()) {
            self.entries += 1;
            1
        } else {
            0
        }
    }

    pub fn record_tool(&mut self, id: &str) -> usize {
        if self.counted_tools.insert(id.to_string()) {
            self.entries += 1;
            1
        } else {
            0
        }
    }

    pub fn push_card_line(&mut self, label: String) {
        self.card_lines.push(format!("{}: {}", self.title, label));
        if self.card_lines.len() > MAX_CARD_LINES {
            self.card_lines.remove(0);
        }
    }

    pub fn card_content(&self) -> Vec<ToolCallContent> {
        self.card_lines
            .iter()
            .map(|line| ToolCallContent::from(ContentBlock::Text(TextContent::new(line.clone()))))
            .collect()
    }

    pub fn meta_open(&self) -> serde_json::Map<String, serde_json::Value> {
        subagent_meta(&self.child_id, self.entries, None)
    }

    pub fn meta_closed(&self) -> serde_json::Map<String, serde_json::Value> {
        let start = self.announced_start.unwrap_or(self.entries);
        subagent_meta(&self.child_id, start, Some(self.entries.saturating_sub(1)))
    }

    pub fn should_announce(&self, start: usize) -> bool {
        self.announced_start != Some(start)
    }

    pub fn mark_announced(&mut self, start: usize) {
        self.announced_start = Some(start);
    }

    pub fn buffer(&mut self, event: dto::SessionEvent) -> bool {
        if self.pending.len() >= PENDING_CAP {
            tracing::warn!(
                child = %self.child_id,
                "subagent pending buffer full — dropping oldest buffered child event"
            );
            self.pending.pop_front();
            self.pending.push_back(event);
            false
        } else {
            self.pending.push_back(event);
            true
        }
    }

    pub fn drain(&mut self) -> Vec<dto::SessionEvent> {
        self.pending.drain(..).collect()
    }
}

#[derive(Debug, Default)]
pub struct SubagentTracker {
    unpaired_calls: VecDeque<String>,
    children: HashMap<String, ChildTrack>,
    call_to_child: HashMap<String, String>,
}

impl SubagentTracker {
    pub fn note_spawner_call(&mut self, call_id: &str) {
        if self.call_to_child.contains_key(call_id)
            || self.unpaired_calls.iter().any(|c| c == call_id)
        {
            return;
        }
        self.unpaired_calls.push_back(call_id.to_string());
    }

    pub fn call_child(&self, call_id: &str) -> Option<&str> {
        self.call_to_child.get(call_id).map(String::as_str)
    }

    pub fn is_child(&self, session_id: &str) -> bool {
        self.children.contains_key(session_id)
    }

    pub fn child(&self, child_id: &str) -> Option<&ChildTrack> {
        self.children.get(child_id)
    }

    pub fn child_display_title(&self, child_id: &str) -> String {
        self.child(child_id)
            .map(|t| t.title.clone())
            .filter(|t| !t.is_empty())
            .unwrap_or_else(|| "Subagent".to_string())
    }

    pub fn child_mut(&mut self, child_id: &str) -> Option<&mut ChildTrack> {
        self.children.get_mut(child_id)
    }

    pub fn child_end(&self, child_id: &str) -> Option<ChildEnd> {
        self.child(child_id).and_then(|t| t.finished)
    }

    fn retire_unpaired(&mut self, call_id: &str) {
        self.unpaired_calls.retain(|c| c != call_id);
    }

    pub fn mark_child_finished(&mut self, child_id: &str, end: ChildEnd) -> Option<Settle> {
        let track = self.children.get_mut(child_id)?;
        if track.finished.is_some() {
            return None;
        }
        track.finished = Some(end);
        let call_id = track.active_call.clone()?;
        if !track.card_settled {
            track.card_settled = true;
            return Some(Settle {
                call_id,
                child_id: child_id.to_string(),
                end,
            });
        }
        None
    }

    fn pair_direct(
        &mut self,
        call_id: &str,
        child_id: &str,
        title: &str,
    ) -> (Option<(String, String)>, Option<Settle>) {
        self.unpaired_calls.retain(|c| c != call_id);
        self.call_to_child
            .insert(call_id.to_string(), child_id.to_string());
        let track = self
            .children
            .entry(child_id.to_string())
            .or_insert_with(|| ChildTrack::new(child_id, title));
        if track.parent_call.is_some() {
            let start = track.entries;
            if track.should_announce(start) {
                track.mark_announced(start);
                track.active_call = Some(call_id.to_string());
                track.finished = None;
                track.card_settled = false;
                return (Some((child_id.to_string(), call_id.to_string())), None);
            }
            return (None, None);
        }
        track.parent_call = Some(call_id.to_string());
        track.active_call = Some(call_id.to_string());
        if track.title.is_empty() {
            track.title = title.to_string();
        }
        let start = track.entries;
        track.mark_announced(start);
        let settle = match track.finished {
            Some(end) if !track.card_settled => {
                track.card_settled = true;
                Some(Settle {
                    call_id: call_id.to_string(),
                    child_id: child_id.to_string(),
                    end,
                })
            }
            _ => None,
        };
        (Some((child_id.to_string(), call_id.to_string())), settle)
    }

    fn pair_created(&mut self, child_id: &str, title: &str) -> Option<(String, String)> {
        if self.children.get(child_id).map(|t| t.parent_call.is_some()) == Some(true) {
            return None;
        }
        let track = self
            .children
            .entry(child_id.to_string())
            .or_insert_with(|| ChildTrack::new(child_id, title));
        if track.title.is_empty() {
            track.title = title.to_string();
        }
        match self.unpaired_calls.pop_front() {
            Some(call_id) => {
                self.call_to_child
                    .insert(call_id.clone(), child_id.to_string());
                track.parent_call = Some(call_id.clone());
                track.active_call = Some(call_id.clone());
                let start = track.entries;
                track.mark_announced(start);
                Some((child_id.to_string(), call_id))
            }
            None => {
                tracing::warn!(
                    child = %child_id,
                    "child session created without a matching spawner call observed — buffering its events"
                );
                Some((child_id.to_string(), String::new()))
            }
        }
    }
}

#[derive(Debug, Default)]
pub struct TrackerOutcome {
    pub announce: Option<(String, String, serde_json::Map<String, serde_json::Value>)>,
    pub complete: Option<(String, String, serde_json::Map<String, serde_json::Value>)>,
    pub settle: Option<Settle>,
    pub hold_terminal: Option<String>,
}

#[derive(Debug)]
pub struct Settle {
    pub call_id: String,
    pub child_id: String,
    pub end: ChildEnd,
}

fn input_session_id(input: &serde_json::Value) -> Option<&str> {
    input
        .as_object()
        .and_then(|o| o.get("sessionID"))
        .and_then(|v| v.as_str())
}

/// A linkage target is only a CHILD when it is another session: the shell
/// tool's `tool.progress` metadata echoes the CALLING session's own id
/// (`sessionID: <parent>`), which must never pair the parent with itself.
fn links_child(parent_id: &str, candidate: &str) -> bool {
    candidate != parent_id
}

pub fn track_event(
    tracker: &mut SubagentTracker,
    event: &dto::SessionEvent,
    parent_id: &str,
) -> TrackerOutcome {
    match event {
        dto::SessionEvent::SessionCreated(created) => {
            let Some(child_id) = created.sessionID.as_deref() else {
                return TrackerOutcome::default();
            };
            if created.parentID.as_deref() != Some(parent_id) {
                return TrackerOutcome::default();
            }
            let title = created.title.clone().unwrap_or_default();
            match tracker.pair_created(child_id, &title) {
                Some((child_id, call_id)) if !call_id.is_empty() => {
                    let meta = tracker
                        .child(&child_id)
                        .expect("paired child tracked")
                        .meta_open();
                    TrackerOutcome {
                        announce: Some((child_id, call_id, meta)),
                        ..TrackerOutcome::default()
                    }
                }
                _ => TrackerOutcome::default(),
            }
        }
        dto::SessionEvent::ToolInputStarted(t) => {
            if is_spawner_name(&t.name) {
                tracker.note_spawner_call(&t.base.id);
            }
            TrackerOutcome::default()
        }
        dto::SessionEvent::ToolInputEnded(t) => {
            if tracker.call_child(&t.base.id).is_some() {
                return TrackerOutcome::default();
            }
            if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&t.text)
                && let Some(child) = input_session_id(&parsed)
                && links_child(parent_id, child)
            {
                let name = "subagent";
                let title = spawner_display_title(name, Some(&parsed));
                return pair_announce(tracker, &t.base.id, child, Some(&title));
            }
            TrackerOutcome::default()
        }
        dto::SessionEvent::ToolCalled(t) => {
            if tracker.call_child(&t.base.id).is_some() {
                return TrackerOutcome::default();
            }
            if let Some(child) = input_session_id(&t.input)
                && links_child(parent_id, child)
            {
                let name = "subagent";
                let title = spawner_display_title(name, Some(&t.input));
                return pair_announce(tracker, &t.base.id, child, Some(&title));
            }
            TrackerOutcome::default()
        }
        dto::SessionEvent::ToolProgress(p) => {
            if p.base.sessionID != parent_id {
                return TrackerOutcome::default();
            }
            let Some(child) = p
                .metadata
                .as_ref()
                .and_then(|m| m.sessionID.as_deref())
                .filter(|c| !c.is_empty() && links_child(parent_id, c))
            else {
                return TrackerOutcome::default();
            };
            if tracker.call_child(&p.base.id) == Some(child) {
                return TrackerOutcome::default();
            }
            pair_announce(tracker, &p.base.id, child, None)
        }
        dto::SessionEvent::ToolSuccess(t) => terminal_call(tracker, &t.base.id),
        dto::SessionEvent::ToolFailed(t) => terminal_call(tracker, &t.base.id),
        dto::SessionEvent::JobUpdated(j) => {
            let Some(child) = j.info.childSessionID.as_deref() else {
                return TrackerOutcome::default();
            };
            let Some(end) = child_end_of(event) else {
                return TrackerOutcome::default();
            };
            match tracker.mark_child_finished(child, end) {
                Some(settle) => TrackerOutcome {
                    settle: Some(settle),
                    ..TrackerOutcome::default()
                },
                None => TrackerOutcome::default(),
            }
        }
        dto::SessionEvent::ExecutionSucceeded(_)
        | dto::SessionEvent::ExecutionFailed(_)
        | dto::SessionEvent::ExecutionInterrupted(_) => {
            let Some(sid) = event_session_id(event) else {
                return TrackerOutcome::default();
            };
            let Some(end) = child_end_of(event) else {
                return TrackerOutcome::default();
            };
            match tracker.mark_child_finished(sid, end) {
                Some(settle) => TrackerOutcome {
                    settle: Some(settle),
                    ..TrackerOutcome::default()
                },
                None => TrackerOutcome::default(),
            }
        }
        _ => TrackerOutcome::default(),
    }
}

/// Terminal bookkeeping for a paired/unpaired spawner call. Issue #18: the
/// completion meta (settled card) only rides this terminal when the child's
/// own work already ended (the classic foreground order, where the spawner
/// terminal IS the last event). Otherwise the mapped terminal must HOLD at
/// `in_progress` — on opencode 2.4.5 the spawner completes at DISPATCH
/// while the child job keeps running, and a mapped Completed here would
/// paint the card green before the child finished. An already-settled card
/// (the deferred settle ran first) produces nothing — the terminal's mapped
/// update keeps the sticky meta from the settle.
fn terminal_call(tracker: &mut SubagentTracker, id: &str) -> TrackerOutcome {
    let Some(child_id) = tracker.call_child(id).map(str::to_string) else {
        tracker.retire_unpaired(id);
        return TrackerOutcome::default();
    };
    let Some(track) = tracker.child_mut(&child_id) else {
        unreachable!("paired child tracked")
    };
    if track.card_settled {
        return TrackerOutcome::default();
    }
    if track.finished.is_none() {
        return TrackerOutcome {
            hold_terminal: Some(id.to_string()),
            ..TrackerOutcome::default()
        };
    }
    track.card_settled = true;
    let meta = track.meta_closed();
    TrackerOutcome {
        complete: Some((id.to_string(), child_id, meta)),
        ..TrackerOutcome::default()
    }
}

fn pair_announce(
    tracker: &mut SubagentTracker,
    call_id: &str,
    child: &str,
    title_hint: Option<&str>,
) -> TrackerOutcome {
    let title = tracker
        .child(child)
        .map(|t| t.title.clone())
        .filter(|t| !t.is_empty())
        .or_else(|| title_hint.map(str::to_string))
        .unwrap_or_default();
    let (announce, settle) = tracker.pair_direct(call_id, child, &title);
    match announce {
        Some((child_id, call_id)) => {
            let meta = tracker
                .child(&child_id)
                .expect("paired child tracked")
                .meta_open();
            TrackerOutcome {
                announce: Some((child_id, call_id, meta)),
                settle,
                ..TrackerOutcome::default()
            }
        }
        None => TrackerOutcome {
            settle,
            ..TrackerOutcome::default()
        },
    }
}

pub fn to_child_updates(
    event: &dto::SessionEvent,
    state: &mut MappingState,
    track: &mut ChildTrack,
) -> (Vec<SessionUpdate>, Option<(String, Vec<ToolCallContent>)>) {
    match event {
        dto::SessionEvent::InboxEnqueued(inbox)
            if inbox.item.as_ref().and_then(|i| i.kind.as_deref()) == Some("user") =>
        {
            let Some(text) = inbox
                .item
                .as_ref()
                .and_then(|i| i.payload.as_ref())
                .and_then(|p| p.text.clone())
            else {
                return (Vec::new(), None);
            };
            track.record_message(&inbox.inboxID);
            let chunk = ContentChunk::new(ContentBlock::Text(TextContent::new(text)))
                .message_id(inbox.inboxID.as_str());
            (vec![SessionUpdate::UserMessageChunk(chunk)], None)
        }
        dto::SessionEvent::TextDelta(d) => {
            track.record_message(&d.base.assistantMessageID);
            (
                vec![SessionUpdate::AgentMessageChunk(
                    ContentChunk::new(ContentBlock::Text(TextContent::new(d.delta.clone())))
                        .message_id(d.base.assistantMessageID.as_str()),
                )],
                None,
            )
        }
        dto::SessionEvent::ReasoningDelta(d) => {
            track.record_message(&d.base.assistantMessageID);
            (
                vec![SessionUpdate::AgentThoughtChunk(
                    ContentChunk::new(ContentBlock::Text(TextContent::new(d.delta.clone())))
                        .message_id(MessageId::new(format!(
                            "{}:reasoning:{}",
                            d.base.assistantMessageID,
                            d.base.ordinal.unwrap_or(0)
                        ))),
                )],
                None,
            )
        }
        dto::SessionEvent::ToolInputStarted(_)
        | dto::SessionEvent::ToolInputEnded(_)
        | dto::SessionEvent::ToolCalled(_)
        | dto::SessionEvent::ToolSuccess(_)
        | dto::SessionEvent::ToolFailed(_) => {
            let updates = to_tool_updates(event, state, None);
            let card = child_tool_boundary(event, state, track);
            if let Some(id) = tool_event_id(event) {
                track.record_tool(id);
            }
            (updates, card)
        }
        dto::SessionEvent::CompactionStarted(c) => (
            vec![compaction_marker(
                "started",
                c.inputID.as_ref(),
                c.reason.as_ref(),
                None,
            )],
            None,
        ),
        dto::SessionEvent::CompactionEnded(c) => (
            vec![compaction_marker(
                "ended",
                c.inputID.as_ref(),
                c.reason.as_ref(),
                None,
            )],
            None,
        ),
        dto::SessionEvent::CompactionFailed(c) => (
            vec![compaction_marker(
                "failed",
                c.inputID.as_ref(),
                c.reason.as_ref(),
                c.error.as_ref(),
            )],
            None,
        ),
        dto::SessionEvent::CompactionDelta(_) => (vec![], None),
        other => (to_updates(other, state), None),
    }
}

fn tool_event_id(event: &dto::SessionEvent) -> Option<&str> {
    match event {
        dto::SessionEvent::ToolInputStarted(t) => Some(&t.base.id),
        dto::SessionEvent::ToolInputEnded(t) => Some(&t.base.id),
        dto::SessionEvent::ToolCalled(t) => Some(&t.base.id),
        dto::SessionEvent::ToolSuccess(t) => Some(&t.base.id),
        dto::SessionEvent::ToolFailed(t) => Some(&t.base.id),
        _ => None,
    }
}

fn child_tool_boundary(
    event: &dto::SessionEvent,
    state: &MappingState,
    track: &mut ChildTrack,
) -> Option<(String, Vec<ToolCallContent>)> {
    match event {
        dto::SessionEvent::ToolInputStarted(t) => {
            track.push_card_line(t.name.clone());
        }
        dto::SessionEvent::ToolCalled(t) => {
            let name = state.tool_title(&t.base.id).unwrap_or("tool").to_string();
            let arg = t
                .input
                .as_object()
                .and_then(|o| o.values().find_map(|v| v.as_str().map(str::to_string)))
                .filter(|a| !a.is_empty());
            let label = match arg {
                Some(arg) if arg.len() <= 60 => format!("{name} {arg}"),
                Some(mut arg) => {
                    arg.truncate(60);
                    format!("{name} {arg}…")
                }
                None => name,
            };
            track.push_card_line(label);
        }
        _ => return None,
    }
    let parent_call = track.parent_call.clone()?;
    Some((parent_call, track.card_content()))
}

pub fn count_entry_records(records: &[crate::dto::MessageRecord]) -> usize {
    records
        .iter()
        .map(|r| match r.kind.as_str() {
            "user" => 1,
            "assistant" => {
                1 + r
                    .content
                    .as_ref()
                    .map(|parts| {
                        parts
                            .iter()
                            .filter(|p| matches!(p, crate::dto::Part::Tool { .. }))
                            .count()
                    })
                    .unwrap_or(0)
            }
            _ => 0,
        })
        .sum()
}

pub fn to_updates_annotated(
    event: &dto::SessionEvent,
    state: &mut MappingState,
    completion_meta: Option<&serde_json::Map<String, serde_json::Value>>,
) -> Vec<SessionUpdate> {
    match event {
        dto::SessionEvent::ToolInputStarted(_)
        | dto::SessionEvent::ToolInputEnded(_)
        | dto::SessionEvent::ToolCalled(_)
        | dto::SessionEvent::ToolSuccess(_)
        | dto::SessionEvent::ToolFailed(_) => to_tool_updates(event, state, completion_meta),
        other => to_updates(other, state),
    }
}

fn to_tool_updates(
    event: &dto::SessionEvent,
    state: &mut MappingState,
    completion_meta: Option<&serde_json::Map<String, serde_json::Value>>,
) -> Vec<SessionUpdate> {
    match event {
        dto::SessionEvent::ToolInputStarted(t) => {
            let id = t.base.id.clone();
            let learned_name = !state.tool_titles.contains_key(&id) && !t.name.is_empty();
            if learned_name {
                state.tool_titles.insert(id.clone(), t.name.clone());
            }
            if state.is_introduced(&id) {
                return if learned_name {
                    vec![tool_update(
                        &id,
                        ToolCallUpdateFields::new().name(t.name.clone()),
                    )]
                } else {
                    Vec::new()
                };
            }
            state.open_tool(id.clone());
            // Release 0.7.1: a subagent-SPAWNER call's declaration is DEFERRED
            // to `tool.input.ended` — its card title is the dispatch
            // `description` (Zed's spawn_agent convention), which only exists
            // in the input, and the input has not arrived yet. Declaring here
            // would paint the card with the bare tool name ("subagent") until
            // a later retitle; declaring once at input.ended (same emission as
            // the raw input) makes the FIRST sight of the call carry the
            // description title — no flash, no retitle update. Non-spawner
            // tools declare exactly as before.
            if is_spawner_name(&t.name) {
                return Vec::new();
            }
            let mut out = Vec::with_capacity(2);
            if let Some(decl) = state.introduce_tool(
                &id,
                t.name.clone(),
                tool_kind(&t.name),
                ToolCallStatus::Pending,
                None,
                shell_terminal(state, &id, &t.name),
            ) {
                out.push(decl);
            }
            out.push(tool_update(
                &id,
                ToolCallUpdateFields::new()
                    .status(ToolCallStatus::Pending)
                    .title(t.name.clone()),
            ));
            out
        }
        dto::SessionEvent::ToolInputEnded(t) => {
            let id = t.base.id.clone();
            if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&t.text) {
                state.tool_inputs.insert(id.clone(), parsed);
            }
            // Release 0.7.1: the spawner's deferred declaration lands here —
            // the parsed input is now on hand, so the card's FIRST
            // declaration carries the dispatch `description` as title
            // (fallback: the tool name), with Pending + the raw JSON input.
            // Degenerate introduced-here case (input.started skipped, or a
            // non-spawner tool): no name on the event — the id itself is the
            // only truthful title; the raw JSON input rides the declaration.
            let mut out = Vec::with_capacity(2);
            let raw_input = Some(serde_json::Value::String(t.text.clone()));
            match state.tool_titles.get(&id) {
                Some(name) if is_spawner_name(name) => {
                    let title = spawner_display_title(name, state.tool_input(&id));
                    if let Some(decl) = state.introduce_tool(
                        &id,
                        title,
                        tool_kind(name),
                        ToolCallStatus::Pending,
                        raw_input,
                        None,
                    ) {
                        out.push(decl);
                    }
                }
                _ => {
                    let kind = state
                        .tool_titles
                        .get(&id)
                        .map_or(ToolKind::Other, |n| tool_kind(n));
                    let name = state.tool_titles.get(&id).map(String::as_str).unwrap_or("");
                    if let Some(decl) = state.introduce_tool(
                        &id,
                        id.clone(),
                        kind,
                        ToolCallStatus::Pending,
                        raw_input,
                        shell_terminal(state, &id, name),
                    ) {
                        out.push(decl);
                    }
                }
            }
            out.push(tool_update(
                &id,
                ToolCallUpdateFields::new().raw_input(serde_json::Value::String(t.text.clone())),
            ));
            out
        }
        dto::SessionEvent::ToolCalled(t) => {
            let id = t.base.id.clone();
            state.tool_inputs.insert(id.clone(), t.input.clone());
            let mut out = Vec::with_capacity(2);
            // Release 0.7.1: introduce-with-input for a spawner whose input
            // events were skipped uses the same description title as the
            // deferred declaration (the input is on hand here) — fallback:
            // the tool name. Non-spawner degenerate introductions keep the
            // id-as-title behavior (never a truthful name on this event).
            match state.tool_titles.get(&id) {
                Some(name) if is_spawner_name(name) => {
                    let title = spawner_display_title(name, Some(&t.input));
                    if let Some(decl) = state.introduce_tool(
                        &id,
                        title,
                        tool_kind(name),
                        ToolCallStatus::InProgress,
                        Some(t.input.clone()),
                        None,
                    ) {
                        out.push(decl);
                    }
                }
                _ => {
                    let kind = state
                        .tool_titles
                        .get(&id)
                        .map_or(ToolKind::Other, |n| tool_kind(n));
                    let name = state.tool_titles.get(&id).map(String::as_str).unwrap_or("");
                    if let Some(decl) = state.introduce_tool(
                        &id,
                        id.clone(),
                        kind,
                        ToolCallStatus::InProgress,
                        Some(t.input.clone()),
                        shell_terminal(state, &id, name),
                    ) {
                        out.push(decl);
                    }
                }
            }
            let name = state.tool_titles.get(&id).map(String::as_str).unwrap_or("");
            let mut fields = ToolCallUpdateFields::new()
                .status(ToolCallStatus::InProgress)
                .kind(tool_kind(name))
                .locations(tool_locations(name, &t.input, &state.cwd))
                .raw_input(t.input.clone());
            if let Some(title) = shell_command_title(name, &t.input) {
                fields = fields.title(title);
            }
            out.push(tool_update(&id, fields));
            out
        }
        dto::SessionEvent::ToolSuccess(t) => {
            let id = t.base.id.clone();
            state.close_tool(&id);
            let title = t
                .metadata
                .as_ref()
                .and_then(|m| m.title.clone())
                .or_else(|| state.tool_titles.get(&id).cloned())
                .unwrap_or_else(|| id.clone());
            let mut out = Vec::with_capacity(2);
            let name = state.tool_titles.get(&id).map(String::as_str).unwrap_or("");
            if let Some(decl) = state.introduce_tool(
                &id,
                title,
                state
                    .tool_titles
                    .get(&id)
                    .map_or(ToolKind::Other, |n| tool_kind(n)),
                ToolCallStatus::Completed,
                None,
                shell_terminal(state, &id, name),
            ) {
                out.push(decl);
            }
            let mut fields = ToolCallUpdateFields::new().status(ToolCallStatus::Completed);
            if let Some(meta) = &t.metadata {
                if let Some(title) = &meta.title {
                    // Release 0.7.1: a spawner's terminal title stays
                    // consistent with its declared card title (the dispatch
                    // description, same fallback chain) when the server
                    // carries one; non-spawner terminal titles (e.g. the
                    // edited file's name) are untouched.
                    match state.tool_titles.get(&id) {
                        Some(name) if is_spawner_name(name) => {
                            let spawner_title = spawner_display_title(name, state.tool_input(&id));
                            fields = fields.title(spawner_title);
                        }
                        _ => fields = fields.title(title.clone()),
                    }
                }
            }
            if let Some(content) = &t.content {
                let blocks =
                    tool_result_blocks(content, &t.metadata, state.no_aft, Some(&state.cwd));
                if let Some(loc) = single_diff_location(&blocks) {
                    fields = fields.locations(vec![loc]);
                }
                fields = fields.content(Some(blocks));
            } else if let Some(meta) = &t.metadata {
                // Content-less success (e.g. progress-only tools) may still
                // carry diffs — never drop the file changes.
                let blocks =
                    tool_result_blocks(&[], &Some(meta.clone()), state.no_aft, Some(&state.cwd));
                if !blocks.is_empty() {
                    if let Some(loc) = single_diff_location(&blocks) {
                        fields = fields.locations(vec![loc]);
                    }
                    fields = fields.content(Some(blocks));
                }
            }
            // Release 0.8.5: terminal close-out for shell calls — the
            // agent layer stopped the poller and waited for its final drain
            // BEFORE this mapping ran, so the completed update (with
            // `_meta.terminal_exit`, when metadata.exit says the process
            // ended) always follows the last output. Skipped when the shell
            // stays running (no exit) and consumed thereafter (a reused id
            // never re-mounts). Nothing streamed at all → the success text
            // rides a terminal_output chunk so the terminal is never empty
            // (the fallback chunk is pushed BEFORE the completed update).
            let mut terminal_chunks: Vec<SessionUpdate> = Vec::new();
            let mut terminal_exit: Option<serde_json::Map<String, serde_json::Value>> = None;
            if let Some(stream) = state.terminal_streams.get(&id) {
                let terminal_id = stream.terminal_id.clone();
                if let Some(exit) = t.metadata.as_ref().and_then(|m| m.exit) {
                    let mut obj = serde_json::Map::new();
                    obj.insert("terminal_id".into(), terminal_id.clone().into());
                    obj.insert("exit_code".into(), exit.into());
                    if let Some(signal) = t.metadata.as_ref().and_then(|m| m.signal.clone()) {
                        obj.insert("signal".into(), signal.into());
                    }
                    terminal_exit = Some(obj);
                }
                if !stream.streamed.load(Ordering::SeqCst) {
                    let fallback: String = t
                        .content
                        .iter()
                        .flat_map(|c| c.iter())
                        .filter_map(ToolContent::text)
                        .map(str::to_string)
                        .collect();
                    if !fallback.is_empty() {
                        terminal_chunks.push(terminal_output_update(&id, &terminal_id, fallback));
                    }
                }
                state.remove_terminal(&id);
            }
            out.extend(terminal_chunks);
            let update = tool_update_meta(&id, fields, completion_meta);
            out.push(match terminal_exit {
                Some(exit) => {
                    let mut meta = serde_json::Map::new();
                    meta.insert("terminal_exit".into(), serde_json::Value::Object(exit));
                    tool_update_merge_meta(update, meta)
                }
                None => update,
            });
            out
        }
        dto::SessionEvent::ToolFailed(t) => {
            let id = t.base.id.clone();
            state.close_tool(&id);
            let mut out = Vec::with_capacity(2);
            let title = state
                .tool_titles
                .get(&id)
                .cloned()
                .unwrap_or_else(|| id.clone());
            let name = state.tool_titles.get(&id).cloned().unwrap_or_default();
            if let Some(decl) = state.introduce_tool(
                &id,
                title,
                state
                    .tool_titles
                    .get(&id)
                    .map_or(ToolKind::Other, |n| tool_kind(n)),
                ToolCallStatus::Failed,
                None,
                shell_terminal(state, &id, &name),
            ) {
                out.push(decl);
            }
            let message = t
                .error
                .message
                .clone()
                .unwrap_or_else(|| "Tool execution failed".to_string());
            let input = state
                .tool_input(&id)
                .cloned()
                .unwrap_or_else(|| serde_json::Value::Null);
            let mut blocks = t
                .content
                .as_ref()
                .map(|c| tool_result_blocks(c, &t.metadata, state.no_aft, Some(&state.cwd)))
                .unwrap_or_default();
            blocks.push(ToolCallContent::from(ContentBlock::Text(TextContent::new(
                message.clone(),
            ))));
            let mut raw_output = serde_json::Map::new();
            if let Ok(serde_json::Value::Object(meta_obj)) = serde_json::to_value(&t.metadata) {
                for (key, value) in meta_obj {
                    if !value.is_null() {
                        raw_output.insert(key, value);
                    }
                }
            }
            raw_output.insert("error".into(), message.clone().into());
            let mut fields = ToolCallUpdateFields::new()
                .status(ToolCallStatus::Failed)
                .kind(tool_kind(&name))
                .locations(tool_locations(&name, &input, &state.cwd))
                .content(Some(blocks))
                .raw_output(serde_json::Value::Object(raw_output));
            if let Some(title) = shell_command_title(&name, &input) {
                fields = fields.title(title);
            }
            let update = ToolCallUpdate::new(id.clone(), fields);
            let update = match completion_meta {
                Some(meta) => update.meta(meta.clone()),
                None => update,
            };
            out.push(SessionUpdate::ToolCallUpdate(update));
            out
        }
        _ => vec![],
    }
}

fn info_update_with_meta(key: &str, value: &serde_json::Value) -> SessionUpdate {
    let mut meta = serde_json::Map::new();
    meta.insert(key.to_string(), value.clone());
    let mut update = SessionInfoUpdate::new();
    update.meta = Some(meta);
    SessionUpdate::SessionInfoUpdate(update)
}

pub(super) fn compaction_marker(
    status: &str,
    input_id: Option<&String>,
    reason: Option<&String>,
    error: Option<&dto::StructuredError>,
) -> SessionUpdate {
    let mut obj = serde_json::Map::new();
    obj.insert("status".into(), status.into());
    if let Some(input) = input_id {
        obj.insert("messageId".into(), input.clone().into());
    }
    if let Some(reason) = reason {
        obj.insert("reason".into(), reason.clone().into());
    }
    if let Some(err) = error {
        obj.insert("error".into(), error_value(err));
    }
    info_update_with_meta("opencode/compaction", &serde_json::Value::Object(obj))
}

fn error_value(err: &dto::StructuredError) -> serde_json::Value {
    let mut obj = serde_json::Map::new();
    if let Some(kind) = &err.kind {
        obj.insert("type".into(), kind.clone().into());
    }
    if let Some(message) = &err.message {
        obj.insert("message".into(), message.clone().into());
    }
    serde_json::Value::Object(obj)
}

/// Outcome of a finished execution — the ACP stop signal.
///
/// ACP v1 has NO `stop` session-update variant: the end of a turn is delivered
/// as the `session/prompt` RESPONSE (`PromptResponse{stop_reason}`). This
/// helper therefore decides *what* to deliver for a turn-completion event.
#[derive(Debug)]
pub enum TurnEnd {
    EndTurn,
    Cancelled,
    MaxTokens,
    Refusal,
    AuthRequired { message: Option<String> },
    Error { message: Option<String> },
}

pub(crate) fn failure_outcome(error: &dto::StructuredError) -> TurnEnd {
    match error.kind.as_deref() {
        Some("provider.auth") => TurnEnd::AuthRequired {
            message: error.message.clone(),
        },
        Some("content-filter") => TurnEnd::Refusal,
        Some("aborted") => TurnEnd::Cancelled,
        Some("length") => TurnEnd::MaxTokens,
        _ => TurnEnd::Error {
            message: error.message.clone(),
        },
    }
}

pub fn step_failed_outcome(event: &dto::SessionEvent) -> Option<TurnEnd> {
    match event {
        dto::SessionEvent::StepFailed(s) => Some(failure_outcome(&s.error)),
        _ => None,
    }
}

pub fn stop_update(event: &dto::SessionEvent) -> Option<TurnEnd> {
    match event {
        dto::SessionEvent::ExecutionSucceeded(_) => Some(TurnEnd::EndTurn),
        dto::SessionEvent::ExecutionInterrupted(_) => Some(TurnEnd::Cancelled),
        dto::SessionEvent::ExecutionFailed(f) => Some(failure_outcome(&f.error)),
        _ => None,
    }
}

pub fn event_session_id(event: &dto::SessionEvent) -> Option<&str> {
    match event {
        dto::SessionEvent::StreamDisconnected | dto::SessionEvent::TerminalRecord { .. } => None,
        dto::SessionEvent::ExecutionStarted(r) => Some(&r.sessionID),
        dto::SessionEvent::ExecutionSucceeded(r) => Some(&r.sessionID),
        dto::SessionEvent::ExecutionInterrupted(r) => Some(&r.sessionID),
        dto::SessionEvent::ExecutionFailed(f) => Some(&f.session.sessionID),
        dto::SessionEvent::JobUpdated(j) => Some(&j.info.sessionID),
        dto::SessionEvent::PermissionAsked(p) => Some(&p.sessionID),
        dto::SessionEvent::PermissionReplied(p) => Some(&p.sessionID),
        dto::SessionEvent::StepStarted(s) => Some(&s.session.sessionID),
        dto::SessionEvent::StepStreamed(m) => Some(&m.sessionID),
        dto::SessionEvent::StepEnded(s) => Some(&s.session.sessionID),
        dto::SessionEvent::TextStarted(o) => Some(&o.sessionID),
        dto::SessionEvent::TextDelta(d) => Some(&d.base.sessionID),
        dto::SessionEvent::TextEnded(d) => Some(&d.base.sessionID),
        dto::SessionEvent::ReasoningStarted(r) => Some(&r.base.sessionID),
        dto::SessionEvent::ReasoningDelta(d) => Some(&d.base.sessionID),
        dto::SessionEvent::ReasoningEnded(d) => Some(&d.base.sessionID),
        dto::SessionEvent::ToolInputStarted(t) => Some(&t.base.sessionID),
        dto::SessionEvent::ToolInputEnded(t) => Some(&t.base.sessionID),
        dto::SessionEvent::ToolCalled(t) => Some(&t.base.sessionID),
        dto::SessionEvent::ToolProgress(t) => Some(&t.base.sessionID),
        dto::SessionEvent::ToolSuccess(t) => Some(&t.base.sessionID),
        dto::SessionEvent::ToolFailed(t) => Some(&t.base.sessionID),
        dto::SessionEvent::StepFailed(s) => Some(&s.session.sessionID),
        dto::SessionEvent::RetryScheduled(r) => Some(&r.sessionID),
        dto::SessionEvent::CompactionStarted(c) => Some(&c.sessionID),
        dto::SessionEvent::CompactionDelta(c) => Some(&c.sessionID),
        dto::SessionEvent::CompactionEnded(c) => Some(&c.sessionID),
        dto::SessionEvent::CompactionFailed(c) => Some(&c.sessionID),
        dto::SessionEvent::ModelUpdated(_) | dto::SessionEvent::ProviderUpdated(_) => None,
        dto::SessionEvent::UsageUpdated(u) => Some(&u.session.sessionID),
        dto::SessionEvent::Renamed(r) => Some(&r.session.sessionID),
        dto::SessionEvent::SessionCreated(_) => None,
        dto::SessionEvent::AgentSelected(sel) => Some(&sel.sessionID),
        dto::SessionEvent::ModelSelected(sel) => Some(&sel.sessionID),
        // Release 0.5.0: inbox events ride their session id (the payload's
        // `sessionID` is optional on the wire; absent → unroutable).
        dto::SessionEvent::InboxEnqueued(e) => e.sessionID.as_deref(),
        dto::SessionEvent::InboxDelivered(e) => Some(&e.sessionID),
        dto::SessionEvent::FormCreated(f) => Some(&f.form.sessionID),
        dto::SessionEvent::FormReplied(f) => Some(&f.sessionID),
        dto::SessionEvent::FormCancelled(f) => Some(&f.sessionID),
        dto::SessionEvent::CatalogUpdated(_) => None,
    }
}

fn tool_update(tool_call_id: &str, fields: ToolCallUpdateFields) -> SessionUpdate {
    SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(tool_call_id.to_string(), fields))
}

fn tool_update_meta(
    tool_call_id: &str,
    fields: ToolCallUpdateFields,
    meta: Option<&serde_json::Map<String, serde_json::Value>>,
) -> SessionUpdate {
    match meta {
        Some(meta) => SessionUpdate::ToolCallUpdate(
            ToolCallUpdate::new(tool_call_id.to_string(), fields).meta(meta.clone()),
        ),
        None => tool_update(tool_call_id, fields),
    }
}

fn tool_update_merge_meta(
    update: SessionUpdate,
    extra: serde_json::Map<String, serde_json::Value>,
) -> SessionUpdate {
    match update {
        SessionUpdate::ToolCallUpdate(mut u) => {
            let mut merged = u.meta.take().unwrap_or_default();
            for (key, value) in extra {
                merged.insert(key, value);
            }
            u.meta = Some(merged);
            SessionUpdate::ToolCallUpdate(u)
        }
        other => other,
    }
}

pub(crate) fn terminal_output_update(
    call_id: &str,
    terminal_id: &str,
    data: String,
) -> SessionUpdate {
    let mut output = serde_json::Map::new();
    output.insert("terminal_id".into(), terminal_id.into());
    output.insert("data".into(), data.into());
    let mut meta = serde_json::Map::new();
    meta.insert("terminal_output".into(), serde_json::Value::Object(output));
    SessionUpdate::ToolCallUpdate(
        ToolCallUpdate::new(call_id.to_string(), ToolCallUpdateFields::new()).meta(meta),
    )
}

#[derive(Debug, Clone)]
pub struct TerminalAttach {
    /// The display-only terminal entity id (`term_<call id>`, stable per
    /// call — Zed does no uniqueness check).
    pub terminal_id: String,
    pub cwd: String,
}

pub fn is_shell(name: &str) -> bool {
    matches!(name.to_ascii_lowercase().as_str(), "bash" | "shell")
}

pub fn shell_terminal(state: &MappingState, id: &str, name: &str) -> Option<TerminalAttach> {
    if state.shell_terminal && is_shell(name) {
        Some(TerminalAttach {
            terminal_id: format!("term_{id}"),
            cwd: state.cwd.clone(),
        })
    } else {
        None
    }
}

pub(crate) fn shell_command_title(name: &str, input: &serde_json::Value) -> Option<String> {
    if !is_shell(name) {
        return None;
    }
    input
        .get("command")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
        .or_else(|| {
            input
                .get("cmd")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
        })
}

pub(crate) fn tool_kind(name: &str) -> ToolKind {
    match name.to_ascii_lowercase().as_str() {
        "bash" | "shell" => ToolKind::Execute,
        "webfetch" => ToolKind::Fetch,
        "edit" | "apply_patch" | "patch" | "write" => ToolKind::Edit,
        "grep"
        | "glob"
        | "context"
        | "context7_resolve_library_id"
        | "context7_get_library_docs" => ToolKind::Search,
        "read" => ToolKind::Read,
        "task" | "subagent" => ToolKind::Think,
        _ => ToolKind::Other,
    }
}

/// Release 0.8.4: the file locations of a STARTING tool call — mirrors the
/// official adapter's `toLocations` plus the v2 input-field reconciliation:
/// the permission layer's full `filePath()` read is `path ?? filePath ??
/// filepath` (the official event stream only reads the latter two — its own
/// v1/v2 drift; v2 tool inputs carry `path`). Path-only — no line.
pub fn tool_locations(name: &str, input: &serde_json::Value, cwd: &str) -> Vec<ToolCallLocation> {
    fn str_field(v: &serde_json::Value, key: &str) -> Option<String> {
        v.get(key)
            .and_then(serde_json::Value::as_str)
            .map(str::to_string)
    }
    let lower = name.to_ascii_lowercase();
    match lower.as_str() {
        "bash" | "shell" => {
            // Explicit workdir/cwd wins; relative joins the session cwd;
            // absent → the session cwd itself (shellWorkdir semantics);
            // empty cwd → nowhere to point (the official falsy skip).
            let workdir = str_field(input, "workdir").or_else(|| str_field(input, "cwd"));
            let resolved = match workdir {
                Some(w) if Path::new(&w).is_absolute() => w,
                Some(w) => Path::new(cwd).join(w).to_string_lossy().into_owned(),
                None => cwd.to_string(),
            };
            if resolved.is_empty() {
                Vec::new()
            } else {
                vec![ToolCallLocation::new(resolved)]
            }
        }
        "read"
        | "grep"
        | "glob"
        | "context"
        | "context7_resolve_library_id"
        | "context7_get_library_docs" => str_field(input, "path")
            .map(|p| vec![ToolCallLocation::new(p)])
            .unwrap_or_default(),
        "edit" | "write" | "patch" | "apply_patch" => str_field(input, "path")
            .or_else(|| str_field(input, "filePath"))
            .or_else(|| str_field(input, "filepath"))
            .map(|p| vec![ToolCallLocation::new(p)])
            .unwrap_or_default(),
        _ => Vec::new(),
    }
}

/// The aft hoist File part → ACP content block.
///
/// Only `image/*` mimes are mapped — the only verified aft scenario (image
/// reads). Non-image file parts are skipped. The uri must be a data-URI
/// (`data:<mime>;base64,<payload>`); anything else is unverified wire and is
/// skipped rather than guessed. `--no-aft` disables the whole mapping.
fn image_content_block(part: &dto::ToolContent, no_aft: bool) -> Option<ToolCallContent> {
    if no_aft {
        return None;
    }
    let dto::ToolContent::File { uri, mime } = part else {
        return None;
    };
    let uri_prefix: String = uri.chars().take(40).collect();
    let Some(mime_type) = mime.as_deref() else {
        tracing::warn!(
            mime = ?mime,
            uri_prefix,
            "file content block skipped: missing mime"
        );
        return None;
    };
    if !mime_type.starts_with("image/") {
        tracing::warn!(
            mime = mime_type,
            uri_prefix,
            "file content block skipped: non-image mime (only image/* maps)"
        );
        return None;
    }
    let Some((prefix, payload)) = uri.split_once(";base64,") else {
        tracing::warn!(
            mime = mime_type,
            uri_prefix,
            "file content block skipped: uri is not a base64 data-URI"
        );
        return None;
    };
    if !prefix.starts_with("data:") {
        tracing::warn!(
            mime = mime_type,
            uri_prefix,
            "file content block skipped: uri does not start with data:"
        );
        return None;
    }
    Some(ToolCallContent::from(ContentBlock::Image(
        ImageContent::new(payload.to_string(), mime_type.to_string()).uri(uri.clone()),
    )))
}

pub fn tool_result_blocks(
    content: &[ToolContent],
    metadata: &Option<ToolMetadata>,
    no_aft: bool,
    cwd: Option<&str>,
) -> Vec<ToolCallContent> {
    let mut blocks: Vec<ToolCallContent> = Vec::new();
    for part in content {
        match part {
            ToolContent::Text { text } => blocks.push(ToolCallContent::from(ContentBlock::Text(
                TextContent::new(text.clone()),
            ))),
            ToolContent::File { .. } => {
                if let Some(block) = image_content_block(part, no_aft) {
                    blocks.push(block);
                }
            }
            ToolContent::Unknown => {
                // Release 0.8.9: the `serde(other)` catch-all — never
                // mapped (official adapter drops it too), but silence hid
                // future dialects; log what we threw away.
                tracing::warn!(
                    "unrecognized tool result content block variant dropped (serde(other))"
                );
            }
        }
    }
    if let Some(meta) = metadata {
        blocks.extend(diff::diff_blocks_at(meta, cwd));
    }
    blocks
}

/// Release 0.8.2: exactly one Diff block carries a file location for the
/// diff card's clickable "Go to File" header — Zed renders it only when
/// `locations` has exactly 1 entry, so multi-file results get none.
pub fn single_diff_location(blocks: &[ToolCallContent]) -> Option<ToolCallLocation> {
    let mut diffs = blocks.iter().filter_map(|b| match b {
        ToolCallContent::Diff(d) => Some(d),
        _ => None,
    });
    let d = diffs.next()?;
    if diffs.next().is_some() {
        return None;
    }
    Some(ToolCallLocation::new(d.path.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn chunk_text(c: &ContentChunk) -> &str {
        match &c.content {
            ContentBlock::Text(t) => t.text.as_str(),
            other => panic!("expected text block, got {other:?}"),
        }
    }

    fn decode_fixture() -> Vec<dto::SessionEvent> {
        let raw = include_str!("../../tests/fixtures/sse-tool-turn.sse");
        let mut events = Vec::new();
        for line in raw.lines() {
            let line = line.trim();
            if !line.starts_with("data: ") || line == "data: " {
                continue;
            }
            let env: dto::EventEnvelope =
                serde_json::from_str(&line[6..]).expect("envelope parses");
            if let Some(ev) = dto::decode_event(&env.kind, &env.data) {
                events.push(ev);
            }
        }
        events
    }

    #[test]
    fn full_tool_turn_maps_to_acp_updates() {
        let events = decode_fixture();
        let mut state = MappingState::new()
            .with_context_limit(Some(168_000))
            .with_cwd("/tmp/opencode/acp-fixture-project");
        let updates: Vec<SessionUpdate> = events
            .iter()
            .flat_map(|e| to_updates(e, &mut state))
            .collect();

        match &updates[0] {
            SessionUpdate::SessionInfoUpdate(_) => {}
            other => panic!("first update should be the rename, got {other:?}"),
        }

        let expected_title = dto_session_title();
        assert!(updates
            .iter()
            .any(|u| matches!(u, SessionUpdate::SessionInfoUpdate(s) if s.title.value().map(|t| t.as_str()) == Some(expected_title.as_str()))));

        let thought: Vec<&str> = updates
            .iter()
            .filter_map(|u| match u {
                SessionUpdate::AgentThoughtChunk(c) => Some(chunk_text(c)),
                _ => None,
            })
            .collect();
        assert!(!thought.is_empty());
        assert_eq!(thought[0], "The");
        let thought_ids: Vec<String> = updates
            .iter()
            .filter_map(|u| match u {
                SessionUpdate::AgentThoughtChunk(c) => {
                    c.message_id.as_ref().map(|m| m.0.as_ref().to_string())
                }
                _ => None,
            })
            .collect();
        assert!(
            thought_ids.iter().all(|id| id.contains(":reasoning:")),
            "live thought chunks carry the official suffixed id: {thought_ids:?}"
        );

        let tool: Vec<&ToolCallUpdate> = updates
            .iter()
            .filter_map(|u| match u {
                SessionUpdate::ToolCallUpdate(t) => Some(t),
                _ => None,
            })
            .collect();
        assert_eq!(tool.len(), 4, "started/ended/called/success = 4 updates");
        let statuses: Vec<Option<ToolCallStatus>> =
            tool.iter().map(|t| t.fields.status.clone()).collect();
        assert_eq!(
            statuses,
            vec![
                Some(ToolCallStatus::Pending),
                None,
                Some(ToolCallStatus::InProgress),
                Some(ToolCallStatus::Completed),
            ],
            "pending → in_progress → completed state machine"
        );
        assert_eq!(tool[0].fields.title.as_deref(), Some("write"));
        assert_eq!(
            tool[1].fields.raw_input,
            Some(serde_json::Value::String(
                r#"{"content": "bridge test line", "path": "hello-acp-test.txt"}"#.to_string()
            ))
        );
        assert_eq!(
            tool[2].fields.raw_input,
            Some(serde_json::json!({"content": "bridge test line", "path": "hello-acp-test.txt"}))
        );
        assert_eq!(tool[2].fields.kind, Some(acp::ToolKind::Edit));
        let called_locs = tool[2]
            .fields
            .locations
            .as_ref()
            .expect("called carries locations");
        assert_eq!(called_locs.len(), 1);
        assert_eq!(called_locs[0].path, PathBuf::from("hello-acp-test.txt"));

        let completed = &tool[3];
        let blocks = completed
            .fields
            .content
            .as_ref()
            .expect("completed has content");
        assert_eq!(blocks.len(), 2, "one text block + one diff block");
        let ToolCallContent::Content(text) = &blocks[0] else {
            panic!("first block should be text");
        };
        let ContentBlock::Text(text_block) = &text.content else {
            panic!("text content block expected");
        };
        assert!(text_block.text.starts_with("Created new file."));
        let ToolCallContent::Diff(d) = &blocks[1] else {
            panic!("second block should be a diff");
        };
        assert_eq!(d.path.to_string_lossy(), "/tmp/opencode/hello-acp-test.txt");
        assert_eq!(d.old_text, None);
        assert_eq!(d.new_text, "bridge test line\n");
        let locs = completed
            .fields
            .locations
            .as_ref()
            .expect("completed carries locations");
        assert_eq!(locs.len(), 1, "one diff block ⇒ exactly one location");
        let loc = &locs[0];
        assert_eq!(loc.path, PathBuf::from("/tmp/opencode/hello-acp-test.txt"));
        assert_eq!(loc.line, None, "line semantics unverified — path only");

        let texts: Vec<&str> = updates
            .iter()
            .filter_map(|u| match u {
                SessionUpdate::AgentMessageChunk(c) => Some(chunk_text(c)),
                _ => None,
            })
            .collect();
        assert_eq!(texts, vec!["done"]);

        let usage_count = updates
            .iter()
            .filter(|u| matches!(u, SessionUpdate::UsageUpdate(_)))
            .count();
        assert_eq!(usage_count, 2);
        let usage_values: Vec<(u64, u64)> = updates
            .iter()
            .filter_map(|u| match u {
                SessionUpdate::UsageUpdate(u) => Some((u.used, u.size)),
                _ => None,
            })
            .collect();
        assert_eq!(usage_values, vec![(31_365, 168_000), (31_395, 168_000)]);
    }

    #[test]
    fn core_v2_dialect_shapes_map_through_the_live_chain() {
        let raw = include_str!("../../tests/fixtures/core-v2-tool-turn.sse");
        let mut events = Vec::new();
        for line in raw.lines() {
            let line = line.trim();
            if !line.starts_with("data: ") || line == "data: " {
                continue;
            }
            let env: dto::EventEnvelope =
                serde_json::from_str(&line[6..]).expect("envelope parses");
            if let Some(ev) = dto::decode_event(&env.kind, &env.data) {
                events.push(ev);
            }
        }
        let mut state = MappingState::new().with_cwd("/home/dev/proj");
        let updates: Vec<SessionUpdate> = events
            .iter()
            .flat_map(|e| to_updates(e, &mut state))
            .collect();
        let terminal = |call: &str| -> &ToolCallUpdate {
            updates
                .iter()
                .rev()
                .filter_map(|u| match u {
                    SessionUpdate::ToolCallUpdate(t) => Some(t),
                    _ => None,
                })
                .find(|t| t.tool_call_id.0.as_ref() == call)
                .unwrap_or_else(|| panic!("no update for {call}"))
        };
        fn diff_of(t: &ToolCallUpdate) -> Vec<&acp::Diff> {
            t.fields
                .content
                .as_ref()
                .map(|bs| {
                    bs.iter()
                        .filter_map(|b| match b {
                            ToolCallContent::Diff(d) => Some(d),
                            _ => None,
                        })
                        .collect()
                })
                .unwrap_or_default()
        }

        let w = terminal("call_c1");
        assert_eq!(w.fields.status, Some(acp::ToolCallStatus::Completed));
        let diffs = diff_of(w);
        assert!(
            diffs.is_empty(),
            "core write publishes no metadata ⇒ no diff"
        );
        assert!(w.fields.locations.is_none(), "no diff ⇒ no locations");
        assert!(
            w.fields.title.is_none(),
            "completed carries no title (keeps the tool name)"
        );

        let e = terminal("call_c2");
        let diffs = diff_of(e);
        assert_eq!(diffs.len(), 1);
        let expected_path = std::path::PathBuf::from("/home/dev/proj").join("src/foo.ts");
        assert_eq!(
            diffs[0].path, expected_path,
            "relative FileDiff.Info.file resolves against the session cwd"
        );
        assert_eq!(diffs[0].old_text.as_deref(), Some("old\n"));
        assert_eq!(diffs[0].new_text, "new\nextra\n");
        let locs = e.fields.locations.as_ref().expect("one diff ⇒ locations");
        assert_eq!(locs.len(), 1);
        assert_eq!(locs[0].path, expected_path);

        let p = terminal("call_c3");
        let diffs = diff_of(p);
        assert_eq!(diffs.len(), 1);
        assert_eq!(
            diffs[0].old_text, None,
            "added ⇒ old_text is None (ACP contract)"
        );
        assert_eq!(diffs[0].new_text, "a\nb\n");

        let r = terminal("call_c4");
        assert!(diff_of(r).is_empty());
        let img = terminal("call_c5");
        let blocks = img.fields.content.as_ref().expect("content");
        assert_eq!(blocks.len(), 1);
        let ToolCallContent::Content(c) = &blocks[0] else {
            panic!("image read must map to an Image content block")
        };
        let ContentBlock::Image(image) = &c.content else {
            panic!("image read must map to an Image content block")
        };
        assert_eq!(image.mime_type, "image/png");
        assert!(
            image
                .uri
                .as_ref()
                .is_some_and(|u| u.starts_with("data:image/png;base64,"))
        );
        assert_eq!(
            image.data,
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
        );
        let pdf = terminal("call_c6");
        let blocks = pdf.fields.content.as_ref().expect("content");
        assert!(
            blocks.iter().all(|b| {
                !matches!(b, ToolCallContent::Content(c) if matches!(&c.content, ContentBlock::Image(_)))
            }),
            "PDF file part must NOT map to an Image block"
        );
        assert!(diff_of(pdf).is_empty());

        let sh = terminal("call_c7");
        assert_eq!(sh.fields.status, Some(acp::ToolCallStatus::Completed));
        let blocks = sh.fields.content.as_ref().expect("content");
        let ToolCallContent::Content(c) = &blocks[0] else {
            panic!("shell output must map to a text block")
        };
        let ContentBlock::Text(text) = &c.content else {
            panic!("shell output must map to a text block")
        };
        assert_eq!(text.text, "total 42");

        let f = terminal("call_c8");
        assert_eq!(f.fields.status, Some(acp::ToolCallStatus::Failed));
        assert_eq!(f.fields.kind, Some(acp::ToolKind::Edit));
        let blocks = f.fields.content.as_ref().expect("content");
        let ToolCallContent::Content(c) = blocks.last().unwrap() else {
            panic!("last block must be the error text")
        };
        let ContentBlock::Text(last) = &c.content else {
            panic!("last block must be the error text")
        };
        assert_eq!(last.text, "The user declined this tool call");
        let raw = f.fields.raw_output.as_ref().expect("rawOutput");
        assert_eq!(raw["error"], "The user declined this tool call");
    }

    #[test]
    fn locations_follow_the_exactly_one_diff_rule() {
        fn entry(path: &str, body: &str) -> dto::FileEntry {
            dto::FileEntry {
                file_path: Some(path.into()),
                file: None,
                relative_path: None,
                r#type: Some("add".into()),
                status: None,
                patch: Some(format!("Index: {path}\n===\n@@ -0,0 +1 @@\n+{body}\n")),
                additions: Some(1),
                deletions: Some(0),
                move_path: None,
            }
        }

        fn completed_with(meta: dto::ToolMetadata) -> ToolCallUpdate {
            let mut state = MappingState::new();
            let success = dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                base: tool_ref("ses_x", "msg_x", "call_x"),
                content: None,
                metadata: Some(meta),
                executed: None,
            });
            to_updates(&success, &mut state)
                .into_iter()
                .find_map(|u| match u {
                    SessionUpdate::ToolCallUpdate(t)
                        if t.fields.status == Some(ToolCallStatus::Completed) =>
                    {
                        Some(t)
                    }
                    _ => None,
                })
                .expect("completed ToolCallUpdate")
        }

        let single = completed_with(dto::ToolMetadata {
            diff: None,
            filediff: None,
            files: Some(vec![entry("/tmp/opencode/one.txt", "one")]),
            title: None,
            truncated: None,
            diagnostics: None,
            ..Default::default()
        });
        let locs = single
            .fields
            .locations
            .as_ref()
            .expect("single files[] entry carries locations");
        assert_eq!(locs.len(), 1);
        assert_eq!(locs[0].path.to_string_lossy(), "/tmp/opencode/one.txt");

        let multi = completed_with(dto::ToolMetadata {
            diff: None,
            filediff: None,
            files: Some(vec![
                entry("/tmp/opencode/one.txt", "one"),
                entry("/tmp/opencode/two.txt", "two"),
            ]),
            title: None,
            truncated: None,
            diagnostics: None,
            ..Default::default()
        });
        assert!(multi.fields.locations.is_none(), "two diffs ⇒ no locations");

        let none = completed_with(dto::ToolMetadata {
            diff: None,
            filediff: None,
            files: None,
            title: Some("bash".into()),
            truncated: None,
            diagnostics: None,
            ..Default::default()
        });
        assert!(none.fields.locations.is_none(), "no diffs ⇒ no locations");
    }

    #[test]
    fn execution_succeeded_maps_to_end_turn() {
        let events = decode_fixture();
        let end = events
            .iter()
            .find_map(stop_update)
            .expect("fixture has an execution.succeeded");
        match end {
            TurnEnd::EndTurn => {}
            other => panic!("expected EndTurn, got {other:?}"),
        }
    }

    #[test]
    fn execution_failed_maps_to_error_outcome() {
        let ev = dto::SessionEvent::ExecutionFailed(dto::ExecutionFailed {
            session: dto::SessionRef {
                sessionID: "ses_x".into(),
            },
            error: dto::StructuredError {
                kind: Some("internal".into()),
                message: Some("boom".into()),
            },
        });
        match stop_update(&ev) {
            Some(TurnEnd::Error { message }) => assert_eq!(message.as_deref(), Some("boom")),
            other => panic!("expected Error outcome, got {other:?}"),
        }
    }

    #[test]
    fn failure_kind_mapping_table() {
        type Case = (&'static str, fn(&TurnEnd) -> bool, Option<&'static str>);

        fn failed(kind: &str) -> dto::SessionEvent {
            dto::SessionEvent::ExecutionFailed(dto::ExecutionFailed {
                session: dto::SessionRef {
                    sessionID: "ses_x".into(),
                },
                error: dto::StructuredError {
                    kind: Some(kind.into()),
                    message: Some(format!("{kind} boom")),
                },
            })
        }
        let cases: Vec<Case> = vec![
            (
                "provider.auth",
                |t| matches!(t, TurnEnd::AuthRequired { .. }),
                None,
            ),
            ("content-filter", |t| matches!(t, TurnEnd::Refusal), None),
            ("aborted", |t| matches!(t, TurnEnd::Cancelled), None),
            ("length", |t| matches!(t, TurnEnd::MaxTokens), None),
            (
                "internal",
                |t| matches!(t, TurnEnd::Error { .. }),
                Some("internal boom"),
            ),
            (
                "provider.rate_limited",
                |t| matches!(t, TurnEnd::Error { .. }),
                None,
            ),
            ("", |t| matches!(t, TurnEnd::Error { .. }), None),
        ];
        for (kind, check, message) in cases {
            match stop_update(&failed(kind)) {
                Some(outcome) => {
                    assert!(
                        check(&outcome),
                        "kind `{kind}`: unexpected outcome {outcome:?}"
                    );
                    if let Some(expected) = message {
                        let TurnEnd::Error { message } = &outcome else {
                            panic!("kind `{kind}`: expected Error with message");
                        };
                        assert_eq!(message.as_deref(), Some(expected));
                    }
                }
                None => panic!("kind `{kind}`: stop_update returned None"),
            }
        }
    }

    #[test]
    fn execution_interrupted_maps_to_cancelled() {
        let ev = dto::SessionEvent::ExecutionInterrupted(dto::SessionRef {
            sessionID: "ses_x".into(),
        });
        match stop_update(&ev) {
            Some(TurnEnd::Cancelled) => {}
            other => panic!("expected Cancelled, got {other:?}"),
        }
        assert!(
            stop_update(&dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                sessionID: "ses_x".into()
            }))
            .is_none()
        );
    }

    #[test]
    fn permission_events_route_to_session_but_no_updates() {
        let mut state = MappingState::new();
        let asked = dto::SessionEvent::PermissionAsked(dto::PermissionAsked {
            id: "per_x".into(),
            sessionID: "ses_x".into(),
            action: "shell".into(),
            resources: vec!["echo hi".into()],
            save: None,
            metadata: None,
            source: None,
        });
        let replied = dto::SessionEvent::PermissionReplied(dto::PermissionReplied {
            sessionID: "ses_x".into(),
            requestID: "per_x".into(),
            reply: Some("once".into()),
        });
        for ev in [&asked, &replied] {
            assert_eq!(
                event_session_id(ev),
                Some("ses_x"),
                "permission events filter by session"
            );
            assert!(
                to_updates(ev, &mut state).is_empty(),
                "no ACP update counterpart"
            );
        }
    }

    #[test]
    fn tool_input_cache_covers_ended_and_called() {
        let mut state = MappingState::new();
        let ended = dto::SessionEvent::ToolInputEnded(dto::ToolInputEnded {
            base: dto::ToolRef {
                sessionID: "ses_x".into(),
                assistantMessageID: "msg_x".into(),
                id: "call_x".into(),
            },
            text: r#"{"command": "echo hi"}"#.into(),
        });
        let _ = to_updates(&ended, &mut state);
        assert_eq!(
            state.tool_input("call_x"),
            Some(&serde_json::json!({ "command": "echo hi" })),
            "input.ended parses the raw JSON into the cache"
        );
        let called = dto::SessionEvent::ToolCalled(dto::ToolCalled {
            base: dto::ToolRef {
                sessionID: "ses_x".into(),
                assistantMessageID: "msg_x".into(),
                id: "call_x".into(),
            },
            input: serde_json::json!({ "command": "echo hi", "confirmed": true }),
            executed: None,
        });
        let _ = to_updates(&called, &mut state);
        assert_eq!(
            state.tool_input("call_x"),
            Some(&serde_json::json!({ "command": "echo hi", "confirmed": true })),
            "tool.called is authoritative"
        );
        assert_eq!(state.tool_input("call_missing"), None);
        let junk = dto::SessionEvent::ToolInputEnded(dto::ToolInputEnded {
            base: dto::ToolRef {
                sessionID: "ses_x".into(),
                assistantMessageID: "msg_x".into(),
                id: "call_junk".into(),
            },
            text: "{ not json".into(),
        });
        let _ = to_updates(&junk, &mut state);
        assert_eq!(state.tool_input("call_junk"), None);
    }

    #[test]
    fn unmapped_events_produce_no_updates() {
        let mut state = MappingState::new();
        for ev in [
            dto::SessionEvent::ExecutionStarted(dto::SessionRef {
                sessionID: "ses_x".into(),
            }),
            dto::SessionEvent::StepStarted(dto::StepStarted {
                session: dto::SessionRef {
                    sessionID: "ses_x".into(),
                },
                agent: None,
                model: None,
                assistantMessageID: "msg_x".into(),
                snapshot: None,
                started: None,
            }),
            dto::SessionEvent::ToolProgress(dto::ToolProgress {
                base: dto::ToolRef {
                    sessionID: "ses_x".into(),
                    assistantMessageID: "msg_x".into(),
                    id: "call_x".into(),
                },
                metadata: None,
            }),
        ] {
            assert!(
                to_updates(&ev, &mut state).is_empty(),
                "{ev:?} must map to nothing"
            );
        }
    }

    fn dto_session_title() -> String {
        "Current directory listing with ls -la".to_string()
    }

    use agent_client_protocol::v1::schema as acp;

    fn tool_ref(session: &str, msg: &str, id: &str) -> dto::ToolRef {
        dto::ToolRef {
            sessionID: session.into(),
            assistantMessageID: msg.into(),
            id: id.into(),
        }
    }

    #[test]
    fn tool_failed_closes_the_call_and_maps_failed_status() {
        let mut state = MappingState::new();
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_x", "msg_x", "call_x"),
            name: "bash".into(),
        });
        let _ = to_updates(&started, &mut state);
        let failed = dto::SessionEvent::ToolFailed(dto::ToolRefError {
            base: tool_ref("ses_x", "msg_x", "call_x"),
            error: dto::StructuredError {
                kind: Some("tool.execution".into()),
                message: Some("boom".into()),
            },
            content: None,
            metadata: None,
        });
        let updates = to_updates(&failed, &mut state);
        assert_eq!(updates.len(), 1);
        let acp::SessionUpdate::ToolCallUpdate(u) = &updates[0] else {
            panic!("expected a tool_call update")
        };
        assert_eq!(u.tool_call_id.0.as_ref(), "call_x");
        assert_eq!(u.fields.status, Some(acp::ToolCallStatus::Failed));
        assert_eq!(
            u.fields.kind,
            Some(acp::ToolKind::Execute),
            "bash → Execute"
        );
        assert_eq!(
            u.fields.locations,
            Some(vec![]),
            "no input/cwd → empty locations"
        );
        let blocks = u
            .fields
            .content
            .as_ref()
            .expect("failed update carries error text");
        let Some(ToolCallContent::Content(c)) = blocks.first() else {
            panic!("error text block expected")
        };
        let ContentBlock::Text(t) = &c.content else {
            panic!("text block expected")
        };
        assert_eq!(t.text, "boom");
        assert_eq!(
            u.fields.raw_output,
            Some(serde_json::json!({ "error": "boom" }))
        );
        assert!(state.abandon_open_tools().is_empty());
    }

    #[test]
    fn shell_declaration_mounts_the_display_terminal() {
        let mut state = MappingState::new()
            .with_shell_terminal(true)
            .with_cwd("/home/u/proj");
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_x", "msg_x", "call_shell"),
            name: "bash".into(),
        });
        let updates = to_updates(&started, &mut state);
        let SessionUpdate::ToolCall(c) = &updates[0] else {
            panic!("declaration expected")
        };
        let meta = c.meta.as_ref().expect("terminal_info meta");
        let info = meta.get("terminal_info").expect("terminal_info key");
        assert_eq!(
            info.get("terminal_id"),
            Some(&serde_json::json!("term_call_shell"))
        );
        assert_eq!(info.get("cwd"), Some(&serde_json::json!("/home/u/proj")));
        assert_eq!(c.content.len(), 1);
        let ToolCallContent::Terminal(t) = &c.content[0] else {
            panic!("terminal content block expected")
        };
        assert_eq!(t.terminal_id.0.as_ref(), "term_call_shell");

        let mut state = MappingState::new()
            .with_shell_terminal(true)
            .with_cwd("/home/u/proj");
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_x", "msg_x", "call_read"),
            name: "read".into(),
        });
        let updates = to_updates(&started, &mut state);
        let SessionUpdate::ToolCall(c) = &updates[0] else {
            panic!("declaration expected")
        };
        assert!(c.meta.is_none(), "no terminal meta on non-shell calls");
        assert!(c.content.is_empty());
        let mut state = MappingState::new()
            .with_shell_terminal(true)
            .with_cwd("/home/u/proj");
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_x", "msg_x", "call_late"),
            name: "bash".into(),
        });
        let _ = to_updates(&started, &mut state);
        let called = dto::SessionEvent::ToolCalled(dto::ToolCalled {
            base: tool_ref("ses_x", "msg_x", "call_late"),
            input: serde_json::json!({}),
            executed: None,
        });
        let _ = to_updates(&called, &mut state);
        let mut state = MappingState::new()
            .with_shell_terminal(true)
            .with_cwd("/home/u/proj");
        let called = dto::SessionEvent::ToolCalled(dto::ToolCalled {
            base: tool_ref("ses_x", "msg_x", "call_unknown"),
            input: serde_json::json!({}),
            executed: None,
        });
        let updates = to_updates(&called, &mut state);
        let SessionUpdate::ToolCall(c) = &updates[0] else {
            panic!("degenerate declaration expected")
        };
        assert!(
            c.meta.is_none(),
            "a nameless degenerate introduction cannot mount a terminal"
        );
    }

    #[test]
    fn shell_declaration_stays_plain_without_the_flag() {
        let mut state = MappingState::new().with_cwd("/home/u/proj");
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_x", "msg_x", "call_shell"),
            name: "bash".into(),
        });
        let updates = to_updates(&started, &mut state);
        let SessionUpdate::ToolCall(c) = &updates[0] else {
            panic!("declaration expected")
        };
        assert!(c.meta.is_none(), "no terminal_info without the flag");
        assert!(
            c.content.is_empty(),
            "no Terminal content part without the flag"
        );
    }

    #[test]
    fn shell_running_and_failed_updates_carry_the_command_title() {
        let mut state = MappingState::new()
            .with_shell_terminal(true)
            .with_cwd("/home/u/proj");
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_x", "msg_x", "call_s"),
            name: "bash".into(),
        });
        let _ = to_updates(&started, &mut state);
        let input = serde_json::json!({"command": "ls -la", "cwd": "/tmp"});
        let called = dto::SessionEvent::ToolCalled(dto::ToolCalled {
            base: tool_ref("ses_x", "msg_x", "call_s"),
            input: input.clone(),
            executed: None,
        });
        let updates = to_updates(&called, &mut state);
        let SessionUpdate::ToolCallUpdate(u) = &updates[0] else {
            panic!("called update expected — call_s was already declared")
        };
        assert_eq!(u.fields.title.as_deref(), Some("ls -la"), "command title");

        let failed = dto::SessionEvent::ToolFailed(dto::ToolRefError {
            base: tool_ref("ses_x", "msg_x", "call_s"),
            error: dto::StructuredError {
                kind: Some("tool.execution".into()),
                message: Some("boom".into()),
            },
            content: None,
            metadata: None,
        });
        let updates = to_updates(&failed, &mut state);
        let SessionUpdate::ToolCallUpdate(u) = &updates[0] else {
            panic!("failed update expected")
        };
        assert_eq!(
            u.fields.title.as_deref(),
            Some("ls -la"),
            "failed keeps the command title"
        );
        let blocks = u.fields.content.as_ref().expect("error text block");
        let Some(ToolCallContent::Content(c)) = blocks.first() else {
            panic!("text block expected")
        };
        let ContentBlock::Text(t) = &c.content else {
            panic!("text")
        };
        assert_eq!(t.text, "boom");
        assert_eq!(
            u.fields.raw_output,
            Some(serde_json::json!({"error": "boom"}))
        );
    }

    #[test]
    fn shell_success_emits_terminal_exit_and_fallback_output() {
        let success_with = |meta: Option<dto::ToolMetadata>| {
            let mut state = MappingState::new()
                .with_shell_terminal(true)
                .with_cwd("/home/u/proj");
            let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                base: tool_ref("ses_x", "msg_x", "call_s"),
                name: "bash".into(),
            });
            let _ = to_updates(&started, &mut state);
            state.terminal_stream("call_s", "term_call_s".into());
            let success = dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
                base: tool_ref("ses_x", "msg_x", "call_s"),
                content: Some(vec![dto::ToolContent::Text {
                    text: "total 42\n".into(),
                }]),
                metadata: meta,
                executed: Some(true),
            });
            let updates = to_updates(&success, &mut state);
            (state, updates)
        };

        let (_, updates) = success_with(Some(dto::ToolMetadata {
            status: Some("completed".into()),
            exit: Some(0),
            signal: None,
            shellID: Some("sh_1".into()),
            ..Default::default()
        }));
        assert_eq!(updates.len(), 2, "fallback output chunk + completed");
        let SessionUpdate::ToolCallUpdate(fb) = &updates[0] else {
            panic!("fallback chunk first")
        };
        let out = fb
            .meta
            .as_ref()
            .and_then(|m| m.get("terminal_output"))
            .expect("terminal_output on the fallback chunk");
        assert_eq!(
            out.get("terminal_id"),
            Some(&serde_json::json!("term_call_s"))
        );
        assert_eq!(out.get("data"), Some(&serde_json::json!("total 42\n")));
        let SessionUpdate::ToolCallUpdate(completed) = &updates[1] else {
            panic!("completed update second")
        };
        assert_eq!(
            completed.fields.status,
            Some(acp::ToolCallStatus::Completed)
        );
        let exit = completed
            .meta
            .as_ref()
            .and_then(|m| m.get("terminal_exit"))
            .expect("terminal_exit on the completed update");
        assert_eq!(
            exit.get("terminal_id"),
            Some(&serde_json::json!("term_call_s"))
        );
        assert_eq!(exit.get("exit_code"), Some(&serde_json::json!(0)));

        let (state, _) = success_with(Some(dto::ToolMetadata {
            exit: Some(1),
            ..Default::default()
        }));
        assert!(!state.terminal_streams.contains_key("call_s"));

        let mut state = MappingState::new().with_cwd("/home/u/proj");
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_x", "msg_x", "call_r"),
            name: "bash".into(),
        });
        let _ = to_updates(&started, &mut state);
        let stream = state.terminal_stream("call_r", "term_call_r".into());
        stream.streamed.store(true, Ordering::SeqCst);
        let success = dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
            base: tool_ref("ses_x", "msg_x", "call_r"),
            content: Some(vec![dto::ToolContent::Text {
                text: "still running".into(),
            }]),
            metadata: Some(dto::ToolMetadata {
                status: Some("running".into()),
                ..Default::default()
            }),
            executed: Some(true),
        });
        let updates = to_updates(&success, &mut state);
        assert_eq!(updates.len(), 1, "no fallback when output streamed");
        let SessionUpdate::ToolCallUpdate(completed) = &updates[0] else {
            panic!("completed update")
        };
        assert!(
            completed
                .meta
                .as_ref()
                .is_none_or(|m| !m.contains_key("terminal_exit")),
            "no terminal_exit for a still-running shell"
        );
    }

    #[test]
    fn failed_update_maps_payload_diffs_and_metadata_raw_output() {
        let mut state = MappingState::new();
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_x", "msg_x", "call_e"),
            name: "edit".into(),
        });
        let _ = to_updates(&started, &mut state);
        let failed = dto::SessionEvent::ToolFailed(dto::ToolRefError {
            base: tool_ref("ses_x", "msg_x", "call_e"),
            error: dto::StructuredError {
                kind: Some("tool.execution".into()),
                message: Some("no permission".into()),
            },
            content: Some(vec![dto::ToolContent::Text {
                text: "partial".into(),
            }]),
            metadata: Some(dto::ToolMetadata {
                title: Some("f.txt".into()),
                truncated: Some(false),
                ..Default::default()
            }),
        });
        let updates = to_updates(&failed, &mut state);
        let SessionUpdate::ToolCallUpdate(u) = &updates[0] else {
            panic!("failed update")
        };
        let blocks = u.fields.content.as_ref().expect("content");
        assert_eq!(blocks.len(), 2, "payload text + error text");
        let ToolCallContent::Content(c) = &blocks[0] else {
            panic!("payload text block")
        };
        let ContentBlock::Text(t) = &c.content else {
            panic!("text")
        };
        assert_eq!(t.text, "partial");
        let ToolCallContent::Content(c) = &blocks[1] else {
            panic!("error text block")
        };
        let ContentBlock::Text(t) = &c.content else {
            panic!("text")
        };
        assert_eq!(t.text, "no permission");
        assert_eq!(
            u.fields.raw_output,
            Some(serde_json::json!({
                "title": "f.txt",
                "truncated": false,
                "error": "no permission"
            })),
            "metadata verbatim (false survives; only nulls are dropped) + error message"
        );
    }

    #[test]
    fn abandon_open_tools_fails_only_still_open_calls() {
        let mut state = MappingState::new();
        for id in ["call_a", "call_b", "call_c"] {
            let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                base: tool_ref("ses_x", "msg_x", id),
                name: "bash".into(),
            });
            let _ = to_updates(&started, &mut state);
        }
        let success = dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
            base: tool_ref("ses_x", "msg_x", "call_a"),
            content: None,
            metadata: None,
            executed: None,
        });
        let _ = to_updates(&success, &mut state);
        let failed = dto::SessionEvent::ToolFailed(dto::ToolRefError {
            base: tool_ref("ses_x", "msg_x", "call_b"),
            error: dto::StructuredError {
                kind: Some("tool.execution".into()),
                message: None,
            },
            content: None,
            metadata: None,
        });
        let _ = to_updates(&failed, &mut state);

        let abandoned = state.abandon_open_tools();
        assert_eq!(abandoned.len(), 1, "only the still-open call is abandoned");
        let acp::SessionUpdate::ToolCallUpdate(u) = &abandoned[0] else {
            panic!("expected a tool_call update")
        };
        assert_eq!(u.tool_call_id.0.as_ref(), "call_c");
        assert_eq!(u.fields.status, Some(acp::ToolCallStatus::Failed));
        assert_eq!(u.fields.title, Some("Cancelled".into()));
    }

    #[test]
    fn late_tool_name_is_sent_once_without_resetting_the_call() {
        let mut state = MappingState::new();
        let base = tool_ref("ses_x", "msg_x", "call_x");
        let called = dto::SessionEvent::ToolCalled(dto::ToolCalled {
            base: base.clone(),
            input: serde_json::json!({"command": "echo hi"}),
            executed: None,
        });
        let updates = to_updates(&called, &mut state);
        let SessionUpdate::ToolCall(call) = &updates[0] else {
            panic!("expected a tool call declaration")
        };
        assert_eq!(call.name, None);
        assert_eq!(state.abandon_open_tools().len(), 1);

        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base,
            name: "bash".into(),
        });
        let updates = to_updates(&started, &mut state);
        let [SessionUpdate::ToolCallUpdate(update)] = updates.as_slice() else {
            panic!("expected one tool call update")
        };
        assert_eq!(update.fields.name.as_deref(), Some("bash"));
        assert_eq!(update.fields.title, None);
        assert_eq!(update.fields.status, None);
        assert!(to_updates(&started, &mut state).is_empty());
    }

    #[test]
    fn live_turn_introduces_every_call_before_its_first_update() {
        let events = decode_fixture();
        let mut state = MappingState::new();
        let mut introduced: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut declarations = 0usize;
        for ev in &events {
            for u in to_updates(ev, &mut state) {
                match u {
                    SessionUpdate::ToolCall(c) => {
                        declarations += 1;
                        assert!(!c.title.is_empty(), "declared call must carry a title");
                        let id = c.tool_call_id.0.as_ref().to_string();
                        assert!(
                            id.starts_with("call_"),
                            "id must be a real call id, got {id}"
                        );
                        assert!(introduced.insert(id), "an id must be declared at most once");
                    }
                    SessionUpdate::ToolCallUpdate(u) => {
                        let id = u.tool_call_id.0.as_ref().to_string();
                        assert!(
                            introduced.contains(&id),
                            "update for {id} arrived before any tool_call declaration"
                        );
                    }
                    _ => {}
                }
            }
        }
        assert_eq!(declarations, 1, "the live fixture has one tool call");
        assert!(introduced.contains("call_9663d4974690464f98d40e7c"));
        let mut state = MappingState::new();
        let all: Vec<SessionUpdate> = events
            .iter()
            .flat_map(|ev| to_updates(ev, &mut state))
            .collect();
        let SessionUpdate::ToolCall(c) = all
            .iter()
            .find(|u| matches!(u, SessionUpdate::ToolCall(_)))
            .expect("fixture has a declaration")
        else {
            panic!("the fixture's first tool emission must be the declaration")
        };
        assert_eq!(c.title, "write");
        assert_eq!(c.kind, acp::ToolKind::Edit);
    }

    #[test]
    fn called_first_still_introduces_with_in_progress() {
        let mut state = MappingState::new();
        let called = dto::SessionEvent::ToolCalled(dto::ToolCalled {
            base: tool_ref("ses_x", "msg_x", "call_x"),
            input: serde_json::json!({ "command": "ls" }),
            executed: None,
        });
        let updates = to_updates(&called, &mut state);
        assert_eq!(updates.len(), 2, "declaration + update");
        let SessionUpdate::ToolCall(c) = &updates[0] else {
            panic!("first emission must be the initial tool_call")
        };
        assert_eq!(c.tool_call_id.0.as_ref(), "call_x");
        assert_eq!(c.status, acp::ToolCallStatus::InProgress);
        assert_eq!(c.raw_input, Some(serde_json::json!({ "command": "ls" })));
        let SessionUpdate::ToolCallUpdate(u) = &updates[1] else {
            panic!("expected the tool_call update")
        };
        assert_eq!(u.fields.status, Some(acp::ToolCallStatus::InProgress));

        let updates = to_updates(&called, &mut state);
        assert_eq!(updates.len(), 1);
        assert!(matches!(&updates[0], SessionUpdate::ToolCallUpdate(_)));
    }

    #[test]
    fn terminal_first_introduces_with_terminal_status() {
        let mut state = MappingState::new();
        let success = dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
            base: tool_ref("ses_x", "msg_x", "call_ok"),
            content: None,
            metadata: None,
            executed: None,
        });
        let updates = to_updates(&success, &mut state);
        assert_eq!(updates.len(), 2);
        let SessionUpdate::ToolCall(c) = &updates[0] else {
            panic!("success-first must declare the call")
        };
        assert_eq!(c.tool_call_id.0.as_ref(), "call_ok");
        assert_eq!(
            c.status,
            acp::ToolCallStatus::Completed,
            "terminal status, not pending"
        );
        assert_eq!(c.title, "call_ok", "no title anywhere → the id fallback");

        let mut state = MappingState::new();
        let failed = dto::SessionEvent::ToolFailed(dto::ToolRefError {
            base: tool_ref("ses_x", "msg_x", "call_err"),
            error: dto::StructuredError {
                kind: Some("tool.execution".into()),
                message: Some("boom".into()),
            },
            content: None,
            metadata: None,
        });
        let updates = to_updates(&failed, &mut state);
        assert_eq!(updates.len(), 2);
        let SessionUpdate::ToolCall(c) = &updates[0] else {
            panic!("failure-first must declare the call")
        };
        assert_eq!(c.status, acp::ToolCallStatus::Failed);
        let SessionUpdate::ToolCallUpdate(u) = &updates[1] else {
            panic!("expected the tool_call update")
        };
        assert_eq!(u.fields.status, Some(acp::ToolCallStatus::Failed));
    }

    #[test]
    fn tool_kind_mapping_follows_the_official_table() {
        let mut state = MappingState::new();
        for (name, kind) in [
            ("bash", acp::ToolKind::Execute),
            ("shell", acp::ToolKind::Execute),
            ("BASH", acp::ToolKind::Execute),
            ("webfetch", acp::ToolKind::Fetch),
            ("edit", acp::ToolKind::Edit),
            ("apply_patch", acp::ToolKind::Edit),
            ("patch", acp::ToolKind::Edit),
            ("write", acp::ToolKind::Edit),
            ("grep", acp::ToolKind::Search),
            ("glob", acp::ToolKind::Search),
            ("context", acp::ToolKind::Search),
            ("context7_resolve_library_id", acp::ToolKind::Search),
            ("context7_get_library_docs", acp::ToolKind::Search),
            ("read", acp::ToolKind::Read),
            ("weird_custom_tool", acp::ToolKind::Other),
        ] {
            let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                base: tool_ref("ses_x", "msg_x", &format!("call_{name}")),
                name: name.into(),
            });
            let updates = to_updates(&started, &mut state);
            let SessionUpdate::ToolCall(c) = &updates[0] else {
                panic!("expected the initial tool_call")
            };
            assert_eq!(c.kind, kind, "kind for {name}");
        }
        assert_eq!(tool_kind("task"), acp::ToolKind::Think);
        assert_eq!(tool_kind("subagent"), acp::ToolKind::Think);
    }

    #[test]
    fn spawner_name_check_is_case_insensitive() {
        for name in ["task", "TASK", "Task", "subagent", "SUBAGENT", "SuBaGeNt"] {
            assert!(is_spawner_name(name), "{name} is a spawner");
            assert_eq!(tool_kind(name), acp::ToolKind::Think, "kind for {name}");
        }
        for name in ["tasky", "subagentx", "read", "bash", ""] {
            assert!(!is_spawner_name(name), "{name} is not a spawner");
        }
        let mut state = MappingState::new();
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_x", "msg_x", "call_tsk"),
            name: "TASK".into(),
        });
        assert!(
            to_updates(&started, &mut state).is_empty(),
            "spawner input.started emits nothing"
        );
        let ended = dto::SessionEvent::ToolInputEnded(dto::ToolInputEnded {
            base: tool_ref("ses_x", "msg_x", "call_tsk"),
            text: "{\"agent\":\"explorer\"}".into(),
        });
        let updates = to_updates(&ended, &mut state);
        let SessionUpdate::ToolCall(c) = &updates[0] else {
            panic!("upper-case task must declare at input.ended")
        };
        assert_eq!(c.kind, acp::ToolKind::Think, "declared with Think");
    }

    #[test]
    fn called_update_derives_kind_and_locations() {
        fn called(name: &str, input: serde_json::Value) -> ToolCallUpdate {
            let mut state = MappingState::new().with_cwd("/home/u/proj");
            let ev = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                base: tool_ref("ses_x", "msg_x", "call_x"),
                name: name.into(),
            });
            let _ = to_updates(&ev, &mut state);
            let updates = to_updates(
                &dto::SessionEvent::ToolCalled(dto::ToolCalled {
                    base: tool_ref("ses_x", "msg_x", "call_x"),
                    input,
                    executed: None,
                }),
                &mut state,
            );
            updates
                .into_iter()
                .find_map(|u| match u {
                    SessionUpdate::ToolCallUpdate(u) => Some(u),
                    _ => None,
                })
                .expect("called update")
        }

        let u = called("bash", serde_json::json!({ "command": "ls" }));
        assert_eq!(
            u.fields.locations,
            Some(vec![ToolCallLocation::new("/home/u/proj")])
        );
        let u = called("bash", serde_json::json!({ "workdir": "/abs/dir" }));
        assert_eq!(
            u.fields.locations,
            Some(vec![ToolCallLocation::new("/abs/dir")])
        );
        let u = called("SHELL", serde_json::json!({ "workdir": "rel/dir" }));
        assert_eq!(
            u.fields.locations,
            Some(vec![ToolCallLocation::new("/home/u/proj/rel/dir")])
        );
        let u = called("bash", serde_json::json!({ "cwd": "/fallback" }));
        assert_eq!(
            u.fields.locations,
            Some(vec![ToolCallLocation::new("/fallback")])
        );

        let u = called("read", serde_json::json!({ "path": "/etc/hosts" }));
        assert_eq!(u.fields.kind, Some(acp::ToolKind::Read));
        assert_eq!(
            u.fields.locations,
            Some(vec![ToolCallLocation::new("/etc/hosts")])
        );

        let u = called("edit", serde_json::json!({ "filePath": "/a.txt" }));
        assert_eq!(u.fields.kind, Some(acp::ToolKind::Edit));
        assert_eq!(
            u.fields.locations,
            Some(vec![ToolCallLocation::new("/a.txt")])
        );
        let u = called("apply_patch", serde_json::json!({ "filepath": "/b.txt" }));
        assert_eq!(
            u.fields.locations,
            Some(vec![ToolCallLocation::new("/b.txt")])
        );
        let u = called(
            "write",
            serde_json::json!({ "path": "/c.txt", "filePath": "/skip.txt" }),
        );
        assert_eq!(
            u.fields.locations,
            Some(vec![ToolCallLocation::new("/c.txt")])
        );

        let u = called("custom_tool", serde_json::json!({ "path": "/x" }));
        assert_eq!(u.fields.kind, Some(acp::ToolKind::Other));
        assert_eq!(u.fields.locations, Some(vec![]));
    }

    #[test]
    fn usage_update_gates_on_step_tokens_and_size() {
        fn step(tokens: Option<dto::Usage>) -> dto::SessionEvent {
            dto::SessionEvent::StepEnded(dto::StepEnded {
                session: dto::SessionRef {
                    sessionID: "ses_x".into(),
                },
                assistantMessageID: "msg_x".into(),
                finish: None,
                rawFinish: None,
                cost: None,
                tokens,
                snapshot: None,
                files: None,
            })
        }
        fn usage(cumulative: Option<dto::Usage>) -> dto::SessionEvent {
            dto::SessionEvent::UsageUpdated(dto::UsageUpdated {
                session: dto::SessionRef {
                    sessionID: "ses_x".into(),
                },
                cost: Some(0.5),
                tokens: cumulative,
            })
        }
        fn map(limit: Option<u64>, tokens: Option<dto::Usage>) -> Vec<SessionUpdate> {
            let mut state = MappingState::new().with_context_limit(limit);
            let mut out = to_updates(&step(tokens.clone()), &mut state);
            out.extend(to_updates(
                &usage(Some(dto::Usage {
                    input: Some(999),
                    output: Some(999),
                    reasoning: None,
                    cache: None,
                })),
                &mut state,
            ));
            out
        }
        let tokens = Some(dto::Usage {
            input: Some(10),
            output: Some(20),
            reasoning: Some(4),
            cache: Some(dto::CacheUsage {
                read: Some(100),
                write: Some(8),
            }),
        });
        let out = map(Some(200_000), tokens.clone());
        assert_eq!(out.len(), 1);
        let SessionUpdate::UsageUpdate(u) = &out[0] else {
            panic!("usage update expected")
        };
        assert_eq!(u.used, 142);
        assert_eq!(u.size, 200_000);
        assert_eq!(u.cost.as_ref().map(|c| c.amount), Some(0.5));
        assert_eq!(u.cost.as_ref().map(|c| c.currency.as_str()), Some("USD"));
        let mut state = MappingState::new().with_context_limit(Some(200_000));
        assert!(to_updates(&usage(tokens.clone()), &mut state).is_empty());
        assert!(map(None, tokens.clone()).is_empty());
        assert!(map(Some(200_000), Some(dto::Usage::default())).is_empty());
        let mut state = MappingState::new().with_context_limit(Some(200_000));
        let failed = dto::SessionEvent::StepFailed(dto::StepFailed {
            session: dto::SessionRef {
                sessionID: "ses_x".into(),
            },
            assistantMessageID: "msg_x".into(),
            error: dto::StructuredError {
                kind: Some("tool.execution".into()),
                message: Some("boom".into()),
            },
            finish: None,
            tokens: Some(dto::Usage {
                input: Some(7),
                output: Some(3),
                reasoning: None,
                cache: None,
            }),
        });
        assert!(
            to_updates(&failed, &mut state).is_empty(),
            "step.failed maps nothing"
        );
        let out = to_updates(
            &usage(Some(dto::Usage {
                input: Some(999),
                output: None,
                reasoning: None,
                cache: None,
            })),
            &mut state,
        );
        assert_eq!(out.len(), 1);
        let SessionUpdate::UsageUpdate(u) = &out[0] else {
            panic!("usage update expected")
        };
        assert_eq!(u.used, 10, "7+3 from the FAILED step");
    }

    fn aft_successes(path: &str) -> Vec<dto::ToolSuccess> {
        let raw = aft_fixture(path);
        let mut out = Vec::new();
        for line in raw.lines() {
            let line = line.trim();
            if !line.starts_with("data: ") || line == "data: " {
                continue;
            }
            let env: dto::EventEnvelope =
                serde_json::from_str(&line[6..]).expect("envelope parses");
            if let Some(dto::SessionEvent::ToolSuccess(t)) = dto::decode_event(&env.kind, &env.data)
            {
                out.push(t);
            }
        }
        out
    }

    fn aft_fixture(name: &str) -> &'static str {
        match name {
            "aft-tool-turn" => include_str!("../../tests/fixtures/aft-tool-turn.sse"),
            "aft-image-read" => include_str!("../../tests/fixtures/aft-image-read.sse"),
            other => panic!("unknown aft fixture {other}"),
        }
    }

    #[test]
    fn aft_image_content_maps_to_image_block_and_no_aft_drops_it() {
        let successes = aft_successes("aft-image-read");
        assert_eq!(successes.len(), 1);

        let mut state = MappingState::new();
        let updates = to_updates(
            &dto::SessionEvent::ToolSuccess(successes[0].clone()),
            &mut state,
        );
        assert_eq!(updates.len(), 2);
        let acp::SessionUpdate::ToolCall(c) = &updates[0] else {
            panic!("expected the initial tool_call declaration")
        };
        assert_eq!(c.tool_call_id.0.as_ref(), "call_45f029f2a7754b23a4c05df2");
        assert_eq!(c.status, acp::ToolCallStatus::Completed);
        let acp::SessionUpdate::ToolCallUpdate(u) = &updates[1] else {
            panic!("expected a tool_call update")
        };
        let blocks = u.fields.content.as_ref().expect("content present");
        assert_eq!(blocks.len(), 2, "text + image");

        let acp::ToolCallContent::Content(c) = &blocks[1] else {
            panic!("image must map to a Content block, got {:?}", blocks[1]);
        };
        let acp::ContentBlock::Image(img) = &c.content else {
            panic!("expected an image block, got {:?}", c.content);
        };
        assert_eq!(img.mime_type, "image/png");
        assert!(
            img.data.starts_with("iVBORw0KGgo"),
            "base64 payload after the data-URI prefix"
        );
        assert!(
            !img.data.contains("data:"),
            "the data-URI prefix must be stripped from the payload"
        );
        assert_eq!(
            img.uri.as_deref(),
            Some(
                "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
            )
        );

        let mut no_aft = MappingState::new().with_no_aft(true);
        let updates = to_updates(
            &dto::SessionEvent::ToolSuccess(successes[0].clone()),
            &mut no_aft,
        );
        let acp::SessionUpdate::ToolCallUpdate(u) = &updates[1] else {
            panic!("expected a tool_call update")
        };
        let blocks = u.fields.content.as_ref().expect("content present");
        assert_eq!(blocks.len(), 1, "image dropped under --no-aft");
        assert!(
            matches!(&blocks[0], acp::ToolCallContent::Content(c) if matches!(&c.content, acp::ContentBlock::Text(_)))
        );
    }

    #[test]
    fn aft_diff_primary_and_fallback_blocks() {
        let successes = aft_successes("aft-tool-turn");
        assert_eq!(successes.len(), 3);

        let mut state = MappingState::new();
        let n_diffs: Vec<usize> = successes
            .iter()
            .map(|t| {
                let updates = to_updates(&dto::SessionEvent::ToolSuccess(t.clone()), &mut state);
                assert!(matches!(&updates[0], acp::SessionUpdate::ToolCall(_)));
                let acp::SessionUpdate::ToolCallUpdate(u) = &updates[1] else {
                    panic!("expected a tool_call update")
                };
                u.fields
                    .content
                    .as_ref()
                    .map(|blocks| {
                        blocks
                            .iter()
                            .filter(|b| matches!(b, acp::ToolCallContent::Diff(_)))
                            .count()
                    })
                    .unwrap_or(0)
            })
            .collect();
        assert_eq!(n_diffs[0], 0, "the read carries no file changes");
        assert_eq!(n_diffs[1], 1, "the edit's filediff maps to one Diff block");
        assert_eq!(
            n_diffs[2], 1,
            "the apply_patch's diff-string fallback maps too"
        );
    }

    #[test]
    fn retry_scheduled_pushes_meta_and_step_started_clears_it() {
        let mut state = MappingState::new();
        let retry = dto::SessionEvent::RetryScheduled(dto::RetryScheduled {
            sessionID: "ses_x".into(),
            attempt: Some(2),
            nextRetryAt: Some(serde_json::json!({"ms": 1790930000000u64})),
            error: Some(dto::StructuredError {
                kind: Some("provider.internal".into()),
                message: Some("retrying".into()),
            }),
        });
        let updates = to_updates(&retry, &mut state);
        assert_eq!(
            updates.len(),
            1,
            "retry.scheduled → one session_info_update"
        );
        let acp::SessionUpdate::SessionInfoUpdate(info) = &updates[0] else {
            panic!("expected session_info_update")
        };
        let meta = info.meta.as_ref().expect("_meta present");
        let obj = meta
            .get("opencode/retry")
            .and_then(|v| v.as_object())
            .expect("retry object");
        assert_eq!(obj.get("attempt"), Some(&serde_json::json!(2)));
        assert_eq!(
            obj.get("nextRetryAt"),
            Some(&serde_json::json!({"ms": 1790930000000u64}))
        );
        assert_eq!(
            obj.get("error").and_then(|e| e.get("type")),
            Some(&serde_json::json!("provider.internal"))
        );
        assert_eq!(state.retry_meta(), Some(&serde_json::json!(obj)));

        let started = dto::SessionEvent::StepStarted(dto::StepStarted {
            session: dto::SessionRef {
                sessionID: "ses_x".into(),
            },
            agent: None,
            model: None,
            assistantMessageID: "msg_x".into(),
            snapshot: None,
            started: None,
        });
        let updates = to_updates(&started, &mut state);
        assert_eq!(updates.len(), 1, "clear pushes one update");
        let acp::SessionUpdate::SessionInfoUpdate(info) = &updates[0] else {
            panic!("expected session_info_update")
        };
        assert_eq!(
            info.meta.as_ref().and_then(|m| m.get("opencode/retry")),
            Some(&serde_json::Value::Null)
        );
        assert_eq!(state.retry_meta(), None, "pending retry cleared");
        assert!(to_updates(&started, &mut state).is_empty());
    }

    #[test]
    fn compaction_events_push_compaction_meta() {
        let mut state = MappingState::new();
        let started = dto::SessionEvent::CompactionStarted(dto::CompactionStarted {
            sessionID: "ses_x".into(),
            reason: Some("manual".into()),
            recent: Some("".into()),
            inputID: Some("msg_inbox_1".into()),
        });
        let updates = to_updates(&started, &mut state);
        let acp::SessionUpdate::SessionInfoUpdate(info) = &updates[0] else {
            panic!("expected session_info_update")
        };
        let obj = info
            .meta
            .as_ref()
            .and_then(|m| m.get("opencode/compaction"))
            .and_then(|v| v.as_object())
            .expect("compaction object");
        assert_eq!(obj.get("status"), Some(&serde_json::json!("started")));
        assert_eq!(
            obj.get("messageId"),
            Some(&serde_json::json!("msg_inbox_1"))
        );

        let failed = dto::SessionEvent::CompactionFailed(dto::CompactionFailed {
            sessionID: "ses_x".into(),
            reason: Some("manual".into()),
            inputID: Some("msg_inbox_1".into()),
            error: Some(dto::StructuredError {
                kind: Some("compaction.unavailable".into()),
                message: Some("Nothing to compact yet".into()),
            }),
        });
        let updates = to_updates(&failed, &mut state);
        let acp::SessionUpdate::SessionInfoUpdate(info) = &updates[0] else {
            panic!("expected session_info_update")
        };
        let obj = info
            .meta
            .as_ref()
            .and_then(|m| m.get("opencode/compaction"))
            .and_then(|v| v.as_object())
            .expect("compaction object");
        assert_eq!(obj.get("status"), Some(&serde_json::json!("failed")));
        assert_eq!(
            obj.get("error").and_then(|e| e.get("message")),
            Some(&serde_json::json!("Nothing to compact yet"))
        );
        let ended = dto::SessionEvent::CompactionEnded(dto::CompactionEnded {
            sessionID: "ses_x".into(),
            reason: None,
            inputID: None,
            text: None,
        });
        let updates = to_updates(&ended, &mut state);
        let acp::SessionUpdate::SessionInfoUpdate(info) = &updates[0] else {
            panic!("expected session_info_update")
        };
        assert_eq!(
            info.meta
                .as_ref()
                .and_then(|m| m.get("opencode/compaction"))
                .and_then(|v| v.get("status")),
            Some(&serde_json::json!("ended"))
        );
    }

    #[test]
    fn advertised_client_gets_native_compaction_updates() {
        let mut state = MappingState::new().with_compaction(true);
        let compaction_id = |u: &acp::SessionUpdate| -> String {
            match u {
                acp::SessionUpdate::CompactionUpdate(c) => c.compaction_id.0.to_string(),
                acp::SessionUpdate::CompactionSummaryChunk(c) => c.compaction_id.0.to_string(),
                other => panic!("expected a compaction update, got {other:?}"),
            }
        };

        let started = dto::SessionEvent::CompactionStarted(dto::CompactionStarted {
            sessionID: "ses_x".into(),
            reason: Some("manual".into()),
            recent: Some("".into()),
            inputID: Some("msg_inbox_1".into()),
        });
        let updates = to_updates(&started, &mut state);
        assert!(matches!(
            &updates[0],
            acp::SessionUpdate::CompactionUpdate(c)
                if c.status == acp::CompactionStatus::InProgress
        ));
        let id = compaction_id(&updates[0]);

        let delta = dto::SessionEvent::CompactionDelta(dto::CompactionDelta {
            sessionID: "ses_x".into(),
            text: "## Objective\n".into(),
        });
        let updates = to_updates(&delta, &mut state);
        let acp::SessionUpdate::CompactionSummaryChunk(chunk) = &updates[0] else {
            panic!("expected compaction_summary_chunk");
        };
        assert_eq!(chunk.compaction_id.0.to_string(), id);
        assert!(matches!(&chunk.content, acp::ContentBlock::Text(t) if t.text == "## Objective\n"));

        let ended = dto::SessionEvent::CompactionEnded(dto::CompactionEnded {
            sessionID: "ses_x".into(),
            reason: Some("manual".into()),
            inputID: None,
            text: Some("## Objective\n- ship it".into()),
        });
        let updates = to_updates(&ended, &mut state);
        let acp::SessionUpdate::CompactionUpdate(c) = &updates[0] else {
            panic!("expected compaction_update");
        };
        assert_eq!(c.status, acp::CompactionStatus::Completed);
        assert_eq!(c.compaction_id.0.to_string(), id);
        let summary = c.summary.value().expect("summary present");
        assert!(
            matches!(&summary[0], acp::ContentBlock::Text(t) if t.text == "## Objective\n- ship it")
        );

        let failed = dto::SessionEvent::CompactionFailed(dto::CompactionFailed {
            sessionID: "ses_x".into(),
            reason: Some("auto".into()),
            inputID: None,
            error: Some(dto::StructuredError {
                kind: Some("compaction.unavailable".into()),
                message: Some("Nothing to compact yet".into()),
            }),
        });
        let updates = to_updates(&failed, &mut state);
        let acp::SessionUpdate::CompactionUpdate(c) = &updates[0] else {
            panic!("expected compaction_update");
        };
        assert_eq!(c.status, acp::CompactionStatus::Failed);
        assert_ne!(c.compaction_id.0.as_ref(), id);
        assert_eq!(
            c.error.value().map(String::as_str),
            Some("Nothing to compact yet")
        );
    }

    #[test]
    fn native_compaction_omits_empty_summary_and_drops_unadvertised_delta() {
        let mut state = MappingState::new().with_compaction(true);
        let ended = dto::SessionEvent::CompactionEnded(dto::CompactionEnded {
            sessionID: "ses_x".into(),
            reason: None,
            inputID: None,
            text: Some(String::new()),
        });
        let updates = to_updates(&ended, &mut state);
        let acp::SessionUpdate::CompactionUpdate(c) = &updates[0] else {
            panic!("expected compaction_update");
        };
        assert!(c.summary.is_undefined());

        let mut fallback = MappingState::new();
        let delta = dto::SessionEvent::CompactionDelta(dto::CompactionDelta {
            sessionID: "ses_x".into(),
            text: "fragment".into(),
        });
        assert!(to_updates(&delta, &mut fallback).is_empty());
    }

    #[test]
    fn interrupted_compaction_clears_partial_summary_and_closes_once() {
        let mut state = MappingState::new().with_compaction(true);
        let delta = dto::SessionEvent::CompactionDelta(dto::CompactionDelta {
            sessionID: "ses_x".into(),
            text: "partial".into(),
        });
        let updates = to_updates(&delta, &mut state);
        let SessionUpdate::CompactionSummaryChunk(chunk) = &updates[0] else {
            panic!("expected a summary chunk");
        };
        let late_start = dto::SessionEvent::CompactionStarted(dto::CompactionStarted {
            sessionID: "ses_x".into(),
            reason: Some("manual".into()),
            recent: None,
            inputID: Some("msg_manual".into()),
        });
        let start_updates = to_updates(&late_start, &mut state);
        assert!(matches!(
            &start_updates[0],
            SessionUpdate::CompactionUpdate(update) if update.compaction_id == chunk.compaction_id
        ));
        let Some(SessionUpdate::CompactionUpdate(update)) =
            state.settle_compaction(CompactionStatus::Cancelled)
        else {
            panic!("expected a terminal compaction update");
        };
        assert_eq!(update.compaction_id, chunk.compaction_id);
        assert_eq!(update.status, CompactionStatus::Cancelled);
        assert!(update.summary.value().is_some_and(Vec::is_empty));
        assert!(
            state
                .settle_compaction(CompactionStatus::Cancelled)
                .is_none()
        );
    }

    #[test]
    fn child_compactions_keep_the_marker() {
        let mut state = MappingState::new().with_compaction(true);
        let mut track = child_track("ses_child", "Explore");
        let started = dto::SessionEvent::CompactionStarted(dto::CompactionStarted {
            sessionID: "ses_child".into(),
            reason: Some("manual".into()),
            recent: Some(String::new()),
            inputID: Some("msg_inbox_child".into()),
        });
        let (updates, _) = to_child_updates(&started, &mut state, &mut track);
        let acp::SessionUpdate::SessionInfoUpdate(info) = &updates[0] else {
            panic!("expected the marker session_info_update");
        };
        let obj = info
            .meta
            .as_ref()
            .and_then(|m| m.get("opencode/compaction"))
            .and_then(|v| v.as_object())
            .expect("compaction marker");
        assert_eq!(obj.get("status"), Some(&serde_json::json!("started")));

        let delta = dto::SessionEvent::CompactionDelta(dto::CompactionDelta {
            sessionID: "ses_child".into(),
            text: "fragment".into(),
        });
        let (updates, _) = to_child_updates(&delta, &mut state, &mut track);
        assert!(updates.is_empty());
    }

    fn child_track(id: &str, title: &str) -> ChildTrack {
        let mut t = ChildTrack::new(id, title);
        t.parent_call = Some(format!("call_task_{id}"));
        t
    }

    fn subagent_info(
        meta: &serde_json::Map<String, serde_json::Value>,
    ) -> serde_json::Map<String, serde_json::Value> {
        meta.get(SUBAGENT_META_KEY)
            .and_then(|v| v.as_object())
            .cloned()
            .expect("subagent_session_info present")
    }

    #[test]
    fn child_events_map_to_plain_ids_and_count_entries() {
        let mut state = MappingState::new();
        let mut track = child_track("ses_child_1", "Explore the repo");

        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_child_1", "msg_c1", "call_c1"),
            name: "grep".into(),
        });
        let (updates, card) = to_child_updates(&started, &mut state, &mut track);
        assert_eq!(updates.len(), 2, "declaration + update");
        let acp::SessionUpdate::ToolCall(c) = &updates[0] else {
            panic!("expected the initial tool_call declaration")
        };
        assert_eq!(c.tool_call_id.0.as_ref(), "call_c1");
        assert_eq!(c.title, "grep");
        assert_eq!(
            c.kind,
            acp::ToolKind::Search,
            "grep → Search (official table)"
        );
        let (call_id, content) = card.expect("input.started is a card boundary");
        assert_eq!(call_id, "call_task_ses_child_1");
        let acp::ToolCallContent::Content(block) = &content[0] else {
            panic!("card line is a text block")
        };
        let acp::ContentBlock::Text(t) = &block.content else {
            panic!("text")
        };
        assert_eq!(t.text, "Explore the repo: grep");
        assert_eq!(track.entries, 1, "one tool call entry");

        let called = dto::SessionEvent::ToolCalled(dto::ToolCalled {
            base: tool_ref("ses_child_1", "msg_c1", "call_c1"),
            input: serde_json::json!({ "pattern": "**/*.rs" }),
            executed: None,
        });
        let (updates, card) = to_child_updates(&called, &mut state, &mut track);
        assert_eq!(updates.len(), 1, "already declared — update only");
        let acp::SessionUpdate::ToolCallUpdate(u) = &updates[0] else {
            panic!("called maps to an update")
        };
        assert_eq!(u.fields.status, Some(acp::ToolCallStatus::InProgress));
        let (_, content) = card.expect("called is a card boundary");
        let acp::ToolCallContent::Content(block) = content.last().expect("newest line") else {
            panic!()
        };
        let acp::ContentBlock::Text(t) = &block.content else {
            panic!()
        };
        assert_eq!(t.text, "Explore the repo: grep **/*.rs");
        assert_eq!(track.entries, 1, "same call id counts once");

        let started2 = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_child_1", "msg_c2", "call_c2"),
            name: "read".into(),
        });
        let _ = to_child_updates(&started2, &mut state, &mut track);
        assert_eq!(track.entries, 2);
        assert_eq!(
            track.card_content().len(),
            3,
            "started + called + started2 lines"
        );

        for i in 0..8 {
            let ev = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                base: tool_ref("ses_child_1", "msg_c2", &format!("call_more_{i}")),
                name: "bash".into(),
            });
            let _ = to_child_updates(&ev, &mut state, &mut track);
        }
        assert_eq!(track.card_content().len(), MAX_CARD_LINES);
    }

    #[test]
    fn child_prompt_and_text_chunks_address_the_child_and_count_entries() {
        let mut state = MappingState::new();
        let mut track = child_track("ses_child_1", "t");

        let inbox = dto::SessionEvent::InboxEnqueued(dto::InboxEnqueued {
            inboxID: "msg_inbox_child".into(),
            sessionID: Some("ses_child_1".into()),
            item: Some(dto::InboxEventItem {
                kind: Some("user".into()),
                payload: Some(dto::InboxPayload {
                    text: Some(
                        "You are a subagent spawned by another session.\nDo the thing".into(),
                    ),
                    files: None,
                }),
            }),
        });
        let (updates, card) = to_child_updates(&inbox, &mut state, &mut track);
        assert!(card.is_none(), "inbox is not a card boundary");
        assert_eq!(updates.len(), 1);
        let acp::SessionUpdate::UserMessageChunk(c) = &updates[0] else {
            panic!("expected user chunk")
        };
        assert_eq!(
            c.message_id.as_ref().map(|m| m.0.as_ref()),
            Some("msg_inbox_child")
        );
        assert_eq!(track.entries, 1, "the user prompt is one entry");

        for _ in 0..3 {
            let ev = dto::SessionEvent::ReasoningDelta(dto::TextDelta {
                base: dto::OrdinalRef {
                    sessionID: "ses_child_1".into(),
                    assistantMessageID: "msg_child_a".into(),
                    ordinal: Some(0),
                },
                delta: "think".into(),
            });
            let (updates, card) = to_child_updates(&ev, &mut state, &mut track);
            assert!(card.is_none());
            assert!(matches!(
                &updates[0],
                acp::SessionUpdate::AgentThoughtChunk(_)
            ));
        }
        assert_eq!(track.entries, 2, "one entry per distinct assistant message");
        let text = dto::SessionEvent::TextDelta(dto::TextDelta {
            base: dto::OrdinalRef {
                sessionID: "ses_child_1".into(),
                assistantMessageID: "msg_child_b".into(),
                ordinal: Some(0),
            },
            delta: "answer".into(),
        });
        let (updates, _) = to_child_updates(&text, &mut state, &mut track);
        assert!(matches!(
            &updates[0],
            acp::SessionUpdate::AgentMessageChunk(_)
        ));
        assert_eq!(track.entries, 3);
    }

    #[test]
    fn count_entry_records_matches_live_slice_math() {
        let record = |kind: &str, tools: usize| crate::dto::MessageRecord {
            kind: kind.into(),
            id: "msg_x".into(),
            files: None,
            text: None,
            agent: None,
            model: None,
            content: Some(
                (0..tools)
                    .map(|i| crate::dto::Part::Tool {
                        id: format!("call_{i}"),
                        name: "read".into(),
                        executed: Some(true),
                        state: crate::dto::ToolState::Completed {
                            input: serde_json::Value::Null,
                            content: None,
                            metadata: None,
                        },
                        time: None,
                    })
                    .collect(),
            ),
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
        let records = vec![
            record("user", 0),
            record("assistant", 2),
            record("assistant", 0),
            record("idle", 0),
        ];
        assert_eq!(count_entry_records(&records), 5);
    }

    #[test]
    fn tracker_pairs_created_child_with_oldest_spawner_call() {
        let mut tracker = SubagentTracker::default();
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_parent", "msg_p", "call_task_1"),
            name: "subagent".into(),
        });
        let out = track_event(&mut tracker, &started, "ses_parent");
        assert!(out.announce.is_none() && out.complete.is_none());
        let started2 = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_parent", "msg_p", "call_task_2"),
            name: "task".into(),
        });
        let _ = track_event(&mut tracker, &started2, "ses_parent");

        let created = dto::SessionEvent::SessionCreated(dto::SessionCreated {
            sessionID: Some("ses_child_a".into()),
            parentID: Some("ses_parent".into()),
            title: Some("Child A".into()),
            ..Default::default()
        });
        let out = track_event(&mut tracker, &created, "ses_parent");
        let (child_id, call_id, meta) = out.announce.expect("first child announces");
        assert_eq!(child_id, "ses_child_a");
        assert_eq!(call_id, "call_task_1", "oldest unpaired call wins");
        let info = subagent_info(&meta);
        assert_eq!(
            info.get("session_id").and_then(|v| v.as_str()),
            Some("ses_child_a")
        );
        assert_eq!(info.get("message_start_index"), Some(&serde_json::json!(0)));
        assert_eq!(
            info.get("message_end_index"),
            Some(&serde_json::Value::Null)
        );

        let created2 = dto::SessionEvent::SessionCreated(dto::SessionCreated {
            sessionID: Some("ses_child_b".into()),
            parentID: Some("ses_parent".into()),
            title: Some("Child B".into()),
            ..Default::default()
        });
        let out = track_event(&mut tracker, &created2, "ses_parent");
        let (_, call_id, _) = out.announce.expect("second child announces");
        assert_eq!(call_id, "call_task_2");
        assert_eq!(tracker.call_child("call_task_1"), Some("ses_child_a"));
        assert_eq!(tracker.call_child("call_task_2"), Some("ses_child_b"));

        let out = track_event(&mut tracker, &created2, "ses_parent");
        assert!(out.announce.is_none() && out.complete.is_none());
    }

    #[test]
    fn tracker_pairs_continuation_via_input_session_id() {
        let mut tracker = SubagentTracker::default();
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_parent", "msg_p", "call_task_1"),
            name: "subagent".into(),
        });
        let _ = track_event(&mut tracker, &started, "ses_parent");
        let created = dto::SessionEvent::SessionCreated(dto::SessionCreated {
            sessionID: Some("ses_child".into()),
            parentID: Some("ses_parent".into()),
            title: Some("Child".into()),
            ..Default::default()
        });
        let _ = track_event(&mut tracker, &created, "ses_parent");
        tracker
            .child_mut("ses_child")
            .unwrap()
            .record_message("msg_in1");
        tracker
            .child_mut("ses_child")
            .unwrap()
            .record_tool("call_c1");
        assert_eq!(tracker.child("ses_child").unwrap().entries, 2);

        let called = dto::SessionEvent::ToolCalled(dto::ToolCalled {
            base: tool_ref("ses_parent", "msg_p2", "call_task_2"),
            input: serde_json::json!({
                "agent": "explorer",
                "prompt": "continue",
                "sessionID": "ses_child"
            }),
            executed: None,
        });
        let out = track_event(&mut tracker, &called, "ses_parent");
        let (child_id, call_id, meta) = out.announce.expect("continuation announces");
        assert_eq!(child_id, "ses_child");
        assert_eq!(call_id, "call_task_2");
        let info = subagent_info(&meta);
        assert_eq!(
            info.get("message_start_index"),
            Some(&serde_json::json!(2)),
            "the re-slice starts at the accumulated entry count"
        );
        tracker
            .child_mut("ses_child")
            .unwrap()
            .record_tool("call_c2");
        let child_done = dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
            sessionID: "ses_child".into(),
        });
        let out = track_event(&mut tracker, &child_done, "ses_parent");
        let settle = out.settle.expect("child end settles the card");
        assert_eq!(settle.call_id, "call_task_2");
        assert_eq!(settle.child_id, "ses_child");
        let info = subagent_info(&tracker.child("ses_child").unwrap().meta_closed());
        assert_eq!(info.get("message_start_index"), Some(&serde_json::json!(2)));
        assert_eq!(info.get("message_end_index"), Some(&serde_json::json!(2)));
        let success = dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
            base: tool_ref("ses_parent", "msg_p2", "call_task_2"),
            content: Some(vec![dto::ToolContent::Text {
                text: "done".into(),
            }]),
            metadata: None,
            executed: None,
        });
        let out = track_event(&mut tracker, &success, "ses_parent");
        assert!(
            out.complete.is_none() && out.settle.is_none() && out.hold_terminal.is_none(),
            "a settled card needs nothing from the spawner terminal"
        );
    }

    #[test]
    fn tracker_pairs_via_progress_metadata() {
        let mut tracker = SubagentTracker::default();
        let progress = dto::SessionEvent::ToolProgress(dto::ToolProgress {
            base: tool_ref("ses_parent", "msg_p", "call_task_1"),
            metadata: Some(dto::ToolProgressMeta {
                sessionID: Some("ses_child".into()),
                status: Some("running".into()),
                shellID: None,
            }),
        });
        let out = track_event(&mut tracker, &progress, "ses_parent");
        let (child_id, call_id, meta) = out.announce.expect("progress announces");
        assert_eq!(
            (child_id.as_str(), call_id.as_str()),
            ("ses_child", "call_task_1")
        );
        assert!(meta.contains_key(SUBAGENT_META_KEY));
        let out = track_event(&mut tracker, &progress, "ses_parent");
        assert!(out.announce.is_none());
        let child_progress = dto::SessionEvent::ToolProgress(dto::ToolProgress {
            base: tool_ref("ses_child", "msg_c", "call_c1"),
            metadata: Some(dto::ToolProgressMeta::default()),
        });
        assert!(
            track_event(&mut tracker, &child_progress, "ses_parent")
                .announce
                .is_none()
        );
        let foreign = dto::SessionEvent::ToolProgress(dto::ToolProgress {
            base: tool_ref("ses_other", "msg_o", "call_o"),
            metadata: Some(dto::ToolProgressMeta {
                sessionID: Some("ses_child".into()),
                status: Some("running".into()),
                shellID: None,
            }),
        });
        assert!(
            track_event(&mut tracker, &foreign, "ses_parent")
                .announce
                .is_none()
        );
    }

    #[test]
    fn tracker_retires_unpaired_calls_on_terminal() {
        let mut tracker = SubagentTracker::default();
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_parent", "msg_p", "call_dead"),
            name: "subagent".into(),
        });
        let _ = track_event(&mut tracker, &started, "ses_parent");
        let failed = dto::SessionEvent::ToolFailed(dto::ToolRefError {
            base: tool_ref("ses_parent", "msg_p", "call_dead"),
            error: dto::StructuredError {
                kind: Some("tool.execution".into()),
                message: Some("child spawn failed".into()),
            },
            content: None,
            metadata: None,
        });
        let out = track_event(&mut tracker, &failed, "ses_parent");
        assert!(
            out.complete.is_none(),
            "unpaired calls get no completion meta"
        );
        let created = dto::SessionEvent::SessionCreated(dto::SessionCreated {
            sessionID: Some("ses_child".into()),
            parentID: Some("ses_parent".into()),
            title: Some("Child".into()),
            ..Default::default()
        });
        let out = track_event(&mut tracker, &created, "ses_parent");
        assert!(
            out.announce.is_none(),
            "the dead call must not be paired (no card to announce)"
        );
        assert!(tracker.call_child("call_dead").is_none());
    }

    fn decode_native_fixture() -> Vec<dto::SessionEvent> {
        let raw = include_str!("../../tests/fixtures/subagent-native.sse.jsonl");
        let mut events = Vec::new();
        for line in raw.lines() {
            let line = line.trim();
            if !line.starts_with("data: ") || line == "data: " {
                continue;
            }
            let env: dto::EventEnvelope =
                serde_json::from_str(&line[6..]).expect("envelope parses");
            if let Some(ev) = dto::decode_event(&env.kind, &env.data) {
                events.push(ev);
            }
        }
        events
    }

    #[test]
    fn native_fixture_drives_pairing_announce_and_completion() {
        let events = decode_native_fixture();
        let mut tracker = SubagentTracker::default();
        let parent = "ses_efe9caf88ffeMl8ZrxaWo8sgoR";
        let child = "ses_efe9c6aceffeAbuU5CkcIR1kH0";
        let mut child_state = MappingState::new();
        let mut announces = Vec::new();
        let mut settles = Vec::new();
        let mut cards = 0usize;
        let mut child_updates = 0usize;
        for ev in &events {
            let out = track_event(&mut tracker, ev, parent);
            if let Some((_, call_id, meta)) = out.announce {
                announces.push((call_id, meta));
            }
            if let Some(settle) = out.settle {
                settles.push((settle.call_id, settle.child_id, settle.end));
            }
            let sid = event_session_id(ev);
            if sid == Some(child) {
                if let Some(track) = tracker.child_mut(child) {
                    if track.parent_call.is_some() {
                        let (updates, card) = to_child_updates(ev, &mut child_state, track);
                        child_updates += updates.len();
                        if card.is_some() {
                            cards += 1;
                        }
                    } else {
                        track.buffer(ev.clone());
                    }
                }
            }
        }
        assert_eq!(announces.len(), 2, "fresh + continuation announce");
        assert_eq!(settles.len(), 2, "one settlement per run");
        assert!(
            announces[0].0.starts_with("call_"),
            "announce rides the spawner call"
        );
        assert!(settles[0].0.starts_with("call_"));
        assert_eq!(settles[0].1, child);
        assert_eq!(settles[0].2, ChildEnd::Succeeded);
        let first = subagent_info(&announces[0].1);
        assert_eq!(
            first.get("session_id").and_then(|v| v.as_str()),
            Some(child)
        );
        assert_eq!(
            first.get("message_start_index"),
            Some(&serde_json::json!(0))
        );
        let second = subagent_info(&announces[1].1);
        assert_eq!(
            second.get("session_id").and_then(|v| v.as_str()),
            Some(child)
        );
        let second_start = second
            .get("message_start_index")
            .and_then(|v| v.as_u64())
            .unwrap();
        assert!(
            second_start > 0,
            "continuation re-slices from the accumulated count"
        );
        let end = subagent_info(&tracker.child(child).expect("child tracked").meta_closed())
            ["message_end_index"]
            .as_u64()
            .unwrap();
        assert!(
            end >= second_start,
            "the closed slice covers the second turn"
        );
        assert!(child_updates > 0, "child events project");
        assert!(cards > 0, "card lines appear on child tool boundaries");
        let track = tracker.child(child).expect("child tracked");
        assert_eq!(
            track.entries as u64,
            end + 1,
            "end index = the last child entry index"
        );
    }

    #[test]
    fn job_terminal_settles_a_card_held_by_a_dispatch_time_terminal() {
        let mut tracker = SubagentTracker::default();
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_parent", "msg_p", "call_task_1"),
            name: "subagent".into(),
        });
        let _ = track_event(&mut tracker, &started, "ses_parent");
        let created = dto::SessionEvent::SessionCreated(dto::SessionCreated {
            sessionID: Some("ses_child".into()),
            parentID: Some("ses_parent".into()),
            title: Some("Child".into()),
            ..Default::default()
        });
        let _ = track_event(&mut tracker, &created, "ses_parent");

        let dispatch = dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
            base: tool_ref("ses_parent", "msg_p", "call_task_1"),
            content: None,
            metadata: None,
            executed: None,
        });
        let out = track_event(&mut tracker, &dispatch, "ses_parent");
        assert_eq!(
            out.hold_terminal.as_deref(),
            Some("call_task_1"),
            "the dispatch-time terminal holds the card at in_progress"
        );
        assert!(out.complete.is_none() && out.settle.is_none());

        let job = dto::SessionEvent::JobUpdated(dto::JobUpdated {
            info: dto::JobInfo {
                id: "job_1".into(),
                sessionID: "ses_parent".into(),
                status: "completed".into(),
                childSessionID: Some("ses_child".into()),
            },
        });
        let out = track_event(&mut tracker, &job, "ses_parent");
        let settle = out.settle.expect("the job terminal settles the card");
        assert_eq!(settle.call_id, "call_task_1");
        assert_eq!(settle.child_id, "ses_child");
        assert_eq!(settle.end, ChildEnd::Succeeded);
        let out = track_event(&mut tracker, &job, "ses_parent");
        assert!(out.settle.is_none(), "the first end observation wins");
        let out = track_event(&mut tracker, &dispatch, "ses_parent");
        assert!(out.complete.is_none() && out.settle.is_none() && out.hold_terminal.is_none());
    }

    #[test]
    fn progress_metadata_naming_the_parent_itself_never_pairs() {
        let mut tracker = SubagentTracker::default();
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_parent", "msg_p", "call_shell"),
            name: "bash".into(),
        });
        let _ = track_event(&mut tracker, &started, "ses_parent");
        let progress = dto::SessionEvent::ToolProgress(dto::ToolProgress {
            base: tool_ref("ses_parent", "msg_p", "call_shell"),
            metadata: Some(dto::ToolProgressMeta {
                sessionID: Some("ses_parent".into()),
                status: Some("running".into()),
                shellID: Some("sh_1".into()),
            }),
        });
        let out = track_event(&mut tracker, &progress, "ses_parent");
        assert!(out.announce.is_none(), "no self-pairing");
        let done = dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
            sessionID: "ses_parent".into(),
        });
        let out = track_event(&mut tracker, &done, "ses_parent");
        assert!(out.settle.is_none() && out.complete.is_none());
    }

    #[test]
    fn native_fixture_spawner_cards_declare_description_title() {
        let mut state = MappingState::new();
        let declares: Vec<(String, String)> = decode_native_fixture()
            .iter()
            .flat_map(|ev| to_updates(ev, &mut state))
            .filter_map(|u| match u {
                SessionUpdate::ToolCall(c) => {
                    Some((c.tool_call_id.0.as_ref().to_string(), c.title.clone()))
                }
                _ => None,
            })
            .collect();
        let spawner_titles: Vec<&str> = declares
            .iter()
            .filter(|(id, _)| id.starts_with("call_"))
            .map(|(_, t)| t.as_str())
            .filter(|t| {
                *t != "grep" && *t != "read" && *t != "glob" && *t != "bash" && *t != "ctx_reduce"
            })
            .collect();
        assert_eq!(
            spawner_titles,
            vec!["Read and report README.md", "Check for txt files"],
            "spawner declarations carry the dispatch descriptions"
        );
    }

    #[test]
    fn spawner_declares_description_at_input_ended() {
        let mut state = MappingState::new();
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_p", "msg_p", "call_spawn"),
            name: "subagent".into(),
        });
        assert_eq!(to_updates(&started, &mut state).len(), 0);

        let ended = dto::SessionEvent::ToolInputEnded(dto::ToolInputEnded {
            base: tool_ref("ses_p", "msg_p", "call_spawn"),
            text: "{\"agent\":\"explorer\",\"description\":\"Read and report README.md\",\"prompt\":\"go\"}"
                .to_string(),
        });
        let updates = to_updates(&ended, &mut state);
        assert_eq!(updates.len(), 2, "declaration + raw_input update");
        let SessionUpdate::ToolCall(c) = &updates[0] else {
            panic!("first emission must be the declaration")
        };
        assert_eq!(c.tool_call_id.0.as_ref(), "call_spawn");
        assert_eq!(c.status, acp::ToolCallStatus::Pending);
        assert_eq!(c.title, "Read and report README.md");
        assert!(c.raw_input.as_ref().is_some());
        let SessionUpdate::ToolCallUpdate(u) = &updates[1] else {
            panic!("second emission must be the raw_input update")
        };
        assert!(u.fields.raw_input.is_some(), "raw input update follows");

        let called = dto::SessionEvent::ToolCalled(dto::ToolCalled {
            base: tool_ref("ses_p", "msg_p", "call_spawn"),
            input: serde_json::json!({"agent": "explorer", "description": "Read and report README.md"}),
            executed: None,
        });
        let updates = to_updates(&called, &mut state);
        assert_eq!(updates.len(), 1);
        assert!(matches!(&updates[0], SessionUpdate::ToolCallUpdate(u)
            if u.fields.status == Some(acp::ToolCallStatus::InProgress)));
    }

    #[test]
    fn spawner_task_alias_truncates_long_description_char_boundary_safe() {
        let mut state = MappingState::new();
        let long_desc = "x".repeat(100);
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_p", "msg_p", "call_task_1"),
            name: "task".into(),
        });
        let _ = to_updates(&started, &mut state);
        let ended = dto::SessionEvent::ToolInputEnded(dto::ToolInputEnded {
            base: tool_ref("ses_p", "msg_p", "call_task_1"),
            text: format!("{{\"description\":\"{long_desc}\"}}"),
        });
        let updates = to_updates(&ended, &mut state);
        let SessionUpdate::ToolCall(c) = &updates[0] else {
            panic!("declaration expected")
        };
        assert_eq!(c.title.chars().count(), 81, "80 chars + the ellipsis");
        assert!(c.title.ends_with('…'));

        let mut state = MappingState::new();
        let chinese = "描述".repeat(60);
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_p", "msg_p", "call_task_2"),
            name: "task".into(),
        });
        let _ = to_updates(&started, &mut state);
        let ended = dto::SessionEvent::ToolInputEnded(dto::ToolInputEnded {
            base: tool_ref("ses_p", "msg_p", "call_task_2"),
            text: format!("{{\"description\":\"{chinese}\"}}"),
        });
        let updates = to_updates(&ended, &mut state);
        let SessionUpdate::ToolCall(c) = &updates[0] else {
            panic!("declaration expected")
        };
        assert_eq!(c.title.chars().count(), 81, "80 chars + the ellipsis");
        assert!(c.title.is_char_boundary(c.title.len()), "no mid-char split");
    }

    #[test]
    fn spawner_blank_description_falls_back_to_tool_name() {
        for (text, name, expected) in [
            (
                "{\"agent\":\"explorer\",\"prompt\":\"go\"}",
                "subagent",
                "subagent",
            ),
            (
                "{\"agent\":\"explorer\",\"description\":\"\",\"prompt\":\"go\"}",
                "subagent",
                "subagent",
            ),
            (
                "{\"agent\":\"explorer\",\"description\":\"   \",\"prompt\":\"go\"}",
                "task",
                "task",
            ),
        ] {
            let mut state = MappingState::new();
            let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                base: tool_ref("ses_p", "msg_p", "call_z"),
                name: name.into(),
            });
            let _ = to_updates(&started, &mut state);
            let ended = dto::SessionEvent::ToolInputEnded(dto::ToolInputEnded {
                base: tool_ref("ses_p", "msg_p", "call_z"),
                text: text.to_string(),
            });
            let updates = to_updates(&ended, &mut state);
            let SessionUpdate::ToolCall(c) = &updates[0] else {
                panic!("declaration expected for {text}")
            };
            assert_eq!(c.title, expected, "fallback for {text}");
        }
    }

    #[test]
    fn spawner_called_introduces_description_when_ended_missed() {
        let mut state = MappingState::new();
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_p", "msg_p", "call_spawn"),
            name: "subagent".into(),
        });
        let _ = to_updates(&started, &mut state);
        let called = dto::SessionEvent::ToolCalled(dto::ToolCalled {
            base: tool_ref("ses_p", "msg_p", "call_spawn"),
            input: serde_json::json!({"agent": "explorer", "description": "List the repo"}),
            executed: None,
        });
        let updates = to_updates(&called, &mut state);
        let SessionUpdate::ToolCall(c) = &updates[0] else {
            panic!("called-first must declare the spawner card")
        };
        assert_eq!(c.title, "List the repo");
        assert_eq!(c.status, acp::ToolCallStatus::InProgress);
    }

    #[test]
    fn spawner_terminal_title_syncs_to_description_when_metadata_title_present() {
        let mut state = MappingState::new();
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_p", "msg_p", "call_spawn"),
            name: "subagent".into(),
        });
        let _ = to_updates(&started, &mut state);
        let ended = dto::SessionEvent::ToolInputEnded(dto::ToolInputEnded {
            base: tool_ref("ses_p", "msg_p", "call_spawn"),
            text: "{\"description\":\"Read the repo\"}".to_string(),
        });
        let _ = to_updates(&ended, &mut state);
        let success = dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
            base: tool_ref("ses_p", "msg_p", "call_spawn"),
            content: None,
            metadata: Some(dto::ToolMetadata {
                title: Some("server-side-title".into()),
                ..dto::ToolMetadata::default()
            }),
            executed: None,
        });
        let updates = to_updates(&success, &mut state);
        let SessionUpdate::ToolCallUpdate(u) = &updates[0] else {
            panic!("completion update expected")
        };
        assert_eq!(u.fields.title.as_deref(), Some("Read the repo"));

        let mut state = MappingState::new();
        let started = dto::SessionEvent::ToolInputStarted(dto::ToolInputStarted {
            base: tool_ref("ses_p", "msg_p", "call_edit"),
            name: "edit".into(),
        });
        let _ = to_updates(&started, &mut state);
        let success = dto::SessionEvent::ToolSuccess(dto::ToolSuccess {
            base: tool_ref("ses_p", "msg_p", "call_edit"),
            content: None,
            metadata: Some(dto::ToolMetadata {
                title: Some("notes.txt".into()),
                ..dto::ToolMetadata::default()
            }),
            executed: None,
        });
        let updates = to_updates(&success, &mut state);
        let SessionUpdate::ToolCallUpdate(u) = &updates[0] else {
            panic!("completion update expected")
        };
        assert_eq!(u.fields.title.as_deref(), Some("notes.txt"));
    }

    #[test]
    fn step_failed_maps_through_the_failure_taxonomy() {
        let event = dto::SessionEvent::StepFailed(dto::StepFailed {
            session: dto::SessionRef {
                sessionID: "ses_x".into(),
            },
            assistantMessageID: "msg_x".into(),
            error: dto::StructuredError {
                kind: Some("provider.auth".into()),
                message: Some("auth expired".into()),
            },
            finish: None,
            tokens: None,
        });
        let mut state = MappingState::new();
        assert!(to_updates(&event, &mut state).is_empty());
        assert_eq!(event_session_id(&event), Some("ses_x"));
        let outcome = step_failed_outcome(&event).expect("step outcome");
        assert!(
            matches!(outcome, TurnEnd::AuthRequired { .. }),
            "{outcome:?}"
        );
        assert!(
            step_failed_outcome(&dto::SessionEvent::ExecutionSucceeded(dto::SessionRef {
                sessionID: "ses_x".into()
            }))
            .is_none()
        );
    }
}
