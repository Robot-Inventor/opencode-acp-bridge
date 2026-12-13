use std::collections::{HashMap, HashSet, VecDeque};

use agent_client_protocol::v1::schema::{
    ContentBlock, ErrorStopReason, IdleStateUpdate, IdleStopReason, RunningStateUpdate,
    SessionReference, SessionUpdate, StateUpdate, SubagentUpdate, TextContent, ToolCallContent,
    ToolCallStatus, ToolCallUpdate, ToolCallUpdateFields,
};

use crate::dto;

use super::{
    MappingState, compaction_marker, event_session_id, text_chunk, to_updates, to_updates_annotated,
};

// Continuations emit no session.created, so tool input only nominates a
// candidate child until the pairing is verified (see pair_from_input).

pub const SUBAGENT_META_KEY: &str = "subagent_session_info";

pub fn subagent_reference(child_id: &str) -> ToolCallContent {
    ToolCallContent::Session(SessionReference::new(child_id.to_string()))
}

pub fn is_spawner_name(name: &str) -> bool {
    matches!(name.to_ascii_lowercase().as_str(), "task" | "subagent")
}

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

/// Zed needs the parent announcement before any updates addressed to the child.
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

/// The spawner can complete at dispatch, before the child job ends.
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

pub fn subagent_idle(child_id: &str, end: ChildEnd) -> SessionUpdate {
    SessionUpdate::SubagentUpdate(SubagentUpdate::new(child_id.to_string()).state(
        StateUpdate::Idle(IdleStateUpdate::new().stop_reason(end.stop_reason())),
    ))
}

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
    finished: Option<ChildEnd>,
    card_settled: bool,
}

fn record_counted(
    set: &mut std::collections::HashSet<String>,
    entries: &mut usize,
    id: &str,
) -> usize {
    if set.insert(id.to_string()) {
        *entries += 1;
        1
    } else {
        0
    }
}

impl ChildTrack {
    pub(super) fn new(child_id: impl Into<String>, title: impl Into<String>) -> Self {
        Self {
            child_id: child_id.into(),
            title: title.into(),
            ..Self::default()
        }
    }

    pub fn record_message(&mut self, id: &str) -> usize {
        record_counted(&mut self.counted_messages, &mut self.entries, id)
    }

    pub fn record_tool(&mut self, id: &str) -> usize {
        record_counted(&mut self.counted_tools, &mut self.entries, id)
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

#[derive(Debug)]
struct UnpairedCall {
    call_id: String,
    candidate: Option<(String, String)>,
}

#[derive(Debug, Default)]
pub struct SubagentTracker {
    replayed_links: HashMap<String, String>,
    known_children: HashSet<String>,
    unpaired_calls: VecDeque<UnpairedCall>,
    children: HashMap<String, ChildTrack>,
    call_to_child: HashMap<String, String>,
}

impl SubagentTracker {
    pub fn with_replayed_links(links: impl Iterator<Item = (String, String)>) -> Self {
        let replayed_links: HashMap<String, String> = links.collect();
        let known_children = replayed_links.values().cloned().collect();

        Self {
            replayed_links,
            known_children,
            ..Self::default()
        }
    }

    fn is_verified_child(&self, session_id: &str) -> bool {
        self.children.contains_key(session_id) || self.known_children.contains(session_id)
    }

    pub fn linked_child(&self, call_id: &str) -> Option<&str> {
        self.call_child(call_id)
            .or_else(|| self.replayed_links.get(call_id).map(String::as_str))
    }

    pub fn note_spawner_call(&mut self, call_id: &str) {
        if self.call_to_child.contains_key(call_id)
            || self.unpaired_calls.iter().any(|c| c.call_id == call_id)
        {
            return;
        }
        self.unpaired_calls.push_back(UnpairedCall {
            call_id: call_id.to_string(),
            candidate: None,
        });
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
        self.unpaired_calls.retain(|c| c.call_id != call_id);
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
        self.retire_unpaired(call_id);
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
        if self
            .children
            .get(child_id)
            .is_some_and(|t| t.parent_call.is_some())
        {
            return None;
        }
        let track = self
            .children
            .entry(child_id.to_string())
            .or_insert_with(|| ChildTrack::new(child_id, title));
        if track.title.is_empty() {
            track.title = title.to_string();
        }
        let candidate_call = self
            .unpaired_calls
            .iter()
            .position(|c| {
                c.candidate
                    .as_ref()
                    .is_some_and(|(child, _)| child == child_id)
            })
            .map(|index| {
                self.unpaired_calls
                    .remove(index)
                    .expect("indexed entry")
                    .call_id
            });
        let matched_call = match candidate_call {
            Some(call_id) => Some(call_id),
            // A call still nominating a different child must not be consumed
            // by this child's creation; it may pair when its own child is
            // verified. Only candidate-free calls are fresh-spawn fallback.
            None => self
                .unpaired_calls
                .iter()
                .position(|c| c.candidate.is_none())
                .map(|index| {
                    self.unpaired_calls
                        .remove(index)
                        .expect("indexed entry")
                        .call_id
                }),
        };
        match matched_call {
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
    pub reference_only: Option<(String, String)>,
    pub complete: Option<(String, String, serde_json::Map<String, serde_json::Value>)>,
    pub settle: Option<Settle>,
    pub hold_terminal: Option<String>,
}

impl TrackerOutcome {
    pub(in crate::acp) fn project(
        &self,
        event: &dto::SessionEvent,
        state: &mut MappingState,
    ) -> Vec<SessionUpdate> {
        let mut updates = to_updates_annotated(
            event,
            state,
            self.complete.as_ref().map(|(_, _, meta)| meta),
        );
        if let Some(hold) = &self.hold_terminal {
            for update in &mut updates {
                if let SessionUpdate::ToolCallUpdate(tool) = update
                    && tool.tool_call_id.0.as_ref() == hold
                {
                    tool.fields.status = Some(ToolCallStatus::InProgress);
                }
            }
        }
        updates
    }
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
            match serde_json::from_str::<serde_json::Value>(&t.text) {
                Ok(parsed) => pair_from_input(tracker, parent_id, &t.base.id, &parsed),
                Err(_) => TrackerOutcome::default(),
            }
        }
        dto::SessionEvent::ToolCalled(t) => {
            pair_from_input(tracker, parent_id, &t.base.id, &t.input)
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
            // Progress is emitted by the executing tool itself, so the server
            // has already accepted the child by the time it arrives.
            let title = tracker
                .unpaired_calls
                .iter()
                .find(|c| c.call_id == p.base.id)
                .and_then(|c| c.candidate.as_ref())
                .filter(|(candidate, _)| candidate == child)
                .map(|(_, title)| title.clone());
            pair_announce(tracker, &p.base.id, child, title.as_deref())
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
            settle_outcome(tracker, child, end)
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
            settle_outcome(tracker, sid, end)
        }
        _ => TrackerOutcome::default(),
    }
}

fn pair_from_input(
    tracker: &mut SubagentTracker,
    parent_id: &str,
    call_id: &str,
    input: &serde_json::Value,
) -> TrackerOutcome {
    if tracker.call_child(call_id).is_some() {
        return TrackerOutcome::default();
    }
    let Some(child) = input_session_id(input)
        .filter(|candidate| !candidate.is_empty() && links_child(parent_id, candidate))
    else {
        return TrackerOutcome::default();
    };
    let title = spawner_display_title("subagent", Some(input));
    let observed_spawner = tracker
        .unpaired_calls
        .iter()
        .any(|c| c.call_id == call_id);
    if observed_spawner && tracker.is_verified_child(child) {
        return pair_announce(tracker, call_id, child, Some(&title));
    }
    // Tool input is model-authored and published before the server validates
    // the continuation, so it only registers a candidate on the observed
    // spawner call: routing and permission forwarding stay disabled until a
    // verified origin (a session.created for this parent, a replayed server
    // child list, or the running tool's own progress) confirms the pairing.
    if let Some(entry) = tracker
        .unpaired_calls
        .iter_mut()
        .find(|c| c.call_id == call_id)
    {
        entry.candidate = Some((child.to_string(), title));
    }
    TrackerOutcome::default()
}

fn settle_outcome(tracker: &mut SubagentTracker, child: &str, end: ChildEnd) -> TrackerOutcome {
    match tracker.mark_child_finished(child, end) {
        Some(settle) => TrackerOutcome {
            settle: Some(settle),
            ..TrackerOutcome::default()
        },
        None => TrackerOutcome::default(),
    }
}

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
            reference_only: Some((child.to_string(), call_id.to_string())),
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
    if let Some(id) = tool_event_id(event) {
        let updates = to_updates(event, state);
        let card = child_tool_boundary(event, state, track);
        track.record_tool(id);
        return (updates, card);
    }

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
            let chunk = text_chunk(&text, inbox.inboxID.as_str());
            (vec![SessionUpdate::UserMessageChunk(chunk)], None)
        }
        dto::SessionEvent::TextDelta(d) | dto::SessionEvent::ReasoningDelta(d) => {
            track.record_message(&d.base.assistantMessageID);
            (to_updates(event, state), None)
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
            let name = state.tool_name(&t.base.id).unwrap_or("tool").to_string();
            let arg = t
                .input
                .as_object()
                .and_then(|o| o.values().find_map(|v| v.as_str().map(str::to_string)))
                .filter(|a| !a.is_empty());
            let label = match arg {
                Some(arg) if arg.chars().count() <= 60 => format!("{name} {arg}"),
                Some(arg) => format!("{name} {}…", arg.chars().take(60).collect::<String>()),
                None => name,
            };
            track.push_card_line(label);
        }
        _ => return None,
    }
    let parent_call = track.parent_call.clone()?;
    Some((parent_call, track.card_content()))
}
