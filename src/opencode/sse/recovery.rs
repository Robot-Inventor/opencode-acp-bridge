use super::decode_envelope;
use crate::acp::agent::{AttachedSession, RecoveryFloor};
use crate::dto::{self, EventEnvelope, SessionEvent};
use crate::opencode::api::{ApiError, OpencodeClient};
use futures_util::{StreamExt, stream};
use serde::Deserialize;
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::time::Duration;

const RECOVERY_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Default)]
pub(super) struct Recovery {
    connected_at: Option<u64>,
    last_frame: Option<u64>,
    failed_since: Option<u64>,
    reconnected: bool,
    recover_permissions: bool,
    backoff_base: Duration,
    text: HashMap<(String, bool, u32), Text>,
    tools: HashMap<String, u8>,
    delivered: HashSet<String>,
    enqueued: HashSet<String>,
    terminal: HashSet<String>,
    executing: HashSet<String>,
    recovered_running: HashSet<String>,
    recovered_execution: HashMap<String, (u64, String)>,
    permissions: HashSet<String>,
    children: HashMap<String, String>,
}

#[derive(Default)]
struct Text {
    sent: String,
    streaming: bool,
    ended: bool,
}

impl Recovery {
    pub(super) fn new(
        connected_at: Option<u64>,
        recover_permissions: bool,
        backoff_base: Duration,
    ) -> Self {
        Self {
            connected_at,
            recover_permissions,
            backoff_base,
            ..Self::default()
        }
    }

    pub(super) fn live(
        &mut self,
        envelope: EventEnvelope,
        attached: &[AttachedSession],
    ) -> Option<SessionEvent> {
        self.last_frame = self.last_frame.max(envelope.created);
        if !self.recover_permissions && Self::precedes_local_terminal(&envelope, attached) {
            return None;
        }
        let in_scope = envelope.data["sessionID"]
            .as_str()
            .is_some_and(|id| self.includes(attached, id));
        let created = envelope.created;
        let start_id = (envelope.kind == "session.execution.started")
            .then(|| envelope.id.clone())
            .flatten();
        let event = decode_envelope(envelope)?;
        if let SessionEvent::SessionCreated(created) = &event
            && let (Some(child), Some(parent)) = (&created.sessionID, &created.parentID)
            && self.includes(attached, parent)
            && self
                .children
                .insert(child.clone(), parent.clone())
                .is_some()
        {
            return None;
        }
        if in_scope {
            if let SessionEvent::ExecutionStarted(session) = &event {
                if self.recovered_running.contains(&session.sessionID)
                    || self
                        .recovered_execution
                        .get(&session.sessionID)
                        .is_some_and(|(at, terminal)| {
                            created.is_some_and(|created| {
                                created < *at
                                    || (created == *at
                                        && start_id
                                            .as_deref()
                                            .and_then(|id| id.strip_prefix("evt_"))
                                            .zip(terminal.strip_prefix("msg_"))
                                            .is_some_and(|(start, end)| start < end))
                            })
                        })
                {
                    return None;
                }
                self.executing.insert(session.sessionID.clone());
                return Some(event);
            }
            self.project(event)
        } else {
            Some(event)
        }
    }

    fn precedes_local_terminal(envelope: &EventEnvelope, attached: &[AttachedSession]) -> bool {
        let kind = envelope.kind.as_str();
        if ![
            "session.text.",
            "session.reasoning.",
            "session.tool.",
            "session.execution.",
            "session.step.",
        ]
        .iter()
        .any(|prefix| kind.starts_with(prefix))
        {
            return false;
        }
        let Some(session) = envelope.data["sessionID"].as_str() else {
            return false;
        };
        let Some(event) = envelope
            .id
            .as_deref()
            .and_then(|id| id.strip_prefix("evt_"))
        else {
            return false;
        };
        attached.iter().any(|(id, floor)| {
            id == session
                && matches!(floor, Some(RecoveryFloor::Terminal(terminal))
                if terminal.strip_prefix("msg_").is_some_and(|terminal| event <= terminal))
        })
    }

    pub(super) async fn verify_permission(
        &self,
        client: &OpencodeClient,
        event: SessionEvent,
    ) -> Option<SessionEvent> {
        if self.reconnected
            && self.recover_permissions
            && let SessionEvent::PermissionAsked(asked) = &event
        {
            return match pending_permissions(client, &asked.sessionID, self.backoff_base).await {
                Some(pending) => pending
                    .iter()
                    .any(|request| request["id"].as_str() == Some(&asked.id))
                    .then_some(event),
                None => Some(SessionEvent::StreamReconnected { complete: false }),
            };
        }
        Some(event)
    }

    fn includes<'a>(&'a self, attached: &[AttachedSession], mut id: &'a str) -> bool {
        for _ in 0..=self.children.len() {
            if attached.iter().any(|(session, _)| session == id) {
                return true;
            }
            match self.children.get(id) {
                Some(parent) => id = parent,
                None => return false,
            }
        }
        false
    }

    fn seed_replayed_message(&mut self, session: &str, record: &dto::MessageRecord) {
        let mut text_ordinal = 0;
        let mut reasoning_ordinal = 0;
        for part in record.content.iter().flatten() {
            match part {
                dto::Part::Text { text, .. } | dto::Part::Reasoning { text, .. } => {
                    let reasoning = matches!(part, dto::Part::Reasoning { .. });
                    let ordinal = if reasoning {
                        &mut reasoning_ordinal
                    } else {
                        &mut text_ordinal
                    };
                    let base = dto::OrdinalRef {
                        sessionID: session.to_owned(),
                        assistantMessageID: record.id.clone(),
                        ordinal: Some(*ordinal),
                    };
                    *ordinal += 1;
                    let tracked = self.text(&base, reasoning);
                    if !tracked.ended && !tracked.sent.starts_with(text) {
                        tracked.sent.insert_str(0, text);
                    }
                }
                dto::Part::Tool { id, state, .. } => {
                    self.tool(
                        id,
                        match state.as_ref() {
                            dto::ToolState::Streaming { .. } => 1,
                            dto::ToolState::Running { .. } => 3,
                            _ => 4,
                        },
                    );
                }
                dto::Part::Unknown => {}
            }
        }
    }

    fn text(&mut self, base: &dto::OrdinalRef, reasoning: bool) -> &mut Text {
        self.text
            .entry((
                base.assistantMessageID.clone(),
                reasoning,
                base.ordinal.unwrap_or(0),
            ))
            .or_default()
    }

    fn project(&mut self, event: SessionEvent) -> Option<SessionEvent> {
        match &event {
            SessionEvent::ExecutionStarted(session)
                if !self.executing.insert(session.sessionID.clone()) =>
            {
                return None;
            }
            SessionEvent::TextStarted(base) => self.text(base, false).streaming = true,
            SessionEvent::ReasoningStarted(started) => {
                self.text(&started.base, true).streaming = true
            }
            SessionEvent::TextDelta(delta) | SessionEvent::ReasoningDelta(delta) => {
                let require_start = self.reconnected;
                let text = self.text(
                    &delta.base,
                    matches!(event, SessionEvent::ReasoningDelta(_)),
                );
                if text.ended || (require_start && !text.streaming) {
                    return None;
                }
                text.sent.push_str(&delta.delta);
            }
            SessionEvent::TextEnded(end) | SessionEvent::ReasoningEnded(end) => {
                let reconnected = self.reconnected;
                let reasoning = matches!(event, SessionEvent::ReasoningEnded(_));
                let text = self.text(&end.base, reasoning);
                if text.ended {
                    return None;
                }
                text.ended = true;
                let sent = std::mem::take(&mut text.sent);
                if !reconnected {
                    return Some(event);
                }
                let delta = end
                    .text
                    .strip_prefix(&sent)
                    .filter(|suffix| !suffix.is_empty())?;
                let delta = dto::TextDelta {
                    base: end.base.clone(),
                    delta: delta.to_owned(),
                };
                return Some(if reasoning {
                    SessionEvent::ReasoningDelta(delta)
                } else {
                    SessionEvent::TextDelta(delta)
                });
            }
            SessionEvent::ToolInputStarted(tool) => {
                return self.tool(&tool.base.id, 1).then_some(event);
            }
            SessionEvent::ToolInputEnded(tool) => {
                return self.tool(&tool.base.id, 2).then_some(event);
            }
            SessionEvent::ToolCalled(tool) => return self.tool(&tool.base.id, 3).then_some(event),
            SessionEvent::ToolSuccess(tool) => return self.tool(&tool.base.id, 4).then_some(event),
            SessionEvent::ToolFailed(tool) => return self.tool(&tool.base.id, 4).then_some(event),
            SessionEvent::InboxEnqueued(item) if !self.enqueued.insert(item.inboxID.clone()) => {
                return None;
            }
            SessionEvent::InboxDelivered(item) if !self.delivered.insert(item.inboxID.clone()) => {
                return None;
            }
            SessionEvent::TerminalRecord { message_id, event } => {
                if !self.terminal.insert(message_id.clone()) {
                    return None;
                }
                if let Some(id) = crate::acp::updates::event_session_id(event) {
                    self.clear_executing(id);
                }
            }
            SessionEvent::ExecutionSucceeded(session)
            | SessionEvent::ExecutionInterrupted(session) => {
                self.clear_executing(&session.sessionID);
            }
            SessionEvent::ExecutionFailed(failure) => {
                self.clear_executing(&failure.session.sessionID);
            }
            SessionEvent::PermissionAsked(permission)
                if !self.permissions.insert(permission.id.clone()) =>
            {
                return None;
            }
            SessionEvent::PermissionReplied(reply) => {
                self.permissions.insert(reply.requestID.clone());
            }
            _ => {}
        }
        Some(event)
    }

    fn clear_executing(&mut self, id: &str) {
        self.executing.remove(id);
        self.recovered_running.remove(id);
    }

    fn tool(&mut self, id: &str, stage: u8) -> bool {
        let previous = self.tools.entry(id.to_owned()).or_default();
        if *previous >= stage {
            return false;
        }
        *previous = stage;
        true
    }

    pub(super) async fn catch_up(
        &mut self,
        client: &OpencodeClient,
        attached: Vec<AttachedSession>,
    ) -> Vec<SessionEvent> {
        self.reconnected = true;
        for text in self.text.values_mut() {
            text.streaming = false;
        }
        let Some(since) = self
            .failed_since
            .take()
            .or(self.last_frame)
            .or(self.connected_at)
        else {
            return Vec::new();
        };
        let mut targets = HashMap::new();
        for (id, floor) in &attached {
            let target = targets.entry(id.clone()).or_insert(None);
            match floor {
                Some(RecoveryFloor::Loaded(message)) if target.is_none() => {
                    self.seed_replayed_message(id, message);
                    *target = floor.clone();
                }
                Some(RecoveryFloor::Terminal(_)) => *target = floor.clone(),
                _ => {}
            }
        }
        for id in self
            .children
            .keys()
            .filter(|id| self.includes(&attached, id))
        {
            targets.entry(id.clone()).or_insert(None);
        }
        let mut events = Vec::new();
        self.discover_children(client, since, &mut targets, &mut events)
            .await;

        let recover_permissions = self.recover_permissions;
        let backoff_base = self.backoff_base;
        let results = stream::iter(targets.into_iter().map(|(session, floor)| async move {
            let records =
                Self::records(client, &session, since, floor.as_ref(), backoff_base).await;
            let permissions = if recover_permissions {
                pending_permissions(client, &session, backoff_base).await
            } else {
                Some(Vec::new())
            };
            (session, records, permissions)
        }))
        .buffered(4)
        .collect::<Vec<_>>()
        .await;
        let mut pending_permissions = Vec::new();
        for (session, records, permissions) in results {
            if records.is_none() || permissions.is_none() {
                self.failed_since = Some(since);
            }
            for (record, outcome) in records.unwrap_or_default() {
                self.restore(&session, record, outcome.as_deref(), &mut events);
            }
            pending_permissions.extend(permissions.unwrap_or_default());
        }
        let mut recovered = Vec::new();
        for (time, event) in self.order(events) {
            if let Some(event) = self.project(event) {
                match &event {
                    SessionEvent::ExecutionStarted(session) => {
                        self.recovered_running.insert(session.sessionID.clone());
                    }
                    SessionEvent::TerminalRecord { event, message_id } => {
                        if let Some(id) = crate::acp::updates::event_session_id(event) {
                            self.recovered_execution
                                .insert(id.to_owned(), (time, message_id.clone()));
                        }
                    }
                    _ => {}
                }
                recovered.push(event);
            }
        }
        if self.is_complete() {
            for request in pending_permissions {
                if let Some(SessionEvent::PermissionAsked(asked)) =
                    dto::decode_event("permission.asked", &request)
                {
                    self.permissions.insert(asked.id.clone());
                    recovered.push(SessionEvent::PermissionAsked(asked));
                }
            }
        }
        recovered
    }

    pub(super) fn is_complete(&self) -> bool {
        self.failed_since.is_none()
    }

    fn depth(&self, id: Option<&str>) -> usize {
        let mut parent = id.and_then(|id| self.children.get(id));
        let mut depth = 0;
        while let Some(id) = parent {
            depth += 1;
            if depth > self.children.len() {
                break;
            }
            parent = self.children.get(id);
        }
        depth
    }

    fn order(&self, mut events: Vec<(u64, SessionEvent)>) -> Vec<(u64, SessionEvent)> {
        events.sort_by_key(|(time, _)| *time);
        let mut events = events.into_iter().peekable();
        let mut ordered = Vec::with_capacity(events.len());
        while let Some((time, event)) = events.next() {
            let mut simultaneous = VecDeque::from([event]);
            while events.peek().is_some_and(|(next, _)| *next == time) {
                simultaneous.push_back(events.next().expect("peeked event").1);
            }
            while !simultaneous.is_empty() {
                let mut sessions = HashSet::new();
                let (index, _) = simultaneous
                    .iter()
                    .enumerate()
                    .filter(|(_, event)| sessions.insert(session_id(event)))
                    .min_by_key(|(_, event)| {
                        let depth = self.depth(session_id(event));
                        match event {
                            SessionEvent::TerminalRecord { .. }
                            | SessionEvent::ToolSuccess(_)
                            | SessionEvent::ToolFailed(_) => usize::MAX - depth,
                            _ => depth,
                        }
                    })
                    .expect("nonempty time slot");
                ordered.push((time, simultaneous.remove(index).expect("selected event")));
            }
        }
        ordered
    }

    async fn records(
        client: &OpencodeClient,
        session: &str,
        since: u64,
        floor: Option<&RecoveryFloor>,
        backoff_base: Duration,
    ) -> Option<Vec<(dto::MessageRecord, Option<String>)>> {
        let mut records = Vec::new();
        let mut cursor = None;
        let mut seen = HashSet::new();
        'pages: loop {
            let page = retry("messages", session, backoff_base, || async {
                Ok(client.message_page(session, cursor.as_deref()).await?)
            })
            .await?;
            let mut older = false;
            for raw in page.data {
                let id = raw["id"].as_str();
                if let Some(RecoveryFloor::Loaded(floor)) = floor
                    && id == Some(&floor.id)
                {
                    if raw["type"] == "assistant"
                        && let Ok(record) = dto::MessageRecord::deserialize(&raw)
                    {
                        records.push((record, None));
                    }
                    break 'pages;
                }
                if let Some(RecoveryFloor::Terminal(terminal)) = floor
                    && id == Some(terminal)
                {
                    break 'pages;
                }
                let changed = |value: &Value| {
                    ["created", "streamed", "ran", "completed"]
                        .iter()
                        .any(|field| {
                            value["time"][*field]
                                .as_u64()
                                .is_some_and(|time| time >= since)
                        })
                };
                if !changed(&raw)
                    && !raw["content"]
                        .as_array()
                        .is_some_and(|parts| parts.iter().any(changed))
                {
                    older |= raw["type"] == "idle";
                    continue;
                }
                if let Ok(record) = dto::MessageRecord::deserialize(&raw) {
                    records.push((record, raw["outcome"].as_str().map(str::to_owned)));
                }
            }
            if older {
                break;
            }
            let Some(next) = page.cursor.and_then(|cursor| cursor.next) else {
                break;
            };
            if !seen.insert(next.clone()) {
                tracing::warn!(%session, "repeated OpenCode message page");
                return None;
            }
            cursor = Some(next);
        }
        records.reverse();
        Some(records)
    }

    async fn discover_children(
        &mut self,
        client: &OpencodeClient,
        since: u64,
        targets: &mut HashMap<String, Option<RecoveryFloor>>,
        events: &mut Vec<(u64, SessionEvent)>,
    ) {
        let mut parents: Vec<_> = targets.keys().cloned().collect();
        while let Some(parent) = parents.pop() {
            let Some(children) = retry("child sessions", &parent, self.backoff_base, || async {
                Ok(client.list_children(&parent).await?)
            })
            .await
            else {
                self.failed_since = Some(since);
                continue;
            };
            for child in children
                .into_iter()
                .filter(|child| child.parentID.as_deref() == Some(&parent))
            {
                let created = timestamp(child.time.as_ref(), "created");
                let updated = timestamp(child.time.as_ref(), "updated");
                let known = self.children.contains_key(&child.id);
                if !known && !targets.contains_key(&child.id) && updated.max(created) < since {
                    continue;
                }
                if !targets.contains_key(&child.id) {
                    parents.push(child.id.clone());
                    targets.insert(child.id.clone(), None);
                }
                if self
                    .children
                    .insert(child.id.clone(), parent.clone())
                    .is_none()
                {
                    events.push((
                        created,
                        SessionEvent::SessionCreated(dto::SessionCreated {
                            sessionID: Some(child.id),
                            parentID: Some(parent.clone()),
                            title: child.title,
                        }),
                    ));
                }
            }
        }
    }

    fn restore(
        &self,
        session: &str,
        record: dto::MessageRecord,
        outcome: Option<&str>,
        events: &mut Vec<(u64, SessionEvent)>,
    ) {
        let mut emit = |at, event| events.push((at, event));
        let created = record
            .time
            .as_ref()
            .and_then(|time| time.created)
            .unwrap_or_default();
        let session_ref = dto::SessionRef {
            sessionID: session.to_owned(),
        };
        match record.kind.as_str() {
            "user" | "synthetic" => {
                emit(
                    created,
                    SessionEvent::InboxEnqueued(dto::InboxEnqueued {
                        inboxID: record.id.clone(),
                        sessionID: Some(session.to_owned()),
                        item: Some(dto::InboxEventItem {
                            kind: Some(record.kind),
                            payload: Some(dto::InboxPayload {
                                text: record.text,
                                files: record.files,
                            }),
                        }),
                    }),
                );
                if !self.delivered.contains(&record.id) {
                    emit(created, SessionEvent::ExecutionStarted(session_ref));
                }
                emit(
                    created,
                    SessionEvent::InboxDelivered(dto::InboxDelivered {
                        inboxID: record.id,
                        sessionID: session.to_owned(),
                    }),
                );
            }
            "idle" => {
                let event = match outcome {
                    Some("succeeded") => SessionEvent::ExecutionSucceeded(session_ref),
                    Some("interrupted") => SessionEvent::ExecutionInterrupted(session_ref),
                    Some("failed") => SessionEvent::ExecutionFailed(dto::ExecutionFailed {
                        session: session_ref,
                        error: record.error.unwrap_or(dto::StructuredError {
                            kind: None,
                            message: None,
                        }),
                    }),
                    _ => return,
                };
                emit(
                    created,
                    SessionEvent::TerminalRecord {
                        event: Box::new(event),
                        message_id: record.id,
                    },
                );
            }
            "assistant" => {
                let time = record.time.as_ref();
                let streamed = time.and_then(|time| time.streamed).unwrap_or_default();
                let completed = time.and_then(|time| time.completed).unwrap_or_default();
                let mut text_ordinal = 0;
                let mut reasoning_ordinal = 0;
                let mut previous_part = created;
                let mut parts = record.content.into_iter().flatten().peekable();
                while let Some(part) = parts.next() {
                    let reasoning = matches!(part, dto::Part::Reasoning { .. });
                    match part {
                        dto::Part::Text { text, time }
                        | dto::Part::Reasoning { text, time, .. } => {
                            let ordinal = if reasoning {
                                &mut reasoning_ordinal
                            } else {
                                &mut text_ordinal
                            };
                            let part_ordinal = *ordinal;
                            *ordinal += 1;
                            let closed_at = timestamp(time.as_ref(), "completed");
                            if record.finish.is_none()
                                && streamed == 0
                                && completed == 0
                                && closed_at == 0
                            {
                                continue;
                            }
                            let end = dto::TextEnded {
                                base: dto::OrdinalRef {
                                    sessionID: session.to_owned(),
                                    assistantMessageID: record.id.clone(),
                                    ordinal: Some(part_ordinal),
                                },
                                text,
                            };
                            let at = if closed_at != 0 {
                                closed_at
                            } else if streamed != 0 && parts.peek().is_none() {
                                streamed
                            } else {
                                previous_part
                            };
                            previous_part = at;
                            emit(
                                at,
                                if reasoning {
                                    SessionEvent::ReasoningEnded(end)
                                } else {
                                    SessionEvent::TextEnded(end)
                                },
                            );
                        }
                        dto::Part::Tool {
                            id,
                            name,
                            state,
                            executed,
                            time,
                        } => {
                            let base = dto::ToolRef {
                                sessionID: session.to_owned(),
                                assistantMessageID: record.id.clone(),
                                id,
                            };
                            let started = timestamp(time.as_ref(), "created");
                            let started = if started == 0 { previous_part } else { started };
                            let called = timestamp(time.as_ref(), "ran").max(started);
                            let finished = timestamp(time.as_ref(), "completed");
                            let finished =
                                if finished == 0 { completed } else { finished }.max(called);
                            previous_part = finished;
                            emit(
                                started,
                                SessionEvent::ToolInputStarted(dto::ToolInputStarted {
                                    base: base.clone(),
                                    name,
                                }),
                            );
                            if let Some(input) = state.input() {
                                emit(
                                    called,
                                    SessionEvent::ToolCalled(dto::ToolCalled {
                                        base: base.clone(),
                                        input: input.clone(),
                                        executed,
                                    }),
                                );
                            }
                            match *state {
                                dto::ToolState::Completed {
                                    content, metadata, ..
                                } => emit(
                                    finished,
                                    SessionEvent::ToolSuccess(dto::ToolSuccess {
                                        base,
                                        content,
                                        metadata,
                                        executed,
                                    }),
                                ),
                                dto::ToolState::Error {
                                    error,
                                    content,
                                    metadata,
                                    ..
                                } => emit(
                                    finished,
                                    SessionEvent::ToolFailed(dto::ToolRefError {
                                        base,
                                        error,
                                        content,
                                        metadata,
                                    }),
                                ),
                                _ => {}
                            }
                        }
                        dto::Part::Unknown => {}
                    }
                }
            }
            _ => {}
        }
    }
}

fn session_id(event: &SessionEvent) -> Option<&str> {
    match event {
        SessionEvent::SessionCreated(created) => created.sessionID.as_deref(),
        SessionEvent::TerminalRecord { event, .. } => crate::acp::updates::event_session_id(event),
        event => crate::acp::updates::event_session_id(event),
    }
}

async fn pending_permissions(
    client: &OpencodeClient,
    session: &str,
    backoff_base: Duration,
) -> Option<Vec<Value>> {
    retry("permissions", session, backoff_base, || async {
        Ok(client.list_permissions(session).await?)
    })
    .await
}

fn timestamp(time: Option<&Value>, field: &str) -> u64 {
    time.and_then(|time| time[field].as_u64())
        .unwrap_or_default()
}

async fn retry<T, F, Fut>(
    operation: &str,
    session: &str,
    backoff_base: Duration,
    mut request: F,
) -> Option<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = anyhow::Result<T>>,
{
    for attempt in 1..=2 {
        match tokio::time::timeout(RECOVERY_TIMEOUT, request()).await {
            Ok(Ok(value)) => return Some(value),
            Ok(Err(error)) => {
                tracing::warn!(%operation, %session, %error, "session recovery request failed");
                match error.downcast_ref::<ApiError>() {
                    Some(ApiError::Transport { .. }) => {}
                    Some(ApiError::Http { status, .. })
                        if *status >= 500 || matches!(*status, 408 | 429) => {}
                    _ => return None,
                }
            }
            Err(_) => tracing::warn!(%operation, %session, "session recovery request timed out"),
        }
        if attempt == 1 {
            tokio::time::sleep(super::backoff_with_base(attempt, backoff_base)).await;
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn synthetic_record_restores_enqueue_start_and_delivery() {
        let recovery = Recovery::new(Some(0), false, Duration::from_millis(1));
        let record: dto::MessageRecord = serde_json::from_value(serde_json::json!({
            "type": "synthetic",
            "id": "msg_synthetic",
            "text": "background result",
            "time": { "created": 100 }
        }))
        .expect("synthetic record parses");

        let mut events = Vec::new();
        recovery.restore("ses_test", record, None, &mut events);

        assert_eq!(events.len(), 3);
        assert!(matches!(
            &events[0].1,
            SessionEvent::InboxEnqueued(enqueued)
                if enqueued.inboxID == "msg_synthetic"
                    && enqueued
                        .item
                        .as_ref()
                        .and_then(|item| item.kind.as_deref())
                        == Some("synthetic")
        ));
        assert!(matches!(
            &events[1].1,
            SessionEvent::ExecutionStarted(session) if session.sessionID == "ses_test"
        ));
        assert!(matches!(
            &events[2].1,
            SessionEvent::InboxDelivered(delivered)
                if delivered.inboxID == "msg_synthetic"
                    && delivered.sessionID == "ses_test"
        ));
    }
}
