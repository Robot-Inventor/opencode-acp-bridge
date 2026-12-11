#![allow(dead_code)]

mod recovery;

use crate::dto::{self, EventEnvelope, SessionEvent, decode_event};
use crate::opencode::api::{ApiError, OpencodeClient};
use eventsource_stream::{Event, EventStreamError, Eventsource};
use futures_util::stream::{self, Stream, StreamExt};
use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::time::sleep;
use tracing::{info, warn};

const BACKOFF_CAP_SECS: u64 = 5;

fn decode_envelope(envelope: EventEnvelope) -> Option<SessionEvent> {
    match envelope.kind.as_str() {
        "skill.updated" | "command.updated" => {
            Some(SessionEvent::CatalogUpdated(dto::CatalogUpdated {
                kind: envelope.kind,
                location: envelope.location,
            }))
        }
        "session.execution.succeeded"
        | "session.execution.failed"
        | "session.execution.interrupted" => {
            let event = decode_event(&envelope.kind, &envelope.data)?;
            Some(
                match envelope
                    .id
                    .as_deref()
                    .and_then(|id| id.strip_prefix("evt_"))
                {
                    Some(id) => SessionEvent::TerminalRecord {
                        event: Box::new(event),
                        message_id: format!("msg_{id}"),
                    },
                    None => event,
                },
            )
        }
        _ => decode_event(&envelope.kind, &envelope.data),
    }
}

pub fn decode_frame(payload: &str) -> Option<SessionEvent> {
    serde_json::from_str::<EventEnvelope>(payload)
        .ok()
        .and_then(decode_envelope)
}

fn decode_frame_traced(payload: &str) -> Option<EventEnvelope> {
    match serde_json::from_str::<EventEnvelope>(payload) {
        Ok(envelope) => Some(envelope),
        Err(e) => {
            warn!(error = %e, "malformed event frame");
            None
        }
    }
}

type StreamError = EventStreamError<reqwest::Error>;

async fn open_event_stream(
    client: &OpencodeClient,
) -> Result<Pin<Box<dyn Stream<Item = Result<Event, StreamError>> + Send>>, ApiError> {
    let resp = client
        .event_request()
        .send()
        .await
        .map_err(|source| ApiError::Transport {
            method: "GET".to_string(),
            path: "/api/event".to_string(),
            source,
        })?;
    if !resp.status().is_success() {
        let status = resp.status().as_u16();
        let body = resp
            .text()
            .await
            .unwrap_or_default()
            .chars()
            .take(500)
            .collect();
        return Err(ApiError::Http {
            status,
            method: "GET".to_string(),
            path: "/api/event".to_string(),
            body,
        });
    }
    Ok(Box::pin(resp.bytes_stream().eventsource()))
}

pub(crate) fn backoff(attempt: u32) -> Duration {
    let secs = 2u64
        .saturating_pow(attempt.saturating_sub(1))
        .min(BACKOFF_CAP_SECS);
    Duration::from_secs(secs.max(1))
}

enum State {
    Connect {
        attempt: u32,
    },
    Streaming {
        inner: Pin<Box<dyn Stream<Item = Result<Event, StreamError>> + Send>>,
    },
}

/// Stream of typed session events from `GET /api/event`, with automatic
/// reconnects.
///
/// The stream never terminates on its own: transient failures and server
/// disconnects trigger backoff + reconnect, newly delivered `server.connected`
/// frames re-appear as `None` (unconsumed kind, skipped by
/// [`dto::decode_event`]). Callers should filter events by `sessionID`.
///
/// EAGER CONNECT: this is async and performs the HTTP request before
/// returning. `stream::unfold` is lazy — a sync constructor would leave the
/// connection pending until the caller's first `next()`, so a caller that
/// POSTs a prompt first and polls second would race the SSE subscriber
/// attach: the turn's events are emitted before the subscriber exists and
/// lost forever (the stream has no replay). Awaiting the connection here
/// makes "subscribe, then POST" a real ordering guarantee.
pub async fn event_stream(
    client: OpencodeClient,
    session_id: String,
) -> Result<Pin<Box<dyn Stream<Item = SessionEvent> + Send>>, ApiError> {
    event_stream_with(
        client.clone(),
        Arc::new(move |_| vec![(session_id.clone(), None)]),
        move || client.clone(),
        true,
    )
    .await
}

pub(crate) async fn event_stream_with(
    client: OpencodeClient,
    attached: crate::acp::agent::AttachedSessions,
    current_client: impl Fn() -> OpencodeClient + Send + 'static,
    recover_permissions: bool,
) -> Result<Pin<Box<dyn Stream<Item = SessionEvent> + Send>>, ApiError> {
    let inner = open_event_stream(&client).await?;
    let connected_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|age| u64::try_from(age.as_millis()).ok());
    info!("connected to opencode event stream");
    Ok(Box::pin(
        stream::unfold(
            (
                State::Streaming { inner },
                recovery::Recovery::new(connected_at, recover_permissions),
                VecDeque::new(),
                Instant::now(),
                None,
            ),
            move |(state, mut recovery, mut pending, mut last_frame_at, mut gap_start)| {
                let attached = Arc::clone(&attached);
                let client = current_client();
                async move {
                    if let Some(event) = pending.pop_front() {
                        let event = recovery.verify_permission(&client, event).await;
                        return Some((event, (state, recovery, pending, last_frame_at, gap_start)));
                    }
                    let (next_state, item) = match state {
                        State::Connect { attempt } => {
                            if attempt > 0 {
                                let delay = backoff(attempt);
                                warn!(
                                    attempt,
                                    delay_ms = delay.as_millis(),
                                    "event stream reconnect"
                                );
                                sleep(delay).await;
                            }
                            match open_event_stream(&client).await {
                                Ok(inner) => {
                                    info!("connected to opencode event stream");
                                    gap_start = Some(last_frame_at);
                                    pending.extend(
                                        recovery.catch_up(&client, attached(gap_start)).await,
                                    );
                                    let complete = recovery.is_complete();
                                    let marker = SessionEvent::StreamReconnected { complete };
                                    if complete {
                                        pending.push_back(marker);
                                    } else {
                                        pending.push_front(marker);
                                    }
                                    (State::Streaming { inner }, None)
                                }
                                Err(e) => {
                                    warn!(attempt, error = %e, "event stream connect failed");
                                    (
                                        State::Connect {
                                            attempt: attempt + 1,
                                        },
                                        None,
                                    )
                                }
                            }
                        }
                        State::Streaming { mut inner } => match inner.next().await {
                            Some(Ok(frame)) => {
                                last_frame_at = Instant::now();
                                let mut sessions = attached(None);
                                if gap_start.is_some() {
                                    sessions.extend(attached(gap_start));
                                }
                                let item = match decode_frame_traced(&frame.data)
                                    .and_then(|envelope| recovery.live(envelope, &sessions))
                                {
                                    Some(event) => recovery.verify_permission(&client, event).await,
                                    None => None,
                                };
                                (State::Streaming { inner }, item)
                            }
                            Some(Err(e)) => {
                                warn!(error = %e, "event stream error, reconnecting");
                                (
                                    State::Connect { attempt: 1 },
                                    Some(SessionEvent::StreamDisconnected),
                                )
                            }
                            None => {
                                warn!("event stream closed, reconnecting");
                                (
                                    State::Connect { attempt: 1 },
                                    Some(SessionEvent::StreamDisconnected),
                                )
                            }
                        },
                    };
                    Some((
                        item,
                        (next_state, recovery, pending, last_frame_at, gap_start),
                    ))
                }
            },
        )
        .filter_map(|item| async move { item }),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dto::{SessionEvent::*, TextDelta};

    fn event_kind(ev: &SessionEvent) -> &'static str {
        match ev {
            StreamDisconnected => "stream.disconnected",
            StreamReconnected { .. } => "stream.reconnected",
            TerminalRecord { event, .. } => event_kind(event),
            ExecutionStarted(_) => "session.execution.started",
            ExecutionSucceeded(_) => "session.execution.succeeded",
            ExecutionFailed(_) => "session.execution.failed",
            ExecutionInterrupted(_) => "session.execution.interrupted",
            JobUpdated(_) => "experimental.job.updated",
            PermissionAsked(_) => "permission.asked",
            PermissionReplied(_) => "permission.replied",
            ToolFailed(_) => "session.tool.failed",
            StepFailed(_) => "session.step.failed",
            RetryScheduled(_) => "session.retry.scheduled",
            CompactionStarted(_) => "session.compaction.started",
            CompactionDelta(_) => "session.compaction.delta",
            CompactionEnded(_) => "session.compaction.ended",
            CompactionFailed(_) => "session.compaction.failed",
            ModelUpdated(_) => "model.updated",
            ProviderUpdated(_) => "provider.updated",
            CatalogUpdated(_) => "skill.updated",
            StepStarted(_) => "session.step.started",
            StepStreamed(_) => "session.step.streamed",
            StepEnded(_) => "session.step.ended",
            TextStarted(_) => "session.text.started",
            TextDelta(_) => "session.text.delta",
            TextEnded(_) => "session.text.ended",
            ReasoningStarted(_) => "session.reasoning.started",
            ReasoningDelta(_) => "session.reasoning.delta",
            ReasoningEnded(_) => "session.reasoning.ended",
            ToolInputStarted(_) => "session.tool.input.started",
            ToolInputEnded(_) => "session.tool.input.ended",
            ToolCalled(_) => "session.tool.called",
            ToolProgress(_) => "session.tool.progress",
            ToolSuccess(_) => "session.tool.success",
            UsageUpdated(_) => "session.usage.updated",
            Renamed(_) => "session.renamed",
            SessionCreated(_) => "session.created",
            AgentSelected(_) => "session.agent.selected",
            ModelSelected(_) => "session.model.selected",
            InboxEnqueued(_) => "session.inbox.enqueued",
            InboxDelivered(_) => "session.inbox.delivered",
            InboxCancelled(_) => "session.inbox.cancelled",
            FormCreated(_) => "form.created",
            FormReplied(_) => "form.replied",
            FormCancelled(_) => "form.cancelled",
        }
    }

    fn decode_fixture(raw: &str) -> Vec<SessionEvent> {
        raw.lines()
            .filter_map(|line| {
                let line = line.trim();
                line.strip_prefix("data: ").and_then(decode_frame)
            })
            .collect()
    }

    #[tokio::test]
    async fn reconnect_fills_missing_output_before_resuming_live_events() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let before = concat!(
                "data: {\"type\":\"session.text.delta\",\"created\":10,\"data\":{\"sessionID\":\"ses_test\",\"assistantMessageID\":\"msg_reply\",\"delta\":\"from \"}}\n\n",
                "data: {\"type\":\"session.tool.input.started\",\"created\":11,\"data\":{\"sessionID\":\"ses_test\",\"assistantMessageID\":\"msg_reply\",\"id\":\"call_test\",\"name\":\"task\"}}\n\n",
            );
            let after = concat!(
                "data: {\"type\":\"session.execution.started\",\"created\":19,\"data\":{\"sessionID\":\"ses_test\"}}\n\n",
                "data: {\"type\":\"session.text.delta\",\"created\":20,\"data\":{\"sessionID\":\"ses_test\",\"assistantMessageID\":\"msg_reply\",\"delta\":\"world\"}}\n\n",
                "data: {\"type\":\"session.tool.success\",\"created\":21,\"data\":{\"sessionID\":\"ses_test\",\"assistantMessageID\":\"msg_reply\",\"id\":\"call_test\"}}\n\n",
                "data: {\"type\":\"session.execution.succeeded\",\"id\":\"evt_idle\",\"created\":22,\"data\":{\"sessionID\":\"ses_test\"}}\n\n",
                "data: {\"type\":\"session.execution.started\",\"id\":\"evt_next\",\"created\":22,\"data\":{\"sessionID\":\"ses_test\"}}\n\n",
                "data: {\"type\":\"permission.asked\",\"created\":23,\"data\":{\"id\":\"per_pending\",\"sessionID\":\"ses_test\",\"action\":\"read\",\"resources\":[\"file.txt\"]}}\n\n",
                "data: {\"type\":\"permission.asked\",\"created\":23,\"data\":{\"id\":\"per_answered\",\"sessionID\":\"ses_test\",\"action\":\"read\",\"resources\":[\"other.txt\"]}}\n\n",
                "data: {\"type\":\"permission.replied\",\"created\":23,\"data\":{\"requestID\":\"per_answered\",\"sessionID\":\"ses_test\",\"reply\":\"once\"}}\n\n",
                "data: {\"type\":\"session.renamed\",\"created\":23,\"data\":{\"sessionID\":\"ses_test\",\"title\":\"Live\"}}\n\n",
            );
            let history = r#"{"data":[
                {"type":"idle","id":"msg_idle","time":{"created":22},"outcome":"succeeded"},
                {"type":"assistant","id":"msg_reply","time":{"created":9,"completed":21},"finish":"stop","content":[
                    {"type":"text","text":"Hello from world"},
                    {"type":"tool","id":"call_test","name":"task","time":{"created":11,"ran":12,"completed":21},"state":{"status":"completed","input":{}}}
                ]},
                {"type":"assistant","id":"msg_old","time":{"created":1,"completed":2},"content":[{"type":"text","text":"old output"}]}
            ]}"#;

            let child_history = r#"{"data":[
                {"type":"idle","id":"msg_child_idle","time":{"created":21},"outcome":"succeeded"},
                {"type":"assistant","id":"msg_child_reply","time":{"created":16,"completed":16},"finish":"stop","content":[{"type":"text","text":"Child output"}]},
                {"type":"user","id":"msg_child_input","time":{"created":12},"text":"Run child"}
            ]}"#;
            let mut history_retry = false;
            for exchange in 0..11 {
                let (socket, _) = listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                let mut line = String::new();
                socket.read_line(&mut line).await.unwrap();
                let path = line.split_whitespace().nth(1).unwrap().to_owned();
                loop {
                    line.clear();
                    assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                }
                let (status, content_type, body) = match path.as_str() {
                    "/api/event" => (
                        "200 OK",
                        "text/event-stream",
                        if exchange == 0 { before } else { after },
                    ),
                    "/api/session/ses_test/message" if !history_retry => {
                        history_retry = true;
                        ("503 Unavailable", "text/plain", "")
                    }
                    path => (
                        "200 OK",
                        "application/json",
                        match path {
                            "/api/session?parentID=ses_test" => {
                                r#"{"data":[{"id":"ses_child","parentID":"ses_test","time":{"created":12,"updated":21}}]}"#
                            }
                            "/api/session?parentID=ses_child"
                            | "/api/session/ses_child/permission" => r#"{"data":[]}"#,
                            "/api/session/ses_test/message" => history,
                            "/api/session/ses_child/message" => child_history,
                            "/api/session/ses_test/permission" => {
                                r#"{"data":[{"id":"per_pending","sessionID":"ses_test","action":"read","resources":["file.txt"]}]}"#
                            }
                            _ => panic!("unexpected request: {path}"),
                        },
                    ),
                };
                let reply = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(reply.as_bytes()).await.unwrap();
            }
        });

        let client = OpencodeClient::new(&url, "").unwrap();
        let floor: Arc<dto::MessageRecord> = Arc::new(serde_json::from_value(serde_json::json!({
            "type": "assistant",
            "id": "msg_reply",
            "content": [
                {"type":"text", "text":"Hello "},
                {"type":"tool", "id":"call_test", "name":"task", "state":{"status":"streaming", "input":""}}
            ],
        })).unwrap());
        let events = tokio::time::timeout(Duration::from_secs(5), async {
            let mut stream = event_stream_with(
                client.clone(),
                Arc::new(move |_| {
                    vec![(
                        "ses_test".into(),
                        Some(crate::acp::agent::RecoveryFloor::Loaded(floor.clone())),
                    )]
                }),
                move || client.clone(),
                true,
            )
            .await
            .unwrap();
            let mut events = Vec::new();
            while let Some(event) = stream.next().await {
                events.push(match event {
                    TextDelta(delta) => delta.delta,
                    TerminalRecord { event, .. } => event_kind(&event).to_owned(),
                    event => event_kind(&event).to_owned(),
                });
                if events
                    .last()
                    .is_some_and(|event| event == "session.renamed")
                {
                    break;
                }
            }
            events
        })
        .await
        .unwrap();
        assert_eq!(
            events,
            [
                "from ",
                "session.tool.input.started",
                "stream.disconnected",
                "world",
                "session.tool.called",
                "session.created",
                "session.inbox.enqueued",
                "session.execution.started",
                "session.inbox.delivered",
                "Child output",
                "session.execution.succeeded",
                "session.tool.success",
                "session.execution.succeeded",
                "permission.asked",
                "stream.reconnected",
                "session.execution.started",
                "permission.replied",
                "session.renamed",
            ]
        );
        server.await.unwrap();
    }

    #[test]
    fn parses_successful_tool_turn_fixture() {
        let raw = include_str!("../../tests/fixtures/sse-tool-turn.sse");
        let events: Vec<_> = raw
            .lines()
            .filter_map(|line| line.trim().strip_prefix("data: "))
            .filter_map(|payload| {
                let envelope: EventEnvelope =
                    serde_json::from_str(payload).expect("fixture envelope parses");
                if envelope.kind == "server.connected" || envelope.kind.starts_with("rpc.") {
                    return None;
                }
                let kind = envelope.kind.clone();
                Some(decode_envelope(envelope).unwrap_or_else(|| panic!("{kind} must decode")))
            })
            .collect();
        let kinds: Vec<&str> = events.iter().map(event_kind).collect();

        assert!(kinds.contains(&"session.text.delta"), "text delta present");
        assert!(
            kinds.contains(&"session.tool.success"),
            "tool success present"
        );
        assert!(
            kinds.contains(&"session.execution.succeeded"),
            "turn gate present"
        );
        assert!(kinds.contains(&"session.reasoning.delta"));
        assert!(kinds.contains(&"session.tool.input.started"));
        assert!(kinds.contains(&"session.step.ended"));
        assert!(!kinds.contains(&"session.execution.failed"));

        let step = events
            .iter()
            .find_map(|ev| match ev {
                StepStarted(step) => Some(step),
                _ => None,
            })
            .expect("step.started present");
        assert_eq!(
            step.model.as_ref().expect("step model").variant,
            None,
            "\"default\" is the provider-default sentinel"
        );

        let success = events
            .iter()
            .find_map(|ev| match ev {
                ToolSuccess(t)
                    if t.metadata
                        .as_ref()
                        .and_then(|m| m.filediff.as_ref())
                        .is_some() =>
                {
                    Some(t)
                }
                _ => None,
            })
            .expect("tool success with filediff");
        let md = success.metadata.as_ref().unwrap();
        let fd = md.filediff.as_ref().unwrap();
        assert!(
            fd.file.as_deref().expect("filediff file").starts_with('/'),
            "filediff.file is absolute"
        );
        assert!(
            fd.patch
                .as_deref()
                .expect("filediff patch")
                .starts_with("Index: ")
        );
        assert_eq!(fd.additions, Some(1));
        assert!(md.title.is_some());

        let saw_done = events.iter().any(|ev| {
            matches!(
                ev,
                TextDelta(TextDelta { base: _, delta }) if delta == "done"
            )
        });
        assert!(saw_done, "text.delta with payload");

        assert!(
            kinds.len() > 20,
            "expected a real turn, got {}",
            kinds.len()
        );
    }

    #[test]
    fn catalog_updates_decode_from_the_envelope_location() {
        let skill = decode_frame(
            r#"{"type":"skill.updated","location":{"directory":"/tmp/proj"},"data":{}}"#,
        )
        .expect("skill.updated decodes");
        let dto::SessionEvent::CatalogUpdated(catalog) = &skill else {
            panic!("expected CatalogUpdated, got {skill:?}");
        };
        assert_eq!(catalog.kind, "skill.updated");
        assert_eq!(
            catalog.location.as_ref().map(|l| l.directory.as_str()),
            Some("/tmp/proj"),
            "the scoping directory comes from the envelope"
        );

        let command = decode_frame(r#"{"type":"command.updated","data":{}}"#)
            .expect("command.updated decodes");
        let dto::SessionEvent::CatalogUpdated(catalog) = &command else {
            panic!("expected CatalogUpdated, got {command:?}");
        };
        assert_eq!(catalog.kind, "command.updated");
        assert!(
            catalog.location.is_none(),
            "no envelope location → reload-everything scope"
        );
    }

    #[test]
    fn parses_failed_turn_fixture() {
        let raw = include_str!("../../tests/fixtures/sse-failed-turn.sse");
        let events = decode_fixture(raw);
        let kinds: Vec<&str> = events.iter().map(event_kind).collect();

        let failed = events
            .iter()
            .find_map(|ev| match ev {
                TerminalRecord { event, .. } => match event.as_ref() {
                    ExecutionFailed(f) => Some(f),
                    _ => None,
                },
                ExecutionFailed(f) => Some(f),
                _ => None,
            })
            .expect("execution.failed present");
        assert!(
            failed.error.message.is_some(),
            "failure carries an error message"
        );
        assert!(!kinds.contains(&"session.execution.succeeded"));
    }

    #[test]
    fn terminal_event_retains_the_persisted_idle_message_id() {
        let raw = include_str!("../../tests/fixtures/subagent-child.sse.jsonl");
        let events = decode_fixture(raw);
        assert!(events.iter().any(|event| matches!(
            event,
            TerminalRecord { event, message_id }
                if message_id == "msg_0fbcc7981001DbOTd7oKj31XK6"
                    && matches!(event.as_ref(), ExecutionSucceeded(_))
        )));
    }

    #[test]
    fn unknown_and_malformed_frames_are_skipped() {
        assert!(decode_frame(r#"{"type":"rpc.aft.statusInvalidated","data":{}}"#).is_none());
        assert!(
            decode_frame(
                r#"{"type":"rpc.aft.indexProgress","data":{"index":"search","status":"loading"}}"#
            )
            .is_none()
        );
        assert!(decode_frame(r#"{"type":"session.deleted","data":{}}"#).is_none());
        assert!(decode_frame("not json").is_none());
        assert!(decode_frame("").is_none());
    }

    #[test]
    fn backoff_escalates_to_cap() {
        assert_eq!(backoff(1), Duration::from_secs(1));
        assert_eq!(backoff(2), Duration::from_secs(2));
        assert_eq!(backoff(3), Duration::from_secs(4));
        assert_eq!(backoff(4), Duration::from_secs(5));
        assert_eq!(backoff(100), Duration::from_secs(5));
    }
}
