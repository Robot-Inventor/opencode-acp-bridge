use acp::{CursorAnchor, CursorAnchorPosition as Position, SessionUpdate};
use agent_client_protocol::v1::schema as acp;

use crate::dto::{ForkBoundary, MessageRecord};

fn id(side: &str, message: &str) -> String {
    format!("{side}/{message}")
}

fn update(side: &str, message: &str, anchor: CursorAnchor) -> SessionUpdate {
    SessionUpdate::CursorUpdate(
        acp::CursorUpdate::new(id(side, message))
            .anchor(anchor)
            .capabilities(acp::CursorCapabilities::new().fork(acp::CursorForkCapabilities::new())),
    )
}

fn visible_user(record: &MessageRecord) -> bool {
    record.kind == "user"
        && (record.text.is_some()
            || record.files.iter().flatten().any(|file| {
                file.source
                    .as_ref()
                    .and_then(|source| source.uri.as_deref())
                    .is_some_and(|uri| !uri.is_empty())
            }))
}

fn starts_turn(record: &MessageRecord, older: &[MessageRecord]) -> bool {
    visible_user(record)
        && older
            .iter()
            .find(|record| {
                !matches!(
                    record.kind.as_str(),
                    "model-switched" | "agent-switched" | "location-switched"
                )
            })
            .is_some_and(|record| record.kind == "idle")
}

pub(super) fn has_turn_start(records: &[MessageRecord], message: &str) -> bool {
    records
        .iter()
        .enumerate()
        .any(|(index, record)| record.id == message && starts_turn(record, &records[index + 1..]))
}

pub(super) fn cursor_target(cursor: &acp::CursorId) -> Option<(&str, &str)> {
    let (prefix, message) = cursor.0.rsplit_once('/')?;
    let side = prefix.rsplit_once('/').map_or(prefix, |(_, side)| side);
    (!side.is_empty() && !message.is_empty()).then_some((side, message))
}

fn locate<'a>(records: &'a [MessageRecord], message: &str) -> Option<(usize, &'a MessageRecord)> {
    let index = records.iter().position(|record| record.id == message)?;
    Some((index, &records[index]))
}

pub(super) fn rewind_target(target: (&str, &str), records: &[MessageRecord]) -> Option<String> {
    let (side, message) = target;
    if side != "before" {
        return None;
    }
    let (index, record) = locate(records, message)?;
    starts_turn(record, &records[index + 1..]).then(|| record.id.clone())
}

pub(super) fn fork_boundary(
    target: (&str, &str),
    records: &[MessageRecord],
    project: impl Fn(&[MessageRecord]) -> Vec<SessionUpdate>,
) -> Option<ForkBoundary> {
    let (side, message) = target;
    let (index, record) = locate(records, message)?;
    match side {
        "before" if starts_turn(record, &records[index + 1..]) => {
            Some(ForkBoundary::Before(record.id.clone()))
        }
        "after" if record.kind == "idle" && has_visible_entity(&records[index + 1..], project) => {
            Some(match index.checked_sub(1) {
                Some(next) => ForkBoundary::Before(records[next].id.clone()),
                None => ForkBoundary::Through(record.id.clone()),
            })
        }
        _ => None,
    }
}

fn has_visible_entity(
    older: &[MessageRecord],
    project: impl Fn(&[MessageRecord]) -> Vec<SessionUpdate>,
) -> bool {
    let end = older
        .iter()
        .position(|record| record.kind == "idle")
        .unwrap_or(older.len());
    let mut timeline = Timeline::default();
    for update in project(&older[..end]) {
        timeline.observe(&update);
    }
    timeline.changed
}

#[derive(Default)]
pub(super) struct Timeline {
    last: Option<CursorAnchor>,
    changed: bool,
    at_boundary: bool,
}

impl Timeline {
    pub(super) fn replay(
        &mut self,
        records: &[MessageRecord],
        project: impl Fn(&[MessageRecord]) -> Vec<SessionUpdate>,
    ) -> Vec<SessionUpdate> {
        let mut updates = Vec::new();
        for (index, record) in records.iter().enumerate().rev() {
            for update in project(std::slice::from_ref(record)) {
                self.observe(&update);
                updates.push(update);
            }
            if record.kind == "idle" {
                updates.extend(self.end(&record.id));
            } else if starts_turn(record, &records[index + 1..]) {
                updates.push(update(
                    "before",
                    &record.id,
                    CursorAnchor::UserMessage(acp::CursorMessageAnchor::new(
                        record.id.clone(),
                        Position::Before,
                    )),
                ));
            }
        }
        updates
    }

    pub(super) fn can_start(&self) -> bool {
        self.at_boundary && self.last.is_some()
    }

    pub(super) fn observe(&mut self, update: &SessionUpdate) {
        let anchor = match update {
            SessionUpdate::UserMessageChunk(chunk) => chunk.message_id.clone().map(|id| {
                CursorAnchor::UserMessage(acp::CursorMessageAnchor::new(id, Position::After))
            }),
            SessionUpdate::AgentMessageChunk(chunk) => chunk.message_id.clone().map(|id| {
                CursorAnchor::AgentMessage(acp::CursorMessageAnchor::new(id, Position::After))
            }),
            SessionUpdate::AgentThoughtChunk(chunk) => chunk.message_id.clone().map(|id| {
                CursorAnchor::AgentThought(acp::CursorMessageAnchor::new(id, Position::After))
            }),
            SessionUpdate::ToolCall(call) => Some(CursorAnchor::ToolCall(
                acp::CursorToolCallAnchor::new(call.tool_call_id.clone(), Position::After),
            )),
            SessionUpdate::CompactionUpdate(compaction) => Some(CursorAnchor::Compaction(
                acp::CursorCompactionAnchor::new(compaction.compaction_id.clone(), Position::After),
            )),
            _ => None,
        };
        if let Some(anchor) = anchor {
            self.last = Some(anchor);
            self.changed = true;
            self.at_boundary = false;
        }
    }

    pub(super) fn before(&mut self, message: &str) -> Option<SessionUpdate> {
        if !std::mem::take(&mut self.at_boundary) {
            return None;
        }
        Some(update("before", message, self.last.clone()?))
    }

    pub(super) fn end(&mut self, terminal: &str) -> Option<SessionUpdate> {
        self.at_boundary = true;
        if !std::mem::take(&mut self.changed) {
            return None;
        }
        Some(update("after", terminal, self.last.clone()?))
    }
}
