#![allow(non_snake_case)]

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Location {
    pub directory: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Envelope<T> {
    pub data: T,
    pub location: Option<Location>,
    pub cursor: Option<Cursor>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct Cursor {
    pub previous: Option<String>,
    pub next: Option<String>,
}

pub type MessagesEnvelope = Envelope<Vec<MessageRecord>>;

pub const DEFAULT_VARIANT: &str = "default";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelRef {
    pub id: String,
    pub providerID: String,
    /// opencode's wire shapes use the literal `"default"` when no variant is
    /// selected (see the captured `step.started` / message fixtures), while
    /// the API also accepts an omitted field. Normalize both to `None` so the
    /// bridge's tracked state is stable across turns and reloads.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_model_variant"
    )]
    pub variant: Option<String>,
}

impl ModelRef {
    pub fn effort(&self) -> Option<&str> {
        self.variant
            .as_deref()
            .filter(|variant| *variant != DEFAULT_VARIANT)
    }

    pub fn same_selection(&self, other: &Self) -> bool {
        self.providerID == other.providerID
            && self.id == other.id
            && self.effort() == other.effort()
    }
}

fn deserialize_model_variant<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let variant = Option::<String>::deserialize(deserializer)?;
    Ok(variant.filter(|variant| variant != DEFAULT_VARIANT))
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct SessionCreateRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelRef>,
    pub location: Location,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct SessionInfo {
    pub id: String,
    pub fork: Option<SessionFork>,
    pub title: Option<String>,
    pub parentID: Option<String>,
    pub location: Option<Location>,
    pub agent: Option<String>,
    pub model: Option<ModelRef>,
    pub time: Option<Value>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SessionFork {
    pub sessionID: String,
    pub boundary: ForkBoundary,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "type", content = "messageID", rename_all = "snake_case")]
pub enum ForkBoundary {
    Before(String),
    Through(String),
}

#[derive(Debug, thiserror::Error)]
#[error("OpenCode could not fork at the specified cursor boundary")]
pub struct ForkBoundaryChanged;

#[derive(Debug, Clone, Deserialize)]
pub struct ModelInfo {
    pub id: String,
    pub modelID: Option<String>,
    pub providerID: String,
    pub name: Option<String>,
    pub limit: Option<ModelLimit>,
    #[serde(default)]
    pub variants: Vec<ModelVariant>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ModelVariant {
    pub id: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ModelLimit {
    pub context: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct PromptRequest {
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub files: Option<Vec<PromptFile>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agents: Option<Vec<Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skills: Option<Vec<Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PromptFile {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub uri: String,
    pub filename: String,
    /// The server echoes `name`, not `filename`, for inline attachments.
    pub name: String,
    pub mime: String,
}

impl PromptFile {
    pub fn new(
        uri: impl Into<String>,
        filename: impl Into<String>,
        mime: impl Into<String>,
    ) -> Self {
        let filename = filename.into();
        Self {
            kind: "file",
            uri: uri.into(),
            name: filename.clone(),
            filename,
            mime: mime.into(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct InboxUserMessage {
    pub id: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct InboxPayload {
    pub text: Option<String>,
    pub files: Option<Vec<AttachmentFile>>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct InboxEnqueued {
    pub inboxID: String,
    pub sessionID: Option<String>,
    pub item: Option<InboxEventItem>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct InboxDelivered {
    pub inboxID: String,
    pub sessionID: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct InboxEventItem {
    #[serde(default, rename = "type")]
    pub kind: Option<String>,
    pub payload: Option<InboxPayload>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct FormOption {
    pub value: String,
    pub label: String,
    pub description: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FormWhen {
    pub key: String,
    pub op: String,
    pub value: serde_json::Value,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum FormField {
    String(FormStringField),
    Number(FormNumberField),
    Integer(FormIntegerField),
    Boolean(FormBooleanField),
    Multiselect(FormMultiselectField),
    External(FormExternalField),
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FormFieldBase {
    pub key: String,
    pub title: Option<String>,
    pub description: Option<String>,
    pub required: Option<bool>,
    pub hidden: Option<bool>,
    pub when: Option<Vec<FormWhen>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FormStringField {
    #[serde(flatten)]
    pub base: FormFieldBase,
    pub format: Option<String>,
    pub min_length: Option<u64>,
    pub max_length: Option<u64>,
    pub pattern: Option<String>,
    pub default: Option<String>,
    pub options: Option<Vec<FormOption>>,
    pub custom: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FormNumberField {
    #[serde(flatten)]
    pub base: FormFieldBase,
    pub minimum: Option<f64>,
    pub maximum: Option<f64>,
    pub default: Option<f64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FormIntegerField {
    #[serde(flatten)]
    pub base: FormFieldBase,
    pub minimum: Option<i64>,
    pub maximum: Option<i64>,
    pub default: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FormBooleanField {
    #[serde(flatten)]
    pub base: FormFieldBase,
    pub default: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FormMultiselectField {
    #[serde(flatten)]
    pub base: FormFieldBase,
    pub options: Vec<FormOption>,
    pub min_items: Option<u64>,
    pub max_items: Option<u64>,
    pub custom: Option<bool>,
    pub default: Option<Vec<String>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FormExternalField {
    #[serde(flatten)]
    pub base: FormFieldBase,
    pub url: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct FormCreated {
    pub form: FormInfo,
}

#[derive(Debug, Clone, Deserialize)]
pub struct FormInfo {
    pub id: String,
    pub sessionID: String,
    pub title: String,
    pub metadata: Option<serde_json::Map<String, serde_json::Value>>,
    pub fields: Vec<FormField>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct FormReplied {
    pub id: String,
    pub sessionID: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct FormCancelled {
    pub id: String,
    pub sessionID: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct FormReplyRequest {
    pub answer: serde_json::Map<String, serde_json::Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum PermissionReply {
    Once,
    Always,
    Reject,
}

#[derive(Debug, Clone, Serialize)]
pub struct PermissionReplyRequest {
    pub decision: PermissionReply,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct MessageRecord {
    #[serde(rename = "type")]
    pub kind: String,
    pub id: String,
    /// Omit base64 data when restoring attachment links.
    pub files: Option<Vec<AttachmentFile>>,
    pub text: Option<String>,
    pub agent: Option<String>,
    pub model: Option<ModelRef>,
    pub content: Option<Vec<Part>>,
    pub finish: Option<String>,
    pub time: Option<Value>,
    pub status: Option<String>,
    pub summary: Option<String>,
    pub reason: Option<String>,
    pub error: Option<StructuredError>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct AttachmentFile {
    /// Inline attachments may have no name.
    pub name: Option<String>,
    pub mime: Option<String>,
    pub source: Option<AttachmentSource>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct AttachmentSource {
    #[serde(rename = "type")]
    pub kind: Option<String>,
    pub uri: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Part {
    Text {
        text: String,
        time: Option<Value>,
    },
    Reasoning {
        text: String,
        state: Option<Value>,
        time: Option<Value>,
    },
    Tool {
        id: String,
        name: String,
        executed: Option<bool>,
        state: Box<ToolState>,
        time: Option<Value>,
    },
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ToolState {
    Streaming {
        input: String,
    },
    Running {
        input: Value,
        metadata: Option<Value>,
    },
    Completed {
        input: Value,
        content: Option<Vec<ToolContent>>,
        metadata: Option<ToolMetadata>,
    },
    Error {
        input: Value,
        error: StructuredError,
        content: Option<Vec<ToolContent>>,
        metadata: Option<ToolMetadata>,
    },
}

impl ToolState {
    pub fn input(&self) -> Option<&Value> {
        match self {
            Self::Streaming { .. } => None,
            Self::Running { input, .. }
            | Self::Completed { input, .. }
            | Self::Error { input, .. } => Some(input),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ToolContent {
    Text {
        text: String,
    },
    /// Image reads may return a data URI instead of text.
    File {
        uri: String,
        #[serde(rename = "mime", default)]
        mime: Option<String>,
    },
    #[serde(other)]
    Unknown,
}

impl ToolContent {
    pub fn text(&self) -> Option<&str> {
        match self {
            ToolContent::Text { text } => Some(text),
            ToolContent::File { .. } | ToolContent::Unknown => None,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct StructuredError {
    #[serde(rename = "type")]
    pub kind: Option<String>,
    pub message: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct ToolMetadata {
    pub diff: Option<String>,
    pub filediff: Option<FileDiff>,
    pub files: Option<Vec<FileEntry>>,
    pub title: Option<String>,
    pub truncated: Option<bool>,
    pub diagnostics: Option<Value>,
    pub status: Option<String>,
    pub exit: Option<i64>,
    pub signal: Option<String>,
    pub shellID: Option<String>,
}

/// Core uses `file` and `status`; aft uses `filePath` and `type`.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", default)]
pub struct FileEntry {
    pub file_path: Option<String>,
    pub file: Option<String>,
    pub relative_path: Option<String>,
    #[serde(rename = "type")]
    pub r#type: Option<String>,
    pub status: Option<String>,
    pub patch: Option<String>,
    pub additions: Option<u64>,
    pub deletions: Option<u64>,
    pub move_path: Option<String>,
}

impl FileEntry {
    pub fn path(&self) -> Option<&str> {
        self.file_path
            .as_deref()
            .or(self.file.as_deref())
            .filter(|p| !p.is_empty())
    }

    pub fn kind(&self) -> Option<&str> {
        self.r#type.as_deref().or(self.status.as_deref())
    }
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct FileDiff {
    pub file: Option<String>,
    pub patch: Option<String>,
    pub additions: Option<u64>,
    pub deletions: Option<u64>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct Usage {
    pub input: Option<u64>,
    pub output: Option<u64>,
    pub reasoning: Option<u64>,
    pub cache: Option<CacheUsage>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct CacheUsage {
    pub read: Option<u64>,
    pub write: Option<u64>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct EventEnvelope {
    pub id: Option<String>,
    pub created: Option<u64>,
    #[serde(rename = "type")]
    pub kind: String,
    pub location: Option<Location>,
    pub data: Value,
    pub durable: Option<Value>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SessionRef {
    pub sessionID: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MessageRef {
    pub sessionID: String,
    pub assistantMessageID: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct OrdinalRef {
    pub sessionID: String,
    pub assistantMessageID: String,
    pub ordinal: Option<u32>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ToolRef {
    pub sessionID: String,
    pub assistantMessageID: String,
    pub id: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ExecutionFailed {
    #[serde(flatten)]
    pub session: SessionRef,
    pub error: StructuredError,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StepStarted {
    #[serde(flatten)]
    pub session: SessionRef,
    pub agent: Option<String>,
    pub model: Option<ModelRef>,
    pub assistantMessageID: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StepEnded {
    #[serde(flatten)]
    pub session: SessionRef,
    pub assistantMessageID: String,
    pub finish: Option<String>,
    pub rawFinish: Option<String>,
    pub cost: Option<f64>,
    pub tokens: Option<Usage>,
    pub snapshot: Option<Value>,
    /// Worktree-relative paths; missing if the step was interrupted.
    #[serde(default, deserialize_with = "step_ended_files")]
    pub files: Option<Vec<String>>,
}

fn step_ended_files<'de, D>(de: D) -> Result<Option<Vec<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let Some(value) = Option::<serde_json::Value>::deserialize(de)? else {
        return Ok(None);
    };
    if !value.is_array() {
        tracing::warn!("step.ended files: unexpected shape — treating the lane as absent");
        return Ok(None);
    }
    Ok(serde_json::from_value::<Vec<String>>(value)
        .inspect_err(|_| {
            tracing::warn!("step.ended files: non-string entry — treating the lane as absent")
        })
        .ok())
}

#[derive(Debug, Clone, Deserialize)]
pub struct TextDelta {
    #[serde(flatten)]
    pub base: OrdinalRef,
    pub delta: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TextEnded {
    #[serde(flatten)]
    pub base: OrdinalRef,
    pub text: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ReasoningStarted {
    #[serde(flatten)]
    pub base: OrdinalRef,
    pub state: Option<Value>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ToolInputStarted {
    #[serde(flatten)]
    pub base: ToolRef,
    pub name: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ToolInputEnded {
    #[serde(flatten)]
    pub base: ToolRef,
    pub text: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ToolCalled {
    #[serde(flatten)]
    pub base: ToolRef,
    pub input: Value,
    pub executed: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ToolSuccess {
    #[serde(flatten)]
    pub base: ToolRef,
    pub content: Option<Vec<ToolContent>>,
    pub metadata: Option<ToolMetadata>,
    pub executed: Option<bool>,
}

/// Spawner progress links the parent tool call to the child session.
#[derive(Debug, Clone, Deserialize)]
pub struct ToolProgress {
    #[serde(flatten)]
    pub base: ToolRef,
    pub metadata: Option<ToolProgressMeta>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default)]
pub struct ToolProgressMeta {
    pub sessionID: Option<String>,
    pub status: Option<String>,
    pub shellID: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ToolRefError {
    #[serde(flatten)]
    pub base: ToolRef,
    pub error: StructuredError,
    pub content: Option<Vec<ToolContent>>,
    pub metadata: Option<ToolMetadata>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StepFailed {
    #[serde(flatten)]
    pub session: SessionRef,
    pub assistantMessageID: String,
    pub error: StructuredError,
    pub finish: Option<String>,
    /// Per-step totals, unlike cumulative `usage.updated`.
    pub tokens: Option<Usage>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RetryScheduled {
    pub sessionID: String,
    pub attempt: Option<u32>,
    pub nextRetryAt: Option<Value>,
    pub error: Option<StructuredError>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CompactionStarted {
    pub sessionID: String,
    pub reason: Option<String>,
    pub recent: Option<String>,
    pub inputID: Option<String>,
}

/// Native provider compaction may omit the summary.
#[derive(Debug, Clone, Deserialize)]
pub struct CompactionEnded {
    pub sessionID: String,
    pub reason: Option<String>,
    pub inputID: Option<String>,
    pub text: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CompactionDelta {
    pub sessionID: String,
    #[serde(default)]
    pub text: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CompactionFailed {
    pub sessionID: String,
    pub reason: Option<String>,
    pub inputID: Option<String>,
    pub error: Option<StructuredError>,
}

/// Payload of `model.updated` / `provider.updated` events — verified empty
/// (`{}`) on the wire: they are directory-change signals; the catalog itself
/// is fetched on demand.
#[derive(Debug, Clone, Deserialize)]
pub struct ModelOrProviderUpdated {}

#[derive(Debug, Clone, Deserialize)]
pub struct CatalogUpdated {
    pub kind: String,
    pub location: Option<Location>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UsageUpdated {
    #[serde(flatten)]
    pub session: SessionRef,
    pub cost: Option<f64>,
    pub tokens: Option<Usage>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SessionRenamed {
    #[serde(flatten)]
    pub session: SessionRef,
    pub title: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct SessionCreated {
    pub sessionID: Option<String>,
    pub parentID: Option<String>,
    pub title: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PermissionSource {
    #[serde(rename = "type", default)]
    pub kind: Option<String>,
    pub messageID: Option<String>,
    pub id: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PermissionAsked {
    pub id: String,
    pub sessionID: String,
    pub action: String,
    pub resources: Vec<String>,
    pub save: Option<Vec<String>>,
    pub metadata: Option<serde_json::Map<String, serde_json::Value>>,
    pub source: Option<PermissionSource>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PermissionReplied {
    pub sessionID: String,
    pub requestID: String,
    pub reply: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AgentInfo {
    pub id: String,
    pub name: String,
    pub mode: Option<String>,
    #[serde(default)]
    pub hidden: bool,
    pub description: Option<String>,
    pub model: Option<ModelRef>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SessionAgentSelected {
    pub sessionID: String,
    pub agent: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SessionModelSelected {
    pub sessionID: String,
    pub model: ModelRef,
}

#[derive(Debug, Clone)]
pub enum SessionEvent {
    StreamDisconnected,
    StreamReconnected {
        complete: bool,
    },
    TerminalRecord {
        event: Box<SessionEvent>,
        message_id: String,
    },
    ExecutionStarted(SessionRef),
    ExecutionSucceeded(SessionRef),
    ExecutionFailed(ExecutionFailed),
    ExecutionInterrupted(SessionRef),
    JobUpdated(JobUpdated),
    PermissionAsked(PermissionAsked),
    PermissionReplied(PermissionReplied),
    StepStarted(StepStarted),
    StepStreamed(MessageRef),
    StepEnded(StepEnded),
    TextStarted(OrdinalRef),
    TextDelta(TextDelta),
    TextEnded(TextEnded),
    ReasoningStarted(ReasoningStarted),
    ReasoningDelta(TextDelta),
    ReasoningEnded(TextEnded),
    ToolInputStarted(ToolInputStarted),
    ToolInputEnded(ToolInputEnded),
    ToolCalled(ToolCalled),
    ToolProgress(ToolProgress),
    ToolSuccess(ToolSuccess),
    ToolFailed(ToolRefError),
    StepFailed(StepFailed),
    RetryScheduled(RetryScheduled),
    CompactionStarted(CompactionStarted),
    CompactionDelta(CompactionDelta),
    CompactionEnded(CompactionEnded),
    CompactionFailed(CompactionFailed),
    ModelUpdated(ModelOrProviderUpdated),
    ProviderUpdated(ModelOrProviderUpdated),
    /// Catalog events take their directory from the envelope.
    CatalogUpdated(CatalogUpdated),
    UsageUpdated(UsageUpdated),
    Renamed(SessionRenamed),
    SessionCreated(SessionCreated),
    AgentSelected(SessionAgentSelected),
    ModelSelected(SessionModelSelected),
    InboxEnqueued(InboxEnqueued),
    InboxDelivered(InboxDelivered),
    InboxCancelled(InboxDelivered),
    FormCreated(FormCreated),
    FormReplied(FormReplied),
    FormCancelled(FormCancelled),
}

#[derive(Debug, Clone, Deserialize)]
pub struct JobUpdated {
    pub info: JobInfo,
}

#[derive(Debug, Clone, Deserialize)]
pub struct JobInfo {
    pub id: String,
    pub sessionID: String,
    pub status: String,
    pub childSessionID: Option<String>,
}

fn parse<T: serde::de::DeserializeOwned>(kind: &str, x: &Value) -> Option<T> {
    match T::deserialize(x) {
        Ok(v) => Some(v),
        Err(e) => {
            tracing::warn!(kind, error = %e, "known event payload failed to decode — dropping the event");
            None
        }
    }
}

pub fn decode_event(kind: &str, data: &Value) -> Option<SessionEvent> {
    macro_rules! table {
        ($($wire:literal => $variant:ident),+ $(,)?) => {
            match kind {
                $($wire => parse(kind, data).map(SessionEvent::$variant),)+
                _ => None,
            }
        };
    }
    table! {
        "session.execution.started" => ExecutionStarted,
        "session.execution.succeeded" => ExecutionSucceeded,
        "session.execution.failed" => ExecutionFailed,
        "session.execution.interrupted" => ExecutionInterrupted,
        "experimental.job.updated" => JobUpdated,
        "permission.asked" => PermissionAsked,
        "permission.replied" => PermissionReplied,
        "session.step.started" => StepStarted,
        "session.step.streamed" => StepStreamed,
        "session.step.ended" => StepEnded,
        "session.text.started" => TextStarted,
        "session.text.delta" => TextDelta,
        "session.text.ended" => TextEnded,
        "session.reasoning.started" => ReasoningStarted,
        "session.reasoning.delta" => ReasoningDelta,
        "session.reasoning.ended" => ReasoningEnded,
        "session.tool.input.started" => ToolInputStarted,
        "session.tool.input.ended" => ToolInputEnded,
        "session.tool.called" => ToolCalled,
        "session.tool.progress" => ToolProgress,
        "session.tool.success" => ToolSuccess,
        "session.tool.failed" => ToolFailed,
        "session.step.failed" => StepFailed,
        "session.retry.scheduled" => RetryScheduled,
        "session.compaction.started" => CompactionStarted,
        "session.compaction.delta" => CompactionDelta,
        "session.compaction.ended" => CompactionEnded,
        "session.compaction.failed" => CompactionFailed,
        "model.updated" => ModelUpdated,
        "provider.updated" => ProviderUpdated,
        "session.usage.updated" => UsageUpdated,
        "session.renamed" => Renamed,
        "session.created" => SessionCreated,
        "session.agent.selected" => AgentSelected,
        "session.model.selected" => ModelSelected,
        "session.inbox.enqueued" => InboxEnqueued,
        "session.inbox.delivered" => InboxDelivered,
        "session.inbox.cancelled" => InboxCancelled,
        "form.created" => FormCreated,
        "form.replied" => FormReplied,
        "form.cancelled" => FormCancelled
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn model_ref_normalizes_the_default_variant_sentinel() {
        let model: ModelRef = serde_json::from_value(serde_json::json!({
            "id": "glm-5.3",
            "providerID": "opencode-go",
            "variant": "default"
        }))
        .expect("model ref parses");
        assert_eq!(model.variant, None, "\"default\" means provider default");

        let explicit: ModelRef = serde_json::from_value(serde_json::json!({
            "id": "glm-5.3",
            "providerID": "opencode-go",
            "variant": "high"
        }))
        .expect("model ref parses");
        assert_eq!(explicit.variant.as_deref(), Some("high"));

        let value = serde_json::to_value(&model).expect("serialize");
        assert!(value.get("variant").is_none());
    }

    #[test]
    fn decode_completion_and_background_job_events() {
        let updated = decode_event(
            "experimental.job.updated",
            &serde_json::json!({
                "info": {
                    "kind": "subagent",
                    "id": "job_1",
                    "sessionID": "ses_root",
                    "status": "running",
                    "time": {"started": 1},
                    "childSessionID": "ses_child",
                    "agent": "reviewer",
                    "description": "review"
                }
            }),
        )
        .expect("job update decodes");
        let SessionEvent::JobUpdated(updated) = updated else {
            panic!("wrong event type")
        };
        assert_eq!(updated.info.id, "job_1");
        assert_eq!(updated.info.childSessionID.as_deref(), Some("ses_child"));
    }

    #[test]
    fn decode_form_created_capture() {
        let raw = include_str!("../tests/fixtures/form-created.sse.jsonl");
        let events: Vec<_> = raw
            .lines()
            .filter_map(|line| line.trim().strip_prefix("data: "))
            .map(|payload| crate::opencode::sse::decode_frame(payload).expect("form event decodes"))
            .collect();
        assert_eq!(events.len(), 3);

        let SessionEvent::FormCreated(created) = &events[0] else {
            panic!("first frame is form.created")
        };
        assert_eq!(created.form.id, "frm_ask_1");
        assert_eq!(created.form.sessionID, "ses_fixture_1");
        assert_eq!(created.form.title, "Questions");
        let meta = created.form.metadata.as_ref().expect("metadata");
        assert_eq!(meta.get("kind").and_then(Value::as_str), Some("question"));
        let tool = meta.get("tool").expect("tool source");
        assert_eq!(
            tool.get("id").and_then(Value::as_str),
            Some("call_question_1")
        );
        assert_eq!(created.form.fields.len(), 2);
        let FormField::String(s0) = &created.form.fields[0] else {
            panic!("q0 is a string field")
        };
        assert_eq!(s0.base.key, "q0");
        assert_eq!(s0.custom, Some(true));
        assert_eq!(s0.options.as_ref().map(|o| o.len()), Some(2));
        let FormField::Multiselect(s1) = &created.form.fields[1] else {
            panic!("q1 is a multiselect field")
        };
        assert_eq!(s1.base.key, "q1");
        assert_eq!(s1.custom, Some(true));

        assert!(matches!(&events[1], SessionEvent::FormReplied(_)));
        assert!(matches!(&events[2], SessionEvent::FormCancelled(_)));
    }

    #[test]
    fn decode_permission_asked_capture() {
        let raw = include_str!("../tests/fixtures/perm-asked.sse.jsonl");
        let mut envelopes = 0;
        let mut decoded = 0;
        let mut asked: Option<PermissionAsked> = None;
        for line in raw.lines() {
            let line = line.trim();
            if line.is_empty() || line == ": heartbeat" {
                continue;
            }
            let env: EventEnvelope =
                serde_json::from_str(line.strip_prefix("data: ").expect("data: prefix"))
                    .expect("envelope parses");
            envelopes += 1;
            let skipped = env.kind.starts_with("rpc.")
                || matches!(
                    env.kind.as_str(),
                    "server.connected"
                        | "session.inbox.delivered"
                        | "project.updated"
                        | "session.instructions.updated"
                        | "session.model.selected"
                );
            if skipped {
                continue;
            }
            let event = decode_event(&env.kind, &env.data).unwrap_or_else(|| {
                panic!("frame kind `{}` must decode to a typed event", env.kind)
            });
            if let SessionEvent::PermissionAsked(pa) = event {
                asked = Some(pa);
            }
            decoded += 1;
        }
        let asked = asked.expect("fixture contains one permission.asked frame");
        assert!(asked.id.starts_with("per_"));
        assert!(asked.sessionID.starts_with("ses_"));
        assert_eq!(asked.action, "shell");
        assert_eq!(asked.resources, vec!["echo hi"]);
        assert_eq!(asked.save.as_deref(), Some(&["echo *".to_string()][..]));
        assert_eq!(asked.metadata.as_ref(), Some(&serde_json::Map::new()));
        let source = asked.source.expect("source present");
        assert_eq!(source.kind.as_deref(), Some("tool"));
        assert!(
            source
                .messageID
                .as_deref()
                .unwrap_or("")
                .starts_with("msg_")
        );
        assert!(source.id.starts_with("call_"));
        assert!(
            decoded > 5,
            "expected a real turn, got {decoded} relevant frames"
        );
        assert!(
            envelopes > decoded,
            "fixture should contain skipped kinds too"
        );
    }

    #[test]
    fn decode_permission_replied_resume_capture() {
        let raw = include_str!("../tests/fixtures/perm-replied-resume.sse.jsonl");
        let mut decoded = 0;
        let mut saw_replied = false;
        for line in raw.lines() {
            let line = line.trim();
            if line.is_empty() || line == ": heartbeat" {
                continue;
            }
            let env: EventEnvelope =
                serde_json::from_str(line.strip_prefix("data: ").expect("data: prefix"))
                    .expect("envelope parses");
            match env.kind.as_str() {
                "server.connected" | "project.updated" => continue,
                "permission.replied" => {
                    if let SessionEvent::PermissionReplied(replied) =
                        decode_event(&env.kind, &env.data).expect("replied decodes")
                    {
                        assert!(replied.sessionID.starts_with("ses_"));
                        assert!(replied.requestID.starts_with("per_"));
                        assert_eq!(replied.reply.as_deref(), Some("once"));
                        saw_replied = true;
                    }
                }
                _ => {
                    assert!(
                        decode_event(&env.kind, &env.data).is_some(),
                        "frame kind `{}` must decode to a typed event",
                        env.kind
                    );
                }
            }
            decoded += 1;
        }
        assert!(
            saw_replied,
            "fixture must contain the permission.replied echo"
        );
        assert!(
            decoded > 10,
            "expected the resumed turn, got {decoded} relevant frames"
        );
        assert!(
            raw.contains("session.execution.succeeded"),
            "fixture resumes to a successful turn end"
        );
    }

    #[test]
    fn decode_subagent_child_capture() {
        let raw = include_str!("../tests/fixtures/subagent-child.sse.jsonl");
        let mut decoded = 0;
        let mut created_with_parent = 0;
        let mut child_tool_events = 0;
        let mut saw_model_updated = false;
        let mut saw_provider_updated = false;
        for line in raw.lines() {
            let line = line.trim();
            if line.is_empty() || line == ": heartbeat" {
                continue;
            }
            let env: EventEnvelope =
                serde_json::from_str(line.strip_prefix("data: ").expect("data: prefix"))
                    .expect("envelope parses");
            let skipped = env.kind.starts_with("rpc.")
                || matches!(
                    env.kind.as_str(),
                    "server.connected"
                        | "session.inbox.delivered"
                        | "project.updated"
                        | "session.instructions.updated"
                        | "session.permissions"
                        | "session.model.selected"
                );
            if skipped {
                continue;
            }
            let event = decode_event(&env.kind, &env.data)
                .unwrap_or_else(|| panic!("frame kind `{}` must decode", env.kind));
            match event {
                SessionEvent::SessionCreated(created) => {
                    if created.parentID.is_some() {
                        created_with_parent += 1;
                        assert!(
                            created.title.as_deref().is_some_and(|t| !t.is_empty()),
                            "child session.created carries a title"
                        );
                    }
                }
                SessionEvent::ModelUpdated(_) => saw_model_updated = true,
                SessionEvent::ProviderUpdated(_) => saw_provider_updated = true,
                _ => {}
            }
            if matches!(
                env.kind.as_str(),
                "session.tool.input.started"
                    | "session.tool.input.ended"
                    | "session.tool.called"
                    | "session.tool.success"
                    | "session.tool.progress"
            ) && env.data.get("sessionID").and_then(|v| v.as_str())
                != Some("ses_f0434a963ffendAHE24ngf0ScP")
            {
                child_tool_events += 1;
            }
            decoded += 1;
        }
        assert!(
            decoded > 100,
            "expected the full subagent turns, got {decoded} frames"
        );
        assert!(
            created_with_parent >= 2,
            "children announced with parentID: {created_with_parent}"
        );
        assert!(
            child_tool_events >= 4,
            "child tool events ride their own sessionID"
        );
        assert!(
            saw_model_updated && saw_provider_updated,
            "catalog reload events present"
        );
    }

    #[test]
    fn step_ended_files_decode_defensively() {
        let good: StepEnded = serde_json::from_value(serde_json::json!({
            "sessionID": "ses_x",
            "assistantMessageID": "msg_1",
            "finish": "end_turn",
            "files": ["notes.txt", "sub/a.txt"],
        }))
        .expect("string-array files decode");
        assert_eq!(
            good.files,
            Some(vec!["notes.txt".to_string(), "sub/a.txt".to_string()])
        );

        let bad: StepEnded = serde_json::from_value(serde_json::json!({
            "sessionID": "ses_x",
            "assistantMessageID": "msg_1",
            "files": {"a": "b"},
        }))
        .expect("object files degrade instead of failing the decode");
        assert_eq!(bad.files, None, "non-array files lane reads as absent");

        let mixed: StepEnded = serde_json::from_value(serde_json::json!({
            "sessionID": "ses_x",
            "assistantMessageID": "msg_1",
            "files": ["ok.txt", 42],
        }))
        .expect("mixed entries degrade instead of failing the decode");
        assert_eq!(mixed.files, None, "non-string entry voids the lane");

        let absent: StepEnded = serde_json::from_value(serde_json::json!({
            "sessionID": "ses_x",
            "assistantMessageID": "msg_1",
        }))
        .expect("absent files lane decodes");
        assert_eq!(absent.files, None);
    }

    #[test]
    fn decode_compaction_capture() {
        let raw = include_str!("../tests/fixtures/compaction.sse.jsonl");
        let mut saw_started = false;
        let mut saw_failed = false;
        for line in raw.lines() {
            let line = line.trim();
            if line.is_empty() || line == ": heartbeat" {
                continue;
            }
            let env: EventEnvelope =
                serde_json::from_str(line.strip_prefix("data: ").expect("data: prefix"))
                    .expect("envelope parses");
            match env.kind.as_str() {
                "server.connected" | "session.inbox.delivered" => {}
                "session.compaction.started" => {
                    let SessionEvent::CompactionStarted(started) =
                        decode_event(&env.kind, &env.data).expect("started decodes")
                    else {
                        panic!("wrong variant");
                    };
                    assert_eq!(started.reason.as_deref(), Some("manual"));
                    assert!(
                        started
                            .inputID
                            .as_deref()
                            .is_some_and(|i| i.starts_with("msg_"))
                    );
                    saw_started = true;
                }
                "session.compaction.failed" => {
                    let SessionEvent::CompactionFailed(failed) =
                        decode_event(&env.kind, &env.data).expect("failed decodes")
                    else {
                        panic!("wrong variant");
                    };
                    assert_eq!(
                        failed.error.as_ref().and_then(|e| e.kind.as_deref()),
                        Some("compaction.unavailable")
                    );
                    saw_failed = true;
                }
                _ => {
                    assert!(
                        decode_event(&env.kind, &env.data).is_some(),
                        "frame kind `{}` must decode",
                        env.kind
                    );
                }
            }
        }
        assert!(
            saw_started && saw_failed,
            "compaction started+failed frames present"
        );
        assert!(
            raw.contains("session.execution.succeeded"),
            "compact run ends the turn"
        );
    }

    #[test]
    fn decode_compaction_delta_and_ended_text() {
        let delta: SessionEvent = decode_event(
            "session.compaction.delta",
            &serde_json::json!({
                "sessionID": "ses_x",
                "text": "## Objective\n- ship it"
            }),
        )
        .expect("delta decodes");
        let SessionEvent::CompactionDelta(d) = delta else {
            panic!("wrong variant");
        };
        assert_eq!(d.sessionID, "ses_x");
        assert!(d.text.contains("## Objective"));

        let ended: SessionEvent = decode_event(
            "session.compaction.ended",
            &serde_json::json!({
                "sessionID": "ses_x",
                "reason": "manual",
                "text": "## Objective\n- ship it",
                "recent": "kept verbatim",
                "cost": 0.01,
                "tokens": {"input": 10, "output": 5}
            }),
        )
        .expect("ended decodes");
        let SessionEvent::CompactionEnded(e) = ended else {
            panic!("wrong variant");
        };
        assert_eq!(e.text.as_deref(), Some("## Objective\n- ship it"));

        let bare: SessionEvent = decode_event(
            "session.compaction.ended",
            &serde_json::json!({ "sessionID": "ses_x", "text": "" }),
        )
        .expect("bare ended decodes");
        let SessionEvent::CompactionEnded(e) = bare else {
            panic!("wrong variant");
        };
        assert_eq!(e.text.as_deref(), Some(""));
    }

    #[test]
    fn decode_compaction_message_records() {
        let completed: MessageRecord = serde_json::from_value(serde_json::json!({
            "type": "compaction",
            "id": "msg_cmp_1",
            "status": "completed",
            "reason": "manual",
            "summary": "## Objective\n- ship it",
            "recent": ""
        }))
        .expect("completed record decodes");
        assert_eq!(completed.status.as_deref(), Some("completed"));
        assert_eq!(completed.id, "msg_cmp_1");
        assert_eq!(
            completed.summary.as_deref(),
            Some("## Objective\n- ship it")
        );

        let failed: MessageRecord = serde_json::from_value(serde_json::json!({
            "type": "compaction",
            "id": "msg_cmp_2",
            "status": "failed",
            "reason": "auto",
            "error": {"type": "compaction.unavailable", "message": "Nothing to compact yet"}
        }))
        .expect("failed record decodes");
        assert_eq!(
            failed.error.as_ref().and_then(|e| e.message.as_deref()),
            Some("Nothing to compact yet")
        );

        let user: MessageRecord = serde_json::from_value(serde_json::json!({
            "type": "user",
            "id": "msg_u",
            "text": "hi"
        }))
        .expect("user record decodes");
        assert_eq!(user.status, None);
        assert_eq!(user.summary, None);
        assert!(user.error.is_none());
    }

    #[test]
    fn persisted_tool_part_carries_filediff() {
        let raw = include_str!("../tests/fixtures/messages-tool-turn.json");
        let env: MessagesEnvelope = serde_json::from_str(raw).expect("messages parse");
        let mut found = false;
        for record in &env.data {
            for part in record.content.iter().flatten() {
                if let Part::Tool { state, .. } = part
                    && let ToolState::Completed { metadata, .. } = state.as_ref()
                {
                    let meta = metadata.as_ref().expect("completed tool has metadata");
                    let fd = meta.filediff.as_ref().expect("filediff present");
                    assert!(
                        fd.patch
                            .as_deref()
                            .expect("filediff patch")
                            .starts_with("Index: ")
                    );
                    assert!(
                        fd.file.as_deref().expect("filediff file").starts_with('/'),
                        "file is absolute"
                    );
                    assert!(meta.title.is_some());
                    found = true;
                }
            }
        }
        assert!(found, "fixture must contain a completed tool part");
    }

    #[test]
    fn decode_aft_tool_turn_capture() {
        let raw = include_str!("../tests/fixtures/aft-tool-turn.sse");
        let mut successes = Vec::new();
        let mut decoded_kinds = 0usize;
        for line in raw.lines() {
            let line = line.trim();
            if !line.starts_with("data: ") || line == "data: " {
                continue;
            }
            let env: EventEnvelope = serde_json::from_str(&line[6..]).expect("envelope parses");
            let skipped = env.kind.starts_with("rpc.")
                || matches!(
                    env.kind.as_str(),
                    "server.connected"
                        | "session.inbox.delivered"
                        | "project.updated"
                        | "session.instructions.updated"
                        | "session.permissions"
                        | "session.model.selected"
                );
            if skipped {
                continue;
            }
            match decode_event(&env.kind, &env.data) {
                Some(SessionEvent::ToolSuccess(t)) => successes.push(t),
                Some(_) => decoded_kinds += 1,
                None => panic!("frame kind `{}` must decode to a typed event", env.kind),
            }
        }
        assert!(
            decoded_kinds > 10,
            "expected a real turn, got {decoded_kinds} non-tool frames"
        );
        assert_eq!(successes.len(), 3, "read + edit + apply_patch");
        for t in &successes {
            if let Some(content) = &t.content {
                assert!(
                    content.iter().all(|c| !matches!(c, ToolContent::Unknown)),
                    "no Unknown escapes in {}",
                    t.base.id
                );
            }
        }
        let edit = &successes[1];
        let edit_meta = edit.metadata.as_ref().expect("edit metadata");
        assert!(
            edit_meta.filediff.is_some(),
            "edit carries the structured filediff"
        );
        assert!(edit_meta.diff.is_some(), "edit carries the diff string too");
        let patch_meta = successes[2]
            .metadata
            .as_ref()
            .expect("apply_patch metadata");
        assert!(patch_meta.filediff.is_none(), "apply_patch has no filediff");
        assert!(
            patch_meta.diff.is_some(),
            "apply_patch carries only the diff string"
        );
        let files = patch_meta
            .files
            .as_ref()
            .expect("apply_patch files[] present");
        assert_eq!(files.len(), 1);
        let entry = &files[0];
        assert_eq!(
            entry.file_path.as_deref(),
            Some("/tmp/opencode/aft-probe/added.txt")
        );
        assert_eq!(entry.relative_path.as_deref(), Some(".aft-probe/added.txt"));
        assert_eq!(entry.r#type.as_deref(), Some("add"));
        assert!(
            entry
                .patch
                .as_deref()
                .expect("entry patch")
                .starts_with("Index: /tmp/opencode/aft-probe/added.txt")
        );
        assert_eq!(entry.additions, Some(1));
        assert_eq!(entry.deletions, Some(0));
        assert_eq!(entry.move_path, None, "movePath not on the wire");
        assert!(edit_meta.files.is_none(), "edit has no files[]");
    }
}
