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
    #[serde(default)]
    pub location: Option<Location>,
    #[serde(default)]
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelRef>,
    pub location: Location,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct SessionInfo {
    pub id: String,
    #[serde(default)]
    pub fork: Option<SessionFork>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub parentID: Option<String>,
    #[serde(default)]
    pub location: Option<Location>,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub model: Option<ModelRef>,
    #[serde(default)]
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
    #[serde(default)]
    pub modelID: Option<String>,
    pub providerID: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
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
    #[serde(default)]
    pub context: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct PromptRequest {
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<Vec<PromptFile>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agents: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skills: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume: Option<bool>,
}

/// A `POST /api/session/{id}/prompt` `files[]` entry — the official 2.0.21
/// adapter's shape `{type: "file", url, filename, mime}`. `url` is the ACP
/// block's URI verbatim (`file://` is resolved by the opencode server
/// locally, `data:` URIs are passed through); `mime` falls back to
/// `text/plain` for resource links (the server ignores it for `file://`).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PromptFile {
    #[serde(rename = "type")]
    pub kind: &'static str,
    /// REQUIRED wire key (server-validated, live-probed: 400 "Missing key
    /// files[0][uri]" otherwise; `uri` accepted for file:// and data:
    /// schemes, both HTTP 200).
    pub uri: String,
    pub filename: String,
    /// The display name under the openapi `PromptInput.FileAttachment` key
    /// (`name` — the schema key; `filename` is adapter parity and is ignored
    /// by the server). The server echoes it into the inbox payload and the
    /// persisted record; WITHOUT it the echo of an inline `data:` entry
    /// carries no `name` at all (2.4.6 live-probed 2026-12-10).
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
    #[serde(default)]
    pub sessionID: Option<String>,
    #[serde(default)]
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
    #[serde(default)]
    pub payload: Option<InboxPayload>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct FormOption {
    pub value: String,
    pub label: String,
    #[serde(default)]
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

/// Fields shared by every form-field variant (`key` stays required — a
/// field without one must fail the decode, as before).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FormFieldBase {
    pub key: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub required: Option<bool>,
    #[serde(default)]
    pub hidden: Option<bool>,
    #[serde(default)]
    pub when: Option<Vec<FormWhen>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FormStringField {
    #[serde(flatten)]
    pub base: FormFieldBase,
    #[serde(default)]
    pub format: Option<String>,
    #[serde(default)]
    pub min_length: Option<u64>,
    #[serde(default)]
    pub max_length: Option<u64>,
    #[serde(default)]
    pub pattern: Option<String>,
    #[serde(default)]
    pub default: Option<String>,
    #[serde(default)]
    pub options: Option<Vec<FormOption>>,
    #[serde(default)]
    pub custom: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FormNumberField {
    #[serde(flatten)]
    pub base: FormFieldBase,
    #[serde(default)]
    pub minimum: Option<f64>,
    #[serde(default)]
    pub maximum: Option<f64>,
    #[serde(default)]
    pub default: Option<f64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FormIntegerField {
    #[serde(flatten)]
    pub base: FormFieldBase,
    #[serde(default)]
    pub minimum: Option<i64>,
    #[serde(default)]
    pub maximum: Option<i64>,
    #[serde(default)]
    pub default: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FormBooleanField {
    #[serde(flatten)]
    pub base: FormFieldBase,
    #[serde(default)]
    pub default: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FormMultiselectField {
    #[serde(flatten)]
    pub base: FormFieldBase,
    pub options: Vec<FormOption>,
    #[serde(default)]
    pub min_items: Option<u64>,
    #[serde(default)]
    pub max_items: Option<u64>,
    #[serde(default)]
    pub custom: Option<bool>,
    #[serde(default)]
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
    #[serde(default)]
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct MessageRecord {
    #[serde(rename = "type")]
    pub kind: String,
    pub id: String,
    /// User-message attachments (`files[]` — a.k.a. the @-mention / chip
    /// entries). Same wire shape as `InboxPayload.files`: `{data(base64),
    /// mime, source:{type,uri}, name?}` — `name` is optional on the wire and
    /// absent for inline `data:` entries (2.4.6 live-probed 2026-12-10).
    /// Only the LINK fields are decoded — `data` is deliberately
    /// NOT declared so serde skips the base64 payload (the transient bytes
    /// stay inside the JSON parse only, never in a decoded struct).
    /// Release 0.7.2: replayed user records restore the attachments.
    #[serde(default)]
    pub files: Option<Vec<AttachmentFile>>,
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub model: Option<ModelRef>,
    #[serde(default)]
    pub content: Option<Vec<Part>>,
    #[serde(default)]
    pub finish: Option<String>,
    #[serde(default)]
    pub time: Option<Value>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub error: Option<StructuredError>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct AttachmentFile {
    /// Display name (the chip label, e.g. `notes.txt`). OPTIONAL on the wire
    /// (openapi `Prompt.FileAttachment` requires only `data`/`mime`/`source`):
    /// the 2.4.6 server omits it for inline `data:` entries (live-probed
    /// 2026-12-10) — a required `name` made the whole `POST …/prompt` decode
    /// fail AFTER the turn was already enqueued (`missing field \`name``),
    /// surfacing an internal error although the model had received the image.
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

/// NOTE: tagged-enum variant matching is case-sensitive — `rename_all` maps
/// `Text`→`"text"` etc.; without it a mismatch falls SILENTLY into `Unknown`.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Part {
    Text {
        text: String,
        #[serde(default)]
        time: Option<Value>,
    },
    Reasoning {
        text: String,
        #[serde(default)]
        state: Option<Value>,
        #[serde(default)]
        time: Option<Value>,
    },
    Tool {
        id: String,
        name: String,
        #[serde(default)]
        executed: Option<bool>,
        state: Box<ToolState>,
        #[serde(default)]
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
        #[serde(default)]
        metadata: Option<Value>,
    },
    Completed {
        input: Value,
        #[serde(default)]
        content: Option<Vec<ToolContent>>,
        #[serde(default)]
        metadata: Option<ToolMetadata>,
    },
    Error {
        input: Value,
        error: StructuredError,
        #[serde(default)]
        content: Option<Vec<ToolContent>>,
        #[serde(default)]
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
    /// A file reference in tool output — produced by the aft tool-call hoist
    /// (aft v0.58.0) for image reads: `{type: "file", uri: "data:image/png;base64,…",
    /// mime: "image/png"}`. The uri is a data-URI; the mime drives the ACP
    /// image mapping (only `image/*` is mapped — the only verified scenario).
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

/// `session.tool.success` / persisted completed-tool `state.metadata`.
///
/// VERIFIED (single-file `write`): `filediff` object + `diff` string + `title`.
/// UNVERIFIED: multi-file tools (apply_patch) — may carry a different layout;
/// if a live probe shows one, extend with a `filediffs: Vec<FileDiff>` field.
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

/// One entry of `metadata.files[]`. Two dialects exist on the wire:
///
/// - **aft hoist**: `filePath` (absolute) + `relativePath` + `type`
///   (`add`/`update`/`delete`) — live-verified from real captures.
/// - **core** (`FileDiff.Info`, `packages/schema/src/file-diff.ts`): `file`
///   (location-relative, absolute only for external paths) + `status`
///   (`added`/`deleted`/`modified`) — what core `edit`/`patch` publish as
///   `metadata: { files: [fileDiff(...)] }` (core `write` publishes NO
///   result metadata — its `fileDiff` exists only in the permission-preview
///   metadata).
///
/// Both carry `patch` (an `Index:`-style section) + `additions`/`deletions`;
/// `movePath` exists in the dev-clone source but was NOT observed on the wire.
///
/// Release 0.8.8: every field is optional. The previous required `filePath`
/// (aft only) made a single core-dialect record abort the WHOLE message-list
/// decode, so `session/load` failed with "missing field `filePath`".
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", default)]
pub struct FileEntry {
    pub file_path: Option<String>,
    pub file: Option<String>,
    pub relative_path: Option<String>,
    /// aft dialect kind: `"add"` is wire-verified; `"delete"` is modeled
    /// from the core source, not wire-verified.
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
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub created: Option<u64>,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub location: Option<Location>,
    pub data: Value,
    #[serde(default)]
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
    #[serde(default)]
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
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub model: Option<ModelRef>,
    pub assistantMessageID: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StepEnded {
    #[serde(flatten)]
    pub session: SessionRef,
    pub assistantMessageID: String,
    #[serde(default)]
    pub finish: Option<String>,
    #[serde(default)]
    pub rawFinish: Option<String>,
    #[serde(default)]
    pub cost: Option<f64>,
    #[serde(default)]
    pub tokens: Option<Usage>,
    #[serde(default)]
    pub snapshot: Option<Value>,
    /// Release 0.8.0: the snapshot diff against the step's start snapshot —
    /// worktree-TOP-relative paths (`git diff --name-only --no-renames` of
    /// the two trees). `[]` when startSnapshot == snapshot; absent when the
    /// snapshot capture failed or the step was interrupted (no finish /
    /// failure — server-side boundary). Decoded defensively: anything that
    /// is not a string array reads as `None` (one warn) rather than failing
    /// the whole event.
    #[serde(default, deserialize_with = "step_ended_files")]
    pub files: Option<Vec<String>>,
}

/// Defensive decoder for [`StepEnded::files`]: a future dialect change in
/// the lane must never break the whole step decode — non-string-array
/// shapes degrade to `None` (missing) with a single warn.
fn step_ended_files<'de, D>(de: D) -> Result<Option<Vec<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let Some(value) = Option::<serde_json::Value>::deserialize(de)? else {
        return Ok(None);
    };
    let serde_json::Value::Array(items) = value else {
        tracing::warn!("step.ended files: unexpected shape — treating the lane as absent");
        return Ok(None);
    };
    if items.iter().all(|item| item.is_string()) {
        Ok(Some(
            items
                .into_iter()
                .filter_map(|item| item.as_str().map(str::to_owned))
                .collect(),
        ))
    } else {
        tracing::warn!("step.ended files: non-string entry — treating the lane as absent");
        Ok(None)
    }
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
    #[serde(default)]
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
    #[serde(default)]
    pub executed: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ToolSuccess {
    #[serde(flatten)]
    pub base: ToolRef,
    #[serde(default)]
    pub content: Option<Vec<ToolContent>>,
    #[serde(default)]
    pub metadata: Option<ToolMetadata>,
    #[serde(default)]
    pub executed: Option<bool>,
}

/// Payload of `session.tool.progress` (wire-verified, native-subagent
/// capture): the PARENT's subagent-spawner call carries `metadata:
/// {"sessionID": "<child>", "status": "running"}` — the direct child
/// linkage used to pair the parent's task tool call with its child session
/// (the linkage is also echoed on the spawner's `tool.success` metadata as
/// `status: "completed"`). All other tools carry `metadata: {}`.
#[derive(Debug, Clone, Deserialize)]
pub struct ToolProgress {
    #[serde(flatten)]
    pub base: ToolRef,
    #[serde(default)]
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
    #[serde(default)]
    pub content: Option<Vec<ToolContent>>,
    #[serde(default)]
    pub metadata: Option<ToolMetadata>,
}

/// Payload of a `session.step.failed` event (2.0.21 event processors carry
/// `{assistantMessageID, error, finish?}`). The official ACP adapter does not
/// consume this — step failures surface via `session.execution.failed` — but
/// the kind must decode so the bridge can log the step-level error taxonomy.
#[derive(Debug, Clone, Deserialize)]
pub struct StepFailed {
    #[serde(flatten)]
    pub session: SessionRef,
    pub assistantMessageID: String,
    pub error: StructuredError,
    #[serde(default)]
    pub finish: Option<String>,
    /// Release 0.8.6: per-step token usage (the official per-step record —
    /// `usage.updated` carries CUMULATIVE totals). Optional on the wire;
    /// serde-default tolerates its absence on 2.0.21.
    #[serde(default)]
    pub tokens: Option<Usage>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RetryScheduled {
    pub sessionID: String,
    #[serde(default)]
    pub attempt: Option<u32>,
    #[serde(default)]
    pub nextRetryAt: Option<Value>,
    #[serde(default)]
    pub error: Option<StructuredError>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CompactionStarted {
    pub sessionID: String,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub recent: Option<String>,
    #[serde(default)]
    pub inputID: Option<String>,
}

/// Payload of a `session.compaction.ended` event. Wire shape per the
/// 2.0.21/2.4.6 server schemas: `{sessionID, reason, model?, text, recent?,
/// cost?, tokens?}` — `text` is the retained, user-displayable summary (empty
/// for native provider compaction). Only `text` is decoded; the rest is
/// tolerated and ignored.
#[derive(Debug, Clone, Deserialize)]
pub struct CompactionEnded {
    pub sessionID: String,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub inputID: Option<String>,
    #[serde(default)]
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
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub inputID: Option<String>,
    #[serde(default)]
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
    #[serde(default)]
    pub location: Option<Location>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UsageUpdated {
    #[serde(flatten)]
    pub session: SessionRef,
    #[serde(default)]
    pub cost: Option<f64>,
    #[serde(default)]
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
    #[serde(default)]
    pub messageID: Option<String>,
    pub id: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PermissionAsked {
    pub id: String,
    pub sessionID: String,
    pub action: String,
    pub resources: Vec<String>,
    #[serde(default)]
    pub save: Option<Vec<String>>,
    #[serde(default)]
    pub metadata: Option<serde_json::Map<String, serde_json::Value>>,
    #[serde(default)]
    pub source: Option<PermissionSource>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PermissionReplied {
    pub sessionID: String,
    pub requestID: String,
    #[serde(default)]
    pub reply: Option<String>,
}

/// One entry of the agent catalog (`GET /api/agent` → Agent.Info,
/// wire-verified on 2.0.21): the ACP mode-list source. `mode` is
/// `subagent | primary | all`; `hidden` marks internal agents
/// (compaction/title/dreamer-*) that must not surface as modes.
#[derive(Debug, Clone, Deserialize)]
pub struct AgentInfo {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub hidden: bool,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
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
    /// `session.step.failed` — per-step error path (wire-verified to exist in
    /// the 2.0.21 event processors; NOT consumed by the official ACP adapter,
    /// which surfaces step errors via `session.execution.failed`).
    StepFailed(StepFailed),
    RetryScheduled(RetryScheduled),
    CompactionStarted(CompactionStarted),
    CompactionDelta(CompactionDelta),
    CompactionEnded(CompactionEnded),
    CompactionFailed(CompactionFailed),
    ModelUpdated(ModelOrProviderUpdated),
    ProviderUpdated(ModelOrProviderUpdated),
    /// `skill.updated` / `command.updated` — a command/skill catalog source
    /// changed (official adapter reloads its catalog on both). The payload
    /// is empty; the scoping directory rides on the event envelope, so the
    /// frame decoder builds this variant directly (see `sse::decode_frame`).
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
    #[serde(default)]
    pub childSessionID: Option<String>,
}

/// Parse a known kind's payload. A failure here means dialect drift in an
/// event the bridge believes it understands — warn instead of dropping
/// silently (Release 0.8.8: the silent path hid the core `metadata.files[]`
/// shape drift that broke tool cards and session/load).
fn parse<T: serde::de::DeserializeOwned>(kind: &str, x: &Value) -> Option<T> {
    match serde_json::from_value(x.clone()) {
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
