use crate::dto::{
    AgentInfo, Cursor, Envelope, FormReplyRequest, InboxUserMessage, JobInfo, MessageRecord,
    MessagesEnvelope, ModelInfo, ModelRef, PermissionReplyRequest, PromptRequest,
    SessionCreateRequest, SessionInfo,
};
use reqwest::header::{CONTENT_TYPE, HeaderValue};
use reqwest::{Client, Method, RequestBuilder, Response, Url};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;
use std::time::Duration;
use thiserror::Error;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const CATALOG_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const CATALOG_POLL_INTERVAL: Duration = Duration::from_millis(25);
pub(crate) const AUTH_USER: &str = "opencode";
#[derive(Debug, Error)]
pub enum ApiError {
    #[error("invalid base URL `{given}`: {detail}")]
    BadBase { given: String, detail: String },
    #[error("timed out opening GET /api/event after {0:?}")]
    EventStreamTimeout(Duration),
    #[error("repeated OpenCode child session page")]
    RepeatedChildSessionPage,
    #[error("HTTP {status} on {method} {path}: {body}")]
    Http {
        status: u16,
        method: String,
        path: String,
        body: String,
    },
    #[error("transport error on {method} {path}: {source}")]
    Transport {
        method: String,
        path: String,
        #[source]
        source: reqwest::Error,
    },
    #[error("failed to serialize request body for {method} {path}: {source}")]
    Encode {
        method: String,
        path: String,
        #[source]
        source: serde_json::Error,
    },
    #[error("malformed response on {method} {path}: {source}")]
    Decode {
        method: String,
        path: String,
        #[source]
        source: serde_json::Error,
    },
}
impl ApiError {
    pub fn http_status(&self) -> Option<u16> {
        match self {
            Self::Http { status, .. } => Some(*status),
            _ => None,
        }
    }
    pub fn is_connect_transport(&self) -> bool {
        matches!(self, Self::Transport { source, .. } if source.is_connect())
    }
}
pub fn http_status(error: &anyhow::Error) -> Option<u16> {
    error
        .downcast_ref::<ApiError>()
        .and_then(ApiError::http_status)
}
fn truncate_body(s: String) -> String {
    s.chars().take(500).collect()
}
pub(crate) async fn send_request(
    request: RequestBuilder,
    method: &str,
    path: &str,
) -> Result<Response, ApiError> {
    let resp = request.send().await.map_err(|source| ApiError::Transport {
        method: method.to_string(),
        path: path.to_string(),
        source,
    })?;
    if resp.status().is_success() {
        return Ok(resp);
    }
    let status = resp.status().as_u16();
    let body = truncate_body(resp.text().await.unwrap_or_default());
    Err(ApiError::Http {
        status,
        method: method.to_string(),
        path: path.to_string(),
        body,
    })
}
fn value_ident<'a>(value: &'a Value, key: &str) -> &'a str {
    value.get(key).and_then(Value::as_str).unwrap_or("?")
}
fn decode_records(values: Vec<Value>) -> Vec<MessageRecord> {
    values
        .into_iter()
        .filter_map(|value| match MessageRecord::deserialize(&value) {
            Ok(record) => Some(record),
            Err(e) => {
                tracing::warn!(
                    record = %value_ident(&value, "id"),
                    kind = %value_ident(&value, "type"),
                    error = %e,
                    "malformed persisted message record — skipping it (the rest of the session still loads)"
                );
                None
            }
        })
        .collect()
}
#[derive(Debug, Clone)]
pub struct OpencodeClient {
    http: Client,
    base_url: String,
    api_base: String,
    password: String,
}
impl OpencodeClient {
    pub fn new(base_url: impl Into<String>, password: impl Into<String>) -> Result<Self, ApiError> {
        let base = base_url.into();
        Url::parse(&base).map_err(|e| ApiError::BadBase {
            given: base.clone(),
            detail: e.to_string(),
        })?;
        Ok(Self {
            http: Client::builder()
                .connect_timeout(CONNECT_TIMEOUT)
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("reqwest ClientBuilder::build only fails on malformed TLS config"),
            api_base: format!("{}/api", base.trim_end_matches('/')),
            base_url: base,
            password: password.into(),
        })
    }
    pub fn base_url(&self) -> &str {
        &self.base_url
    }
    pub fn password(&self) -> &str {
        &self.password
    }
    fn endpoint_url(&self, path: &str) -> Url {
        Url::parse(&format!("{}{}", self.api_base, path))
            .expect("api_base is a valid URL root; literal path appends stay valid")
    }
    fn session_root_url(&self, session_id: &str) -> Url {
        self.endpoint_url(&format!("/session/{}", encode_segment(session_id)))
    }
    fn session_url(&self, session_id: &str, action: &str) -> Url {
        self.endpoint_url(&format!(
            "/session/{}/{}",
            encode_segment(session_id),
            action
        ))
    }
    fn request(&self, method: Method, url: Url) -> RequestBuilder {
        self.http
            .request(method, url)
            .basic_auth(AUTH_USER, Some(&self.password))
            .timeout(REQUEST_TIMEOUT)
    }
    pub(crate) fn event_request(&self) -> RequestBuilder {
        self.http
            .request(Method::GET, self.endpoint_url("/event"))
            .basic_auth(AUTH_USER, Some(&self.password))
    }
    async fn execute(
        &self,
        method: Method,
        url: Url,
        body: Option<String>,
    ) -> Result<Response, ApiError> {
        let path = url.path().to_string();
        let mut rb = self.request(method.clone(), url);
        if let Some(json) = body {
            rb = rb
                .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                .body(json);
        }
        send_request(rb, method.as_ref(), &path).await
    }
    async fn send_json<T: DeserializeOwned>(
        &self,
        method: Method,
        url: Url,
        body: Option<String>,
    ) -> Result<T, ApiError> {
        let resp = self.execute(method.clone(), url, body).await?;
        let path = resp.url().path().to_string();
        let method = method.to_string();
        let bytes = resp.bytes().await.map_err(|source| ApiError::Transport {
            method: method.clone(),
            path: path.clone(),
            source,
        })?;
        serde_json::from_slice(&bytes).map_err(|source| ApiError::Decode {
            method,
            path,
            source,
        })
    }
    async fn send_data<T: DeserializeOwned>(
        &self,
        method: Method,
        url: Url,
        body: Option<String>,
    ) -> Result<T, ApiError> {
        self.send_json::<Envelope<T>>(method, url, body)
            .await
            .map(|envelope| envelope.data)
    }
    fn directory_url(&self, path: &str, directory: &str) -> Url {
        let mut url = self.endpoint_url(path);
        url.query_pairs_mut()
            .append_pair("location[directory]", directory);
        url
    }
    async fn directory_catalog<T: DeserializeOwned>(
        &self,
        path: &str,
        directory: &str,
    ) -> Result<T, ApiError> {
        self.send_data(Method::GET, self.directory_url(path, directory), None)
            .await
    }
    async fn send_unit(
        &self,
        method: Method,
        url: Url,
        body: Option<String>,
    ) -> Result<(), ApiError> {
        self.execute(method, url, body).await.map(|_| ())
    }
    async fn send_json_unit(
        &self,
        method: Method,
        url: Url,
        value: &(impl Serialize + ?Sized),
    ) -> Result<(), ApiError> {
        let body = self.encode(&method, &url, value)?;
        self.send_unit(method, url, Some(body)).await
    }
    async fn post_data<T: DeserializeOwned>(
        &self,
        url: Url,
        value: &(impl Serialize + ?Sized),
    ) -> Result<T, ApiError> {
        let body = self.encode(&Method::POST, &url, value)?;
        self.send_data(Method::POST, url, Some(body)).await
    }
    fn encode<T: Serialize + ?Sized>(
        &self,
        method: &Method,
        url: &Url,
        value: &T,
    ) -> Result<String, ApiError> {
        serde_json::to_string(value).map_err(|source| ApiError::Encode {
            method: method.to_string(),
            path: url.path().to_string(),
            source,
        })
    }
    pub async fn create_session(
        &self,
        req: &SessionCreateRequest,
    ) -> Result<SessionInfo, ApiError> {
        self.post_data(self.endpoint_url("/session"), req).await
    }
    pub async fn list_sessions(
        &self,
        directory: Option<&str>,
        cursor: Option<&Cursor>,
    ) -> Result<Envelope<Vec<SessionInfo>>, ApiError> {
        let mut url = self.endpoint_url("/session");
        {
            let mut q = url.query_pairs_mut();
            if let Some(dir) = directory {
                q.append_pair("directory", dir);
            }
            if let Some(token) = cursor_token(cursor) {
                q.append_pair("cursor", &token);
            }
        }
        self.send_json(Method::GET, url, None).await
    }
    pub async fn get_session(&self, session_id: &str) -> Result<SessionInfo, ApiError> {
        self.send_data(Method::GET, self.session_root_url(session_id), None)
            .await
    }
    pub async fn list_children(&self, parent_id: &str) -> Result<Vec<SessionInfo>, ApiError> {
        let mut base = self.endpoint_url("/session");
        base.query_pairs_mut().append_pair("parentID", parent_id);
        let (mut children, mut seen, mut url) = (Vec::new(), HashSet::new(), base.clone());
        loop {
            let page: Envelope<Vec<SessionInfo>> = self.send_json(Method::GET, url, None).await?;
            children.extend(page.data);
            let Some(next) = page.cursor.and_then(|cursor| cursor.next) else {
                return Ok(children);
            };
            url = base.clone();
            url.query_pairs_mut().append_pair("cursor", &next);
            if !seen.insert(next) {
                return Err(ApiError::RepeatedChildSessionPage);
            }
        }
    }
    fn pending_jobs_url(&self, session_id: &str) -> Url {
        let mut url = self.endpoint_url("/experimental/job");
        url.query_pairs_mut()
            .append_pair("sessionID", session_id)
            .append_pair("descendants", "true")
            .append_pair("status", "running");
        url
    }
    pub async fn pending_jobs(&self, session_id: &str) -> Result<Vec<JobInfo>, ApiError> {
        self.send_data(Method::GET, self.pending_jobs_url(session_id), None)
            .await
    }
    pub async fn active_sessions(&self) -> Result<HashSet<String>, ApiError> {
        self.send_data::<serde_json::Map<String, Value>>(
            Method::GET,
            self.endpoint_url("/session/active"),
            None,
        )
        .await
        .map(|sessions| sessions.into_iter().map(|(id, _)| id).collect())
    }
    pub async fn session_inbox(&self, session_id: &str) -> Result<Vec<Value>, ApiError> {
        self.send_data(Method::GET, self.session_url(session_id, "inbox"), None)
            .await
    }
    fn cancel_inbox_url(&self, session_id: &str, inbox_id: &str) -> Url {
        self.session_url(session_id, &format!("inbox/{}", encode_segment(inbox_id)))
    }
    pub async fn cancel_inbox(&self, session_id: &str, inbox_id: &str) -> Result<(), ApiError> {
        self.send_unit(
            Method::DELETE,
            self.cancel_inbox_url(session_id, inbox_id),
            None,
        )
        .await
    }
    pub async fn cancel_job(&self, job_id: &str) -> Result<(), ApiError> {
        let url = self.endpoint_url(&format!(
            "/experimental/job/{}/cancel",
            encode_segment(job_id)
        ));
        self.send_unit(Method::POST, url, None).await
    }
    pub async fn patch_session(
        &self,
        session_id: &str,
        title: Option<&str>,
    ) -> Result<(), ApiError> {
        let req = SessionPatchRequest {
            title: title.map(str::to_string),
        };
        self.send_json_unit(Method::PATCH, self.session_root_url(session_id), &req)
            .await
    }
    pub async fn delete_session(&self, session_id: &str) -> Result<(), ApiError> {
        self.send_unit(Method::DELETE, self.session_root_url(session_id), None)
            .await
    }
    pub async fn put_instruction_entry(
        &self,
        session_id: &str,
        key: &str,
        value: &str,
    ) -> Result<(), ApiError> {
        let url = self.endpoint_url(&format!(
            "/experimental/session/{}/instructions/entries/{}",
            encode_segment(session_id),
            encode_segment(key)
        ));
        self.send_json_unit(Method::PUT, url, &serde_json::json!({ "value": value }))
            .await
    }
    pub async fn prompt(
        &self,
        session_id: &str,
        req: &PromptRequest,
    ) -> Result<InboxUserMessage, ApiError> {
        self.post_data(self.session_url(session_id, "prompt"), req)
            .await
    }
    pub async fn command(&self, session_id: &str, req: &CommandRequest) -> Result<(), ApiError> {
        self.send_json_unit(Method::POST, self.session_url(session_id, "command"), req)
            .await
    }
    pub async fn compact(&self, session_id: &str) -> Result<InboxUserMessage, ApiError> {
        self.send_data(
            Method::POST,
            self.session_url(session_id, "compact"),
            Some("{}".to_string()),
        )
        .await
    }
    pub async fn shell_output(
        &self,
        shell_id: &str,
        cwd: &str,
        cursor: Option<u64>,
        limit: Option<u64>,
    ) -> Result<ShellOutput, ApiError> {
        let mut url = self.endpoint_url(&format!("/shell/{}/output", encode_segment(shell_id)));
        {
            let mut q = url.query_pairs_mut();
            q.append_pair("location[directory]", cwd);
            if let Some(cursor) = cursor {
                q.append_pair("cursor", &cursor.to_string());
            }
            if let Some(limit) = limit {
                q.append_pair("limit", &limit.to_string());
            }
        }
        self.send_data(Method::GET, url, None).await
    }
    pub async fn interrupt(&self, session_id: &str) -> Result<(), ApiError> {
        self.send_unit(
            Method::POST,
            self.session_url(session_id, "interrupt"),
            None,
        )
        .await
    }
    pub async fn fork(
        &self,
        session_id: &str,
        before: Option<&str>,
    ) -> Result<SessionInfo, ApiError> {
        let req = ForkRequest {
            before: before.map(str::to_string),
        };
        self.post_data(self.session_url(session_id, "fork"), &req)
            .await
    }
    pub async fn revert_stage(
        &self,
        session_id: &str,
        message_id: &str,
    ) -> Result<crate::dto::SessionRevert, ApiError> {
        let req = serde_json::json!({ "messageID": message_id, "files": false });
        self.post_data(self.session_url(session_id, "revert/stage"), &req)
            .await
    }
    pub async fn revert_commit(&self, session_id: &str) -> Result<(), ApiError> {
        self.send_unit(
            Method::POST,
            self.session_url(session_id, "revert/commit"),
            None,
        )
        .await
    }
    pub async fn revert_clear(&self, session_id: &str) -> Result<(), ApiError> {
        self.send_unit(Method::DELETE, self.session_url(session_id, "revert"), None)
            .await
    }
    pub async fn set_model(&self, session_id: &str, model: &ModelRef) -> Result<(), ApiError> {
        let req = serde_json::json!({ "model": model });
        self.send_json_unit(Method::POST, self.session_url(session_id, "model"), &req)
            .await
    }
    pub async fn messages(
        &self,
        session_id: &str,
        cursor: Option<&Cursor>,
    ) -> Result<MessagesEnvelope, ApiError> {
        let envelope = self
            .message_page(session_id, cursor_token(cursor).as_deref())
            .await?;
        Ok(MessagesEnvelope {
            data: decode_records(envelope.data),
            location: envelope.location,
            cursor: envelope.cursor,
        })
    }
    pub(crate) async fn all_messages(
        &self,
        session_id: &str,
    ) -> anyhow::Result<Vec<MessageRecord>> {
        self.collect_messages(session_id, None).await
    }
    pub async fn cursor_messages(
        &self,
        session_id: &str,
        full_history: bool,
    ) -> anyhow::Result<Vec<MessageRecord>> {
        self.collect_messages(session_id, Some(full_history)).await
    }
    async fn collect_messages(
        &self,
        session_id: &str,
        cursor_history: Option<bool>,
    ) -> anyhow::Result<Vec<MessageRecord>> {
        let (mut records, mut cursor, mut seen) = (Vec::new(), None, HashSet::new());
        loop {
            let page = self.message_page(session_id, cursor.as_deref()).await?;
            match cursor_history {
                None => records.extend(decode_records(page.data)),
                Some(full_history) => {
                    for record in page.data {
                        records.push(serde_json::from_value(record)?);
                    }
                    if !full_history {
                        return Ok(records);
                    }
                }
            }
            let Some(next) = page.cursor.and_then(|cursor| cursor.next) else {
                return Ok(records);
            };
            anyhow::ensure!(seen.insert(next.clone()), "repeated OpenCode message page");
            cursor = Some(next);
        }
    }
    pub(super) async fn message_page(
        &self,
        session_id: &str,
        cursor: Option<&str>,
    ) -> Result<crate::dto::Envelope<Vec<Value>>, ApiError> {
        let mut url = self.session_url(session_id, "message");
        if let Some(token) = cursor {
            url.query_pairs_mut().append_pair("cursor", token);
        }
        self.send_json(Method::GET, url, None).await
    }
    pub async fn view_terminal(&self, session_id: &str, message_id: &str) -> Result<(), ApiError> {
        let session = self.get_session(session_id).await?;
        let Some(idle) = session
            .time
            .as_ref()
            .and_then(|time| time.get("idle"))
            .and_then(Value::as_u64)
        else {
            return Ok(());
        };
        let mut url = self.session_url(session_id, "message");
        url.query_pairs_mut()
            .extend_pairs([("type", "idle"), ("limit", "1"), ("order", "desc")]);
        let records = self
            .send_data::<Vec<MessageRecord>>(Method::GET, url, None)
            .await?;
        if records.first().is_none_or(|record| {
            record.kind != "idle"
                || record.id != message_id
                || record.time.as_ref().and_then(|time| time.created) != Some(idle)
        }) {
            return Ok(());
        }
        let body = serde_json::json!({ "idle": idle }).to_string();
        self.send_unit(
            Method::POST,
            self.session_url(session_id, "view"),
            Some(body),
        )
        .await
    }
    pub async fn list_permissions(&self, session_id: &str) -> Result<Vec<Value>, ApiError> {
        self.send_data(
            Method::GET,
            self.session_url(session_id, "permission"),
            None,
        )
        .await
    }
    pub async fn permission_reply(
        &self,
        session_id: &str,
        request_id: &str,
        req: &PermissionReplyRequest,
    ) -> Result<(), ApiError> {
        let action = format!("permission/{}/reply", encode_segment(request_id));
        self.send_json_unit(Method::POST, self.session_url(session_id, &action), req)
            .await
    }
    pub async fn form_reply(
        &self,
        session_id: &str,
        form_id: &str,
        req: &FormReplyRequest,
    ) -> Result<(), ApiError> {
        let action = format!("form/{}/reply", encode_segment(form_id));
        self.send_json_unit(Method::POST, self.session_url(session_id, &action), req)
            .await
    }
    pub async fn form_cancel(
        &self,
        session_id: &str,
        form_id: &str,
        message: Option<&str>,
    ) -> Result<(), ApiError> {
        let mut url = self.session_url(session_id, &format!("form/{}", encode_segment(form_id)));
        if let Some(message) = message {
            url.query_pairs_mut().append_pair("message", message);
        }
        self.send_unit(Method::DELETE, url, None).await
    }
    pub async fn agents(&self, directory: &str) -> Result<Vec<AgentInfo>, ApiError> {
        self.directory_catalog("/agent", directory).await
    }
    pub async fn resolve_location(&self, directory: &str) -> Result<(), ApiError> {
        self.send_unit(
            Method::GET,
            self.directory_url("/location", directory),
            None,
        )
        .await
    }
    pub async fn set_session_agent(&self, session_id: &str, agent: &str) -> Result<(), ApiError> {
        let req = SessionAgentRequest {
            agent: agent.to_string(),
        };
        self.send_json_unit(Method::POST, self.session_url(session_id, "agent"), &req)
            .await
    }
    pub async fn commands(&self, directory: &str) -> Result<Vec<Value>, ApiError> {
        self.directory_catalog("/command", directory).await
    }
    pub async fn skills(&self, directory: &str) -> Result<Vec<Value>, ApiError> {
        self.directory_catalog("/skill", directory).await
    }
    pub async fn models(&self, directory: &str) -> Result<Vec<ModelInfo>, ApiError> {
        self.directory_catalog("/model", directory).await
    }
    pub async fn default_model(&self, directory: &str) -> Result<Option<ModelInfo>, ApiError> {
        self.directory_catalog("/model/default", directory).await
    }
    pub async fn plugins(&self, directory: &str) -> Result<Vec<Value>, ApiError> {
        self.directory_catalog("/plugin", directory).await
    }
    pub async fn wait_for_model_catalog(&self, directory: &str, expected: Option<&ModelRef>) {
        let cold = match self.plugins(directory).await {
            Ok(_) => false,
            Err(error) if error.http_status() == Some(404) => true,
            Err(error) => {
                tracing::debug!(%error, %directory, "location readiness probe failed");
                return;
            }
        };
        if !cold {
            return;
        }
        if let Err(error) = self.resolve_location(directory).await {
            tracing::warn!(%error, %directory, "could not resolve location before waiting for the model catalog");
        }
        if let Some(expected) = expected {
            let deadline = tokio::time::Instant::now() + CATALOG_WAIT_TIMEOUT;
            loop {
                match self.models(directory).await {
                    Ok(models)
                        if models.iter().any(|model| {
                            model.providerID == expected.providerID && model.id == expected.id
                        }) =>
                    {
                        return;
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::debug!(%error, %directory, "model catalog probe failed");
                    }
                }
                if tokio::time::Instant::now() >= deadline {
                    tracing::warn!(
                        %directory,
                        provider = %expected.providerID,
                        model = %expected.id,
                        "model did not appear before the catalog timeout"
                    );
                    return;
                }
                tokio::time::sleep(CATALOG_POLL_INTERVAL).await;
            }
        }
        let deadline = tokio::time::Instant::now() + CATALOG_WAIT_TIMEOUT;
        loop {
            match self.plugins(directory).await {
                Ok(plugins) if !plugins.is_empty() => return,
                Ok(_) => {}
                Err(error) => {
                    tracing::debug!(%error, %directory, "plugin readiness probe failed");
                }
            }
            if tokio::time::Instant::now() >= deadline {
                tracing::warn!(%directory, "plugins did not activate before the model catalog timeout");
                return;
            }
            tokio::time::sleep(CATALOG_POLL_INTERVAL).await;
        }
    }
    pub async fn info(&self) -> Result<(), ApiError> {
        self.send_unit(Method::GET, self.endpoint_url("/info"), None)
            .await
    }
    pub async fn config_in(&self, directory: &str) -> Result<Vec<Value>, ApiError> {
        self.send_json(Method::GET, self.directory_url("/config", directory), None)
            .await
    }
}
fn cursor_token(cursor: Option<&Cursor>) -> Option<String> {
    cursor.and_then(|c| c.next.clone().or_else(|| c.previous.clone()))
}
fn encode_segment(s: &str) -> String {
    use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
    const SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'_')
        .remove(b'.')
        .remove(b'~');
    utf8_percent_encode(s, SEGMENT).to_string()
}
#[derive(Debug, Clone, Default, Serialize)]
pub struct CommandRequest {
    pub name: String,
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub files: Option<Vec<crate::dto::PromptFile>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agents: Option<Vec<Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skills: Option<Vec<Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivery: Option<String>,
}
#[derive(Debug, Clone, Default, Serialize)]
pub struct SessionPatchRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}
#[derive(Debug, Clone, Default, Serialize)]
pub struct ForkRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub before: Option<String>,
}
#[derive(Debug, Clone, Deserialize)]
pub struct ShellOutput {
    pub output: String,
    pub cursor: u64,
    pub size: u64,
    pub truncated: bool,
}
#[derive(Debug, Clone, Serialize)]
pub struct SessionAgentRequest {
    pub agent: String,
}
#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::dto::PromptFile;
    use reqwest::header::AUTHORIZATION;

    fn client() -> OpencodeClient {
        OpencodeClient::new("http://127.0.0.1:44041", "test123").expect("valid base url")
    }

    pub(crate) async fn connect_error() -> reqwest::Error {
        reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_millis(50))
            .build()
            .expect("client builds")
            .get("http://10.255.255.1/")
            .send()
            .await
            .expect_err("unroutable address fails connecting")
    }

    #[test]
    fn rejects_malformed_base_url() {
        let err = OpencodeClient::new("not a url", "x").unwrap_err();
        assert!(matches!(err, ApiError::BadBase { .. }), "got {err:?}");
    }

    #[test]
    fn url_construction_appends_api_prefix() {
        let c = client();
        assert_eq!(
            c.endpoint_url("/session/ses_abc/prompt").as_str(),
            "http://127.0.0.1:44041/api/session/ses_abc/prompt"
        );
        let c2 = OpencodeClient::new("http://127.0.0.1:44041/", "x").expect("valid");
        assert_eq!(
            c2.endpoint_url("/model").as_str(),
            "http://127.0.0.1:44041/api/model"
        );
        let c3 = OpencodeClient::new("http://127.0.0.1:44041/proxy", "x").expect("valid");
        assert_eq!(
            c3.endpoint_url("/session").as_str(),
            "http://127.0.0.1:44041/proxy/api/session"
        );
    }

    #[test]
    fn completion_endpoint_urls_are_exact() {
        let c = client();
        assert_eq!(
            c.pending_jobs_url("ses_root").as_str(),
            "http://127.0.0.1:44041/api/experimental/job?sessionID=ses_root&descendants=true&status=running"
        );
        assert_eq!(
            c.endpoint_url("/session/active").as_str(),
            "http://127.0.0.1:44041/api/session/active"
        );
        assert_eq!(
            c.cancel_inbox_url("ses_root", "msg_1").as_str(),
            "http://127.0.0.1:44041/api/session/ses_root/inbox/msg_1"
        );
        assert_eq!(
            c.endpoint_url("/experimental/job/job_1/cancel").as_str(),
            "http://127.0.0.1:44041/api/experimental/job/job_1/cancel"
        );
    }

    #[test]
    fn deserializes_unconsumed_job_fixture() {
        let raw = include_str!("../../tests/fixtures/jobs.json");
        let env: Envelope<Vec<JobInfo>> = serde_json::from_str(raw).expect("fixture parses");
        assert_eq!(env.data.len(), 1);
        assert_eq!(env.data[0].status, "completed");
        assert_eq!(env.data[0].childSessionID.as_deref(), Some("ses_child"));
    }

    #[test]
    fn basic_auth_header_is_fixed_user_plus_password() {
        let c = client();
        let req = c
            .request(Method::GET, c.endpoint_url("/session"))
            .build()
            .expect("build");
        let auth = req
            .headers()
            .get(AUTHORIZATION)
            .expect("auth header")
            .to_str()
            .unwrap();
        assert_eq!(auth, "Basic b3BlbmNvZGU6dGVzdDEyMw==");
    }

    #[test]
    fn api_requests_have_a_two_minute_deadline() {
        let c = client();
        let req = c
            .request(Method::POST, c.endpoint_url("/session"))
            .build()
            .expect("build");
        assert_eq!(req.timeout(), Some(&Duration::from_secs(120)));
    }

    #[test]
    fn path_segments_are_percent_encoded() {
        assert_eq!(encode_segment("ses_abc123"), "ses_abc123");
        assert_eq!(encode_segment("a b/c?d"), "a%20b%2Fc%3Fd");
        assert_eq!(encode_segment("msg_x~1"), "msg_x~1");
    }

    pub(crate) async fn mock_server(
        exchanges: Vec<(String, Option<String>)>,
    ) -> (OpencodeClient, tokio::task::JoinHandle<Vec<Vec<u8>>>) {
        mock_server_statuses(
            exchanges
                .into_iter()
                .map(|(request, response)| {
                    let status = if response.is_some() { 200 } else { 204 };
                    (request, status, response)
                })
                .collect(),
        )
        .await
    }

    pub(crate) async fn mock_server_statuses(
        exchanges: Vec<(String, u16, Option<String>)>,
    ) -> (OpencodeClient, tokio::task::JoinHandle<Vec<Vec<u8>>>) {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client =
            OpencodeClient::new(format!("http://{}", listener.local_addr().unwrap()), "").unwrap();
        let server = tokio::spawn(async move {
            let mut bodies = Vec::new();
            for (request, status, response) in exchanges {
                let (socket, _) = listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                let mut line = String::new();
                socket.read_line(&mut line).await.unwrap();
                assert_eq!(line.trim_end(), request);
                let mut content_length = 0;
                loop {
                    line.clear();
                    socket.read_line(&mut line).await.unwrap();
                    if line.trim_end().is_empty() {
                        break;
                    }
                    if let Some(length) = line.to_ascii_lowercase().strip_prefix("content-length:")
                    {
                        content_length = length.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; content_length];
                socket.read_exact(&mut body).await.unwrap();
                bodies.push(body);
                let response = response.unwrap_or_default();
                let reason = match status {
                    200 => "OK",
                    204 => "No Content",
                    _ => "Error",
                };
                let reply = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
                    response.len()
                );
                socket.write_all(reply.as_bytes()).await.unwrap();
            }
            bodies
        });
        (client, server)
    }

    #[tokio::test]
    async fn list_children_follows_cursors_for_the_same_parent() {
        let (client, server) = mock_server(vec![
            (
                "GET /api/session?parentID=ses_parent HTTP/1.1".into(),
                Some(r#"{"data":[{"id":"ses_a"}],"cursor":{"next":"a+b"}}"#.into()),
            ),
            (
                "GET /api/session?parentID=ses_parent&cursor=a%2Bb HTTP/1.1".into(),
                Some(r#"{"data":[{"id":"ses_b"}]}"#.into()),
            ),
        ])
        .await;

        let children = client.list_children("ses_parent").await.unwrap();
        let ids: Vec<_> = children.iter().map(|child| child.id.as_str()).collect();
        assert_eq!(ids, ["ses_a", "ses_b"]);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn revert_stage_is_history_only_and_commit_and_clear_are_body_less() {
        let (client, server) = mock_server(vec![
            (
                "POST /api/session/ses_test/revert/stage HTTP/1.1".into(),
                Some(r#"{"data":{"messageID":"msg_1","files":[]}}"#.into()),
            ),
            (
                "POST /api/session/ses_test/revert/commit HTTP/1.1".into(),
                None,
            ),
            ("DELETE /api/session/ses_test/revert HTTP/1.1".into(), None),
        ])
        .await;

        let staged = client.revert_stage("ses_test", "msg_1").await.unwrap();
        assert_eq!(staged.messageID.as_deref(), Some("msg_1"));
        client.revert_commit("ses_test").await.unwrap();
        client.revert_clear("ses_test").await.unwrap();

        let bodies = server.await.unwrap();
        let stage: serde_json::Value = serde_json::from_slice(&bodies[0]).unwrap();
        assert_eq!(
            stage,
            serde_json::json!({"messageID": "msg_1", "files": false}),
            "staging must never ask OpenCode to restore files"
        );
        assert!(bodies[1].is_empty() && bodies[2].is_empty());
    }

    #[tokio::test]
    async fn command_accepts_no_content_response() {
        let (client, server) = mock_server(vec![(
            "POST /api/session/ses_test/command HTTP/1.1".into(),
            None,
        )])
        .await;
        let result = client
            .command(
                "ses_test",
                &CommandRequest {
                    name: "review".into(),
                    text: "main".into(),
                    files: None,
                    agents: None,
                    skills: None,
                    delivery: Some("steer".into()),
                },
            )
            .await;
        server.await.unwrap();
        result.unwrap();
    }

    #[tokio::test]
    async fn config_entries_are_scoped_to_the_requested_directory() {
        let (client, server) = mock_server(vec![(
            "GET /api/config?location%5Bdirectory%5D=%2Fproject HTTP/1.1".into(),
            Some(r#"[{"type":"document","path":"/p/opencode.json","info":{"commands":{"audit":{"template":"Audit $1"}}}}]"#.into()),
        )]).await;
        let entries = client.config_in("/project").await.unwrap();
        server.await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["type"], "document");
    }

    #[tokio::test]
    async fn model_catalog_and_default_are_scoped_to_the_requested_directory() {
        let exchanges = [
            (
                "/api/model",
                r#"[{"id":"model-x","providerID":"provider-x","variants":[{"id":"high"}]}]"#,
            ),
            (
                "/api/model/default",
                r#"{"id":"model-x","providerID":"provider-x","variants":[{"id":"high"}]}"#,
            ),
            ("/api/model/default", "null"),
        ]
        .into_iter()
        .map(|(path, data)| {
            (
                format!("GET {path}?location%5Bdirectory%5D=%2Fproject+with+spaces HTTP/1.1"),
                Some(format!(
                    r#"{{"location":{{"directory":"/project with spaces"}},"data":{data}}}"#
                )),
            )
        })
        .collect();
        let (client, server) = mock_server(exchanges).await;

        let models = client.models("/project with spaces").await.unwrap();
        assert_eq!(models[0].variants[0].id, "high");
        let model = client
            .default_model("/project with spaces")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(model.id, "model-x");
        assert_eq!(model.variants[0].id, "high");
        assert!(
            client
                .default_model("/project with spaces")
                .await
                .unwrap()
                .is_none()
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn wait_for_model_catalog_waits_for_location_plugins_and_expected_model() {
        let plugin_url = "GET /api/plugin?location%5Bdirectory%5D=%2Fproject HTTP/1.1";
        let models_url = "GET /api/model?location%5Bdirectory%5D=%2Fproject HTTP/1.1";
        let (client, server) = mock_server_statuses(vec![
            (
                plugin_url.into(),
                404,
                Some(r#"{"_tag":"LocationNotFoundError"}"#.into()),
            ),
            (
                "GET /api/location?location%5Bdirectory%5D=%2Fproject HTTP/1.1".into(),
                200,
                Some("{}".into()),
            ),
            (
                models_url.into(),
                200,
                Some(r#"{"data":[{"id":"other","providerID":"openai"}]}"#.into()),
            ),
            (
                models_url.into(),
                200,
                Some(r#"{"data":[{"id":"gpt-6","providerID":"openai"}]}"#.into()),
            ),
        ])
        .await;

        client
            .wait_for_model_catalog(
                "/project",
                Some(&ModelRef {
                    providerID: "openai".into(),
                    id: "gpt-6".into(),
                    variant: None,
                }),
            )
            .await;

        server.await.unwrap();
    }

    #[tokio::test]
    async fn wait_for_model_catalog_without_expected_waits_for_plugins_from_cold_location() {
        let plugin_url = "GET /api/plugin?location%5Bdirectory%5D=%2Fproject HTTP/1.1";
        let (client, server) = mock_server_statuses(vec![
            (
                plugin_url.into(),
                404,
                Some(r#"{"_tag":"LocationNotFoundError"}"#.into()),
            ),
            (
                "GET /api/location?location%5Bdirectory%5D=%2Fproject HTTP/1.1".into(),
                200,
                Some("{}".into()),
            ),
            (plugin_url.into(), 200, Some(r#"{"data":[]}"#.into())),
            (
                plugin_url.into(),
                200,
                Some(r#"{"data":[{"state":{"status":"active"}}]}"#.into()),
            ),
        ])
        .await;

        client.wait_for_model_catalog("/project", None).await;
        server.await.unwrap();
    }

    #[tokio::test]
    async fn wait_for_model_catalog_skips_warm_locations() {
        let (client, server) = mock_server(vec![(
            "GET /api/plugin?location%5Bdirectory%5D=%2Fproject HTTP/1.1".into(),
            Some(r#"{"data":[]}"#.into()),
        )])
        .await;

        client
            .wait_for_model_catalog(
                "/project",
                Some(&ModelRef {
                    providerID: "openai".into(),
                    id: "stale-model".into(),
                    variant: None,
                }),
            )
            .await;

        server.await.unwrap();
    }

    #[tokio::test]
    async fn view_terminal_posts_only_for_the_matching_latest_idle_record() {
        for latest_id in ["msg_other", "msg_expected"] {
            let mut exchanges = vec![
                (
                    "GET /api/session/ses_test HTTP/1.1".into(),
                    Some(r#"{"data":{"id":"ses_test","time":{"idle":12345}}}"#.to_owned()),
                ),
                (
                    "GET /api/session/ses_test/message?type=idle&limit=1&order=desc HTTP/1.1"
                        .into(),
                    Some(
                        serde_json::json!({"data": [{
                            "id": latest_id, "type": "idle", "time": {"created": 12345}
                        }]})
                        .to_string(),
                    ),
                ),
            ];
            if latest_id == "msg_expected" {
                exchanges.push(("POST /api/session/ses_test/view HTTP/1.1".into(), None));
            }

            let (client, server) = mock_server(exchanges).await;

            tokio::time::timeout(Duration::from_secs(2), async {
                client
                    .view_terminal("ses_test", "msg_expected")
                    .await
                    .unwrap();
                let bodies = server.await.unwrap();
                if latest_id == "msg_expected" {
                    assert_eq!(
                        serde_json::from_slice::<Value>(&bodies[2]).unwrap(),
                        serde_json::json!({"idle": 12345})
                    );
                }
            })
            .await
            .expect("view request and mock server complete");
        }
    }

    #[test]
    fn cursor_token_prefers_next() {
        let both = Cursor {
            previous: Some("prev".into()),
            next: Some("next".into()),
        };
        assert_eq!(cursor_token(Some(&both)).as_deref(), Some("next"));
        let only_prev = Cursor {
            previous: Some("prev".into()),
            next: None,
        };
        assert_eq!(cursor_token(Some(&only_prev)).as_deref(), Some("prev"));
        assert_eq!(cursor_token(None), None);
    }

    #[test]
    fn deserializes_session_create_fixture() {
        let raw = include_str!("../../tests/fixtures/session-create.json");
        let env: Envelope<SessionInfo> = serde_json::from_str(raw).expect("fixture parses");
        assert!(env.data.id.starts_with("ses_"));
        assert_eq!(
            env.data.location.as_ref().expect("location").directory,
            "/tmp/opencode/acp-fixture-project"
        );
    }

    #[test]
    fn deserializes_models_fixture() {
        let raw = include_str!("../../tests/fixtures/models.json");
        let env: Envelope<Vec<ModelInfo>> = serde_json::from_str(raw).expect("fixture parses");
        assert!(!env.data.is_empty());
        for m in &env.data {
            assert!(!m.id.is_empty());
            assert!(!m.providerID.is_empty());
        }
        assert!(
            env.data.iter().any(|m| m.id == "GLM-5.3-astra"),
            "expected GLM-5.3-astra in models fixture"
        );
        let variant_model = env
            .data
            .iter()
            .find(|m| m.id == "gpt-6-sol")
            .expect("gpt-6-sol");
        assert!(
            variant_model.variants.iter().any(|v| v.id == "high"),
            "expected the model's effort variants to parse"
        );
    }

    #[test]
    fn deserializes_agents_fixture() {
        let raw = include_str!("../../tests/fixtures/agents.json");
        let env: Envelope<Vec<AgentInfo>> = serde_json::from_str(raw).expect("fixture parses");
        assert!(!env.data.is_empty());
        assert_eq!(env.data[0].id, "orchestrator");
        assert!(env.data[0].mode.is_some());
    }

    #[test]
    fn deserializes_messages_fixture() {
        let raw = include_str!("../../tests/fixtures/messages-tool-turn.json");
        let env: MessagesEnvelope = serde_json::from_str(raw).expect("fixture parses");
        assert!(!env.data.is_empty());
        assert_eq!(env.data[0].kind, "idle");
        let default_model = env
            .data
            .iter()
            .filter_map(|record| record.model.as_ref())
            .find(|model| model.id == "GLM-5.3-astra")
            .expect("assistant model record");
        assert_eq!(default_model.variant, None);
        let cursor = env.cursor.expect("fixture has a cursor");
        assert!(cursor.previous.as_deref().is_some_and(|t| !t.is_empty()));
        assert!(cursor.next.as_deref().is_some_and(|t| !t.is_empty()));
    }

    #[test]
    fn deserializes_empty_list_shape() {
        let env: Envelope<Vec<Value>> = serde_json::from_str(r#"{"data":[]}"#).expect("parses");
        assert!(env.data.is_empty());
    }

    #[test]
    fn malformed_records_are_skipped_one_by_one() {
        let values = vec![
            serde_json::json!({"type": "user", "id": "msg_ok_1", "text": "hi"}),
            serde_json::json!({"type": "assistant"}),
            serde_json::json!({"id": "msg_bad_2"}),
            serde_json::json!({"type": "user", "id": "msg_ok_2", "text": "there"}),
        ];
        let records = decode_records(values);
        let ids: Vec<&str> = records.iter().map(|r| r.id.as_str()).collect();
        assert_eq!(ids, vec!["msg_ok_1", "msg_ok_2"]);
    }

    #[test]
    fn prompt_echo_without_attachment_name_decodes() {
        let raw = serde_json::json!({
            "data": {
                "id": "msg_probe",
                "sessionID": "ses_probe",
                "time": {"created": 0},
                "type": "user",
                "payload": {
                    "text": "probe",
                    "files": [{
                        "data": "aGVsbG8=",
                        "mime": "image/png",
                        "source": {"type": "inline"}
                    }]
                },
                "delivery": "steer"
            }
        });
        let env: Envelope<InboxUserMessage> = serde_json::from_value(raw).expect("echo decodes");
        assert_eq!(env.data.id, "msg_probe");
    }

    #[test]
    fn prompt_request_entry_serializes_the_schema_name_key() {
        let entry = PromptFile::new("data:image/png;base64,aGVsbG8=", "image.png", "image/png");
        let json = serde_json::to_value(&entry).expect("serializes");
        assert_eq!(json["type"], "file");
        assert_eq!(json["uri"], "data:image/png;base64,aGVsbG8=");
        assert_eq!(json["filename"], "image.png");
        assert_eq!(json["name"], "image.png");
        assert_eq!(json["mime"], "image/png");
    }
}
