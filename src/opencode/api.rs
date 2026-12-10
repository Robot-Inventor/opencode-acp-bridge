//! REST client for the opencode 2.4.5 `/api/*` surface.
//!
//! Contract: `docs/opencode-api.md` (verified wire dialect) +
//! `tests/fixtures/openapi-2021.json` (authoritative schemas), both validated
//! against a live 2.0.21 server. Response shapes were probed live on
//! `127.0.0.1:47779` (scratch server, `opencode:test123`) before this file was
//! written:
//!
//! - Most endpoints answer `{"data": …, "location"?: …, "cursor"?: …}` →
//!   parsed via [`crate::dto::Envelope`].
//! - `PATCH /session/{id}`-style mutations answer **204 no body**
//!   (PATCH session, set model, delete session, delete message).
//! - `POST /session/{id}/interrupt` answers **bare** `{"interrupted": bool}`
//!   (not enveloped) → [`InterruptResponse`].
//! - `GET /config` answers a **bare array** (not enveloped).
//! - `POST …/compact` and `POST …/fork` reject a missing body with
//!   `InvalidRequestError "Expected object"` — always send `{}`-shaped objects.

#![allow(dead_code)]

use crate::dto::{
    AgentInfo, Cursor, Envelope, FormReplyRequest, InboxUserMessage, JobInfo, MessageRecord,
    MessagesEnvelope, ModelInfo, ModelRef, PermissionReplyRequest, PromptRequest, ProviderInfo,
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

const AUTH_USER: &str = "opencode";

#[derive(Debug, Error)]
pub enum ApiError {
    #[error("invalid base URL `{given}`: {detail}")]
    BadBase { given: String, detail: String },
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

fn truncate_body(s: String) -> String {
    s.chars().take(500).collect()
}

fn value_ident<'a>(value: &'a Value, key: &'a str) -> &'a str {
    value.get(key).and_then(Value::as_str).unwrap_or("?")
}

/// Decode persisted records ONE BY ONE (Release 0.8.8): a single stored
/// record the bridge cannot map (dialect drift) is skipped with a warning
/// instead of aborting the whole message list — otherwise `session/load`
/// fails outright on that one record.
fn decode_records(values: Vec<Value>) -> Vec<MessageRecord> {
    let mut records = Vec::with_capacity(values.len());
    for value in values {
        let id = value_ident(&value, "id").to_owned();
        let kind = value_ident(&value, "type").to_owned();
        match serde_json::from_value::<MessageRecord>(value) {
            Ok(record) => records.push(record),
            Err(e) => tracing::warn!(
                record = %id,
                kind = %kind,
                error = %e,
                "malformed persisted message record — skipping it (the rest of the session still loads)"
            ),
        }
    }
    records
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
        let api_base = format!("{}/api", base.trim_end_matches('/'));
        Ok(Self {
            http: Client::builder()
                .connect_timeout(CONNECT_TIMEOUT)
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("reqwest ClientBuilder::build only fails on malformed TLS config"),
            base_url: base,
            api_base,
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
        let method_name = method.to_string();
        let path = url.path().to_string();
        let mut rb = self.request(method, url);
        if let Some(json) = body {
            rb = rb
                .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                .body(json);
        }
        let resp = rb.send().await.map_err(|source| ApiError::Transport {
            method: method_name.clone(),
            path: path.clone(),
            source,
        })?;
        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let body = truncate_body(resp.text().await.unwrap_or_default());
            return Err(ApiError::Http {
                status,
                method: method_name,
                path,
                body,
            });
        }
        Ok(resp)
    }

    async fn send_json<T: DeserializeOwned>(
        &self,
        method: Method,
        url: Url,
        body: Option<String>,
    ) -> Result<Envelope<T>, ApiError> {
        let resp = self.execute(method.clone(), url, body).await?;
        let path = resp.url().path().to_string();
        let bytes = resp.bytes().await.map_err(|source| ApiError::Transport {
            method: method.to_string(),
            path: path.clone(),
            source,
        })?;
        serde_json::from_slice(&bytes).map_err(|source| ApiError::Decode {
            method: method.to_string(),
            path,
            source,
        })
    }

    async fn send_unit(
        &self,
        method: Method,
        url: Url,
        body: Option<String>,
    ) -> Result<(), ApiError> {
        self.execute(method, url, body).await?;
        Ok(())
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
        let url = self.endpoint_url("/session");
        let body = self.encode(&Method::POST, &url, req)?;
        Ok(self
            .send_json::<SessionInfo>(Method::POST, url, Some(body))
            .await?
            .data)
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
        self.send_json::<Vec<SessionInfo>>(Method::GET, url, None)
            .await
    }

    pub async fn get_session(&self, session_id: &str) -> Result<SessionInfo, ApiError> {
        let url = self.endpoint_url(&format!("/session/{}", encode_segment(session_id)));
        Ok(self
            .send_json::<SessionInfo>(Method::GET, url, None)
            .await?
            .data)
    }

    pub async fn list_children(&self, parent_id: &str) -> Result<Vec<SessionInfo>, ApiError> {
        let mut url = self.endpoint_url("/session");
        url.query_pairs_mut().append_pair("parentID", parent_id);
        self.send_json::<Vec<SessionInfo>>(Method::GET, url, None)
            .await
            .map(|env| env.data)
    }

    fn pending_jobs_url(&self, session_id: &str) -> Url {
        let mut url = self.endpoint_url("/experimental/job");
        {
            let mut q = url.query_pairs_mut();
            q.append_pair("sessionID", session_id);
            q.append_pair("descendants", "true");
            q.append_pair("status", "running");
        }
        url
    }

    pub async fn pending_jobs(&self, session_id: &str) -> Result<Vec<JobInfo>, ApiError> {
        self.send_json::<Vec<JobInfo>>(Method::GET, self.pending_jobs_url(session_id), None)
            .await
            .map(|env| env.data)
    }

    pub async fn active_sessions(&self) -> Result<HashSet<String>, ApiError> {
        let url = self.endpoint_url("/session/active");
        self.send_json::<serde_json::Map<String, Value>>(Method::GET, url, None)
            .await
            .map(|env| {
                env.data
                    .into_iter()
                    .map(|(session_id, _)| session_id)
                    .collect()
            })
    }

    pub async fn session_inbox(&self, session_id: &str) -> Result<Vec<Value>, ApiError> {
        let url = self.endpoint_url(&format!("/session/{}/inbox", encode_segment(session_id)));
        Ok(self
            .send_json::<Vec<Value>>(Method::GET, url, None)
            .await?
            .data)
    }

    fn cancel_inbox_url(&self, session_id: &str, inbox_id: &str) -> Url {
        self.endpoint_url(&format!(
            "/session/{}/inbox/{}",
            encode_segment(session_id),
            encode_segment(inbox_id)
        ))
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
        let url = self.endpoint_url(&format!("/session/{}", encode_segment(session_id)));
        let body = self.encode(
            &Method::PATCH,
            &url,
            &SessionPatchRequest {
                title: title.map(str::to_string),
            },
        )?;
        self.send_unit(Method::PATCH, url, Some(body)).await
    }

    pub async fn delete_session(&self, session_id: &str) -> Result<(), ApiError> {
        let url = self.endpoint_url(&format!("/session/{}", encode_segment(session_id)));
        self.send_unit(Method::DELETE, url, None).await
    }

    pub async fn prompt(
        &self,
        session_id: &str,
        req: &PromptRequest,
    ) -> Result<InboxUserMessage, ApiError> {
        let url = self.endpoint_url(&format!("/session/{}/prompt", encode_segment(session_id)));
        let body = self.encode(&Method::POST, &url, req)?;
        Ok(self
            .send_json::<InboxUserMessage>(Method::POST, url, Some(body))
            .await?
            .data)
    }

    pub async fn command(
        &self,
        session_id: &str,
        req: &CommandRequest,
    ) -> Result<InboxUserMessage, ApiError> {
        let url = self.endpoint_url(&format!("/session/{}/command", encode_segment(session_id)));
        let body = self.encode(&Method::POST, &url, req)?;
        Ok(self
            .send_json::<InboxUserMessage>(Method::POST, url, Some(body))
            .await?
            .data)
    }

    pub async fn compact(&self, session_id: &str) -> Result<InboxUserMessage, ApiError> {
        let url = self.endpoint_url(&format!("/session/{}/compact", encode_segment(session_id)));
        self.send_json::<InboxUserMessage>(Method::POST, url, Some("{}".to_string()))
            .await
            .map(|env| env.data)
    }

    pub async fn shell_output(
        &self,
        shell_id: &str,
        cwd: &str,
        cursor: Option<u64>,
        limit: Option<u64>,
    ) -> Result<ShellOutput, ApiError> {
        let url = self.endpoint_url(&format!("/shell/{}", encode_segment(shell_id)));
        let mut url = url.join("output").expect("static join");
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
        Ok(self
            .send_json::<ShellOutput>(Method::GET, url, None)
            .await?
            .data)
    }

    pub async fn interrupt(&self, session_id: &str) -> Result<InterruptResponse, ApiError> {
        let url = self.endpoint_url(&format!(
            "/session/{}/interrupt",
            encode_segment(session_id)
        ));
        let resp = self.execute(Method::POST, url, None).await?;
        let path = resp.url().path().to_string();
        let bytes = resp.bytes().await.map_err(|source| ApiError::Transport {
            method: "POST".to_string(),
            path: path.clone(),
            source,
        })?;
        serde_json::from_slice(&bytes).map_err(|source| ApiError::Decode {
            method: "POST".to_string(),
            path,
            source,
        })
    }

    pub async fn fork(
        &self,
        session_id: &str,
        before: Option<&str>,
    ) -> Result<SessionInfo, ApiError> {
        let url = self.endpoint_url(&format!("/session/{}/fork", encode_segment(session_id)));
        let body = self.encode(
            &Method::POST,
            &url,
            &ForkRequest {
                before: before.map(str::to_string),
            },
        )?;
        Ok(self
            .send_json::<SessionInfo>(Method::POST, url, Some(body))
            .await?
            .data)
    }

    pub async fn set_model(&self, session_id: &str, model: &ModelRef) -> Result<(), ApiError> {
        let url = self.endpoint_url(&format!("/session/{}/model", encode_segment(session_id)));
        let body = self.encode(&Method::POST, &url, &serde_json::json!({ "model": model }))?;
        self.send_unit(Method::POST, url, Some(body)).await
    }

    /// Release 0.8.8: records decode ONE BY ONE. A stored record the bridge
    /// cannot map (dialect drift — e.g. a `metadata.files[]` entry shape from
    /// a different opencode dialect) used to abort the whole response, so
    /// `session/load` failed outright with `missing field \`filePath\``.
    /// The record is now skipped with a warning — the same tolerance the
    /// replay layer already grants to per-message mapping failures.
    pub async fn messages(
        &self,
        session_id: &str,
        cursor: Option<&Cursor>,
    ) -> Result<MessagesEnvelope, ApiError> {
        let mut url =
            self.endpoint_url(&format!("/session/{}/message", encode_segment(session_id)));
        {
            let mut q = url.query_pairs_mut();
            if let Some(token) = cursor_token(cursor) {
                q.append_pair("cursor", &token);
            }
        }
        let envelope = self.send_json::<Vec<Value>>(Method::GET, url, None).await?;
        Ok(MessagesEnvelope {
            data: decode_records(envelope.data),
            location: envelope.location,
            cursor: envelope.cursor,
        })
    }

    pub async fn message_detail(
        &self,
        session_id: &str,
        message_id: &str,
    ) -> Result<MessageRecord, ApiError> {
        let url = self.endpoint_url(&format!(
            "/session/{}/message/{}",
            encode_segment(session_id),
            encode_segment(message_id)
        ));
        Ok(self
            .send_json::<MessageRecord>(Method::GET, url, None)
            .await?
            .data)
    }

    pub async fn view_terminal(&self, session_id: &str, message_id: &str) -> Result<(), ApiError> {
        let session = self.get_session(session_id).await?;
        let Some(idle) = session
            .time
            .as_ref()
            .and_then(|time| time.get("idle"))
            .and_then(Value::as_number)
        else {
            return Ok(());
        };

        let path = format!("/session/{}", encode_segment(session_id));
        let mut url = self.endpoint_url(&format!("{path}/message"));
        url.query_pairs_mut()
            .extend_pairs([("type", "idle"), ("limit", "1"), ("order", "desc")]);
        let records = self
            .send_json::<Vec<MessageRecord>>(Method::GET, url, None)
            .await?;
        if records.data.first().is_none_or(|record| {
            record.kind != "idle"
                || record.id != message_id
                || record
                    .time
                    .as_ref()
                    .and_then(|time| time.get("created"))
                    .and_then(Value::as_number)
                    != Some(idle)
        }) {
            return Ok(());
        }

        let url = self.endpoint_url(&format!("{path}/view"));
        let body = serde_json::json!({ "idle": idle }).to_string();
        self.send_unit(Method::POST, url, Some(body)).await
    }

    pub async fn delete_message(&self, session_id: &str, message_id: &str) -> Result<(), ApiError> {
        let url = self.endpoint_url(&format!(
            "/session/{}/message/{}",
            encode_segment(session_id),
            encode_segment(message_id)
        ));
        self.send_unit(Method::DELETE, url, None).await
    }

    pub async fn list_permissions(&self, session_id: &str) -> Result<Vec<Value>, ApiError> {
        let url = self.endpoint_url(&format!(
            "/session/{}/permission",
            encode_segment(session_id)
        ));
        Ok(self
            .send_json::<Vec<Value>>(Method::GET, url, None)
            .await?
            .data)
    }

    pub async fn permission_reply(
        &self,
        session_id: &str,
        request_id: &str,
        req: &PermissionReplyRequest,
    ) -> Result<(), ApiError> {
        let url = self.endpoint_url(&format!(
            "/session/{}/permission/{}/reply",
            encode_segment(session_id),
            encode_segment(request_id)
        ));
        let body = self.encode(&Method::POST, &url, req)?;
        self.send_unit(Method::POST, url, Some(body)).await
    }

    pub async fn form_reply(
        &self,
        session_id: &str,
        form_id: &str,
        req: &FormReplyRequest,
    ) -> Result<(), ApiError> {
        let url = self.endpoint_url(&format!(
            "/session/{}/form/{}/reply",
            encode_segment(session_id),
            encode_segment(form_id)
        ));
        let body = self.encode(&Method::POST, &url, req)?;
        self.send_unit(Method::POST, url, Some(body)).await
    }

    pub async fn form_cancel(
        &self,
        session_id: &str,
        form_id: &str,
        message: Option<&str>,
    ) -> Result<(), ApiError> {
        let url = self.endpoint_url(&format!(
            "/session/{}/form/{}",
            encode_segment(session_id),
            encode_segment(form_id)
        ));
        let url = match message {
            Some(message) => {
                let mut url = url;
                url.query_pairs_mut().append_pair("message", message);
                url
            }
            None => url,
        };
        self.send_unit(Method::DELETE, url, None).await
    }

    /// `GET /api/agent?location[directory]=<cwd>` → `{location, data:
    /// Agent.Info[]}`. The deepObject directory filter is MANDATORY
    /// (wire-verified 2.0.21): omitted, the endpoint returns an empty list.
    /// `location` vs `location[directory]`: the server only matches the
    /// bracketed form — the plain `location` key is not a filter.
    pub async fn agents(&self, directory: &str) -> Result<Vec<AgentInfo>, ApiError> {
        let mut url = self.endpoint_url("/agent");
        url.query_pairs_mut()
            .append_pair("location[directory]", directory);
        Ok(self
            .send_json::<Vec<AgentInfo>>(Method::GET, url, None)
            .await?
            .data)
    }

    pub async fn set_session_agent(&self, session_id: &str, agent: &str) -> Result<(), ApiError> {
        let url = self.endpoint_url(&format!("/session/{}/agent", encode_segment(session_id)));
        let body = self.encode(
            &Method::POST,
            &url,
            &SessionAgentRequest {
                agent: agent.to_string(),
            },
        )?;
        self.send_unit(Method::POST, url, Some(body)).await
    }

    pub async fn commands(&self, directory: &str) -> Result<Vec<Value>, ApiError> {
        let mut url = self.endpoint_url("/command");
        url.query_pairs_mut()
            .append_pair("location[directory]", directory);
        Ok(self
            .send_json::<Vec<Value>>(Method::GET, url, None)
            .await?
            .data)
    }

    pub async fn skills(&self, directory: &str) -> Result<Vec<Value>, ApiError> {
        let mut url = self.endpoint_url("/skill");
        url.query_pairs_mut()
            .append_pair("location[directory]", directory);
        Ok(self
            .send_json::<Vec<Value>>(Method::GET, url, None)
            .await?
            .data)
    }

    pub async fn models(&self, directory: &str) -> Result<Vec<ModelInfo>, ApiError> {
        let mut url = self.endpoint_url("/model");
        url.query_pairs_mut()
            .append_pair("location[directory]", directory);
        Ok(self
            .send_json::<Vec<ModelInfo>>(Method::GET, url, None)
            .await?
            .data)
    }

    /// `GET /api/provider` → `{data: [{id, name, activation, package}…]}`
    /// (settings deliberately not modeled — may hold credentials).
    pub async fn providers(&self) -> Result<Vec<ProviderInfo>, ApiError> {
        let url = self.endpoint_url("/provider");
        Ok(self
            .send_json::<Vec<ProviderInfo>>(Method::GET, url, None)
            .await?
            .data)
    }

    pub async fn default_model(&self, directory: &str) -> Result<Option<ModelInfo>, ApiError> {
        let mut url = self.endpoint_url("/model/default");
        url.query_pairs_mut()
            .append_pair("location[directory]", directory);
        Ok(self
            .send_json::<Option<ModelInfo>>(Method::GET, url, None)
            .await?
            .data)
    }

    pub async fn config(&self) -> Result<Vec<Value>, ApiError> {
        let url = self.endpoint_url("/config");
        let resp = self.execute(Method::GET, url, None).await?;
        let path = resp.url().path().to_string();
        let bytes = resp.bytes().await.map_err(|source| ApiError::Transport {
            method: "GET".to_string(),
            path: path.clone(),
            source,
        })?;
        serde_json::from_slice(&bytes).map_err(|source| ApiError::Decode {
            method: "GET".to_string(),
            path,
            source,
        })
    }

    pub async fn diff(&self, session_id: &str) -> Result<Vec<Value>, ApiError> {
        let url = self.endpoint_url(&format!("/session/{}/diff", encode_segment(session_id)));
        Ok(self
            .send_json::<Vec<Value>>(Method::GET, url, None)
            .await?
            .data)
    }
}

fn cursor_token(cursor: Option<&Cursor>) -> Option<String> {
    cursor.and_then(|c| c.next.clone().or_else(|| c.previous.clone()))
}

fn encode_segment(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

#[derive(Debug, Clone, Serialize)]
pub struct CommandRequest {
    pub name: String,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agents: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skills: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct SessionPatchRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ForkRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct InterruptResponse {
    pub interrupted: bool,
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
mod tests {
    use super::*;
    use crate::dto::PromptFile;
    use reqwest::header::AUTHORIZATION;

    fn client() -> OpencodeClient {
        OpencodeClient::new("http://127.0.0.1:44041", "test123").expect("valid base url")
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
        let raw = include_str!("../../tests/fixtures/jobs-2.4.5.json");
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
    fn request_timeout_and_content_type() {
        let c = client();
        let url = c.endpoint_url("/session");
        let req = c
            .request(Method::POST, url)
            .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
            .build()
            .expect("build");
        assert_eq!(req.timeout(), Some(&REQUEST_TIMEOUT));
    }

    #[test]
    fn path_segments_are_percent_encoded() {
        assert_eq!(encode_segment("ses_abc123"), "ses_abc123");
        assert_eq!(encode_segment("a b/c?d"), "a%20b%2Fc%3Fd");
        assert_eq!(encode_segment("msg_x~1"), "msg_x~1");
    }

    #[tokio::test]
    async fn model_catalog_and_default_are_scoped_to_the_requested_directory() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client =
            OpencodeClient::new(&format!("http://{}", listener.local_addr().unwrap()), "").unwrap();
        let server = tokio::spawn(async move {
            for (path, data) in [
                (
                    "/api/model",
                    r#"[{"id":"model-x","providerID":"provider-x","variants":[{"id":"high"}]}]"#,
                ),
                (
                    "/api/model/default",
                    r#"{"id":"model-x","providerID":"provider-x","variants":[{"id":"high"}]}"#,
                ),
                ("/api/model/default", "null"),
            ] {
                let (socket, _) = listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                let mut lines = (&mut socket).lines();
                assert_eq!(
                    lines.next_line().await.unwrap().unwrap(),
                    format!("GET {path}?location%5Bdirectory%5D=%2Fproject+with+spaces HTTP/1.1")
                );
                while lines
                    .next_line()
                    .await
                    .unwrap()
                    .is_some_and(|line| !line.is_empty())
                {}
                let body = format!(
                    r#"{{"location":{{"directory":"/project with spaces"}},"data":{data}}}"#
                );
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });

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
    async fn view_terminal_posts_only_for_the_matching_latest_idle_record() {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        for latest_id in ["msg_other", "msg_expected"] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let mut exchanges = vec![
                    (
                        "GET /api/session/ses_test HTTP/1.1",
                        r#"{"data":{"id":"ses_test","time":{"idle":12345}}}"#.to_owned(),
                    ),
                    (
                        "GET /api/session/ses_test/message?type=idle&limit=1&order=desc HTTP/1.1",
                        serde_json::json!({"data": [{
                            "id": latest_id, "type": "idle", "time": {"created": 12345}
                        }]})
                        .to_string(),
                    ),
                ];
                if latest_id == "msg_expected" {
                    exchanges.push(("POST /api/session/ses_test/view HTTP/1.1", String::new()));
                }

                for (request, response) in exchanges {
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
                        if let Some(length) =
                            line.to_ascii_lowercase().strip_prefix("content-length:")
                        {
                            content_length = length.trim().parse().unwrap();
                        }
                    }
                    if request.starts_with("POST") {
                        let mut body = vec![0; content_length];
                        socket.read_exact(&mut body).await.unwrap();
                        assert_eq!(
                            serde_json::from_slice::<Value>(&body).unwrap(),
                            serde_json::json!({"idle": 12345})
                        );
                    }
                    let status = if response.is_empty() {
                        "204 No Content"
                    } else {
                        "200 OK"
                    };
                    let reply = format!(
                        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
                        response.len()
                    );
                    socket.write_all(reply.as_bytes()).await.unwrap();
                }
            });

            tokio::time::timeout(Duration::from_secs(2), async {
                let client = OpencodeClient::new(&url, "").unwrap();
                client
                    .view_terminal("ses_test", "msg_expected")
                    .await
                    .unwrap();
                server.await.unwrap();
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
    fn deserializes_providers_fixture() {
        let raw = include_str!("../../tests/fixtures/providers.json");
        let env: Envelope<Vec<ProviderInfo>> = serde_json::from_str(raw).expect("fixture parses");
        assert!(!env.data.is_empty());
        assert!(env.data.iter().any(|p| p.id == "astra"));
    }

    #[test]
    fn deserializes_agents_fixture() {
        let raw = include_str!("../../tests/fixtures/agents.json");
        let env: Envelope<Vec<AgentInfo>> = serde_json::from_str(raw).expect("fixture parses");
        assert!(!env.data.is_empty());
        assert_eq!(env.data[0].id, "orchestrator");
        assert!(env.data[0].mode.is_some());
        assert!(env.data.iter().all(|a| a.hidden || !a.hidden));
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
        // A bare `{data: []}` (as /api/session/{id}/permission answers) must
        // parse with the optional location/cursor fields absent.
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
        let inbox = env.data;
        assert_eq!(inbox.id, "msg_probe");
        let files = inbox
            .payload
            .and_then(|p| p.files)
            .expect("echo carries files");
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].name, None);
        assert_eq!(files[0].mime.as_deref(), Some("image/png"));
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

    #[tokio::test]
    #[ignore = "requires BRIDGE_IT=1 and a scratch 2.0.21 server on 127.0.0.1:47779"]
    async fn integration_lane_a_flow() {
        if std::env::var("BRIDGE_IT").as_deref() != Ok("1") {
            eprintln!("skipped: BRIDGE_IT=1 not set");
            return;
        }
        use crate::dto::{Location, SessionEvent};
        use crate::opencode::sse::event_stream;
        use futures_util::StreamExt;

        let dir = "/tmp/opencode/it-laneA";
        std::fs::create_dir_all(dir).expect("mkdir it-laneA");
        for p in [
            format!("{dir}/it-test.txt"),
            "/tmp/opencode/it-test.txt".to_string(),
        ] {
            if std::path::Path::new(&p).exists() {
                std::fs::remove_file(&p).expect("remove leftover it-test.txt");
            }
        }

        let client = OpencodeClient::new("http://127.0.0.1:47779", "test123").expect("client");
        let info = client
            .create_session(&SessionCreateRequest {
                id: None,
                title: None,
                agent: None,
                model: None,
                location: Location {
                    directory: dir.to_string(),
                },
                metadata: None,
            })
            .await
            .expect("create_session");
        let session_id = info.id.clone();

        client
            .set_model(
                &session_id,
                &ModelRef {
                    id: "GLM-5.3-astra".to_string(),
                    providerID: "astra".to_string(),
                    variant: None,
                },
            )
            .await
            .expect("set_model");

        client
            .prompt(
                &session_id,
                &PromptRequest {
                    text: "Use the write tool to create a file named it-test.txt with content: laneA ok. Then reply done."
                        .to_string(),
                    files: None,
                    agents: None,
                    skills: None,
                    metadata: None,
                },
            )
            .await
            .expect("prompt");

        let mut stream = event_stream(client.clone()).await.expect("event stream");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
        let mut succeeded = false;
        let mut failed: Option<String> = None;
        let mut tool_successes: Vec<crate::dto::FileDiff> = Vec::new();

        while tokio::time::Instant::now() < deadline {
            let Ok(Some(event)) = tokio::time::timeout_at(deadline, stream.next()).await else {
                break;
            };
            let event = match &event {
                SessionEvent::TerminalRecord { event, .. } => event.as_ref(),
                event => event,
            };
            match event {
                SessionEvent::ExecutionSucceeded(s) if s.sessionID == session_id => {
                    succeeded = true;
                    break;
                }
                SessionEvent::ExecutionFailed(f) if f.session.sessionID == session_id => {
                    failed = f.error.message.clone();
                    break;
                }
                SessionEvent::ToolSuccess(t) if t.base.sessionID == session_id => {
                    if let Some(fd) = t.metadata.as_ref().and_then(|m| m.filediff.clone()) {
                        tool_successes.push(fd);
                    }
                }
                _ => {}
            }
        }

        let deleted = client.delete_session(&session_id).await;

        assert!(
            succeeded,
            "execution.succeeded within 120s (failed={failed:?})"
        );
        let filediff = tool_successes
            .first()
            .expect("saw session.tool.success with filediff");
        let file = filediff
            .file
            .as_deref()
            .expect("filediff carries the file path");
        assert!(
            file == format!("{dir}/it-test.txt") || file == "/tmp/opencode/it-test.txt",
            "written file path {file} in expected location"
        );
        let content = std::fs::read_to_string(file).expect("written file readable");
        assert!(content.contains("laneA ok"), "content = {content:?}");
        for p in [
            format!("{dir}/it-test.txt"),
            "/tmp/opencode/it-test.txt".to_string(),
        ] {
            if std::path::Path::new(&p).exists() {
                std::fs::remove_file(&p).expect("remove it-test.txt");
            }
        }
        deleted.expect("delete_session cleanup");
    }
}
