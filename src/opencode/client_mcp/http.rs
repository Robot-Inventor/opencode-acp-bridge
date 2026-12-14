//! Relaying one client MCP WebSocket to a remote MCP server over Streamable
//! HTTP: one POST per JSON-RPC message, the server's JSON or SSE messages sent
//! back as frames. Each frame is handled on its own task, so a long tool call
//! does not hold up sibling calls, cancellation notices, or pings.

use std::sync::{Arc, Mutex};

use eventsource_stream::Eventsource;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Message};

use super::{CONNECT_TIMEOUT, HttpServer, Socket};

/// The bridge's MCP client session with one remote Streamable HTTP server. The
/// session and protocol state is written by the initialize exchange and read
/// by every concurrent request.
pub(super) struct HttpRelay {
    client: reqwest::Client,
    url: String,
    headers: Vec<(String, String)>,
    name: String,
    state: Mutex<State>,
    handshake: tokio::sync::Mutex<()>,
}

#[derive(Default)]
struct State {
    session: Option<String>,
    protocol: Option<String>,
    /// The last `initialize` the MCP client sent, replayed to open a fresh
    /// remote session once the old one expires.
    initialize: Option<String>,
    /// Set when the remote forgot the session (404); the next request
    /// re-initializes before it is sent.
    needs_handshake: bool,
}

impl HttpRelay {
    pub(super) fn new(server: &HttpServer) -> Self {
        Self {
            client: reqwest::Client::builder()
                .connect_timeout(CONNECT_TIMEOUT)
                // A JSON-RPC POST must not be redirected: reqwest would replay
                // the ACP-declared headers (tokens) to the new origin and may
                // turn the POST into a GET.
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("reqwest ClientBuilder::build only fails on malformed TLS config"),
            url: server.url.clone(),
            headers: server.headers.clone(),
            name: server.name.clone(),
            state: Mutex::default(),
            handshake: tokio::sync::Mutex::new(()),
        }
    }

    fn post(
        &self,
        message: &str,
        session: Option<&str>,
        protocol: Option<&str>,
    ) -> reqwest::RequestBuilder {
        let mut request = self
            .client
            .post(&self.url)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json, text/event-stream")
            .body(message.to_owned());
        for (name, value) in &self.headers {
            request = request.header(name.as_str(), value.as_str());
        }
        if let Some(session) = session {
            request = request.header("Mcp-Session-Id", session);
        }
        if let Some(protocol) = protocol {
            request = request.header("MCP-Protocol-Version", protocol);
        }
        request
    }

    /// POSTs one JSON-RPC message and returns the messages the server produced
    /// in reply. Notifications produce none.
    async fn exchange(&self, message: &str) -> anyhow::Result<Vec<String>> {
        let parsed: Value = serde_json::from_str(message)?;
        let method = parsed
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        // Only a message that carries a method is a request we must answer; a
        // response opencode sends for a server-initiated request is relayed
        // like a notification.
        let request_id = parsed.get("method").and_then(|_| parsed.get("id")).cloned();
        let mut messages = if method == "initialize" {
            self.state.lock().expect("relay state lock").initialize = Some(message.to_owned());
            Vec::new()
        } else {
            self.ensure_handshake().await?
        };
        let (session, protocol) = self.session_state();
        let response = self
            .post(message, session.as_deref(), protocol.as_deref())
            .send()
            .await?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();

            if status == reqwest::StatusCode::NOT_FOUND && session.is_some() {
                // The remote restarted or forgot the session: open a fresh one
                // before the next request instead of failing it forever. A
                // late 404 must not clobber a session another request already
                // re-established.
                let mut state = self.state.lock().expect("relay state lock");
                if state.session == session {
                    state.session = None;
                    state.protocol = None;
                    state.needs_handshake = true;
                    drop(state);
                    tracing::info!(
                        server = %self.name,
                        "the remote MCP session expired; re-initializing on the next request"
                    );
                }
            }
            return Err(anyhow::anyhow!(
                "the MCP server answered {}",
                describe_failure(status, &body)
            ));
        }
        if let Some(session) = response.headers().get("Mcp-Session-Id")
            && let Some(session) = session.to_str().ok()
        {
            self.state.lock().expect("relay state lock").session = Some(session.to_owned());
        }
        messages.extend(self.answer(response, &method, &request_id).await?);
        if method == "initialize" {
            self.state.lock().expect("relay state lock").needs_handshake = false;
        }
        Ok(messages)
    }

    fn session_state(&self) -> (Option<String>, Option<String>) {
        let state = self.state.lock().expect("relay state lock");
        (state.session.clone(), state.protocol.clone())
    }

    /// Replays the cached `initialize` (and `notifications/initialized`) to
    /// open a fresh remote session after the old session id expired, returning
    /// the messages the server put on the initialize reply stream.
    async fn ensure_handshake(&self) -> anyhow::Result<Vec<String>> {
        let _guard = self.handshake.lock().await;
        let (needed, initialize) = {
            let state = self.state.lock().expect("relay state lock");
            (state.needs_handshake, state.initialize.clone())
        };
        if !needed {
            return Ok(Vec::new());
        }
        let Some(initialize) = initialize else {
            return Ok(Vec::new());
        };
        let id = serde_json::from_str::<Value>(&initialize)
            .ok()
            .and_then(|value| value.get("id").cloned());
        let response = self.post(&initialize, None, None).send().await?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();

            anyhow::bail!(
                "re-initializing the MCP session failed: {}",
                describe_failure(status, &body)
            );
        }
        if let Some(session) = response.headers().get("Mcp-Session-Id")
            && let Some(session) = session.to_str().ok()
        {
            self.state.lock().expect("relay state lock").session = Some(session.to_owned());
        }
        let messages = self.answer(response, "initialize", &id).await?;
        let (session, protocol) = self.session_state();
        let initialized =
            serde_json::json!({"jsonrpc": "2.0", "method": "notifications/initialized"})
                .to_string();
        let response = self
            .post(&initialized, session.as_deref(), protocol.as_deref())
            .send()
            .await?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();

            anyhow::bail!(
                "re-initializing the MCP session failed: {}",
                describe_failure(status, &body)
            );
        }
        self.state.lock().expect("relay state lock").needs_handshake = false;
        tracing::info!(server = %self.name, "the remote MCP session was re-initialized");
        Ok(messages)
    }

    /// Reads the reply to a successful POST: SSE events or a JSON body, with
    /// the reply's shape checked against the request.
    async fn answer(
        &self,
        response: reqwest::Response,
        method: &str,
        request_id: &Option<Value>,
    ) -> anyhow::Result<Vec<String>> {
        let streaming = response
            .headers()
            .get("Content-Type")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(';')
                    .next()
                    .is_some_and(|media| media.trim().eq_ignore_ascii_case("text/event-stream"))
            });
        if streaming {
            // A notification has no reply to wait for, and a server may keep
            // its stream open for server-initiated messages; stop at the
            // response for our id instead of waiting for the stream to end.
            if request_id.is_none() {
                return Ok(Vec::new());
            }
            let mut messages = Vec::new();
            let mut events = response.bytes_stream().eventsource();
            while let Some(event) = events.next().await {
                let event = event.map_err(|error| anyhow::anyhow!("{error}"))?;
                if event.data.trim().is_empty() {
                    continue;
                }
                let answer = serde_json::from_str::<Value>(&event.data).ok();
                if let Some(value) = &answer
                    && method == "initialize"
                {
                    self.remember_protocol(value);
                }
                let answered = answer
                    .as_ref()
                    .is_some_and(|value| answers(value, request_id));
                messages.push(event.data);
                if answered {
                    return Ok(messages);
                }
            }
            return Err(anyhow::anyhow!(
                "the MCP server closed its reply stream without answering"
            ));
        }
        let body = response.text().await?;
        if body.trim().is_empty() {
            if request_id.is_some() {
                return Err(anyhow::anyhow!(
                    "the MCP server answered with an empty body"
                ));
            }
            return Ok(Vec::new());
        }
        let reply = serde_json::from_str::<Value>(&body);
        if let Ok(value) = &reply
            && method == "initialize"
        {
            self.remember_protocol(value);
        }
        match &reply {
            Ok(value) if request_id.is_none() || answers(value, request_id) => {}
            Ok(_) => {
                return Err(anyhow::anyhow!(
                    "the MCP server answered a request with another message"
                ));
            }
            Err(_) if request_id.is_some() => {
                return Err(anyhow::anyhow!(
                    "the MCP server answered with a non-JSON body"
                ));
            }
            Err(_) => {}
        }
        Ok(vec![body])
    }

    /// Remembers the negotiated revision so later requests can name it.
    fn remember_protocol(&self, value: &Value) {
        let Some(protocol) = value
            .pointer("/result/protocolVersion")
            .and_then(Value::as_str)
        else {
            return;
        };
        let mut state = self.state.lock().expect("relay state lock");
        if state.protocol.is_none() {
            state.protocol = Some(protocol.to_owned());
        }
    }
}

/// A failed response rendered for an error message, body truncated.
fn describe_failure(status: reqwest::StatusCode, body: &str) -> String {
    let body: String = body.trim().chars().take(500).collect();
    format!("{status}: {body}")
}

/// Whether `value` is this request's response: same id and no method (a
/// server-initiated request that shares the id is not an answer).
fn answers(value: &Value, request_id: &Option<Value>) -> bool {
    value.get("method").is_none()
        && request_id
            .as_ref()
            .is_some_and(|id| value.get("id") == Some(id))
}

/// Relays each WebSocket frame to the remote server and writes its replies
/// back. A failed request becomes a JSON-RPC error for the same id, so
/// opencode's client sees a normal MCP failure instead of a hung call. There
/// is no request timeout: MCP tool calls may run for minutes, and detaching
/// the server aborts the pump.
pub(super) async fn relay(name: &str, relay: Arc<HttpRelay>, socket: &mut Socket) {
    let (mut sink, mut stream) = socket.split();
    let (outbound, mut replies) = tokio::sync::mpsc::unbounded_channel::<String>();
    let mut in_flight = JoinSet::new();
    loop {
        tokio::select! {
            frame = stream.next() => match frame {
                Some(Ok(Message::Text(text))) => {
                    let relay = Arc::clone(&relay);
                    let outbound = outbound.clone();
                    let name = name.to_owned();
                    in_flight.spawn(async move {
                        let id = serde_json::from_str::<Value>(text.as_str())
                            .ok()
                            .and_then(|value| value.get("id").cloned());
                        match relay.exchange(text.as_str()).await {
                            Ok(messages) => {
                                for message in messages {
                                    if outbound.send(message).is_err() {
                                        return;
                                    }
                                }
                            }
                            Err(error) => {
                                tracing::warn!(server = %name, %error, "the MCP HTTP request failed");
                                if let Some(id) = id {
                                    let failure = serde_json::json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "error": {"code": -32603, "message": error.to_string()},
                                    });
                                    let _ = outbound.send(failure.to_string());
                                }
                            }
                        }
                    });
                }
                Some(Ok(Message::Ping(payload))) => {
                    if sink.send(Message::Pong(payload)).await.is_err() {
                        break;
                    }
                }
                Some(Ok(Message::Close(frame))) => {
                    let close = frame.map(|CloseFrame { code, reason }| (code, reason.as_str().to_owned()));
                    tracing::info!(
                        server = %name,
                        ?close,
                        "opencode closed the client MCP socket; its tools are withdrawn"
                    );
                    break;
                }
                Some(Ok(_)) => {}
                Some(Err(error)) => {
                    tracing::warn!(server = %name, %error, "the client MCP socket failed");
                    break;
                }
                None => break,
            },
            Some(reply) = replies.recv() => {
                if sink.send(Message::text(reply)).await.is_err() {
                    break;
                }
            }
            Some(_) = in_flight.join_next(), if !in_flight.is_empty() => {}
        }
    }
    in_flight.abort_all();
}
