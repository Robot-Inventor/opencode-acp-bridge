//! Relaying one client MCP WebSocket to a provider that hosts the MCP server
//! over the ACP connection itself (the MCP-over-ACP binding, MCP 2026-07-28).
//!
//! The binding has no MCP initialization handshake, so the legacy `initialize`
//! opencode's client sends is answered locally; the remaining requests carry
//! the binding's per-request `_meta` and are sent as `mcp/message` ACP
//! requests, with the inner outcome relayed back as a JSON-RPC response.
//! Provider-to-agent notifications (progress and the like) are relayed as
//! WebSocket notifications. Cancellation (`notifications/cancelled` from
//! opencode) is not translated to `$/cancel_request` yet.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Map, Value};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Message};

use agent_client_protocol::v1::schema as acp_schema;
use agent_client_protocol::{Error as AcpError, ErrorCode};

use super::{AcpTransport, NotificationRoutes, PipeEnd, Socket};

/// The MCP protocol metadata the binding requires on every request.
const PROTOCOL_VERSION: &str = "2026-07-28";

/// The bridge's MCP client session with one ACP-hosted provider.
pub(super) struct AcpRelay {
    transport: AcpTransport,
    server_id: String,
    name: String,
}

impl AcpRelay {
    pub(super) fn new(server_id: String, name: String, transport: AcpTransport) -> Self {
        Self {
            transport,
            server_id,
            name,
        }
    }

    /// Turns one WebSocket message into the ACP traffic it stands for and
    /// returns the JSON-RPC responses to relay back. An outer ACP error is a
    /// binding failure for the request.
    async fn exchange(&self, message: &str) -> Result<Vec<String>, AcpError> {
        let parsed: Value = serde_json::from_str(message).map_err(|error| {
            AcpError::new(
                ErrorCode::INTERNAL_ERROR,
                format!("invalid MCP message: {error}"),
            )
        })?;
        let method = parsed
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let id = parsed.get("id").cloned();
        let Some(id) = id else {
            // The binding has no MCP initialization and no notification
            // forwarding from the MCP client, so notification traffic stops here.
            if method != "notifications/initialized" {
                tracing::debug!(
                    server = %self.name,
                    %method,
                    "MCP notification is not forwarded over MCP-over-ACP"
                );
            }
            return Ok(Vec::new());
        };
        if method == "initialize" {
            // Providers target MCP 2026-07-28, which replaced the handshake with
            // stateless per-request metadata; answer the legacy client locally.
            let protocol = parsed
                .pointer("/params/protocolVersion")
                .and_then(Value::as_str)
                .unwrap_or("2025-06-18");
            let result = serde_json::json!({
                "protocolVersion": protocol,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": self.name, "version": env!("CARGO_PKG_VERSION")},
            });
            return Ok(vec![
                serde_json::json!({"jsonrpc": "2.0", "id": id, "result": result}).to_string(),
            ]);
        }
        let mut params = parsed
            .get("params")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        // The binding requires its per-request metadata on every request; keep
        // whatever the MCP client already put in `_meta` (the opencode session
        // travels there).
        let mut meta = match params.remove("_meta") {
            Some(Value::Object(meta)) => meta,
            _ => Map::new(),
        };
        meta.insert(
            "io.modelcontextprotocol/protocolVersion".to_owned(),
            Value::String(PROTOCOL_VERSION.to_owned()),
        );
        meta.insert(
            "io.modelcontextprotocol/clientCapabilities".to_owned(),
            Value::Object(Map::new()),
        );
        meta.insert(
            "io.modelcontextprotocol/clientInfo".to_owned(),
            serde_json::json!({
                "name": "opencode-acp-bridge",
                "version": env!("CARGO_PKG_VERSION"),
            }),
        );
        params.insert("_meta".to_owned(), Value::Object(meta));
        // The binding wants a fresh logical request ID per operation; opencode's
        // JSON-RPC id stays local to its WebSocket.
        let logical_id = next_logical_id();
        self.transport
            .routes
            .register(&self.server_id, &logical_id, &self.transport.notifications);
        let _registration = RouteGuard {
            routes: Arc::clone(&self.transport.routes),
            server_id: self.server_id.clone(),
            request_id: logical_id.clone(),
        };
        let mut request =
            acp_schema::MessageMcpRequest::new(self.server_id.clone(), logical_id, method);
        request = request.params(params);
        let session = parsed
            .pointer("/params/_meta/ai.opencode~1sessionID")
            .and_then(Value::as_str);
        if let Some(session) = session
            && self.transport.sender.knows_session(session)
        {
            request = request.session_id(acp_schema::SessionId::from(session.to_owned()));
        }
        let response = self.transport.sender.send(request).await?;
        Ok(vec![match response {
            acp_schema::MessageMcpResponse::Result { result, .. } => {
                serde_json::json!({"jsonrpc": "2.0", "id": id, "result": result}).to_string()
            }
            acp_schema::MessageMcpResponse::Error { error, .. } => {
                let error = serde_json::to_value(&error).map_err(|error| {
                    AcpError::new(
                        ErrorCode::INTERNAL_ERROR,
                        format!("invalid MCP error: {error}"),
                    )
                })?;
                serde_json::json!({"jsonrpc": "2.0", "id": id, "error": error}).to_string()
            }
            _ => {
                return Err(AcpError::new(
                    ErrorCode::INTERNAL_ERROR,
                    "unsupported MCP-over-ACP outcome",
                ));
            }
        }])
    }
}

/// Removes the request's notification route when the exchange ends, including
/// when its task is aborted on detach.
struct RouteGuard {
    routes: Arc<NotificationRoutes>,
    server_id: String,
    request_id: String,
}

impl Drop for RouteGuard {
    fn drop(&mut self) {
        self.routes.unregister(&self.server_id, &self.request_id);
    }
}

fn next_logical_id() -> String {
    static NEXT_REQUEST: AtomicU64 = AtomicU64::new(1);
    format!("acp-{}", NEXT_REQUEST.fetch_add(1, Ordering::Relaxed))
}

/// Relays each WebSocket frame as an ACP request and the provider's
/// notifications back. Each frame is handled on its own task, and in-flight
/// requests are aborted on detach.
pub(super) async fn relay(
    name: &str,
    relay: Arc<AcpRelay>,
    socket: &mut Socket,
    notifications: &mut UnboundedReceiver<acp_schema::MessageMcpNotification>,
) -> PipeEnd {
    let (mut sink, mut stream) = socket.split();
    let (outbound, mut replies) = tokio::sync::mpsc::unbounded_channel::<String>();
    let mut in_flight = JoinSet::new();
    let end = loop {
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
                                tracing::warn!(server = %name, %error, "the MCP-over-ACP request failed");
                                if let Some(id) = id {
                                    let mut object = Map::new();
                                    object.insert("code".to_owned(), serde_json::json!(i32::from(error.code)));
                                    object.insert("message".to_owned(), Value::String(error.message));
                                    if let Some(data) = error.data {
                                        object.insert("data".to_owned(), data);
                                    }
                                    let failure = serde_json::json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "error": object,
                                    });
                                    let _ = outbound.send(failure.to_string());
                                }
                            }
                        }
                    });
                }
                Some(Ok(Message::Ping(payload))) => {
                    if sink.send(Message::Pong(payload)).await.is_err() {
                        break PipeEnd::Socket;
                    }
                }
                Some(Ok(Message::Close(frame))) => {
                    let close = frame.map(|CloseFrame { code, reason }| (code, reason.as_str().to_owned()));
                    tracing::info!(
                        server = %name,
                        ?close,
                        "opencode closed the client MCP socket; its tools are withdrawn"
                    );
                    break PipeEnd::Socket;
                }
                Some(Ok(_)) => {}
                Some(Err(error)) => {
                    tracing::warn!(server = %name, %error, "the client MCP socket failed");
                    break PipeEnd::Socket;
                }
                None => break PipeEnd::Socket,
            },
            Some(reply) = replies.recv() => {
                if sink.send(Message::text(reply)).await.is_err() {
                    break PipeEnd::Socket;
                }
            }
            Some(notification) = notifications.recv() => {
                let mut message = Map::new();
                message.insert("jsonrpc".to_owned(), Value::String("2.0".to_owned()));
                message.insert("method".to_owned(), Value::String(notification.method));
                if let Some(params) = notification.params {
                    message.insert("params".to_owned(), Value::Object(params));
                }
                let text = Value::Object(message).to_string();
                if sink.send(Message::text(text)).await.is_err() {
                    break PipeEnd::Socket;
                }
            }
            Some(_) = in_flight.join_next(), if !in_flight.is_empty() => {}
        }
    };
    in_flight.abort_all();
    end
}
