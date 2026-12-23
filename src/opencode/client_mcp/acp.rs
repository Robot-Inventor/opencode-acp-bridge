use super::{AcpTransport, NotificationRoutes, PipeEnd, Socket};
use agent_client_protocol::v1::schema as acp_schema;
use agent_client_protocol::{Error as AcpError, ErrorCode};
use serde_json::{Map, Value};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::mpsc::UnboundedReceiver;
const PROTOCOL_VERSION: &str = "2026-07-28";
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
        let Some(id) = parsed.get("id").cloned() else {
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
        meta.extend([
            (
                "io.modelcontextprotocol/protocolVersion".to_owned(),
                Value::String(PROTOCOL_VERSION.to_owned()),
            ),
            (
                "io.modelcontextprotocol/clientCapabilities".to_owned(),
                Value::Object(Map::new()),
            ),
            (
                "io.modelcontextprotocol/clientInfo".to_owned(),
                serde_json::json!({
                    "name": "opencode-acp-bridge",
                    "version": env!("CARGO_PKG_VERSION"),
                }),
            ),
        ]);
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
            acp_schema::MessageMcpRequest::new(self.server_id.clone(), logical_id, method)
                .params(params);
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
pub(super) async fn relay(
    name: &str,
    relay: Arc<AcpRelay>,
    socket: &mut Socket,
    notifications: &mut UnboundedReceiver<acp_schema::MessageMcpNotification>,
) -> PipeEnd {
    let exchange = Arc::new(move |text: String| {
        let relay = Arc::clone(&relay);
        Box::pin(async move {
            relay.exchange(&text).await.map_err(|error| {
                let mut object = Map::new();
                object.insert("code".to_owned(), serde_json::json!(i32::from(error.code)));
                object.insert("message".to_owned(), Value::String(error.message));
                if let Some(data) = error.data {
                    object.insert("data".to_owned(), data);
                }
                Value::Object(object)
            })
        }) as futures_util::future::BoxFuture<'static, _>
    });
    super::relay_socket(
        name,
        "the MCP-over-ACP request failed",
        exchange,
        socket,
        Some(notifications),
    )
    .await
}
