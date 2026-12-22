mod acp;
mod http;
mod stdio;

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use agent_client_protocol::Error as AcpError;
use agent_client_protocol::v1::schema as acp_schema;
use base64::Engine as _;
use futures_util::future::BoxFuture;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

use crate::opencode::api::AUTH_USER;

use self::http::HttpRelay;
use self::stdio::McpChild;

pub(crate) type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// How long the pump keeps reopening a socket opencode dropped, so tools
/// survive a server restart or location reload inside one window. Every
/// attempt spends one unit of the budget, so a server that refuses
/// connections for a while is waited out instead of abandoned on the first
/// failure; a successful reconnection restores the budget.
const RECONNECT_ATTEMPTS: u32 = 10;
const RECONNECT_DELAY: Duration = Duration::from_secs(3);

/// How long a reopened socket must stay up before it restores the reconnect
/// budget, so an endpoint that accepts and immediately closes cannot respawn
/// forever.
const HEALTHY_SOCKET: Duration = Duration::from_secs(10);

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, PartialEq, Eq)]
pub struct StdioServer {
    pub name: String,
    pub command: PathBuf,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct HttpServer {
    pub name: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct AcpServer {
    pub name: String,
    pub server_id: String,
}

#[derive(Clone, PartialEq, Eq)]
pub enum ClientServer {
    Stdio(StdioServer),
    Http(HttpServer),
    Acp(AcpServer),
}

impl ClientServer {
    pub fn name(&self) -> &str {
        match self {
            Self::Stdio(server) => &server.name,
            Self::Http(server) => &server.name,
            Self::Acp(server) => &server.name,
        }
    }
}

pub trait McpMessageSender: Send + Sync {
    fn send(
        &self,
        request: acp_schema::MessageMcpRequest,
    ) -> BoxFuture<'static, Result<acp_schema::MessageMcpResponse, AcpError>>;

    fn knows_session(&self, session: &str) -> bool;
}

/// opencode accepts `^[a-zA-Z0-9_-]+$` as a client MCP server name.
pub fn sanitized_server_name(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '-'
            }
        })
        .collect();
    if cleaned.is_empty() {
        "mcp".to_string()
    } else {
        cleaned
    }
}

#[derive(Clone)]
struct Target {
    name: String,
    directory: String,
    base_url: String,
    password: String,
}

#[derive(Default)]
pub(super) struct NotificationRoutes {
    routes: StdMutex<
        HashMap<
            (String, String),
            tokio::sync::mpsc::UnboundedSender<acp_schema::MessageMcpNotification>,
        >,
    >,
}

impl NotificationRoutes {
    pub(super) fn register(
        &self,
        server_id: &str,
        request_id: &str,
        sender: &tokio::sync::mpsc::UnboundedSender<acp_schema::MessageMcpNotification>,
    ) {
        self.routes
            .lock()
            .expect("notification routes lock")
            .insert(
                (server_id.to_owned(), request_id.to_owned()),
                sender.clone(),
            );
    }

    pub(super) fn unregister(&self, server_id: &str, request_id: &str) {
        self.routes
            .lock()
            .expect("notification routes lock")
            .remove(&(server_id.to_owned(), request_id.to_owned()));
    }

    fn deliver(&self, notification: &acp_schema::MessageMcpNotification) {
        let key = (
            notification.server_id.0.to_string(),
            notification.request_id.0.to_string(),
        );
        let sender = self
            .routes
            .lock()
            .expect("notification routes lock")
            .get(&key)
            .cloned();
        if let Some(sender) = sender {
            let _ = sender.send(notification.clone());
        }
    }
}

#[derive(Clone)]
pub(super) struct AcpTransport {
    pub(super) sender: Arc<dyn McpMessageSender>,
    pub(super) routes: Arc<NotificationRoutes>,
    pub(super) notifications:
        tokio::sync::mpsc::UnboundedSender<acp_schema::MessageMcpNotification>,
}

#[derive(Default)]
pub struct ClientMcpRegistry {
    attached: Mutex<HashMap<(String, String), Attached>>,
    routes: Arc<NotificationRoutes>,
}

struct Attached {
    server: ClientServer,
    target: Target,
    sender: Arc<dyn McpMessageSender>,
    task: JoinHandle<()>,
}

impl ClientMcpRegistry {
    pub async fn sync(
        &self,
        directory: &str,
        servers: Vec<ClientServer>,
        base_url: &str,
        password: &str,
        sender: Arc<dyn McpMessageSender>,
    ) {
        let servers = servers
            .into_iter()
            .map(|server| (server, Arc::clone(&sender)))
            .collect();
        self.sync_with_senders(directory, servers, base_url, password)
            .await;
    }

    pub async fn sync_with_senders(
        &self,
        directory: &str,
        servers: Vec<(ClientServer, Arc<dyn McpMessageSender>)>,
        base_url: &str,
        password: &str,
    ) {
        let mut attached = self.attached.lock().await;
        let declared: HashSet<&str> = servers.iter().map(|(server, _)| server.name()).collect();
        let stale: Vec<(String, String)> = attached
            .keys()
            .filter(|key| key.0 == directory && !declared.contains(key.1.as_str()))
            .cloned()
            .collect();
        self.detach_entries(
            &mut attached,
            stale,
            "client MCP server no longer declared; detaching",
        )
        .await;
        for (server, sender) in servers {
            let key = (directory.to_string(), server.name().to_string());
            let target = Target {
                name: server.name().to_string(),
                directory: directory.to_string(),
                base_url: base_url.to_string(),
                password: password.to_string(),
            };
            if let Some(entry) = attached.remove(&key) {
                let same_sender =
                    !matches!(server, ClientServer::Acp(_)) || Arc::ptr_eq(&entry.sender, &sender);
                let unchanged = !entry.task.is_finished()
                    && entry.server == server
                    && entry.target.base_url == target.base_url
                    && entry.target.password == target.password
                    && same_sender;
                if unchanged {
                    attached.insert(key, entry);
                    continue;
                }
                self.stop(entry).await;
            }
            match self.spawn_pump(&target, &server, Arc::clone(&sender)).await {
                Ok(task) => {
                    tracing::info!(server = %server.name(), %directory, "client MCP server attached");
                    attached.insert(
                        key,
                        Attached {
                            server,
                            target,
                            sender,
                            task,
                        },
                    );
                }
                Err(error) => {
                    tracing::warn!(
                        server = %server.name(),
                        %directory,
                        %error,
                        "client MCP server attach failed; its tools stay unavailable"
                    );
                }
            }
        }
    }

    pub async fn detach_directory(&self, directory: &str) {
        let mut attached = self.attached.lock().await;
        let keys: Vec<(String, String)> = attached
            .keys()
            .filter(|key| key.0 == directory)
            .cloned()
            .collect();
        self.detach_entries(
            &mut attached,
            keys,
            "no sessions remain in the directory; detaching client MCP server",
        )
        .await;
    }

    async fn detach_entries(
        &self,
        attached: &mut HashMap<(String, String), Attached>,
        keys: Vec<(String, String)>,
        reason: &str,
    ) {
        for key in keys {
            if let Some(entry) = attached.remove(&key) {
                tracing::info!(name = %key.1, directory = %key.0, "{reason}");
                self.stop(entry).await;
            }
        }
    }

    pub fn notify(&self, notification: acp_schema::MessageMcpNotification) {
        self.routes.deliver(&notification);
    }

    /// Aborts a pump and waits for it to drop its socket and child. This orders
    /// the local teardown before the replacement connects, but the server sees
    /// the old socket's close asynchronously (abort sends no Close handshake),
    /// so a narrow window remains where its close handling races the new
    /// registration.
    async fn stop(&self, entry: Attached) {
        entry.task.abort();
        let _ = entry.task.await;
    }

    async fn spawn_pump(
        &self,
        target: &Target,
        server: &ClientServer,
        sender: Arc<dyn McpMessageSender>,
    ) -> anyhow::Result<JoinHandle<()>> {
        ws_endpoint(&target.base_url, &target.name, &target.directory)?;
        let socket = match connect_socket(target).await {
            Ok(socket) => Some(socket),
            Err(error) => {
                tracing::warn!(
                    server = %target.name,
                    %error,
                    "the first client MCP connect failed; retrying in the background"
                );
                None
            }
        };
        Ok(match server {
            ClientServer::Stdio(server) => {
                // The child is only spawned once a socket exists, so an
                // unreachable opencode never leaves it running with undrained
                // pipes; a broken command then fails inside the pump.
                let child = socket
                    .as_ref()
                    .map(|_| McpChild::spawn(server, &target.directory))
                    .transpose()
                    .map_err(|error| {
                        anyhow::anyhow!("spawning {}: {error}", server.command.display())
                    })?;
                tokio::spawn(pump_stdio(target.clone(), server.clone(), socket, child))
            }
            ClientServer::Http(server) => {
                tokio::spawn(pump_http(target.clone(), server.clone(), socket))
            }
            ClientServer::Acp(server) => {
                let (notifications, receiver) = tokio::sync::mpsc::unbounded_channel();
                let transport = AcpTransport {
                    sender,
                    routes: Arc::clone(&self.routes),
                    notifications,
                };
                tokio::spawn(pump_acp(
                    target.clone(),
                    server.clone(),
                    socket,
                    transport,
                    receiver,
                ))
            }
        })
    }
}

async fn connect_socket(target: &Target) -> anyhow::Result<Socket> {
    let url = ws_endpoint(&target.base_url, &target.name, &target.directory)?;
    let mut request = url
        .as_str()
        .into_client_request()
        .map_err(|error| anyhow::anyhow!("invalid client MCP request for {url}: {error}"))?;
    let credentials = base64::engine::general_purpose::STANDARD
        .encode(format!("{AUTH_USER}:{}", target.password));
    let authorization = HeaderValue::from_str(&format!("Basic {credentials}"))
        .expect("Basic credentials are always a valid header value");
    request.headers_mut().insert("Authorization", authorization);
    tokio::time::timeout(CONNECT_TIMEOUT, connect_async(request))
        .await
        .map_err(|_| {
            anyhow::anyhow!("client MCP websocket to {url} timed out after {CONNECT_TIMEOUT:?}")
        })?
        .map(|(socket, _response)| socket)
        .map_err(|error| anyhow::anyhow!("client MCP websocket to {url}: {error}"))
}

fn ws_endpoint(base_url: &str, name: &str, directory: &str) -> anyhow::Result<reqwest::Url> {
    let mut url = reqwest::Url::parse(base_url).map_err(|error| anyhow::anyhow!("{error}"))?;
    match url.scheme() {
        "http" => {
            url.set_scheme("ws")
                .map_err(|()| anyhow::anyhow!("could not rewrite {url} to ws"))?;
        }
        "https" => {
            anyhow::bail!(
                "https opencode servers are not supported for client MCP (no TLS client)"
            );
        }
        scheme => anyhow::bail!("unsupported opencode URL scheme `{scheme}`"),
    }
    let base_path = url.path().trim_end_matches('/').to_owned();
    url.set_path(&format!("{base_path}/api/experimental/client-mcp"));
    url.query_pairs_mut()
        .append_pair("name", name)
        .append_pair("location[directory]", directory);
    Ok(url)
}

struct ReconnectBudget(u32);

impl ReconnectBudget {
    async fn next(&mut self, target: &Target, initial: &mut Option<Socket>) -> Option<Socket> {
        if let Some(socket) = initial.take() {
            return Some(socket);
        }
        while self.0 > 0 {
            self.0 -= 1;
            tokio::time::sleep(RECONNECT_DELAY).await;
            match connect_socket(target).await {
                Ok(socket) => return Some(socket),
                Err(error) => tracing::warn!(
                    server = %target.name,
                    %error,
                    remaining = self.0,
                    "opening the client MCP socket failed; retrying"
                ),
            }
        }
        tracing::warn!(
            server = %target.name,
            "the client MCP socket did not come back; its tools stay withdrawn until the next session setup"
        );
        None
    }

    fn reset_if_healthy(&mut self, opened: tokio::time::Instant) {
        if opened.elapsed() >= HEALTHY_SOCKET {
            self.0 = RECONNECT_ATTEMPTS;
        }
    }
}

async fn pump_stdio(
    target: Target,
    server: StdioServer,
    mut socket: Option<Socket>,
    mut child: Option<McpChild>,
) {
    let mut budget = ReconnectBudget(RECONNECT_ATTEMPTS);
    loop {
        let Some(mut current) = budget.next(&target, &mut socket).await else {
            break;
        };
        if child.is_none() {
            child = match McpChild::spawn(&server, &target.directory) {
                Ok(fresh) => Some(fresh),
                Err(error) => {
                    tracing::warn!(
                        server = %target.name,
                        error = %error,
                        command = %server.command.display(),
                        "respawning the client MCP server failed"
                    );
                    break;
                }
            };
        }
        let mut current_child = child.take().expect("child is present");
        let opened = tokio::time::Instant::now();
        match stdio::pipe(&target.name, &mut current_child, &mut current).await {
            PipeEnd::Child => break,
            PipeEnd::Socket => budget.reset_if_healthy(opened),
        }
    }
}

async fn pump_http(target: Target, server: HttpServer, mut socket: Option<Socket>) {
    let mut budget = ReconnectBudget(RECONNECT_ATTEMPTS);
    loop {
        let Some(mut current) = budget.next(&target, &mut socket).await else {
            break;
        };
        let opened = tokio::time::Instant::now();
        let relay = Arc::new(HttpRelay::new(&server));
        http::relay(&target.name, relay, &mut current).await;
        budget.reset_if_healthy(opened);
    }
}

async fn pump_acp(
    target: Target,
    server: AcpServer,
    mut socket: Option<Socket>,
    transport: AcpTransport,
    mut notifications: tokio::sync::mpsc::UnboundedReceiver<acp_schema::MessageMcpNotification>,
) {
    let mut budget = ReconnectBudget(RECONNECT_ATTEMPTS);
    loop {
        let Some(mut current) = budget.next(&target, &mut socket).await else {
            break;
        };
        let opened = tokio::time::Instant::now();
        let relay = Arc::new(acp::AcpRelay::new(
            server.server_id.clone(),
            server.name.clone(),
            transport.clone(),
        ));
        let _ = acp::relay(&target.name, relay, &mut current, &mut notifications).await;
        budget.reset_if_healthy(opened);
    }
}

pub(crate) enum PipeEnd {
    Child,
    Socket,
}

type Exchange =
    Arc<dyn Fn(String) -> BoxFuture<'static, Result<Vec<String>, serde_json::Value>> + Send + Sync>;

type SocketFrame = Option<Result<Message, tokio_tungstenite::tungstenite::Error>>;

async fn handle_socket_frame<S>(
    name: &str,
    frame: SocketFrame,
    sink: &mut S,
) -> Option<PipeEnd>
where
    S: futures_util::Sink<Message> + Unpin,
{
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;

    match frame {
        Some(Ok(Message::Ping(payload))) => sink
            .send(Message::Pong(payload))
            .await
            .is_err()
            .then_some(PipeEnd::Socket),
        Some(Ok(Message::Close(frame))) => {
            let close = frame.map(|CloseFrame { code, reason }| (code, reason.as_str().to_owned()));
            tracing::info!(
                server = %name,
                ?close,
                "opencode closed the client MCP socket; its tools are withdrawn"
            );
            Some(PipeEnd::Socket)
        }
        Some(Ok(_)) => None,
        Some(Err(error)) => {
            tracing::warn!(server = %name, %error, "the client MCP socket failed");
            Some(PipeEnd::Socket)
        }
        None => Some(PipeEnd::Socket),
    }
}

async fn relay_socket(
    name: &str,
    request_label: &'static str,
    exchange: Exchange,
    socket: &mut Socket,
    mut notifications: Option<
        &mut tokio::sync::mpsc::UnboundedReceiver<acp_schema::MessageMcpNotification>,
    >,
) -> PipeEnd {
    use futures_util::{SinkExt, StreamExt};

    let (mut sink, mut stream) = socket.split();
    let (outbound, mut replies) = tokio::sync::mpsc::unbounded_channel::<String>();
    let mut in_flight = tokio::task::JoinSet::new();
    let end = loop {
        tokio::select! {
            frame = stream.next() => {
                match frame {
                    Some(Ok(Message::Text(text))) => {
                        let exchange = Arc::clone(&exchange);
                        let outbound = outbound.clone();
                        let name = name.to_owned();
                        in_flight.spawn(async move {
                            let id = serde_json::from_str::<serde_json::Value>(text.as_str())
                                .ok()
                                .and_then(|value| value.get("id").cloned());
                            match exchange(text.to_string()).await {
                                Ok(messages) => {
                                    for message in messages {
                                        if outbound.send(message).is_err() {
                                            return;
                                        }
                                    }
                                }
                                Err(error) => {
                                    tracing::warn!(server = %name, %error, "{request_label}");
                                    if let Some(id) = id {
                                        let failure = serde_json::json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "error": error,
                                        });
                                        let _ = outbound.send(failure.to_string());
                                    }
                                }
                            }
                        });
                    }
                    frame => {
                        if let Some(end) = handle_socket_frame(name, frame, &mut sink).await {
                            break end;
                        }
                    }
                }
            }
            Some(reply) = replies.recv() => {
                if sink.send(Message::text(reply)).await.is_err() {
                    break PipeEnd::Socket;
                }
            }
            Some(notification) = async {
                match notifications.as_deref_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                let mut message = serde_json::Map::new();
                message.insert("jsonrpc".to_owned(), serde_json::Value::String("2.0".to_owned()));
                message.insert("method".to_owned(), serde_json::Value::String(notification.method));
                if let Some(params) = notification.params {
                    message.insert("params".to_owned(), serde_json::Value::Object(params));
                }
                if sink.send(Message::text(serde_json::Value::Object(message).to_string())).await.is_err() {
                    break PipeEnd::Socket;
                }
            }
            Some(_) = in_flight.join_next(), if !in_flight.is_empty() => {}
        }
    };
    in_flight.abort_all();
    end
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitized_server_name_keeps_opencode_charset() {
        assert_eq!(sanitized_server_name("serena"), "serena");
        assert_eq!(sanitized_server_name("my_server-2"), "my_server-2");
    }

    #[test]
    fn sanitized_server_name_replaces_forbidden_characters() {
        assert_eq!(sanitized_server_name("foo.bar"), "foo-bar");
        assert_eq!(sanitized_server_name("my server"), "my-server");
        assert_eq!(sanitized_server_name("名称"), "--");
    }

    #[test]
    fn sanitized_server_name_falls_back_when_empty() {
        assert_eq!(sanitized_server_name(""), "mcp");
        assert_eq!(sanitized_server_name("!!!"), "---");
    }

    #[test]
    fn ws_endpoint_rewrites_the_scheme_and_appends_the_query() {
        let url = ws_endpoint("http://127.0.0.1:4096", "serena", "C:\\proj").unwrap();
        assert_eq!(url.scheme(), "ws");
        assert_eq!(url.path(), "/api/experimental/client-mcp");
        assert_eq!(url.host_str(), Some("127.0.0.1"));
        let query = url.query().unwrap();
        assert!(query.contains("name=serena"));
        assert!(query.contains("location%5Bdirectory%5D=C%3A%5Cproj"));
    }

    #[test]
    fn ws_endpoint_preserves_a_base_path() {
        let url = ws_endpoint("http://127.0.0.1:4096/prefix/", "s", "/tmp").unwrap();
        assert_eq!(url.path(), "/prefix/api/experimental/client-mcp");
    }

    #[test]
    fn ws_endpoint_rejects_https_and_unknown_schemes() {
        assert!(ws_endpoint("https://opencode.example.com", "s", "/tmp").is_err());
        assert!(ws_endpoint("ftp://127.0.0.1:4096", "s", "/tmp").is_err());
    }

    #[test]
    fn client_server_names_cover_every_transport() {
        let stdio = ClientServer::Stdio(StdioServer {
            name: "std".into(),
            command: PathBuf::from("x"),
            args: Vec::new(),
            env: Vec::new(),
        });
        let http = ClientServer::Http(HttpServer {
            name: "web".into(),
            url: "http://127.0.0.1:1/mcp".into(),
            headers: Vec::new(),
        });
        let acp = ClientServer::Acp(AcpServer {
            name: "local".into(),
            server_id: "srv:1".into(),
        });
        assert_eq!(stdio.name(), "std");
        assert_eq!(http.name(), "web");
        assert_eq!(acp.name(), "local");
    }
}
