//! MCP servers an ACP client declares in session setup, hosted over opencode's
//! experimental client MCP WebSocket (`GET /api/experimental/client-mcp`).
//!
//! While the socket is open, opencode exposes the server's tools to the
//! sessions of the requested location and withdraws them when it closes, so
//! the socket's lifetime doubles as the registration's lifetime: aborting the
//! pump task detaches, and the bridge process dying closes everything by
//! itself. The pump also reconnects a dropped socket for a while, so tools
//! survive an opencode restart or location reload inside one window.
//!
//! stdio servers are spawned and relayed byte-for-byte (`stdio`); remote HTTP
//! servers are spoken to as a Streamable HTTP client (`http`); servers the ACP
//! client hosts over the connection itself are spoken to with `mcp/message`
//! (`acp`). SSE (`McpServer::Sse`) declarations are not covered yet and are
//! ignored.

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

/// A stdio MCP server an ACP client declared in session setup.
#[derive(Clone, PartialEq, Eq)]
pub struct StdioServer {
    pub name: String,
    pub command: PathBuf,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
}

/// A remote (Streamable HTTP) MCP server an ACP client declared, including the
/// headers it wants sent with every request (tokens live there).
#[derive(Clone, PartialEq, Eq)]
pub struct HttpServer {
    pub name: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
}

/// An MCP server the ACP client hosts over the connection itself
/// (MCP-over-ACP); `server_id` is the client's opaque registration handle.
#[derive(Clone, PartialEq, Eq)]
pub struct AcpServer {
    pub name: String,
    pub server_id: String,
}

/// One declared MCP server, whichever transport hosts it.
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

/// Sends one MCP-over-ACP request to the client's provider and returns the
/// inner outcome; the error is an outer ACP binding failure.
pub trait McpMessageSender: Send + Sync {
    fn send(
        &self,
        request: acp_schema::MessageMcpRequest,
    ) -> BoxFuture<'static, Result<acp_schema::MessageMcpResponse, AcpError>>;

    /// Whether the ACP client knows this session as active on the connection.
    /// The binding forbids naming any other session.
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

/// Where a client MCP socket is opened: one server name at one location of one
/// opencode server. The coordinates are captured at attach time, so a
/// supervisor restart on a different port or password leaves the pump retrying
/// the old endpoint until its budget runs out; the next session setup
/// re-attaches with fresh coordinates.
#[derive(Clone)]
struct Target {
    name: String,
    directory: String,
    base_url: String,
    password: String,
}

/// Maps an active MCP-over-ACP request back to the pump that issued it. The
/// client's notifications name the logical request, so several attachments can
/// share one `serverId` without mixing their notifications up.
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

/// The ACP-connection pieces one ACP-hosted server's pump needs.
#[derive(Clone)]
pub(super) struct AcpTransport {
    pub(super) sender: Arc<dyn McpMessageSender>,
    pub(super) routes: Arc<NotificationRoutes>,
    pub(super) notifications:
        tokio::sync::mpsc::UnboundedSender<acp_schema::MessageMcpNotification>,
}

/// The client MCP servers attached for this ACP connection, keyed by
/// (location directory, server name).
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
    /// Reconciles the directory's attached servers with `servers`, using the
    /// same sender for every server: matching entries keep running, while
    /// ended, changed or re-addressed ones restart.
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

    /// Reconciles the directory's attached servers with `servers`, each paired
    /// with the sender of the session that declared it.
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
        for key in stale {
            tracing::info!(name = %key.1, directory = %key.0, "client MCP server no longer declared; detaching");
            if let Some(entry) = attached.remove(&key) {
                self.stop(entry).await;
                tracing::debug!(name = %key.1, directory = %key.0, "client MCP server detached");
            }
        }
        for (server, sender) in servers {
            let key = (directory.to_string(), server.name().to_string());
            let target = Target {
                name: server.name().to_string(),
                directory: directory.to_string(),
                base_url: base_url.to_string(),
                password: password.to_string(),
            };
            if let Some(entry) = attached.remove(&key) {
                let same_sender = !matches!(server, ClientServer::Acp(_))
                    || Arc::ptr_eq(&entry.sender, &sender);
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

    /// Detaches every server attached for `directory`.
    pub async fn detach_directory(&self, directory: &str) {
        let mut attached = self.attached.lock().await;
        let keys: Vec<(String, String)> = attached
            .keys()
            .filter(|key| key.0 == directory)
            .cloned()
            .collect();
        for key in keys {
            if let Some(entry) = attached.remove(&key) {
                tracing::info!(name = %key.1, directory = %key.0, "no sessions remain in the directory; detaching client MCP server");
                self.stop(entry).await;
            }
        }
    }

    /// Routes one provider-to-agent notification to the pump that issued the
    /// request it belongs to.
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

    /// Connects the first client MCP socket and starts hosting `server` behind
    /// it; the returned task owns everything, and aborting it detaches. A
    /// failed first connect is retried by the pump within the same budget as a
    /// dropped socket, so a briefly unreachable opencode does not leave the
    /// tools out until the next session setup.
    async fn spawn_pump(
        &self,
        target: &Target,
        server: &ClientServer,
        sender: Arc<dyn McpMessageSender>,
    ) -> anyhow::Result<JoinHandle<()>> {
        // A URL/scheme error can never succeed; fail it here instead of
        // retrying it like a transient connection failure.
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
                let child = match &socket {
                    Some(_) => {
                        Some(McpChild::spawn(server, &target.directory).map_err(|error| {
                            anyhow::anyhow!("spawning {}: {error}", server.command.display())
                        })?)
                    }
                    None => None,
                };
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

/// The client MCP WebSocket URL for one server of one location.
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

/// Keeps one stdio server and one socket paired, reopening the socket for as
/// long as the budget lasts. A missing socket (the first connect failed) is
/// opened the same way; a reconnect spawns a fresh child only once its socket
/// exists, so an orphaned child never waits or blocks on its pipes.
async fn pump_stdio(
    target: Target,
    server: StdioServer,
    mut socket: Option<Socket>,
    mut child: Option<McpChild>,
) {
    let mut reconnects_left = RECONNECT_ATTEMPTS;
    loop {
        if socket.is_none() {
            match reopen(&target, &mut reconnects_left).await {
                Some(opened) => socket = Some(opened),
                None => break,
            }
        }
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
        let mut current = socket.take().expect("socket is present");
        let mut current_child = child.take().expect("child is present");
        let opened = tokio::time::Instant::now();
        let end = stdio::pipe(&target.name, &mut current_child, &mut current).await;
        match end {
            PipeEnd::Child => break,
            PipeEnd::Socket => {}
        }
        if opened.elapsed() >= HEALTHY_SOCKET {
            reconnects_left = RECONNECT_ATTEMPTS;
        }
    }
}

/// Reopens the socket behind a remote HTTP server after it dropped; the remote
/// session starts over on the next initialize. A missing socket (the first
/// connect failed) is opened the same way.
async fn pump_http(target: Target, server: HttpServer, mut socket: Option<Socket>) {
    let mut reconnects_left = RECONNECT_ATTEMPTS;
    loop {
        if socket.is_none() {
            match reopen(&target, &mut reconnects_left).await {
                Some(opened) => socket = Some(opened),
                None => break,
            }
        }
        let mut current = socket.take().expect("socket is present");
        let opened = tokio::time::Instant::now();
        let relay = Arc::new(HttpRelay::new(&server));
        http::relay(&target.name, relay, &mut current).await;
        if opened.elapsed() >= HEALTHY_SOCKET {
            reconnects_left = RECONNECT_ATTEMPTS;
        }
    }
}

async fn reopen(target: &Target, reconnects_left: &mut u32) -> Option<Socket> {
    while *reconnects_left > 0 {
        *reconnects_left -= 1;
        tokio::time::sleep(RECONNECT_DELAY).await;
        match connect_socket(target).await {
            Ok(socket) => return Some(socket),
            Err(error) => {
                tracing::warn!(
                    server = %target.name,
                    %error,
                    remaining = *reconnects_left,
                    "opening the client MCP socket failed; retrying"
                );
            }
        }
    }
    tracing::warn!(
        server = %target.name,
        "the client MCP socket did not come back; its tools stay withdrawn until the next session setup"
    );
    None
}

/// Keeps one ACP-hosted server and one socket paired; the client's registrations
/// live on the ACP connection, so a reconnect only reopens the socket.
async fn pump_acp(
    target: Target,
    server: AcpServer,
    mut socket: Option<Socket>,
    transport: AcpTransport,
    mut notifications: tokio::sync::mpsc::UnboundedReceiver<acp_schema::MessageMcpNotification>,
) {
    let mut reconnects_left = RECONNECT_ATTEMPTS;
    loop {
        if socket.is_none() {
            match reopen(&target, &mut reconnects_left).await {
                Some(opened) => socket = Some(opened),
                None => break,
            }
        }
        let mut current = socket.take().expect("socket is present");
        let opened = tokio::time::Instant::now();
        let relay = Arc::new(acp::AcpRelay::new(
            server.server_id.clone(),
            server.name.clone(),
            transport.clone(),
        ));
        let _ = acp::relay(&target.name, relay, &mut current, &mut notifications).await;
        if opened.elapsed() >= HEALTHY_SOCKET {
            reconnects_left = RECONNECT_ATTEMPTS;
        }
    }
}

pub(crate) enum PipeEnd {
    /// The child exited; a fresh one only helps through a full re-attach.
    Child,
    /// The socket dropped; the child is killed with it, and a reconnect reuses
    /// only its config, with a fresh MCP session.
    Socket,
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
