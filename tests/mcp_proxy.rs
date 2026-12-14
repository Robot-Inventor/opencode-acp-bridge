//! End-to-end coverage of the client MCP proxy without a real opencode
//! server: a fake opencode speaks MCP over the WebSocket the registry opens,
//! and a fake stdio MCP server (this test binary re-executed with
//! `BRIDGE_FAKE_MCP_SERVER=1`) answers behind it.

use std::collections::{HashMap, HashSet};
use std::io::BufRead;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::ConnectionTo;
use agent_client_protocol::v1::schema as acp_schema;
use agent_client_protocol::{
    Agent, Client, Error as AcpError, ErrorCode, JsonRpcRequest, on_receive_notification,
};
use base64::Engine as _;
use futures_util::StreamExt;
use opencode_acp_bridge::acp::agent::{
    AgentService, AttachedSessions, EventStream, OpenCodeBackend, SessionList,
};
use opencode_acp_bridge::dto;
use opencode_acp_bridge::opencode::client_mcp::{
    AcpServer, ClientMcpRegistry, ClientServer, HttpServer, McpMessageSender, StdioServer,
};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::http::StatusCode;
use tokio_tungstenite::{WebSocketStream, accept_hdr_async};

const FAKE_ENV: &str = "BRIDGE_FAKE_MCP_SERVER";
const FAKE_PORT_ENV: &str = "BRIDGE_FAKE_MCP_PORT_FILE";
const SESSION_LIFETIME: Duration = Duration::from_secs(120);
const EVENT_DEADLINE: Duration = Duration::from_secs(15);
const PASSWORD: &str = "pw";

type Events = Arc<Mutex<Vec<(String, String)>>>;
type Socket = WebSocketStream<tokio::net::TcpStream>;

/// A real session directory: the bridge spawns the child with it as the
/// working directory, and the fake server checks the location it was opened
/// for.
fn session_directory(label: &str) -> String {
    let dir = std::env::temp_dir().join(format!(
        "bridge-mcp-location-{}-{label}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("session directory");
    dir.to_string_lossy().into_owned()
}

/// The fake stdio MCP server the registry spawns; only acts when re-executed
/// with the marker env var, so a plain `cargo test` run of this entry is a
/// no-op. While it runs it holds a loopback port that the tests can probe to
/// observe that a detach really ended the process.
#[test]
fn fake_mcp_stdio_entry() {
    if std::env::var(FAKE_ENV).as_deref() != Ok("1") {
        return;
    }
    let liveness = std::net::TcpListener::bind("127.0.0.1:0").ok();
    if let Some(listener) = &liveness
        && let (Ok(path), Ok(address)) = (std::env::var(FAKE_PORT_ENV), listener.local_addr())
    {
        let cwd = std::env::current_dir()
            .map(|dir| dir.display().to_string())
            .unwrap_or_default();
        let _ = std::fs::write(path, format!("{}\n{cwd}\n", address.port()));
    }
    let stdin = std::io::stdin().lock();
    for line in stdin.lines() {
        let Ok(line) = line else { break };
        let Ok(message) = serde_json::from_str::<serde_json::Value>(&line) else {
            continue;
        };
        let Some(id) = message.get("id").and_then(serde_json::Value::as_u64) else {
            continue;
        };
        let result = match message.get("method").and_then(serde_json::Value::as_str) {
            Some("initialize") => json!({
                "protocolVersion": message.pointer("/params/protocolVersion").cloned().unwrap_or(json!("")),
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "fake", "version": "0.0.0"},
            }),
            Some("tools/list") => json!({
                "tools": [{"name": "ping", "description": "Answers pong", "inputSchema": {"type": "object"}}]
            }),
            Some("tools/call") => json!({"content": [{"type": "text", "text": "pong"}]}),
            _ => json!({}),
        };
        println!("{}", json!({"jsonrpc": "2.0", "id": id, "result": result}));
    }
    // Stay alive past stdin EOF so a detach test cannot pass on EOF alone: the
    // bridge has to kill the process (on Windows, the job object kills the
    // tree behind a batch shim).
    std::thread::sleep(Duration::from_secs(60));
}

fn port_file(label: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "bridge-mcp-proxy-{}-{label}.port",
        std::process::id()
    ))
}

fn fake_stdio_server(name: &str, label: &str) -> ClientServer {
    let path = port_file(label);
    let _ = std::fs::remove_file(&path);
    ClientServer::Stdio(StdioServer {
        name: name.to_string(),
        command: std::env::current_exe().expect("the test binary exists"),
        args: vec![
            "fake_mcp_stdio_entry".into(),
            "--exact".into(),
            "--nocapture".into(),
        ],
        env: vec![
            (FAKE_ENV.to_string(), "1".to_string()),
            (FAKE_PORT_ENV.to_string(), path.display().to_string()),
        ],
    })
}

fn child_alive(port: u16) -> bool {
    std::net::TcpStream::connect_timeout(
        &std::net::SocketAddr::from(([127, 0, 0, 1], port)),
        Duration::from_millis(250),
    )
    .is_ok()
}

async fn wait_for_child_port(label: &str) -> u16 {
    let path = port_file(label);
    let deadline = tokio::time::Instant::now() + EVENT_DEADLINE;
    loop {
        if let Ok(text) = std::fs::read_to_string(&path)
            && let Some(port) = text
                .lines()
                .next()
                .and_then(|line| line.trim().parse::<u16>().ok())
        {
            return port;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("{label} never announced its liveness port at {path:?}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_child_cwd(label: &str) -> String {
    let path = port_file(label);
    let deadline = tokio::time::Instant::now() + EVENT_DEADLINE;
    loop {
        if let Ok(text) = std::fs::read_to_string(&path)
            && let Some(cwd) = text.lines().nth(1)
            && !cwd.is_empty()
        {
            return cwd.to_owned();
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("{label} never announced its working directory at {path:?}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_until_child_dead(name: &str, port: u16) {
    let deadline = tokio::time::Instant::now() + EVENT_DEADLINE;
    loop {
        if !child_alive(port) {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("{name} still serves port {port} after its detach");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn push(events: &Events, name: &str, event: &str) {
    events
        .lock()
        .expect("events lock")
        .push((name.to_string(), event.to_string()));
}

async fn wait_for(events: &Events, name: &str, event: &str, minimum: usize) {
    let deadline = tokio::time::Instant::now() + EVENT_DEADLINE;
    loop {
        let count = events
            .lock()
            .expect("events lock")
            .iter()
            .filter(|(n, e)| n == name && e == event)
            .count();
        if count >= minimum {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            let recorded = events.lock().expect("events lock").clone();
            panic!("{name} never reached {minimum} {event} events: {recorded:?}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn connect_count(events: &Events, name: &str) -> usize {
    event_count(events, name, "connect")
}

fn event_count(events: &Events, name: &str, event: &str) -> usize {
    events
        .lock()
        .expect("events lock")
        .iter()
        .filter(|(n, e)| n == name && e == event)
        .count()
}

fn acp_request_ids(events: &Events) -> Vec<String> {
    events
        .lock()
        .expect("events lock")
        .iter()
        .filter(|(name, _)| name == "acp")
        .filter_map(|(_, event)| event.strip_prefix("request-id:").map(str::to_owned))
        .collect()
}

/// Stands in for the ACP connection in tests that declare no acp servers.
struct NoAcpProvider;

impl McpMessageSender for NoAcpProvider {
    fn send(
        &self,
        _request: acp_schema::MessageMcpRequest,
    ) -> futures_util::future::BoxFuture<'static, Result<acp_schema::MessageMcpResponse, AcpError>>
    {
        Box::pin(async { unreachable!("no acp server was declared") })
    }

    fn knows_session(&self, _session: &str) -> bool {
        true
    }
}

fn no_acp() -> std::sync::Arc<dyn McpMessageSender> {
    std::sync::Arc::new(NoAcpProvider)
}

/// Minimal backend for exercising ACP session lifecycle against the client MCP
/// registry; it only creates session ids and exposes the fake opencode URL.
struct StubBackend {
    base_url: String,
    next_session: AtomicU64,
}

impl StubBackend {
    fn new(base_url: String) -> Arc<Self> {
        Arc::new(Self {
            base_url,
            next_session: AtomicU64::new(1),
        })
    }
}

type StubFuture<'a, T> = futures_util::future::BoxFuture<'a, anyhow::Result<T>>;

fn ok_future<T: Send + 'static>(value: T) -> StubFuture<'static, T> {
    Box::pin(async move { Ok(value) })
}

impl OpenCodeBackend for StubBackend {
    fn create_session(&self, _cwd: &str) -> StubFuture<'_, String> {
        let id = format!(
            "ses_stub_{}",
            self.next_session.fetch_add(1, Ordering::Relaxed)
        );
        Box::pin(async move { Ok(id) })
    }

    fn prompt(
        &self,
        _session_id: &str,
        _text: &str,
        _files: &[dto::PromptFile],
        _skills: &[String],
        _resume: Option<bool>,
    ) -> StubFuture<'_, Option<String>> {
        ok_future(None)
    }

    fn interrupt(&self, _session_id: &str) -> StubFuture<'_, ()> {
        ok_future(())
    }

    fn command(
        &self,
        _session_id: &str,
        _name: &str,
        _text: &str,
        _files: &[dto::PromptFile],
    ) -> StubFuture<'_, Option<String>> {
        ok_future(None)
    }

    fn compact(&self, _session_id: &str) -> StubFuture<'_, Option<String>> {
        ok_future(None)
    }

    fn messages(&self, _session_id: &str) -> StubFuture<'_, Vec<dto::MessageRecord>> {
        ok_future(Vec::new())
    }

    fn event_stream(&self, _session_id: &str) -> StubFuture<'_, EventStream> {
        Box::pin(async { Ok(Box::pin(futures_util::stream::empty()) as EventStream) })
    }

    fn event_stream_global(&self, _attached: AttachedSessions) -> StubFuture<'_, EventStream> {
        Box::pin(async { Ok(Box::pin(futures_util::stream::empty()) as EventStream) })
    }

    fn ensure_ready(&self) -> StubFuture<'_, ()> {
        ok_future(())
    }

    fn permission_reply(
        &self,
        _session_id: &str,
        _request_id: &str,
        _decision: dto::PermissionReply,
    ) -> StubFuture<'_, ()> {
        ok_future(())
    }

    fn form_reply(
        &self,
        _session_id: &str,
        _form_id: &str,
        _req: &dto::FormReplyRequest,
    ) -> StubFuture<'_, ()> {
        ok_future(())
    }

    fn form_cancel(
        &self,
        _session_id: &str,
        _form_id: &str,
        _message: Option<&str>,
    ) -> StubFuture<'_, ()> {
        ok_future(())
    }

    fn shell_output(
        &self,
        _shell_id: &str,
        _cwd: &str,
        _cursor: Option<u64>,
        _limit: Option<u64>,
    ) -> StubFuture<'_, opencode_acp_bridge::opencode::api::ShellOutput> {
        Box::pin(async { Err(anyhow::anyhow!("unused")) })
    }

    fn pending_jobs(&self, _session_id: &str) -> StubFuture<'_, Vec<dto::JobInfo>> {
        ok_future(Vec::new())
    }

    fn active_sessions(&self) -> StubFuture<'_, HashSet<String>> {
        ok_future(HashSet::new())
    }

    fn inbox_empty(&self, _session_id: &str) -> StubFuture<'_, bool> {
        ok_future(true)
    }

    fn cancel_session_inbox(
        &self,
        _session_id: &str,
        _local_inbox_id: Option<&str>,
    ) -> StubFuture<'_, ()> {
        ok_future(())
    }

    fn cancel_inbox_item(&self, _session_id: &str, _inbox_id: &str) -> StubFuture<'_, ()> {
        ok_future(())
    }

    fn cancel_job(&self, _job_id: &str) -> StubFuture<'_, ()> {
        ok_future(())
    }

    fn list_models(
        &self,
        _directory: &str,
    ) -> futures_util::future::BoxFuture<'_, Option<Vec<dto::ModelInfo>>> {
        Box::pin(async { Some(Vec::new()) })
    }

    fn default_model(
        &self,
        _directory: &str,
    ) -> futures_util::future::BoxFuture<'_, Option<dto::ModelInfo>> {
        Box::pin(async { None })
    }

    fn list_commands(
        &self,
        _directory: &str,
    ) -> futures_util::future::BoxFuture<'_, Option<Vec<serde_json::Value>>> {
        Box::pin(async { None })
    }

    fn argument_commands(
        &self,
        _directory: &str,
    ) -> futures_util::future::BoxFuture<'_, HashMap<String, bool>> {
        Box::pin(async { HashMap::new() })
    }

    fn list_skills(
        &self,
        _directory: &str,
    ) -> futures_util::future::BoxFuture<'_, Option<Vec<serde_json::Value>>> {
        Box::pin(async { None })
    }

    fn list_sessions(
        &self,
        _directory: Option<&str>,
        _cursor: Option<&str>,
    ) -> StubFuture<'_, SessionList> {
        ok_future((Vec::new(), None))
    }

    fn delete_session(&self, _session_id: &str) -> StubFuture<'_, ()> {
        ok_future(())
    }

    fn fork_session(
        &self,
        _session_id: &str,
        _boundary: Option<dto::ForkBoundary>,
    ) -> StubFuture<'_, dto::SessionInfo> {
        Box::pin(async { Err(anyhow::anyhow!("unused")) })
    }

    fn agents(&self, _directory: &str) -> StubFuture<'_, Vec<dto::AgentInfo>> {
        ok_future(Vec::new())
    }

    fn set_agent(&self, _session_id: &str, _agent: &str) -> StubFuture<'_, ()> {
        ok_future(())
    }

    fn put_instruction_entry(
        &self,
        _session_id: &str,
        _key: &str,
        _value: &str,
    ) -> StubFuture<'_, ()> {
        ok_future(())
    }

    fn view_terminal(&self, _session_id: &str, _message_id: &str) -> StubFuture<'_, ()> {
        ok_future(())
    }

    fn get_session(&self, session_id: &str) -> StubFuture<'_, dto::SessionInfo> {
        let path = format!("/session/{session_id}");
        Box::pin(async move {
            Err(anyhow::Error::new(
                opencode_acp_bridge::opencode::api::ApiError::Http {
                    status: 404,
                    method: "GET".to_string(),
                    path,
                    body: String::new(),
                },
            ))
        })
    }

    fn list_children(&self, _parent_id: &str) -> StubFuture<'_, Vec<dto::SessionInfo>> {
        ok_future(Vec::new())
    }

    fn set_model(&self, _session_id: &str, _model: &dto::ModelRef) -> StubFuture<'_, ()> {
        ok_future(())
    }

    fn connection_info(&self) -> Option<(String, String)> {
        Some((self.base_url.clone(), PASSWORD.to_string()))
    }
}

/// Plays the provider role for one ACP-hosted MCP server.
struct TestProvider {
    events: Events,
    registry: Arc<ClientMcpRegistry>,
}

impl McpMessageSender for TestProvider {
    fn send(
        &self,
        request: acp_schema::MessageMcpRequest,
    ) -> futures_util::future::BoxFuture<'static, Result<acp_schema::MessageMcpResponse, AcpError>>
    {
        let events = self.events.clone();
        let registry = Arc::clone(&self.registry);
        Box::pin(async move {
            push(&events, "acp", &format!("mcp:{}", request.method));
            push(
                &events,
                "acp",
                &format!("request-id:{}", request.request_id.0),
            );
            if let Some(session) = &request.session_id {
                push(&events, "acp", &format!("session:{}", session.0));
            }
            if let Some(session) = request
                .params
                .as_ref()
                .and_then(|params| params.get("_meta"))
                .and_then(|meta| meta.get("ai.opencode/sessionID"))
                .and_then(serde_json::Value::as_str)
            {
                push(&events, "acp", &format!("opencode-meta:{session}"));
            }
            if request.session_id.is_none() {
                push(&events, "acp", &format!("no-session:{}", request.method));
            }
            let result = match request.method.as_str() {
                "tools/list" => json!({"tools": [
                    {"name": "ping", "inputSchema": {"type": "object"}},
                    {"name": "fail", "inputSchema": {"type": "object"}},
                    {"name": "missing", "inputSchema": {"type": "object"}},
                ]}),
                "tools/call" => {
                    let tool = request
                        .params
                        .as_ref()
                        .and_then(|params| params.get("name"))
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or_default();
                    match tool {
                        "fail" => {
                            return Ok(acp_schema::MessageMcpResponse::error(
                                acp_schema::McpError::new(-32602, "unknown tool"),
                            ));
                        }
                        "missing" => {
                            return Err(AcpError::new(
                                ErrorCode::RESOURCE_NOT_FOUND,
                                "server registration unavailable",
                            ));
                        }
                        _ => {}
                    }
                    // A provider notification for the request in flight; the
                    // bridge must route it by the logical request id.
                    registry.notify(acp_schema::MessageMcpNotification::new(
                        request.server_id.0.to_string(),
                        request.request_id.clone(),
                        "notifications/progress",
                    ));
                    let protocol = request
                        .params
                        .as_ref()
                        .and_then(|params| params.get("_meta"))
                        .and_then(|meta| meta.get("io.modelcontextprotocol/protocolVersion"))
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or_default()
                        .to_owned();
                    push(&events, "acp", &format!("protocol:{protocol}"));
                    json!({"content": [{"type": "text", "text": "pong"}]})
                }
                _ => json!({}),
            };
            Ok(acp_schema::MessageMcpResponse::success(result))
        })
    }

    fn knows_session(&self, session: &str) -> bool {
        session == "ses_fake"
    }
}

/// A minimal Streamable HTTP MCP server: JSON-RPC in the POST body, JSON or
/// SSE back, an `Mcp-Session-Id` and the negotiated protocol version that
/// later requests must repeat, and the `x-api-key` header the declaration
/// carries. Tools named `explode`, `dropped`, `redirect`, `empty`, `mismatch`,
/// `garbage`, and `expire` exercise the failure paths; the redirect target
/// counts the requests it receives.
async fn serve_fake_http_mcp(
    events: Events,
    api_key: &str,
) -> (u16, Arc<std::sync::atomic::AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind the fake MCP server");
    let port = listener.local_addr().expect("bound listener").port();
    let target = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind the redirect target");
    let target_port = target.local_addr().expect("bound listener").port();
    let redirect_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    {
        let hits = Arc::clone(&redirect_hits);
        tokio::spawn(async move {
            while target.accept().await.is_ok() {
                hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        });
    }
    let api_key = api_key.to_string();
    let redirect_url = format!("http://127.0.0.1:{target_port}/elsewhere");
    let session = Arc::new(Mutex::new(SessionState {
        current: String::new(),
        next: 1,
    }));
    tokio::spawn(async move {
        while let Ok((mut stream, _addr)) = listener.accept().await {
            let events = events.clone();
            let api_key = api_key.clone();
            let redirect_url = redirect_url.clone();
            let session = Arc::clone(&session);
            tokio::spawn(async move {
                let Some(request) = read_http_request(&mut stream).await else {
                    return;
                };
                answer_mcp(
                    &mut stream,
                    request,
                    &events,
                    &api_key,
                    &redirect_url,
                    &session,
                )
                .await;
            });
        }
    });
    (port, redirect_hits)
}

/// The fake server's session bookkeeping: every initialize issues a fresh id,
/// and `expire` makes the old one unknown.
struct SessionState {
    current: String,
    next: u32,
}

struct HttpRequest {
    method: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl HttpRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }
}

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> Option<HttpRequest> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break position;
        }
    };
    let head = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
    let mut lines = head.lines();
    let method = lines.next()?.split_whitespace().next()?.to_owned();
    let headers: Vec<(String, String)> = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_owned()))
        .collect();
    let length: usize = headers
        .iter()
        .find(|(name, _)| name == "content-length")
        .and_then(|(_, value)| value.parse().ok())
        .unwrap_or(0);
    let mut body = buffer[header_end + 4..].to_vec();
    while body.len() < length {
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..read]);
    }
    Some(HttpRequest {
        method,
        headers,
        body,
    })
}

async fn respond_http(
    stream: &mut tokio::net::TcpStream,
    status: &str,
    content_type: Option<&str>,
    extra: &[(&str, &str)],
    body: &str,
) {
    let mut response = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    if let Some(content_type) = content_type {
        response.push_str(&format!("Content-Type: {content_type}\r\n"));
    }
    for (name, value) in extra {
        response.push_str(&format!("{name}: {value}\r\n"));
    }
    response.push_str("\r\n");
    response.push_str(body);
    let _ = stream.write_all(response.as_bytes()).await;
}

async fn answer_mcp(
    stream: &mut tokio::net::TcpStream,
    request: HttpRequest,
    events: &Events,
    api_key: &str,
    redirect_url: &str,
    session: &Mutex<SessionState>,
) {
    if request.method != "POST" {
        respond_http(stream, "405 Method Not Allowed", None, &[], "").await;
        return;
    }
    if request.header("x-api-key") != Some(api_key) {
        respond_http(stream, "401 Unauthorized", None, &[], "").await;
        return;
    }
    let Ok(message) = serde_json::from_slice::<serde_json::Value>(&request.body) else {
        respond_http(stream, "400 Bad Request", None, &[], "").await;
        return;
    };
    let method = message
        .get("method")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    let id = message
        .get("id")
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    if method == "initialize" {
        push(events, "http", "initialize");
        let resumed = request.header("mcp-session-id").is_some();
        push(
            events,
            "http",
            if resumed {
                "initialize-resumed"
            } else {
                "initialize-new-session"
            },
        );
        let issued = {
            let mut session = session.lock().expect("session lock");
            let issued = format!("fake-session-{}", session.next);
            session.next += 1;
            session.current = issued.clone();
            issued
        };
        let body = json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "protocolVersion": "2025-06-18",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "fake-http", "version": "0.0.0"},
            },
        })
        .to_string();
        respond_http(
            stream,
            "200 OK",
            Some("application/json"),
            &[("Mcp-Session-Id", &issued)],
            &body,
        )
        .await;
        return;
    }
    let current = session.lock().expect("session lock").current.clone();
    if request.header("mcp-session-id") != Some(current.as_str())
        || request.header("mcp-protocol-version") != Some("2025-06-18")
    {
        respond_http(stream, "404 Not Found", None, &[], "").await;
        return;
    }
    match method {
        "notifications/initialized" => {
            push(events, "http", "initialized");
            respond_http(stream, "202 Accepted", None, &[], "").await;
        }
        "tools/list" => {
            push(events, "http", "tools-list");
            let body = json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {"tools": [{"name": "ping", "description": "Answers pong", "inputSchema": {"type": "object"}}]},
            })
            .to_string();
            respond_http(stream, "200 OK", Some("application/json"), &[], &body).await;
        }
        "tools/call" => {
            let tool = message
                .pointer("/params/name")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            match tool {
                "explode" => {
                    push(events, "http", "explode");
                    respond_http(
                        stream,
                        "500 Internal Server Error",
                        Some("text/plain"),
                        &[],
                        "the tool failed",
                    )
                    .await;
                }
                "expire" => {
                    push(events, "http", "expire");
                    // Simulate a restart: the old session id is unknown from now on.
                    session.lock().expect("session lock").current = String::new();
                    respond_http(
                        stream,
                        "404 Not Found",
                        Some("text/plain"),
                        &[],
                        "session expired",
                    )
                    .await;
                }
                "dropped" => {
                    push(events, "http", "dropped");
                    let body = "event: message\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\"}\n\n";
                    respond_http(stream, "200 OK", Some("text/event-stream"), &[], body).await;
                }
                "redirect" => {
                    push(events, "http", "redirect");
                    respond_http(stream, "302 Found", None, &[("Location", redirect_url)], "")
                        .await;
                }
                "empty" => {
                    push(events, "http", "empty");
                    respond_http(stream, "200 OK", Some("application/json"), &[], "").await;
                }
                "mismatch" => {
                    push(events, "http", "mismatch");
                    let body = json!({"jsonrpc": "2.0", "id": 9999, "result": {}}).to_string();
                    respond_http(stream, "200 OK", Some("application/json"), &[], &body).await;
                }
                "garbage" => {
                    push(events, "http", "garbage");
                    respond_http(stream, "200 OK", Some("text/plain"), &[], "not json").await;
                }
                _ => {
                    push(events, "http", "tools-call");
                    let body = format!(
                        "event: message\ndata: {}\n\n",
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {"content": [{"type": "text", "text": "pong"}]},
                        })
                    );
                    respond_http(stream, "200 OK", Some("text/event-stream"), &[], &body).await;
                }
            }
        }
        _ => {
            let body = json!({"jsonrpc": "2.0", "id": id, "result": {}}).to_string();
            respond_http(stream, "200 OK", Some("application/json"), &[], &body).await;
        }
    }
}

/// Serves `GET /api/experimental/client-mcp` upgrades and plays opencode's
/// role on each accepted socket: a full MCP client handshake against whatever
/// answers behind the proxy, then it runs the requested script.
#[derive(Clone, Copy)]
enum Script {
    /// One successful `ping` call, then idle.
    Happy,
    /// Calls the remote must fail, expecting a JSON-RPC error for each.
    Failures,
    /// One successful call, one inner MCP error, then idle for notifications.
    Acp,
    /// A successful call, a session-expiry call, then a recovered call.
    HttpExpire,
}

struct FakeOpencode {
    port: u16,
    events: Events,
    closes: broadcast::Sender<()>,
    directory: String,
    script: Script,
    acceptor: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl FakeOpencode {
    /// Stops accepting connections, like an opencode server that went down.
    /// Stops accepting connections, like an opencode server that went down.
    async fn pause(&self) {
        let pending = self.acceptor.lock().expect("acceptor lock").take();
        if let Some(acceptor) = pending {
            acceptor.abort();
            let _ = acceptor.await;
        }
    }

    /// Brings the server back up on the same port.
    async fn resume(&self) {
        let running = self.acceptor.lock().expect("acceptor lock").is_some();
        if running {
            return;
        }
        let listener = retry_bind(self.port)
            .await
            .unwrap_or_else(|error| panic!("could not rebind the fake server: {error}"));
        let mut acceptor = self.acceptor.lock().expect("acceptor lock");
        if acceptor.is_none() {
            *acceptor = Some(spawn_acceptor(
                listener,
                self.events.clone(),
                self.closes.clone(),
                self.directory.clone(),
                self.port,
                self.script,
            ));
        }
    }
}

async fn serve_fake_opencode(
    events: Events,
    closes: broadcast::Sender<()>,
    directory: String,
    script: Script,
) -> FakeOpencode {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("bound listener").port();
    let acceptor = spawn_acceptor(
        listener,
        events.clone(),
        closes.clone(),
        directory.clone(),
        port,
        script,
    );
    FakeOpencode {
        port,
        events,
        closes,
        directory,
        script,
        acceptor: Mutex::new(Some(acceptor)),
    }
}

/// Rebinds a port the paused acceptor just released.
async fn retry_bind(port: u16) -> std::io::Result<TcpListener> {
    for _ in 0..20 {
        if let Ok(listener) = TcpListener::bind(("127.0.0.1", port)).await {
            return Ok(listener);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    TcpListener::bind(("127.0.0.1", port)).await
}

fn spawn_acceptor(
    listener: TcpListener,
    events: Events,
    closes: broadcast::Sender<()>,
    directory: String,
    port: u16,
    script: Script,
) -> tokio::task::JoinHandle<()> {
    #[allow(clippy::result_large_err)]
    tokio::spawn(async move {
        loop {
            let Ok((stream, _addr)) = listener.accept().await else {
                break;
            };
            let events = events.clone();
            let closes = closes.clone();
            let directory = directory.clone();
            tokio::spawn(async move {
                let name = Arc::new(Mutex::new(None::<String>));
                let Ok(ws) = accept_hdr_async(stream, {
                    let events = events.clone();
                    let name = name.clone();
                    move |request: &Request, response: Response| {
                        let expected = format!(
                            "Basic {}",
                            base64::engine::general_purpose::STANDARD
                                .encode(format!("opencode:{PASSWORD}"))
                        );
                        let authorized = request
                            .headers()
                            .get("Authorization")
                            .and_then(|value| value.to_str().ok())
                            == Some(expected.as_str());
                        let query = request.uri().query().unwrap_or_default();
                        let located = reqwest::Url::parse(&format!("http://fake/?{query}"))
                            .map(|url| {
                                url.query_pairs().any(|(key, value)| {
                                    key == "location[directory]" && value == directory
                                })
                            })
                            .unwrap_or(false);
                        let server = query
                            .split('&')
                            .find_map(|pair| pair.strip_prefix("name="))
                            .unwrap_or_default()
                            .to_string();
                        if !authorized || !located {
                            push(&events, &server, "connect-invalid");
                            return Err(Response::builder()
                                .status(StatusCode::BAD_REQUEST)
                                .body(Some("invalid client MCP request".to_owned()))
                                .expect("static error response"));
                        }
                        push(&events, &server, "connect");
                        push(&events, &server, &format!("connect-{port}"));
                        *name.lock().expect("name slot") = Some(server);
                        Ok(response)
                    }
                })
                .await
                else {
                    return;
                };
                let Some(name) = name.lock().expect("name slot").take() else {
                    return;
                };
                run_mcp_client(name, ws, events, closes, script).await;
            });
        }
    })
}

async fn run_mcp_client(
    name: String,
    mut ws: Socket,
    events: Events,
    closes: broadcast::Sender<()>,
    script: Script,
) {
    // Subscribe before reporting any progress so a close signalled right after
    // the handshake cannot be missed.
    let mut close_rx = closes.subscribe();
    let mut next_id = 1u64;
    let request = |id: u64, method: &str, params: serde_json::Value| json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});

    send(
        &mut ws,
        request(
            next_id,
            "initialize",
            json!({
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "fake-opencode", "version": "0"},
            }),
        ),
    )
    .await;
    match wait_for_result(&mut ws, next_id, &events, &name, "initialize").await {
        Some(result)
            if result
                .get("protocolVersion")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|v| !v.is_empty()) =>
        {
            push(&events, &name, "initialize-ok");
        }
        _ => return,
    }
    next_id += 1;

    send(
        &mut ws,
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
    )
    .await;
    send(&mut ws, request(next_id, "tools/list", json!({}))).await;
    match wait_for_result(&mut ws, next_id, &events, &name, "tools/list").await {
        Some(result)
            if result
                .pointer("/tools/0/name")
                .and_then(serde_json::Value::as_str)
                == Some("ping") =>
        {
            push(&events, &name, "tools-list-ok");
        }
        _ => return,
    }
    next_id += 1;

    match script {
        Script::Happy => {
            send(
                &mut ws,
                request(
                    next_id,
                    "tools/call",
                    json!({
                        "name": "ping",
                        "arguments": {},
                        "_meta": {"ai.opencode/sessionID": "ses_fake"},
                    }),
                ),
            )
            .await;
            match wait_for_result(&mut ws, next_id, &events, &name, "tools/call").await {
                Some(result)
                    if result
                        .pointer("/content/0/text")
                        .and_then(serde_json::Value::as_str)
                        == Some("pong") =>
                {
                    push(&events, &name, "call-ok");
                }
                _ => return,
            }
        }
        Script::Failures => {
            for (tool, event) in [
                ("explode", "http-error-ok"),
                ("dropped", "dropped-error-ok"),
                ("redirect", "redirect-error-ok"),
                ("empty", "empty-error-ok"),
                ("mismatch", "mismatch-error-ok"),
                ("garbage", "garbage-error-ok"),
            ] {
                send(
                    &mut ws,
                    request(
                        next_id,
                        "tools/call",
                        json!({"name": tool, "arguments": {}}),
                    ),
                )
                .await;
                let error_code = wait_for_reply(&mut ws, next_id, &events, &name, tool)
                    .await
                    .and_then(|reply| {
                        reply
                            .pointer("/error/code")
                            .and_then(serde_json::Value::as_i64)
                    });
                if error_code != Some(-32603) {
                    return;
                }
                push(&events, &name, event);
                next_id += 1;
            }
        }
        Script::Acp => {
            send(
                &mut ws,
                request(
                    next_id,
                    "tools/call",
                    json!({
                        "name": "ping",
                        "arguments": {},
                        "_meta": {"ai.opencode/sessionID": "ses_fake"},
                    }),
                ),
            )
            .await;
            match wait_for_result(&mut ws, next_id, &events, &name, "tools/call").await {
                Some(result)
                    if result
                        .pointer("/content/0/text")
                        .and_then(serde_json::Value::as_str)
                        == Some("pong") =>
                {
                    push(&events, &name, "call-ok");
                }
                _ => return,
            }
            next_id += 1;
            send(
                &mut ws,
                request(
                    next_id,
                    "tools/call",
                    json!({"name": "fail", "arguments": {}}),
                ),
            )
            .await;
            let code = wait_for_reply(&mut ws, next_id, &events, &name, "fail")
                .await
                .and_then(|reply| {
                    reply
                        .pointer("/error/code")
                        .and_then(serde_json::Value::as_i64)
                });
            if code != Some(-32602) {
                return;
            }
            push(&events, &name, "inner-error-ok");
            next_id += 1;
            send(
                &mut ws,
                request(
                    next_id,
                    "tools/call",
                    json!({"name": "missing", "arguments": {}}),
                ),
            )
            .await;
            let code = wait_for_reply(&mut ws, next_id, &events, &name, "missing")
                .await
                .and_then(|reply| {
                    reply
                        .pointer("/error/code")
                        .and_then(serde_json::Value::as_i64)
                });
            if code != Some(-32002) {
                return;
            }
            push(&events, &name, "outer-error-ok");
            next_id += 1;
            send(
                &mut ws,
                request(
                    next_id,
                    "tools/call",
                    json!({
                        "name": "ping",
                        "arguments": {},
                        "_meta": {"ai.opencode/sessionID": "ses_tui"},
                    }),
                ),
            )
            .await;
            match wait_for_result(&mut ws, next_id, &events, &name, "tui-call").await {
                Some(result)
                    if result
                        .pointer("/content/0/text")
                        .and_then(serde_json::Value::as_str)
                        == Some("pong") =>
                {
                    push(&events, &name, "tui-call-ok");
                }
                _ => return,
            }
        }
        Script::HttpExpire => {
            send(
                &mut ws,
                request(
                    next_id,
                    "tools/call",
                    json!({"name": "ping", "arguments": {}}),
                ),
            )
            .await;
            match wait_for_result(&mut ws, next_id, &events, &name, "tools/call").await {
                Some(result)
                    if result
                        .pointer("/content/0/text")
                        .and_then(serde_json::Value::as_str)
                        == Some("pong") =>
                {
                    push(&events, &name, "call-ok");
                }
                _ => return,
            }
            next_id += 1;
            send(
                &mut ws,
                request(
                    next_id,
                    "tools/call",
                    json!({"name": "expire", "arguments": {}}),
                ),
            )
            .await;
            let code = wait_for_reply(&mut ws, next_id, &events, &name, "expire")
                .await
                .and_then(|reply| {
                    reply
                        .pointer("/error/code")
                        .and_then(serde_json::Value::as_i64)
                });
            if code != Some(-32603) {
                return;
            }
            push(&events, &name, "expired-error-ok");
            next_id += 1;
            send(
                &mut ws,
                request(
                    next_id,
                    "tools/call",
                    json!({"name": "ping", "arguments": {}}),
                ),
            )
            .await;
            match wait_for_result(&mut ws, next_id, &events, &name, "recovered").await {
                Some(result)
                    if result
                        .pointer("/content/0/text")
                        .and_then(serde_json::Value::as_str)
                        == Some("pong") =>
                {
                    push(&events, &name, "recovered-call-ok");
                }
                _ => return,
            }
        }
    }

    loop {
        tokio::select! {
            _ = close_rx.recv() => {
                let _ = ws.close(None).await;
                push(&events, &name, "closed-by-opencode");
                break;
            }
            frame = ws.next() => match frame {
                Some(Ok(Message::Text(text))) => {
                    if let Ok(message) = serde_json::from_str::<serde_json::Value>(text.as_str())
                        && let Some(method) =
                            message.get("method").and_then(serde_json::Value::as_str)
                    {
                        push(&events, &name, &format!("notification:{method}"));
                    }
                }
                _ => {
                    push(&events, &name, "peer-closed");
                    break;
                }
            },
            _ = tokio::time::sleep(SESSION_LIFETIME) => {
                let _ = ws.close(None).await;
                push(&events, &name, "closed-by-opencode");
                break;
            }
        }
    }
}

async fn send(ws: &mut Socket, message: serde_json::Value) {
    use futures_util::SinkExt;
    let _ = ws.send(Message::text(message.to_string())).await;
}

/// Reads frames until the JSON-RPC reply for `id` arrives; non-JSON frames
/// (the re-executed test harness chats on stdout) and other ids are ignored.
async fn wait_for_result(
    ws: &mut Socket,
    id: u64,
    events: &Events,
    name: &str,
    stage: &str,
) -> Option<serde_json::Value> {
    wait_for_reply(ws, id, events, name, stage)
        .await?
        .get("result")
        .cloned()
}

async fn wait_for_reply(
    ws: &mut Socket,
    id: u64,
    events: &Events,
    name: &str,
    stage: &str,
) -> Option<serde_json::Value> {
    let deadline = tokio::time::Instant::now() + EVENT_DEADLINE;
    loop {
        let frame = match tokio::time::timeout_at(deadline, ws.next()).await {
            Ok(Some(Ok(Message::Text(text)))) => text,
            _ => {
                push(events, name, &format!("{stage}-no-result"));
                return None;
            }
        };
        let Ok(message) = serde_json::from_str::<serde_json::Value>(frame.as_str()) else {
            continue;
        };
        if message.get("id").and_then(serde_json::Value::as_u64) != Some(id) {
            // Notifications may arrive while a request is in flight.
            if let Some(method) = message.get("method").and_then(serde_json::Value::as_str) {
                push(events, name, &format!("notification:{method}"));
            }
            continue;
        }
        return Some(message);
    }
}

#[tokio::test]
async fn client_mcp_registry_relays_mcp_traffic_and_detaches_on_prune() {
    let events: Events = Arc::default();
    let (closes, _close_guard) = broadcast::channel::<()>(4);
    let directory = session_directory("relay");
    let server = serve_fake_opencode(
        events.clone(),
        closes.clone(),
        directory.clone(),
        Script::Happy,
    )
    .await;
    let registry = Arc::new(ClientMcpRegistry::default());
    let base_url = format!("http://127.0.0.1:{}", server.port);
    let server = fake_stdio_server("fake-one", "one");

    registry
        .sync(
            &directory,
            vec![server.clone()],
            &base_url,
            PASSWORD,
            no_acp(),
        )
        .await;
    wait_for(&events, "fake-one", "call-ok", 1).await;

    registry
        .sync(
            &directory,
            vec![server.clone()],
            &base_url,
            PASSWORD,
            no_acp(),
        )
        .await;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(
        connect_count(&events, "fake-one"),
        1,
        "equal config must not attach twice"
    );

    closes.send(()).expect("close signal has receivers");
    wait_for(&events, "fake-one", "closed-by-opencode", 1).await;
    wait_for(&events, "fake-one", "call-ok", 2).await;

    registry
        .sync(&directory, vec![server], &base_url, PASSWORD, no_acp())
        .await;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(
        connect_count(&events, "fake-one"),
        2,
        "a live attach must not attach twice"
    );

    let child_port = wait_for_child_port("one").await;
    assert!(
        child_alive(child_port),
        "the reconnected MCP server must be running"
    );
    let expected_cwd = std::fs::canonicalize(&directory).expect("canonical session directory");
    let child_cwd = std::fs::canonicalize(wait_for_child_cwd("one").await)
        .expect("canonical child working directory");
    assert_eq!(
        child_cwd, expected_cwd,
        "the child must run in the session directory"
    );

    let renamed = fake_stdio_server("fake-two", "two");
    registry
        .sync(&directory, vec![renamed], &base_url, PASSWORD, no_acp())
        .await;
    wait_for(&events, "fake-two", "call-ok", 1).await;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(
        connect_count(&events, "fake-one"),
        2,
        "pruned servers must not reconnect"
    );
    assert_eq!(connect_count(&events, "fake-two"), 1);
    wait_until_child_dead("fake-one", child_port).await;

    let last_port = wait_for_child_port("two").await;
    registry
        .sync(&directory, Vec::new(), &base_url, PASSWORD, no_acp())
        .await;
    wait_until_child_dead("fake-two", last_port).await;
    wait_for(&events, "fake-two", "peer-closed", 1).await;

    let _ = std::fs::remove_file(port_file("one"));
    let _ = std::fs::remove_file(port_file("two"));
    let _ = std::fs::remove_dir_all(&directory);
}

async fn acp_request<R: JsonRpcRequest>(
    cx: &ConnectionTo<Agent>,
    req: R,
) -> Result<R::Response, AcpError> {
    cx.send_request(req).block_task().await
}

fn declared_stdio_server(name: &str, label: &str) -> acp_schema::McpServer {
    let ClientServer::Stdio(stdio) = fake_stdio_server(name, label) else {
        unreachable!("fake_stdio_server returns a stdio server");
    };
    acp_schema::McpServer::Stdio(
        acp_schema::McpServerStdio::new(stdio.name, stdio.command)
            .args(stdio.args)
            .env(
                stdio
                    .env
                    .into_iter()
                    .map(|(name, value)| acp_schema::EnvVariable::new(name, value))
                    .collect(),
            ),
    )
}

#[tokio::test]
async fn acp_close_and_delete_release_client_mcp_when_the_directory_empties() {
    let events: Events = Arc::default();
    let (closes, _close_guard) = broadcast::channel::<()>(4);
    let directory = session_directory("acp-release");
    let fake = serve_fake_opencode(
        events.clone(),
        closes.clone(),
        directory.clone(),
        Script::Happy,
    )
    .await;
    let service = Arc::new(AgentService::new(StubBackend::new(format!(
        "http://127.0.0.1:{}",
        fake.port
    ))));
    let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
    let agent_task = tokio::spawn(async move {
        let _ = service.serve(agent_side).await;
    });
    let client_events = events.clone();
    let session_directory_for_client = directory.clone();
    let outcome: Result<(), AcpError> = Client
        .v1()
        .name("mcp-release-test")
        .on_receive_notification(
            async move |_notif: acp_schema::SessionNotification, _cx| Ok(()),
            on_receive_notification!(),
        )
        .connect_with(client_side, async move |cx| {
            acp_request(&cx, acp_schema::InitializeRequest::new(ProtocolVersion::V1)).await?;
            let declared = vec![declared_stdio_server("fake-one", "acp-release")];

            let first = acp_request(
                &cx,
                acp_schema::NewSessionRequest::new(session_directory_for_client.clone())
                    .mcp_servers(declared.clone()),
            )
            .await?
            .session_id;
            wait_for(&client_events, "fake-one", "call-ok", 1).await;
            let port = wait_for_child_port("acp-release").await;

            let second = acp_request(
                &cx,
                acp_schema::NewSessionRequest::new(session_directory_for_client.clone())
                    .mcp_servers(declared.clone()),
            )
            .await?
            .session_id;
            acp_request(&cx, acp_schema::CloseSessionRequest::new(first)).await?;
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert!(
                child_alive(port),
                "closing one of two sessions in the directory must keep its MCP server"
            );
            assert_eq!(
                event_count(&client_events, "fake-one", "peer-closed"),
                0,
                "the socket must stay open while another session uses the directory"
            );

            acp_request(&cx, acp_schema::CloseSessionRequest::new(second)).await?;
            wait_until_child_dead("fake-one", port).await;
            wait_for(&client_events, "fake-one", "peer-closed", 1).await;

            let _ = std::fs::remove_file(port_file("acp-release"));
            let third = acp_request(
                &cx,
                acp_schema::NewSessionRequest::new(session_directory_for_client.clone())
                    .mcp_servers(declared),
            )
            .await?
            .session_id;
            wait_for(&client_events, "fake-one", "call-ok", 2).await;
            let port = wait_for_child_port("acp-release").await;
            acp_request(&cx, acp_schema::DeleteSessionRequest::new(third)).await?;
            wait_until_child_dead("fake-one", port).await;
            wait_for(&client_events, "fake-one", "peer-closed", 2).await;

            let missing = acp_request(
                &cx,
                acp_schema::ResumeSessionRequest::new("ses_missing", session_directory_for_client)
                    .mcp_servers(vec![declared_stdio_server("fake-missing", "acp-missing")]),
            )
            .await
            .expect_err("missing session must stay a not-found error");
            assert_eq!(missing.code, ErrorCode::RESOURCE_NOT_FOUND);
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert_eq!(
                event_count(&client_events, "fake-missing", "connect"),
                0,
                "a failed session setup must not attach its declared MCP servers"
            );
            Ok::<(), AcpError>(())
        })
        .await;
    agent_task.abort();
    outcome.expect("client run ok");

    fake.pause().await;
    let _ = std::fs::remove_file(port_file("acp-release"));
    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test]
async fn acp_sessions_in_one_directory_merge_and_release_their_client_mcp() {
    let events: Events = Arc::default();
    let (closes, _close_guard) = broadcast::channel::<()>(4);
    let directory = session_directory("acp-union");
    let fake = serve_fake_opencode(
        events.clone(),
        closes.clone(),
        directory.clone(),
        Script::Happy,
    )
    .await;
    let service = Arc::new(AgentService::new(StubBackend::new(format!(
        "http://127.0.0.1:{}",
        fake.port
    ))));
    let (client_side, agent_side) = agent_client_protocol::Channel::duplex();
    let agent_task = tokio::spawn(async move {
        let _ = service.serve(agent_side).await;
    });
    let client_events = events.clone();
    let session_directory_for_client = directory.clone();
    let outcome: Result<(), AcpError> = Client
        .v1()
        .name("mcp-union-test")
        .on_receive_notification(
            async move |_notif: acp_schema::SessionNotification, _cx| Ok(()),
            on_receive_notification!(),
        )
        .connect_with(client_side, async move |cx| {
            acp_request(&cx, acp_schema::InitializeRequest::new(ProtocolVersion::V1)).await?;
            let declared_one = vec![declared_stdio_server("fake-one", "union-one")];
            let declared_two = vec![declared_stdio_server("fake-two", "union-two")];

            let first = acp_request(
                &cx,
                acp_schema::NewSessionRequest::new(session_directory_for_client.clone())
                    .mcp_servers(declared_one),
            )
            .await?
            .session_id;
            wait_for(&client_events, "fake-one", "call-ok", 1).await;
            let first_port = wait_for_child_port("union-one").await;

            let empty = acp_request(
                &cx,
                acp_schema::NewSessionRequest::new(session_directory_for_client.clone()),
            )
            .await?
            .session_id;
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert!(
                child_alive(first_port),
                "a session declaring no MCP servers must not detach another session's server"
            );

            let second = acp_request(
                &cx,
                acp_schema::NewSessionRequest::new(session_directory_for_client.clone())
                    .mcp_servers(declared_two),
            )
            .await?
            .session_id;
            wait_for(&client_events, "fake-two", "call-ok", 1).await;
            let second_port = wait_for_child_port("union-two").await;
            assert!(
                child_alive(first_port),
                "a session declaring another server must not detach the first session's server"
            );

            acp_request(&cx, acp_schema::CloseSessionRequest::new(first)).await?;
            wait_until_child_dead("fake-one", first_port).await;
            assert!(
                child_alive(second_port),
                "closing one session must keep the other session's server"
            );

            acp_request(&cx, acp_schema::CloseSessionRequest::new(empty)).await?;
            assert!(
                child_alive(second_port),
                "closing a session without declared servers must keep the server"
            );

            acp_request(&cx, acp_schema::CloseSessionRequest::new(second)).await?;
            wait_until_child_dead("fake-two", second_port).await;
            Ok::<(), AcpError>(())
        })
        .await;
    agent_task.abort();
    outcome.expect("client run ok");

    fake.pause().await;
    let _ = std::fs::remove_file(port_file("union-one"));
    let _ = std::fs::remove_file(port_file("union-two"));
    let _ = std::fs::remove_dir_all(&directory);
}

struct LabeledProvider {
    label: &'static str,
    events: Events,
}

impl McpMessageSender for LabeledProvider {
    fn send(
        &self,
        request: acp_schema::MessageMcpRequest,
    ) -> futures_util::future::BoxFuture<'static, Result<acp_schema::MessageMcpResponse, AcpError>>
    {
        let label = self.label;
        let events = self.events.clone();
        Box::pin(async move {
            push(&events, "provider", &format!("{label}:{}", request.method));
            let result = match request.method.as_str() {
                "tools/list" => json!({"tools": [
                    {"name": "ping", "inputSchema": {"type": "object"}},
                ]}),
                "tools/call" => json!({"content": [{"type": "text", "text": "pong"}]}),
                _ => json!({}),
            };
            Ok(acp_schema::MessageMcpResponse::success(result))
        })
    }

    fn knows_session(&self, _session: &str) -> bool {
        true
    }
}

#[tokio::test]
async fn client_mcp_routes_each_acp_server_through_its_own_sender() {
    let events: Events = Arc::default();
    let (closes, _close_guard) = broadcast::channel::<()>(4);
    let directory = session_directory("acp-per-server-sender");
    let opencode = serve_fake_opencode(
        events.clone(),
        closes.clone(),
        directory.clone(),
        Script::Happy,
    )
    .await;
    let registry = Arc::new(ClientMcpRegistry::default());
    let base_url = format!("http://127.0.0.1:{}", opencode.port);
    let first: Arc<dyn McpMessageSender> = Arc::new(LabeledProvider {
        label: "first",
        events: events.clone(),
    });
    let second: Arc<dyn McpMessageSender> = Arc::new(LabeledProvider {
        label: "second",
        events: events.clone(),
    });

    registry
        .sync_with_senders(
            &directory,
            vec![
                (
                    ClientServer::Acp(AcpServer {
                        name: "via-first".into(),
                        server_id: "srv-first".into(),
                    }),
                    first,
                ),
                (
                    ClientServer::Acp(AcpServer {
                        name: "via-second".into(),
                        server_id: "srv-second".into(),
                    }),
                    second,
                ),
            ],
            &base_url,
            PASSWORD,
        )
        .await;

    wait_for(&events, "via-first", "call-ok", 1).await;
    wait_for(&events, "via-second", "call-ok", 1).await;
    assert!(
        event_count(&events, "provider", "first:tools/call") >= 1,
        "the first server must use its declaring session's sender"
    );
    assert!(
        event_count(&events, "provider", "second:tools/call") >= 1,
        "the second server must use its declaring session's sender"
    );

    registry.detach_directory(&directory).await;
    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test]
async fn client_mcp_registry_detach_directory_releases_only_that_directory() {
    let events: Events = Arc::default();
    let (closes, _close_guard) = broadcast::channel::<()>(4);
    let first_directory = session_directory("detach-a");
    let second_directory = session_directory("detach-b");
    let first = serve_fake_opencode(
        events.clone(),
        closes.clone(),
        first_directory.clone(),
        Script::Happy,
    )
    .await;
    let second = serve_fake_opencode(
        events.clone(),
        closes.clone(),
        second_directory.clone(),
        Script::Happy,
    )
    .await;
    let registry = Arc::new(ClientMcpRegistry::default());
    let first_url = format!("http://127.0.0.1:{}", first.port);
    let second_url = format!("http://127.0.0.1:{}", second.port);

    registry
        .sync(
            &first_directory,
            vec![fake_stdio_server("fake-one", "detach-a")],
            &first_url,
            PASSWORD,
            no_acp(),
        )
        .await;
    registry
        .sync(
            &second_directory,
            vec![fake_stdio_server("fake-two", "detach-b")],
            &second_url,
            PASSWORD,
            no_acp(),
        )
        .await;
    wait_for(&events, "fake-one", "call-ok", 1).await;
    wait_for(&events, "fake-two", "call-ok", 1).await;
    let first_port = wait_for_child_port("detach-a").await;
    let second_port = wait_for_child_port("detach-b").await;

    registry.detach_directory(&first_directory).await;
    wait_until_child_dead("fake-one", first_port).await;
    wait_for(&events, "fake-one", "peer-closed", 1).await;
    assert!(
        child_alive(second_port),
        "another directory's server must stay attached"
    );
    assert_eq!(
        event_count(&events, "fake-two", "peer-closed"),
        0,
        "another directory's socket must stay open"
    );

    registry.detach_directory(&second_directory).await;
    wait_until_child_dead("fake-two", second_port).await;
    wait_for(&events, "fake-two", "peer-closed", 1).await;

    let _ = std::fs::remove_file(port_file("detach-a"));
    let _ = std::fs::remove_file(port_file("detach-b"));
    let _ = std::fs::remove_dir_all(&first_directory);
    let _ = std::fs::remove_dir_all(&second_directory);
}

#[tokio::test]
async fn client_mcp_pump_reconnects_across_a_server_outage() {
    let events: Events = Arc::default();
    let (closes, _close_guard) = broadcast::channel::<()>(4);
    let directory = session_directory("outage");
    let server = serve_fake_opencode(
        events.clone(),
        closes.clone(),
        directory.clone(),
        Script::Happy,
    )
    .await;
    let registry = Arc::new(ClientMcpRegistry::default());
    let base_url = format!("http://127.0.0.1:{}", server.port);
    let server_config = fake_stdio_server("fake-one", "outage");

    registry
        .sync(
            &directory,
            vec![server_config.clone()],
            &base_url,
            PASSWORD,
            no_acp(),
        )
        .await;
    wait_for(&events, "fake-one", "call-ok", 1).await;

    // The outage: the socket drops while nothing is listening, and the server
    // comes back after at least one refused reconnect attempt.
    server.pause().await;
    closes.send(()).expect("close signal has receivers");
    wait_for(&events, "fake-one", "closed-by-opencode", 1).await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    server.resume().await;

    wait_for(&events, "fake-one", "call-ok", 2).await;
    assert_eq!(connect_count(&events, "fake-one"), 2);

    let last_port = wait_for_child_port("outage").await;
    registry
        .sync(&directory, Vec::new(), &base_url, PASSWORD, no_acp())
        .await;
    wait_until_child_dead("fake-one", last_port).await;

    let _ = std::fs::remove_file(port_file("outage"));
    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test]
async fn client_mcp_reattaches_when_the_opencode_coordinates_change() {
    let events: Events = Arc::default();
    let (closes, _close_guard) = broadcast::channel::<()>(4);
    let directory = session_directory("moved");
    let first = serve_fake_opencode(
        events.clone(),
        closes.clone(),
        directory.clone(),
        Script::Happy,
    )
    .await;
    let second = serve_fake_opencode(
        events.clone(),
        closes.clone(),
        directory.clone(),
        Script::Happy,
    )
    .await;
    let registry = Arc::new(ClientMcpRegistry::default());
    let server = fake_stdio_server("fake-one", "moved");

    let first_url = format!("http://127.0.0.1:{}", first.port);
    registry
        .sync(
            &directory,
            vec![server.clone()],
            &first_url,
            PASSWORD,
            no_acp(),
        )
        .await;
    wait_for(&events, "fake-one", "call-ok", 1).await;

    // A session setup carrying fresh coordinates (a supervisor restart on
    // another port) must re-attach instead of keeping the stale pump.
    let second_url = format!("http://127.0.0.1:{}", second.port);
    registry
        .sync(&directory, vec![server], &second_url, PASSWORD, no_acp())
        .await;
    wait_for(&events, "fake-one", &format!("connect-{}", second.port), 1).await;
    wait_for(&events, "fake-one", "call-ok", 2).await;

    let port = wait_for_child_port("moved").await;
    registry
        .sync(&directory, Vec::new(), &second_url, PASSWORD, no_acp())
        .await;
    wait_until_child_dead("fake-one", port).await;

    let _ = std::fs::remove_file(port_file("moved"));
    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test]
async fn client_mcp_relays_http_servers_over_streamable_http() {
    let events: Events = Arc::default();
    let (closes, _close_guard) = broadcast::channel::<()>(4);
    let directory = session_directory("http");
    let opencode = serve_fake_opencode(
        events.clone(),
        closes.clone(),
        directory.clone(),
        Script::Happy,
    )
    .await;
    let (http_port, redirect_hits) = serve_fake_http_mcp(events.clone(), "secret").await;
    let registry = Arc::new(ClientMcpRegistry::default());
    let base_url = format!("http://127.0.0.1:{}", opencode.port);
    let server = ClientServer::Http(HttpServer {
        name: "web".into(),
        url: format!("http://127.0.0.1:{http_port}/mcp"),
        headers: vec![("x-api-key".into(), "secret".into())],
    });

    registry
        .sync(
            &directory,
            vec![server.clone()],
            &base_url,
            PASSWORD,
            no_acp(),
        )
        .await;
    wait_for(&events, "web", "call-ok", 1).await;

    registry
        .sync(
            &directory,
            vec![server.clone()],
            &base_url,
            PASSWORD,
            no_acp(),
        )
        .await;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(
        event_count(&events, "http", "initialize"),
        1,
        "equal config must not attach twice"
    );

    // A reopened socket starts a fresh remote HTTP session.
    closes.send(()).expect("close signal has receivers");
    wait_for(&events, "web", "closed-by-opencode", 1).await;
    wait_for(&events, "web", "call-ok", 2).await;
    assert_eq!(event_count(&events, "http", "initialize"), 2);
    assert_eq!(event_count(&events, "http", "initialize-new-session"), 2);
    assert_eq!(event_count(&events, "http", "initialize-resumed"), 0);

    registry
        .sync(&directory, Vec::new(), &base_url, PASSWORD, no_acp())
        .await;
    wait_for(&events, "web", "peer-closed", 1).await;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(
        event_count(&events, "http", "initialize"),
        2,
        "a pruned HTTP server must not reconnect"
    );
    assert_eq!(
        redirect_hits.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "redirects must not be followed"
    );

    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test]
async fn client_mcp_reports_http_failures_as_jsonrpc_errors() {
    let events: Events = Arc::default();
    let (closes, _close_guard) = broadcast::channel::<()>(4);
    let directory = session_directory("http-errors");
    let opencode = serve_fake_opencode(
        events.clone(),
        closes.clone(),
        directory.clone(),
        Script::Failures,
    )
    .await;
    let (http_port, redirect_hits) = serve_fake_http_mcp(events.clone(), "secret").await;
    let registry = Arc::new(ClientMcpRegistry::default());
    let base_url = format!("http://127.0.0.1:{}", opencode.port);
    let server = ClientServer::Http(HttpServer {
        name: "web".into(),
        url: format!("http://127.0.0.1:{http_port}/mcp"),
        headers: vec![("x-api-key".into(), "secret".into())],
    });

    registry
        .sync(&directory, vec![server], &base_url, PASSWORD, no_acp())
        .await;
    // A 500 reply, an SSE stream that ends without the answer, a redirect, an
    // empty body, a mismatched reply, and a non-JSON body must all reach
    // opencode as a -32603 error for the same id.
    wait_for(&events, "web", "http-error-ok", 1).await;
    wait_for(&events, "web", "dropped-error-ok", 1).await;
    wait_for(&events, "web", "redirect-error-ok", 1).await;
    wait_for(&events, "web", "empty-error-ok", 1).await;
    wait_for(&events, "web", "mismatch-error-ok", 1).await;
    wait_for(&events, "web", "garbage-error-ok", 1).await;
    assert_eq!(
        redirect_hits.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "redirects must not be followed"
    );

    registry
        .sync(&directory, Vec::new(), &base_url, PASSWORD, no_acp())
        .await;
    wait_for(&events, "web", "peer-closed", 1).await;

    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test]
async fn client_mcp_reinitializes_after_the_remote_forgets_the_session() {
    let events: Events = Arc::default();
    let (closes, _close_guard) = broadcast::channel::<()>(4);
    let directory = session_directory("http-expire");
    let opencode = serve_fake_opencode(
        events.clone(),
        closes.clone(),
        directory.clone(),
        Script::HttpExpire,
    )
    .await;
    let (http_port, _redirect_hits) = serve_fake_http_mcp(events.clone(), "secret").await;
    let registry = Arc::new(ClientMcpRegistry::default());
    let base_url = format!("http://127.0.0.1:{}", opencode.port);
    let server = ClientServer::Http(HttpServer {
        name: "web".into(),
        url: format!("http://127.0.0.1:{http_port}/mcp"),
        headers: vec![("x-api-key".into(), "secret".into())],
    });

    registry
        .sync(&directory, vec![server], &base_url, PASSWORD, no_acp())
        .await;
    wait_for(&events, "web", "call-ok", 1).await;
    // The remote forgot the session; the failing call reports an error and the
    // next one succeeds on a fresh session.
    wait_for(&events, "web", "expired-error-ok", 1).await;
    wait_for(&events, "web", "recovered-call-ok", 1).await;
    assert_eq!(
        event_count(&events, "http", "initialize"),
        2,
        "the session is re-initialized once"
    );
    assert_eq!(event_count(&events, "http", "initialize-new-session"), 2);

    registry
        .sync(&directory, Vec::new(), &base_url, PASSWORD, no_acp())
        .await;
    wait_for(&events, "web", "peer-closed", 1).await;

    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test]
async fn client_mcp_retries_the_first_connect() {
    let events: Events = Arc::default();
    let (closes, _close_guard) = broadcast::channel::<()>(4);
    let directory = session_directory("retry");
    let opencode = serve_fake_opencode(
        events.clone(),
        closes.clone(),
        directory.clone(),
        Script::Happy,
    )
    .await;
    let registry = Arc::new(ClientMcpRegistry::default());
    let base_url = format!("http://127.0.0.1:{}", opencode.port);
    let server = fake_stdio_server("fake-one", "retry");

    // Nothing is listening when the attach starts; the pump must retry until
    // the server comes back instead of giving up.
    opencode.pause().await;
    registry
        .sync(&directory, vec![server], &base_url, PASSWORD, no_acp())
        .await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        !port_file("retry").exists(),
        "no stdio child may run while the first connect is still pending"
    );
    opencode.resume().await;

    wait_for(&events, "fake-one", "call-ok", 1).await;
    let port = wait_for_child_port("retry").await;

    registry
        .sync(&directory, Vec::new(), &base_url, PASSWORD, no_acp())
        .await;
    wait_until_child_dead("fake-one", port).await;

    let _ = std::fs::remove_file(port_file("retry"));
    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test]
async fn client_mcp_relays_acp_servers_over_the_connection() {
    let events: Events = Arc::default();
    let (closes, _close_guard) = broadcast::channel::<()>(4);
    let directory = session_directory("acp");
    let opencode = serve_fake_opencode(
        events.clone(),
        closes.clone(),
        directory.clone(),
        Script::Acp,
    )
    .await;
    let registry = Arc::new(ClientMcpRegistry::default());
    let base_url = format!("http://127.0.0.1:{}", opencode.port);
    let server = ClientServer::Acp(AcpServer {
        name: "via-acp".into(),
        server_id: "project-tools:7a72".into(),
    });
    let provider: Arc<dyn McpMessageSender> = Arc::new(TestProvider {
        events: events.clone(),
        registry: Arc::clone(&registry),
    });

    registry
        .sync(&directory, vec![server], &base_url, PASSWORD, provider)
        .await;
    wait_for(&events, "via-acp", "call-ok", 1).await;
    wait_for(&events, "via-acp", "inner-error-ok", 1).await;
    wait_for(&events, "via-acp", "outer-error-ok", 1).await;
    wait_for(&events, "via-acp", "tui-call-ok", 1).await;
    // The provider sees the opencode session and the binding metadata, keeps
    // opencode's own metadata, and gets a fresh logical request id per call.
    wait_for(&events, "acp", "session:ses_fake", 1).await;
    wait_for(&events, "acp", "opencode-meta:ses_fake", 1).await;
    wait_for(&events, "acp", "protocol:2026-07-28", 1).await;
    wait_for(&events, "acp", "mcp:tools/list", 1).await;
    // A session the client never saw (the TUI's) is never named.
    wait_for(&events, "acp", "no-session:tools/call", 1).await;
    assert_eq!(
        event_count(&events, "acp", "session:ses_tui"),
        0,
        "the provider must not see a session the client never created"
    );
    let request_ids = acp_request_ids(&events);
    assert!(
        request_ids.len() >= 4,
        "each request needs its own logical id: {request_ids:?}"
    );
    let mut unique = request_ids.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), request_ids.len(), "logical ids repeat");

    // A provider notification given the in-flight request's logical id reaches
    // opencode as a WebSocket notification; one for an unknown request is
    // dropped.
    wait_for(&events, "via-acp", "notification:notifications/progress", 1).await;
    registry.notify(acp_schema::MessageMcpNotification::new(
        "project-tools:7a72",
        "acp-unknown",
        "notifications/cancelled",
    ));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        event_count(&events, "via-acp", "notification:notifications/cancelled"),
        0,
        "a notification for an unknown request must be dropped"
    );

    registry
        .sync(&directory, Vec::new(), &base_url, PASSWORD, no_acp())
        .await;
    wait_for(&events, "via-acp", "peer-closed", 1).await;

    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test]
async fn client_mcp_keeps_shared_acp_server_notifications_separate() {
    let events: Events = Arc::default();
    let (closes, _close_guard) = broadcast::channel::<()>(4);
    let first_directory = session_directory("acp-shared-a");
    let second_directory = session_directory("acp-shared-b");
    let first = serve_fake_opencode(
        events.clone(),
        closes.clone(),
        first_directory.clone(),
        Script::Acp,
    )
    .await;
    let second = serve_fake_opencode(
        events.clone(),
        closes.clone(),
        second_directory.clone(),
        Script::Acp,
    )
    .await;
    let registry = Arc::new(ClientMcpRegistry::default());
    let provider: Arc<dyn McpMessageSender> = Arc::new(TestProvider {
        events: events.clone(),
        registry: Arc::clone(&registry),
    });
    let first_url = format!("http://127.0.0.1:{}", first.port);
    let second_url = format!("http://127.0.0.1:{}", second.port);

    registry
        .sync(
            &first_directory,
            vec![ClientServer::Acp(AcpServer {
                name: "via-a".into(),
                server_id: "shared:1".into(),
            })],
            &first_url,
            PASSWORD,
            Arc::clone(&provider),
        )
        .await;
    registry
        .sync(
            &second_directory,
            vec![ClientServer::Acp(AcpServer {
                name: "via-b".into(),
                server_id: "shared:1".into(),
            })],
            &second_url,
            PASSWORD,
            provider,
        )
        .await;
    wait_for(&events, "via-a", "call-ok", 1).await;
    wait_for(&events, "via-b", "call-ok", 1).await;
    // One registration offered to two attachments: each notification reaches
    // only the attachment whose request it belongs to.
    wait_for(&events, "via-a", "notification:notifications/progress", 1).await;
    wait_for(&events, "via-b", "notification:notifications/progress", 1).await;
    wait_for(&events, "via-a", "tui-call-ok", 1).await;
    wait_for(&events, "via-b", "tui-call-ok", 1).await;
    // Both successful calls notify, and each notification reaches only its own
    // attachment.
    wait_for(&events, "via-a", "notification:notifications/progress", 2).await;
    wait_for(&events, "via-b", "notification:notifications/progress", 2).await;
    assert_eq!(
        event_count(&events, "via-a", "notification:notifications/progress"),
        2
    );
    assert_eq!(
        event_count(&events, "via-b", "notification:notifications/progress"),
        2
    );

    // Detaching one attachment leaves the other running.
    registry
        .sync(&first_directory, Vec::new(), &first_url, PASSWORD, no_acp())
        .await;
    wait_for(&events, "via-a", "peer-closed", 1).await;
    assert_eq!(event_count(&events, "via-b", "peer-closed"), 0);

    registry
        .sync(
            &second_directory,
            Vec::new(),
            &second_url,
            PASSWORD,
            no_acp(),
        )
        .await;
    wait_for(&events, "via-b", "peer-closed", 1).await;

    let _ = std::fs::remove_dir_all(&first_directory);
    let _ = std::fs::remove_dir_all(&second_directory);
}

#[cfg(windows)]
#[tokio::test]
async fn client_mcp_spawns_a_cmd_shim_from_a_path_with_spaces() {
    let events: Events = Arc::default();
    let (closes, _close_guard) = broadcast::channel::<()>(4);
    let directory = session_directory("shim");
    let server = serve_fake_opencode(
        events.clone(),
        closes.clone(),
        directory.clone(),
        Script::Happy,
    )
    .await;
    let registry = Arc::new(ClientMcpRegistry::default());
    let base_url = format!("http://127.0.0.1:{}", server.port);

    // `which` resolves npx-style shims to a `.cmd` under "C:\Program Files\…";
    // spawn that exact shape.
    let dir = std::env::temp_dir().join(format!("bridge mcp shim {}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("shim directory");
    let shim = dir.join("fake server.cmd");
    let exe = std::env::current_exe().expect("the test binary exists");
    std::fs::write(
        &shim,
        format!(
            "@echo off\r\n\"{}\" fake_mcp_stdio_entry --exact --nocapture\r\n",
            exe.display()
        ),
    )
    .expect("write the shim");

    let path = port_file("shim");
    let _ = std::fs::remove_file(&path);
    let config = ClientServer::Stdio(StdioServer {
        name: "shim-one".to_string(),
        command: shim,
        args: Vec::new(),
        env: vec![
            (FAKE_ENV.to_string(), "1".to_string()),
            (FAKE_PORT_ENV.to_string(), path.display().to_string()),
        ],
    });

    registry
        .sync(&directory, vec![config], &base_url, PASSWORD, no_acp())
        .await;
    wait_for(&events, "shim-one", "call-ok", 1).await;
    let port = wait_for_child_port("shim").await;

    registry
        .sync(&directory, Vec::new(), &base_url, PASSWORD, no_acp())
        .await;
    wait_until_child_dead("shim-one", port).await;

    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_dir_all(&directory);
}
