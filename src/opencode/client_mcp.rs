//! MCP servers an ACP client declares in session setup, hosted over opencode's
//! experimental client MCP WebSocket (`GET /api/experimental/client-mcp`).
//!
//! While the socket is open, opencode exposes the server's tools to the
//! sessions of the requested location and withdraws them when it closes, so
//! the socket's lifetime doubles as the registration's lifetime: aborting the
//! pump task detaches, and the bridge process dying closes everything by
//! itself. The pump also reconnects a dropped socket with a fresh child for a
//! while, so tools survive an opencode restart or location reload inside one
//! window. HTTP, SSE and MCP-over-ACP (`McpServer::Http`/`Sse`/`Acp`)
//! declarations are not covered yet and are ignored.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use base64::Engine as _;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

use crate::opencode::api::AUTH_USER;

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// How long the pump keeps reopening a socket opencode dropped, so tools
/// survive a server restart or location reload inside one window. Every
/// attempt spends one unit of the budget, so a server that refuses
/// connections for a while is waited out instead of abandoned on the first
/// failure; a successful reconnection restores the budget.
const RECONNECT_ATTEMPTS: u32 = 10;
const RECONNECT_DELAY: Duration = Duration::from_secs(3);

/// How long a reopened socket must stay up before it restores the reconnect
/// budget, so an endpoint that accepts and immediately closes cannot respawn a
/// child forever.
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

/// The client MCP servers attached for this ACP connection, keyed by
/// (location directory, server name).
#[derive(Default)]
pub struct ClientMcpRegistry {
    attached: Mutex<HashMap<(String, String), Attached>>,
}

struct Attached {
    server: StdioServer,
    target: Target,
    task: JoinHandle<()>,
}

impl ClientMcpRegistry {
    /// Reconciles the directory's attached servers with `servers`: matching
    /// entries keep running, while ended, changed or re-addressed ones restart.
    pub async fn sync(
        &self,
        directory: &str,
        servers: Vec<StdioServer>,
        base_url: &str,
        password: &str,
    ) {
        let mut attached = self.attached.lock().await;
        let declared: HashSet<&str> = servers.iter().map(|s| s.name.as_str()).collect();
        let stale: Vec<(String, String)> = attached
            .keys()
            .filter(|key| key.0 == directory && !declared.contains(key.1.as_str()))
            .cloned()
            .collect();
        for key in stale {
            tracing::info!(name = %key.1, directory = %key.0, "client MCP server no longer declared; detaching");
            if let Some(entry) = attached.remove(&key) {
                stop(entry).await;
                tracing::debug!(name = %key.1, directory = %key.0, "client MCP server detached");
            }
        }
        for server in servers {
            let key = (directory.to_string(), server.name.clone());
            let target = Target {
                name: server.name.clone(),
                directory: directory.to_string(),
                base_url: base_url.to_string(),
                password: password.to_string(),
            };
            if let Some(entry) = attached.remove(&key) {
                let unchanged = !entry.task.is_finished()
                    && entry.server == server
                    && entry.target.base_url == target.base_url
                    && entry.target.password == target.password;
                if unchanged {
                    attached.insert(key, entry);
                    continue;
                }
                stop(entry).await;
            }
            match spawn_pump(&target, &server).await {
                Ok(task) => {
                    tracing::info!(server = %server.name, %directory, "client MCP server attached");
                    attached.insert(
                        key,
                        Attached {
                            server,
                            target,
                            task,
                        },
                    );
                }
                Err(error) => {
                    tracing::warn!(
                        server = %server.name,
                        %directory,
                        %error,
                        "client MCP server attach failed; its tools stay unavailable"
                    );
                }
            }
        }
    }
}

/// Aborts a pump and waits for it to drop its socket and child. This orders
/// the local teardown before the replacement connects, but the server sees the
/// old socket's close asynchronously (abort sends no Close handshake), so a
/// narrow window remains where its close handling races the new registration.
async fn stop(entry: Attached) {
    entry.task.abort();
    let _ = entry.task.await;
}

/// Connects the first client MCP socket and spawns `server`; the returned task
/// owns both, and aborting it is the whole detach sequence.
async fn spawn_pump(target: &Target, server: &StdioServer) -> anyhow::Result<JoinHandle<()>> {
    let socket = connect_socket(target).await?;
    let child = McpChild::spawn(server, &target.directory)
        .map_err(|error| anyhow::anyhow!("spawning {}: {error}", server.command.display()))?;
    Ok(tokio::spawn(pump(
        target.clone(),
        server.clone(),
        socket,
        child,
    )))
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

/// A spawned MCP server. On Windows the direct child can be a batch shim that
/// hosts the real server as a grandchild, so the whole process tree is put in
/// a job object that kills it when the handle drops. On Unix only the direct
/// child is killed; wrapper grandchildren (`npx`) rely on stdin EOF.
struct McpChild {
    child: Child,
    #[cfg(windows)]
    _job: Option<std::os::windows::io::OwnedHandle>,
}

impl McpChild {
    fn spawn(server: &StdioServer, directory: &str) -> std::io::Result<Self> {
        // The client may name a bare executable (`npx`): Windows resolves PATH
        // for `.exe` only, so find the shim itself first. `Command` runs
        // `.cmd`/`.bat` programs through cmd.exe with correct quoting by
        // itself (std ≥ 1.77), so the resolved path is spawned as-is —
        // wrapping it in `cmd /c` would break paths with spaces. The job object
        // below ends the real server when the shim's cmd.exe is killed, and
        // well-behaved servers also exit on stdin EOF.
        let has_separator = server.command.components().count() > 1;
        let command = if has_separator {
            server.command.clone()
        } else {
            which::which(&server.command).unwrap_or_else(|_| server.command.clone())
        };
        let mut cmd = Command::new(&command);
        cmd.args(&server.args)
            .current_dir(directory)
            .envs(server.env.iter().map(|(name, value)| (name, value)))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let child = cmd.spawn()?;
        #[cfg(windows)]
        let _job = match job_kill_on_close(&child) {
            Ok(job) => Some(job),
            Err(error) => {
                tracing::warn!(
                    server = %server.name,
                    %error,
                    "could not put the client MCP server in a kill-on-close job; it must exit on stdin EOF"
                );
                None
            }
        };
        Ok(Self {
            child,
            #[cfg(windows)]
            _job,
        })
    }
}

/// Puts `child` in a job that terminates the whole tree when the handle drops.
///
/// The assignment races a shim that launches its real server between
/// `Command::spawn` and this call: such a grandchild is only reaped through
/// stdin EOF. A fully race-free assignment needs `CREATE_SUSPENDED` or a
/// `PROC_THREAD_ATTRIBUTE_JOB_LIST`, which std's `Command` does not expose.
#[cfg(windows)]
fn job_kill_on_close(child: &Child) -> std::io::Result<std::os::windows::io::OwnedHandle> {
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
        SetInformationJobObject,
    };

    let Some(child_handle) = child.raw_handle() else {
        return Err(std::io::Error::other("the child process has no handle"));
    };
    unsafe {
        let raw = CreateJobObjectW(std::ptr::null(), std::ptr::null());
        if raw.is_null() {
            return Err(std::io::Error::last_os_error());
        }
        let job = OwnedHandle::from_raw_handle(raw);
        let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        if SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectExtendedLimitInformation,
            &limits as *const _ as *const core::ffi::c_void,
            std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
        ) == 0
        {
            return Err(std::io::Error::last_os_error());
        }
        if AssignProcessToJobObject(job.as_raw_handle(), child_handle) == 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(job)
    }
}

/// Bridges MCP JSON-RPC between opencode's WebSocket framing (one message per
/// text frame) and the child's stdio framing (one message per line). Both
/// sides speak plain JSON-RPC, so the proxy never parses the messages.
async fn pump(target: Target, server: StdioServer, mut socket: Socket, mut child: McpChild) {
    let mut reconnects_left = RECONNECT_ATTEMPTS;
    loop {
        let opened = tokio::time::Instant::now();
        let end = pipe(&target.name, &mut child, &mut socket).await;
        match end {
            PipeEnd::Child => break,
            PipeEnd::Socket => {}
        }
        // Only an epoch that stayed up counts as a healthy connection; an
        // endpoint that accepts and drops immediately must not respawn a child
        // forever, so it keeps spending the budget.
        if opened.elapsed() >= HEALTHY_SOCKET {
            reconnects_left = RECONNECT_ATTEMPTS;
        }
        // The socket dropped; reopen it, with a fresh child per MCP session,
        // until the budget runs out.
        let mut reopened = None;
        while reconnects_left > 0 {
            reconnects_left -= 1;
            tokio::time::sleep(RECONNECT_DELAY).await;
            match connect_socket(&target).await {
                Ok(reconnected) => {
                    reopened = Some(reconnected);
                    break;
                }
                Err(error) => {
                    tracing::warn!(
                        server = %target.name,
                        %error,
                        remaining = reconnects_left,
                        "reopening the client MCP socket failed; retrying"
                    );
                }
            }
        }
        let Some(reconnected) = reopened else {
            tracing::warn!(
                server = %target.name,
                "the client MCP socket did not come back; its tools stay withdrawn until the next session setup"
            );
            break;
        };
        socket = reconnected;
        child = match McpChild::spawn(&server, &target.directory) {
            Ok(fresh) => fresh,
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
}

enum PipeEnd {
    /// The child exited; a fresh one only helps through a full re-attach.
    Child,
    /// The socket dropped; the child is killed with it, and a reconnect reuses
    /// only its config, with a fresh MCP session.
    Socket,
}

/// Relays between one child and one socket until either side ends, then kills
/// the child so no detach path can leave it running.
async fn pipe(name: &str, child: &mut McpChild, socket: &mut Socket) -> PipeEnd {
    let mut stdin = child
        .child
        .stdin
        .take()
        .expect("stdio MCP child has stdin piped");
    let stdout = child
        .child
        .stdout
        .take()
        .expect("stdio MCP child has stdout piped");
    if let Some(stderr) = child.child.stderr.take() {
        let stderr_name = name.to_owned();
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                tracing::debug!(server = %stderr_name, "{line}");
            }
        });
    }
    let (mut sink, mut stream) = socket.split();
    // The stdin direction runs on its own task: opencode's request can fill the
    // stdin pipe while the child is still writing a large result, and writing
    // from the stdout loop would then stop draining stdout and deadlock both.
    let (outbound, mut queue) = tokio::sync::mpsc::unbounded_channel::<String>();
    let writer_name = name.to_owned();
    let writer = tokio::spawn(async move {
        while let Some(text) = queue.recv().await {
            let delivery = async {
                stdin.write_all(text.as_bytes()).await?;
                stdin.write_all(b"\n").await?;
                stdin.flush().await
            };
            if let Err(error) = delivery.await {
                tracing::warn!(server = %writer_name, %error, "writing to the client MCP server's stdin failed");
                break;
            }
        }
    });
    let mut stdout = BufReader::new(stdout).lines();
    let end = loop {
        tokio::select! {
            line = stdout.next_line() => match line {
                Ok(Some(line)) => {
                    if line.trim().is_empty() {
                        continue;
                    }
                    if sink.send(Message::text(line)).await.is_err() {
                        break PipeEnd::Socket;
                    }
                }
                Ok(None) => {
                    tracing::info!(server = %name, "client MCP server exited; opencode withdraws its tools");
                    break PipeEnd::Child;
                }
                Err(error) => {
                    tracing::warn!(server = %name, %error, "reading the client MCP server's stdout failed");
                    break PipeEnd::Child;
                }
            },
            frame = stream.next() => match frame {
                Some(Ok(Message::Text(text))) => {
                    if outbound.send(text.as_str().to_owned()).is_err() {
                        tracing::warn!(server = %name, "the child is gone; its tools are withdrawn");
                        break PipeEnd::Child;
                    }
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
        }
    };
    writer.abort();
    let _ = child.child.kill().await;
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
}
