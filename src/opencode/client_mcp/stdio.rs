//! Hosting a stdio MCP server for one client MCP WebSocket.

use std::process::Stdio;

use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Message};

use super::{PipeEnd, Socket, StdioServer};

/// A spawned MCP server. On Windows the direct child can be a batch shim that
/// hosts the real server as a grandchild, so the whole process tree is put in
/// a job object that kills it when the handle drops. On Unix the child leads
/// its own process group, so dropping it kills the wrapper's whole tree too.
pub(super) struct McpChild {
    child: Child,
    #[cfg(windows)]
    _job: Option<std::os::windows::io::OwnedHandle>,
    #[cfg(unix)]
    group: Option<i32>,
}

impl McpChild {
    pub(super) fn spawn(server: &StdioServer, directory: &str) -> std::io::Result<Self> {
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
        #[cfg(unix)]
        cmd.process_group(0);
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
        #[cfg(unix)]
        let group = child.id().map(|pid| pid as i32);
        Ok(Self {
            child,
            #[cfg(windows)]
            _job,
            #[cfg(unix)]
            group,
        })
    }
}

#[cfg(unix)]
impl Drop for McpChild {
    fn drop(&mut self) {
        if let Some(group) = self.group {
            // The child leads its own process group; kill the wrapper's whole
            // tree, matching the Windows job object. An already-empty group
            // just reports ESRCH.
            unsafe {
                libc::kill(-group, libc::SIGKILL);
            }
        }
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
pub(super) async fn pipe(name: &str, child: &mut McpChild, socket: &mut Socket) -> PipeEnd {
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
