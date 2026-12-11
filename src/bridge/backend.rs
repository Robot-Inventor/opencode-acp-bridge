//! [`HttpBackend`] — the `acp::agent::OpenCodeBackend` implementation over
//! the opencode HTTP API. Every call routes through the connection
//! [`Supervisor`](super::supervisor::Supervisor): a connect-level failure
//! triggers re-probe (+ auto-start when allowed) and ONE retry, gated on
//! `reqwest::Error::is_connect` — the request never reached the server, so
//! nothing (notably a prompt) can be double-delivered.
//!
//! Retries of turn submissions are handled at the ACP boundary so the
//! replacement event stream is ready before the prompt is posted.

use std::future::Future;
use std::sync::Arc;

use crate::acp::agent::{AttachedSessions, BoxFuture, EventStream, OpenCodeBackend, SessionList};
use crate::bridge::args::ConnectMode;
use crate::bridge::supervisor::Supervisor;
use crate::dto::{Location, SessionCreateRequest};
use crate::opencode::api::{ApiError, OpencodeClient};

pub struct HttpBackend {
    conn: Arc<Supervisor>,
}

impl HttpBackend {
    pub fn for_mode(mode: ConnectMode) -> Self {
        Self {
            conn: Arc::new(Supervisor::new(mode)),
        }
    }

    pub fn new(client: OpencodeClient) -> Self {
        Self {
            conn: Arc::new(Supervisor::pinned(client)),
        }
    }

    pub fn client(&self) -> Option<OpencodeClient> {
        self.conn.client()
    }

    async fn call_once<T, Fut: Future<Output = Result<T, anyhow::Error>>>(
        &self,
        op: impl FnOnce(OpencodeClient) -> Fut,
    ) -> Result<T, anyhow::Error> {
        if self.conn.client().is_none() {
            self.conn.ensure_ready().await?;
        }
        op(self.conn.client().expect("OpenCode connection is ready")).await
    }

    async fn call<T, F, Fut>(&self, op: F) -> Result<T, anyhow::Error>
    where
        F: Fn(OpencodeClient) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T, anyhow::Error>> + Send + 'static,
        T: Send,
    {
        if self.conn.client().is_none() {
            self.conn.ensure_ready().await?;
        }
        let client = self
            .conn
            .client()
            .expect("ensure_ready success established a connection");
        match op(client).await {
            Err(e) if is_connect_failure(&e) => {
                if let Err(supervisor_err) = self.conn.ensure_ready().await {
                    return Err(anyhow::anyhow!(
                        "opencode server unreachable ({e}); {}",
                        supervisor_err
                    ));
                }
                let client = self
                    .conn
                    .client()
                    .expect("ensure_ready success established a connection");
                op(client).await
            }
            other => other,
        }
    }
}

fn is_connect_failure(err: &anyhow::Error) -> bool {
    matches!(
        err.downcast_ref::<ApiError>(),
        Some(ApiError::Transport { source, .. }) if source.is_connect()
    )
}

impl OpenCodeBackend for HttpBackend {
    fn turn_backend(&self) -> Option<Arc<dyn OpenCodeBackend>> {
        Some(Arc::new(Self::new(self.client()?)))
    }

    fn recover_turn(&self, error: &anyhow::Error) -> BoxFuture<'_, Result<bool, anyhow::Error>> {
        let reconnect = is_connect_failure(error);
        Box::pin(async move {
            if reconnect {
                self.conn.ensure_ready().await?;
            }
            Ok(reconnect)
        })
    }
    fn ensure_ready(&self) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        let conn = Arc::clone(&self.conn);
        Box::pin(async move { conn.ensure_ready().await.map_err(anyhow::Error::from) })
    }

    fn create_session(&self, cwd: &str) -> BoxFuture<'_, Result<String, anyhow::Error>> {
        let cwd = cwd.to_string();
        // The trait ties the future's lifetime to &self; the operation
        // closure re-clones its captures per call so it stays `Fn` (the
        // recovery path invokes it twice).
        Box::pin(self.call(move |client| {
            let cwd = cwd.clone();
            async move {
                let req = SessionCreateRequest {
                    id: None,
                    title: None,
                    agent: None,
                    model: None,
                    location: Location { directory: cwd },
                    metadata: None,
                };
                Ok(client.create_session(&req).await?.id)
            }
        }))
    }

    fn prompt(
        &self,
        session_id: &str,
        text: &str,
        files: &[crate::dto::PromptFile],
        skills: &[String],
        resume: Option<bool>,
    ) -> BoxFuture<'_, Result<Option<String>, anyhow::Error>> {
        let session_id = session_id.to_string();
        let text = text.to_string();
        let files = files.to_vec();
        let skills = skills.to_vec();
        Box::pin(self.call_once(move |client| {
            let session_id = session_id.clone();
            let text = text.clone();
            let files = files.clone();
            let skills = skills.clone();
            async move {
                let req = crate::dto::PromptRequest {
                    text,
                    files: (!files.is_empty()).then_some(files),
                    agents: None,
                    // Skill attachment = `{id}` (the wire's only REQUIRED key —
                    // `name`/`text`/`mention` are optional echo metadata).
                    skills: (!skills.is_empty()).then(|| {
                        skills
                            .iter()
                            .map(|id| serde_json::json!({ "id": id }))
                            .collect::<Vec<_>>()
                    }),
                    metadata: None,
                    resume,
                };
                let inbox = client.prompt(&session_id, &req).await?;
                Ok((!inbox.id.is_empty()).then_some(inbox.id))
            }
        }))
    }

    fn interrupt(&self, session_id: &str) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        let session_id = session_id.to_string();
        Box::pin(self.call(move |client| {
            let session_id = session_id.clone();
            async move {
                client.interrupt(&session_id).await?;
                Ok(())
            }
        }))
    }

    fn command(
        &self,
        session_id: &str,
        name: &str,
        text: &str,
        files: &[crate::dto::PromptFile],
    ) -> BoxFuture<'_, Result<Option<String>, anyhow::Error>> {
        let session_id = session_id.to_string();
        let name = name.to_string();
        let text = text.to_string();
        let files = files.to_vec();
        Box::pin(self.call_once(move |client| {
            let session_id = session_id.clone();
            let name = name.clone();
            let text = text.clone();
            let files = files.clone();
            async move {
                let req = crate::opencode::api::CommandRequest {
                    name,
                    text,
                    files: (!files.is_empty()).then(|| {
                        files
                            .iter()
                            .map(|f| serde_json::to_value(f).unwrap_or_default())
                            .collect::<Vec<_>>()
                    }),
                    agents: None,
                    skills: None,
                    delivery: Some("steer".to_string()),
                };
                let inbox = client.command(&session_id, &req).await?;
                Ok((!inbox.id.is_empty()).then_some(inbox.id))
            }
        }))
    }

    fn compact(&self, session_id: &str) -> BoxFuture<'_, Result<Option<String>, anyhow::Error>> {
        let session_id = session_id.to_string();
        Box::pin(self.call_once(move |client| {
            let session_id = session_id.clone();
            async move {
                let inbox = client.compact(&session_id).await?;
                Ok((!inbox.id.is_empty()).then_some(inbox.id))
            }
        }))
    }

    fn messages(
        &self,
        session_id: &str,
    ) -> BoxFuture<'_, Result<Vec<crate::dto::MessageRecord>, anyhow::Error>> {
        let session_id = session_id.to_string();
        Box::pin(self.call(move |client| {
            let session_id = session_id.clone();
            async move { Ok(client.messages(&session_id, None).await?.data) }
        }))
    }

    fn cursor_messages(
        &self,
        session_id: &str,
        full_history: bool,
    ) -> BoxFuture<'_, Result<Vec<crate::dto::MessageRecord>, anyhow::Error>> {
        let session_id = session_id.to_string();
        Box::pin(self.call(move |client| {
            let session_id = session_id.clone();
            async move { client.cursor_messages(&session_id, full_history).await }
        }))
    }

    fn event_stream(&self, session_id: &str) -> BoxFuture<'_, Result<EventStream, anyhow::Error>> {
        let session_id = session_id.to_owned();
        Box::pin(self.call_once(move |client| async move {
            Ok(crate::opencode::sse::event_stream(client, session_id).await?)
        }))
    }

    fn event_stream_global(
        &self,
        attached: AttachedSessions,
    ) -> BoxFuture<'_, Result<EventStream, anyhow::Error>> {
        let conn = Arc::clone(&self.conn);
        Box::pin(async move {
            let client = conn
                .client()
                .ok_or_else(|| anyhow::anyhow!("OpenCode is not initialized"))?;
            Ok(crate::opencode::sse::event_stream_with(
                client,
                attached,
                move || conn.client().expect("OpenCode connection was initialized"),
                false,
            )
            .await?)
        })
    }

    fn permission_reply(
        &self,
        session_id: &str,
        request_id: &str,
        decision: crate::dto::PermissionReply,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        let session_id = session_id.to_string();
        let request_id = request_id.to_string();
        Box::pin(self.call(move |client| {
            let session_id = session_id.clone();
            let request_id = request_id.clone();
            let decision = decision.clone();
            async move {
                let req = crate::dto::PermissionReplyRequest {
                    decision,
                    message: None,
                };
                client
                    .permission_reply(&session_id, &request_id, &req)
                    .await?;
                Ok(())
            }
        }))
    }

    fn form_reply(
        &self,
        session_id: &str,
        form_id: &str,
        req: &crate::dto::FormReplyRequest,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        let session_id = session_id.to_string();
        let form_id = form_id.to_string();
        let answer = req.answer.clone();
        Box::pin(self.call(move |client| {
            let session_id = session_id.clone();
            let form_id = form_id.clone();
            let answer = answer.clone();
            async move {
                let req = crate::dto::FormReplyRequest { answer };
                client.form_reply(&session_id, &form_id, &req).await?;
                Ok(())
            }
        }))
    }

    fn form_cancel(
        &self,
        session_id: &str,
        form_id: &str,
        message: Option<&str>,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        let session_id = session_id.to_string();
        let form_id = form_id.to_string();
        let message = message.map(str::to_string);
        Box::pin(self.call(move |client| {
            let session_id = session_id.clone();
            let form_id = form_id.clone();
            let message = message.clone();
            async move {
                client
                    .form_cancel(&session_id, &form_id, message.as_deref())
                    .await?;
                Ok(())
            }
        }))
    }

    fn pending_jobs(
        &self,
        session_id: &str,
    ) -> BoxFuture<'_, Result<Vec<crate::dto::JobInfo>, anyhow::Error>> {
        let session_id = session_id.to_string();
        Box::pin(self.call(move |client| {
            let session_id = session_id.clone();
            async move { Ok(client.pending_jobs(&session_id).await?) }
        }))
    }

    fn active_sessions(
        &self,
    ) -> BoxFuture<'_, Result<std::collections::HashSet<String>, anyhow::Error>> {
        Box::pin(self.call(|client| async move { Ok(client.active_sessions().await?) }))
    }

    fn has_pending_permissions(
        &self,
        session_id: &str,
    ) -> BoxFuture<'_, Result<bool, anyhow::Error>> {
        let session_id = session_id.to_string();
        Box::pin(self.call(move |client| {
            let session_id = session_id.clone();
            async move { Ok(!client.list_permissions(&session_id).await?.is_empty()) }
        }))
    }

    fn inbox_empty(&self, session_id: &str) -> BoxFuture<'_, Result<bool, anyhow::Error>> {
        let session_id = session_id.to_string();
        Box::pin(self.call(move |client| {
            let session_id = session_id.clone();
            async move { Ok(client.session_inbox(&session_id).await?.is_empty()) }
        }))
    }

    fn cancel_inbox_item(
        &self,
        session_id: &str,
        inbox_id: &str,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        let session_id = session_id.to_string();
        let inbox_id = inbox_id.to_string();
        Box::pin(self.call(move |client| {
            let session_id = session_id.clone();
            let inbox_id = inbox_id.clone();
            async move { Ok(client.cancel_inbox(&session_id, &inbox_id).await?) }
        }))
    }

    fn cancel_session_inbox(
        &self,
        session_id: &str,
        local_inbox_id: Option<&str>,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        let session_id = session_id.to_string();
        let local_inbox_id = local_inbox_id.map(str::to_string);
        Box::pin(self.call(move |client| {
            let session_id = session_id.clone();
            let local_inbox_id = local_inbox_id.clone();
            async move {
                if let Some(local) = local_inbox_id {
                    let _ = client.cancel_inbox(&session_id, &local).await;
                }
                loop {
                    let items = match client.session_inbox(&session_id).await {
                        Ok(items) => items,
                        Err(_) => {
                            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                            continue;
                        }
                    };
                    let inbox_ids: std::collections::HashSet<String> = items
                        .into_iter()
                        .filter_map(|item| item.get("id")?.as_str().map(str::to_string))
                        .collect();
                    if inbox_ids.is_empty() {
                        return Ok(());
                    }
                    for inbox_id in inbox_ids {
                        let _ = client.cancel_inbox(&session_id, &inbox_id).await;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            }
        }))
    }

    fn cancel_job(&self, job_id: &str) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        let job_id = job_id.to_string();
        Box::pin(self.call(move |client| {
            let job_id = job_id.clone();
            async move {
                client.cancel_job(&job_id).await?;
                Ok(())
            }
        }))
    }

    fn shell_output(
        &self,
        shell_id: &str,
        cwd: &str,
        cursor: Option<u64>,
        limit: Option<u64>,
    ) -> BoxFuture<'_, Result<crate::opencode::api::ShellOutput, anyhow::Error>> {
        let shell_id = shell_id.to_string();
        let cwd = cwd.to_string();
        Box::pin(self.call(move |client| {
            let shell_id = shell_id.clone();
            let cwd = cwd.clone();
            async move { Ok(client.shell_output(&shell_id, &cwd, cursor, limit).await?) }
        }))
    }

    fn list_commands(&self, directory: &str) -> BoxFuture<'_, Option<Vec<serde_json::Value>>> {
        let client = self.client();
        let directory = directory.to_string();
        Box::pin(async move {
            match client {
                Some(client) => client.commands(&directory).await.ok(),
                None => None,
            }
        })
    }

    fn list_skills(&self, directory: &str) -> BoxFuture<'_, Option<Vec<serde_json::Value>>> {
        let client = self.client();
        let directory = directory.to_string();
        Box::pin(async move {
            match client {
                Some(client) => client.skills(&directory).await.ok(),
                None => None,
            }
        })
    }

    fn list_sessions(
        &self,
        directory: Option<&str>,
        cursor: Option<&str>,
    ) -> BoxFuture<'_, Result<SessionList, anyhow::Error>> {
        let directory = directory.map(str::to_string);
        let cursor = cursor.map(|c| crate::dto::Cursor {
            previous: None,
            next: Some(c.to_string()),
        });
        Box::pin(self.call(move |client| {
            let directory = directory.clone();
            let cursor = cursor.clone();
            async move {
                let env = client
                    .list_sessions(directory.as_deref(), cursor.as_ref())
                    .await?;
                let next = env.cursor.as_ref().and_then(|c| c.next.clone());
                Ok((env.data, next))
            }
        }))
    }

    fn delete_session(&self, session_id: &str) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        let session_id = session_id.to_string();
        Box::pin(self.call(move |client| {
            let session_id = session_id.clone();
            async move {
                client.delete_session(&session_id).await?;
                Ok(())
            }
        }))
    }

    fn set_session_title(
        &self,
        session_id: &str,
        title: &str,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        let session_id = session_id.to_string();
        let title = title.to_string();
        Box::pin(self.call(move |client| {
            let session_id = session_id.clone();
            let title = title.clone();
            async move { Ok(client.patch_session(&session_id, Some(&title)).await?) }
        }))
    }

    fn fork_session(
        &self,
        session_id: &str,
        boundary: Option<crate::dto::ForkBoundary>,
    ) -> BoxFuture<'_, Result<crate::dto::SessionInfo, anyhow::Error>> {
        use crate::dto::ForkBoundary;

        let session_id = session_id.to_string();
        Box::pin(self.call(move |client| {
            let session_id = session_id.clone();
            let boundary = boundary.clone();
            async move {
                let before = match &boundary {
                    Some(ForkBoundary::Before(id)) => Some(id.as_str()),
                    _ => None,
                };
                let fork = match client.fork(&session_id, before).await {
                    Err(ApiError::Http { status: 404, .. }) if boundary.is_some() => {
                        return Err(crate::dto::ForkBoundaryChanged.into());
                    }
                    result => result?,
                };
                if let Some(boundary) = boundary
                    && !fork.fork.as_ref().is_some_and(|lineage| {
                        lineage.sessionID == session_id && lineage.boundary == boundary
                    })
                {
                    if fork.id != session_id
                        && let Err(error) = client.delete_session(&fork.id).await
                    {
                        anyhow::bail!(
                            "could not remove rejected OpenCode fork {}: {error}",
                            fork.id
                        );
                    }
                    return Err(crate::dto::ForkBoundaryChanged.into());
                }
                Ok(fork)
            }
        }))
    }

    fn agents(
        &self,
        directory: &str,
    ) -> BoxFuture<'_, Result<Vec<crate::dto::AgentInfo>, anyhow::Error>> {
        let directory = directory.to_string();
        Box::pin(self.call(move |client| {
            let directory = directory.clone();
            async move { Ok(client.agents(&directory).await?) }
        }))
    }

    fn set_agent(&self, session_id: &str, agent: &str) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        let session_id = session_id.to_string();
        let agent = agent.to_string();
        Box::pin(self.call(move |client| {
            let session_id = session_id.clone();
            let agent = agent.clone();
            async move {
                client.set_session_agent(&session_id, &agent).await?;
                Ok(())
            }
        }))
    }

    fn list_models(&self, directory: &str) -> BoxFuture<'_, Option<Vec<crate::dto::ModelInfo>>> {
        let client = self.client();
        let directory = directory.to_owned();
        Box::pin(async move { client?.models(&directory).await.ok() })
    }

    fn default_model(&self, directory: &str) -> BoxFuture<'_, Option<crate::dto::ModelInfo>> {
        let client = self.client();
        let directory = directory.to_owned();
        Box::pin(async move { client?.default_model(&directory).await.ok().flatten() })
    }

    fn view_terminal(
        &self,
        session_id: &str,
        message_id: &str,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        let session_id = session_id.to_string();
        let message_id = message_id.to_string();
        Box::pin(self.call(move |client| {
            let session_id = session_id.clone();
            let message_id = message_id.clone();
            async move { Ok(client.view_terminal(&session_id, &message_id).await?) }
        }))
    }

    fn get_session(
        &self,
        session_id: &str,
    ) -> BoxFuture<'_, Result<crate::dto::SessionInfo, anyhow::Error>> {
        let session_id = session_id.to_string();
        Box::pin(self.call(move |client| {
            let session_id = session_id.clone();
            async move { Ok(client.get_session(&session_id).await?) }
        }))
    }

    fn list_children(
        &self,
        parent_id: &str,
    ) -> BoxFuture<'_, Result<Vec<crate::dto::SessionInfo>, anyhow::Error>> {
        let parent_id = parent_id.to_string();
        Box::pin(self.call(move |client| {
            let parent_id = parent_id.clone();
            async move { Ok(client.list_children(&parent_id).await?) }
        }))
    }

    fn set_model(
        &self,
        session_id: &str,
        model: &crate::dto::ModelRef,
    ) -> BoxFuture<'_, Result<(), anyhow::Error>> {
        let session_id = session_id.to_string();
        let model = model.clone();
        Box::pin(self.call(move |client| {
            let session_id = session_id.clone();
            let model = model.clone();
            async move {
                client.set_model(&session_id, &model).await?;
                Ok(())
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::args::ConnectMode;
    use crate::bridge::supervisor::test_support::{
        FakeIo, FakeProbe, env_with_service_file, registration, temp_home, write_service_file,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    const SERVER_ERROR: &str = "boom";

    fn flaky_op(
        calls: Arc<AtomicUsize>,
    ) -> impl Fn(OpencodeClient) -> BoxFuture<'static, Result<(), anyhow::Error>> + Send + 'static
    {
        move |client| {
            let calls = Arc::clone(&calls);
            Box::pin(async move {
                match calls.fetch_add(1, Ordering::SeqCst) {
                    0 => Err(client
                        .pending_jobs("ses_x")
                        .await
                        .err()
                        .expect("the dead-port call fails to connect")
                        .into()),
                    _ => Ok(()),
                }
            })
        }
    }

    fn backend_with_io(io: FakeIo) -> HttpBackend {
        HttpBackend {
            conn: Arc::new(Supervisor::with_io(ConnectMode::Default, Box::new(io))),
        }
    }

    fn env_with_dead_service_file(tag: &str) -> crate::bridge::config::MapEnv {
        let home = temp_home(tag);
        write_service_file(&home, r#"{"port":1,"password":"pw"}"#);
        crate::bridge::config::MapEnv::new([], Some(home))
    }

    #[tokio::test]
    async fn cursor_fork_checks_server_lineage_and_removes_a_raced_copy() {
        use crate::dto::ForkBoundary;
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client =
            OpencodeClient::new(&format!("http://{}", listener.local_addr().unwrap()), "").unwrap();
        let server = tokio::spawn(async move {
            for (request, payload, response) in [
                (
                    "POST /api/session/ses_parent/fork HTTP/1.1",
                    r#"{"before":"msg_next"}"#,
                    r#"{"data":{"id":"ses_exact","fork":{"sessionID":"ses_parent","boundary":{"type":"before","messageID":"msg_next"}}}}"#,
                ),
                (
                    "POST /api/session/ses_parent/fork HTTP/1.1",
                    "{}",
                    r#"{"data":{"id":"ses_raced","fork":{"sessionID":"ses_parent","boundary":{"type":"through","messageID":"msg_later"}}}}"#,
                ),
                ("DELETE /api/session/ses_raced HTTP/1.1", "", ""),
            ] {
                let (socket, _) = listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                let mut lines = (&mut socket).lines();
                assert_eq!(lines.next_line().await.unwrap().unwrap(), request);
                let mut length = 0;
                while let Some(line) = lines.next_line().await.unwrap() {
                    if line.is_empty() {
                        break;
                    }
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length: ")
                    {
                        length = value.parse().unwrap();
                    }
                }
                let mut bytes = vec![0; length];
                socket.read_exact(&mut bytes).await.unwrap();
                assert_eq!(bytes, payload.as_bytes());
                let reply = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
                    response.len(),
                );
                socket.write_all(reply.as_bytes()).await.unwrap();
            }
        });
        let backend = HttpBackend::new(client);
        assert_eq!(
            backend
                .fork_session("ses_parent", Some(ForkBoundary::Before("msg_next".into())))
                .await
                .unwrap()
                .id,
            "ses_exact"
        );
        let error = backend
            .fork_session("ses_parent", Some(ForkBoundary::Through("msg_end".into())))
            .await
            .unwrap_err();
        assert!(error.is::<crate::dto::ForkBoundaryChanged>());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn connect_failure_restarts_the_server_and_retries_once() {
        let reg = registration("http://127.0.0.1:48111", "reg-pw");
        let io = FakeIo::new(
            env_with_dead_service_file("call-dead-retry"),
            &[
                FakeProbe::Ok,
                FakeProbe::Unreachable,
                FakeProbe::Unreachable,
                FakeProbe::Unreachable,
                FakeProbe::Unreachable,
                FakeProbe::Ok,
            ],
        )
        .with_registration(reg.clone());
        let spawn_calls = Arc::clone(&io.spawn_calls);
        let backend = backend_with_io(io);

        let calls = Arc::new(AtomicUsize::new(0));
        backend
            .call(flaky_op(Arc::clone(&calls)))
            .await
            .expect("recovered after the restart");

        assert_eq!(calls.load(Ordering::SeqCst), 2, "exactly one retry");
        assert_eq!(spawn_calls.load(Ordering::SeqCst), 1, "one daemon spawn");
        let client = backend.client().expect("connection adopted");
        assert_eq!(
            client.base_url(),
            reg.url,
            "the retry runs on the restarted server"
        );
    }

    #[tokio::test]
    async fn non_connect_errors_are_not_retried() {
        let io = FakeIo::new(
            env_with_service_file(temp_home("call-http")),
            &[FakeProbe::Ok],
        );
        let spawn_calls = Arc::clone(&io.spawn_calls);
        let backend = backend_with_io(io);

        let calls = Arc::new(AtomicUsize::new(0));
        let op_calls = Arc::clone(&calls);
        let op = move |_client: OpencodeClient| {
            let calls = Arc::clone(&op_calls);
            Box::pin(async move {
                match calls.fetch_add(1, Ordering::SeqCst) {
                    0 => Err(anyhow::Error::from(ApiError::Http {
                        status: 500,
                        method: "GET".to_string(),
                        path: "/api/x".to_string(),
                        body: SERVER_ERROR.to_string(),
                    })),
                    _ => Ok(()),
                }
            }) as BoxFuture<'static, Result<(), anyhow::Error>>
        };

        let err = backend
            .call(op)
            .await
            .expect_err("the HTTP error propagates");
        assert_eq!(calls.load(Ordering::SeqCst), 1, "no retry");
        assert_eq!(spawn_calls.load(Ordering::SeqCst), 0, "no start attempt");
        assert!(err.to_string().contains("HTTP 500"), "{err}");
    }

    #[tokio::test]
    async fn failed_restart_combines_the_original_and_start_errors() {
        let io = FakeIo::new(
            env_with_dead_service_file("call-dead-fail"),
            &[
                FakeProbe::Ok,
                FakeProbe::Unreachable,
                FakeProbe::Unreachable,
                FakeProbe::Unreachable,
                FakeProbe::Unreachable,
            ],
        )
        .with_spawn(Err(
            "the `opencode` executable was not found on PATH".to_string()
        ));
        let backend = backend_with_io(io);

        let calls = Arc::new(AtomicUsize::new(0));
        let err = backend
            .call(flaky_op(Arc::clone(&calls)))
            .await
            .expect_err("the failed start surfaces");

        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "no retry when the start fails"
        );
        let text = err.to_string();
        assert!(
            text.contains("unreachable"),
            "original error present: {text}"
        );
        assert!(
            text.contains("not found on PATH"),
            "start outcome present: {text}"
        );
    }
}
