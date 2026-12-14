//! Retry connect failures only: the request never reached the server.
//! The ACP layer resubscribes before retrying a turn submission.

use std::collections::HashMap;
use std::io::Read;
use std::net::IpAddr;
use std::path::Path;
use std::sync::Arc;

use crate::acp::agent::{
    AttachedSessions, BackendFuture, BoxFuture, EventStream, OpenCodeBackend, SessionList,
};
use crate::bridge::args::ConnectMode;
use crate::bridge::supervisor::Supervisor;
use crate::dto::{self, Location, SessionCreateRequest};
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

    async fn call_once<T>(
        &self,
        op: impl AsyncFnOnce(OpencodeClient) -> Result<T, anyhow::Error>,
    ) -> Result<T, anyhow::Error> {
        let client = match self.client() {
            Some(client) => client,
            None => {
                self.conn.ensure_ready().await?;
                self.client().expect("OpenCode connection is ready")
            }
        };
        op(client).await
    }

    async fn call<T>(
        &self,
        op: impl AsyncFn(OpencodeClient) -> Result<T, anyhow::Error>,
    ) -> Result<T, anyhow::Error> {
        match self.call_once(&op).await {
            Err(e) if is_connect_failure(&e) => {
                if let Err(supervisor_err) = self.conn.ensure_ready().await {
                    return Err(anyhow::anyhow!(
                        "opencode server unreachable ({e}); {}",
                        supervisor_err
                    ));
                }
                self.call_once(&op).await
            }
            other => other,
        }
    }

    fn best_effort<'a, T, Fut>(
        &'a self,
        op: impl FnOnce(OpencodeClient) -> Fut + Send + 'a,
    ) -> BoxFuture<'a, Option<T>>
    where
        Fut: Future<Output = Result<T, ApiError>> + Send,
    {
        let client = self.client();
        Box::pin(async move {
            let client = client?;
            op(client).await.ok()
        })
    }
}

fn inbox_id(inbox: dto::InboxUserMessage) -> Option<String> {
    (!inbox.id.is_empty()).then_some(inbox.id)
}

fn is_connect_failure(err: &anyhow::Error) -> bool {
    matches!(
        err.downcast_ref::<ApiError>(),
        Some(ApiError::Transport { source, .. }) if source.is_connect()
    )
}

const MAX_SCAN_DEPTH: usize = 4;
const MAX_SCAN_ENTRIES: usize = 1024;
const MAX_MARKDOWN_FILES: usize = 256;
const MAX_MARKDOWN_BYTES: u64 = 64 * 1024;

struct ScanBudget {
    entries_left: usize,
    files_left: usize,
}

impl ScanBudget {
    fn exhausted(&self) -> bool {
        self.entries_left == 0 || self.files_left == 0
    }
}

// Later entries override earlier ones; never scan a remote server's paths as local files.
fn configured_argument_commands(
    entries: &[serde_json::Value],
    scan_local_directories: bool,
) -> HashMap<String, bool> {
    let mut commands = HashMap::new();
    for entry in entries {
        match entry.get("type").and_then(serde_json::Value::as_str) {
            Some("document") => {
                let Some(defined) = entry
                    .pointer("/info/commands")
                    .and_then(serde_json::Value::as_object)
                else {
                    continue;
                };
                for (name, command) in defined {
                    let takes = command
                        .get("template")
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(takes_arguments);
                    commands.insert(name.clone(), takes);
                }
            }
            Some("directory") => {
                if !scan_local_directories {
                    continue;
                }
                let Some(root) = entry.get("path").and_then(serde_json::Value::as_str) else {
                    continue;
                };
                let mut budget = ScanBudget {
                    entries_left: MAX_SCAN_ENTRIES,
                    files_left: MAX_MARKDOWN_FILES,
                };
                for dir in ["command", "commands"] {
                    let base = Path::new(root).join(dir);
                    if matches!(std::fs::symlink_metadata(&base), Ok(m) if m.is_dir()) {
                        collect_markdown(&base, &base, 0, &mut budget, &mut commands);
                    }
                }
            }
            _ => {}
        }
    }
    commands
}

fn collect_markdown(
    base: &Path,
    dir: &Path,
    depth: usize,
    budget: &mut ScanBudget,
    out: &mut HashMap<String, bool>,
) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        if budget.exhausted() {
            return;
        }
        budget.entries_left -= 1;

        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if file_type.is_symlink() {
            continue;
        }

        let path = entry.path();
        if file_type.is_dir() {
            if depth < MAX_SCAN_DEPTH {
                collect_markdown(base, &path, depth + 1, budget, out);
            }
        } else if file_type.is_file() && path.extension().is_some_and(|extension| extension == "md")
        {
            budget.files_left -= 1;
            let Some(content) = read_markdown_limited(&path) else {
                continue;
            };
            let Ok(relative) = path.strip_prefix(base) else {
                continue;
            };
            let name = relative
                .with_extension("")
                .to_string_lossy()
                .replace(std::path::MAIN_SEPARATOR, "/");
            out.insert(name, takes_arguments(template_body(&content)));
        }
    }
}

fn read_markdown_limited(path: &Path) -> Option<String> {
    let mut file = std::fs::File::open(path).ok()?;
    let mut bytes = Vec::new();
    file.by_ref()
        .take(MAX_MARKDOWN_BYTES + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() as u64 > MAX_MARKDOWN_BYTES {
        return None;
    }
    String::from_utf8(bytes).ok()
}

fn is_local_base_url(base_url: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(base_url) else {
        return false;
    };
    let Some(host) = url.host_str() else {
        return false;
    };
    let host = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host);
    if let Ok(ip) = host.parse::<IpAddr>() {
        return ip.is_loopback() || ip.is_unspecified();
    }
    let host = host.to_ascii_lowercase();
    host == "localhost" || host.ends_with(".localhost")
}

fn template_body(markdown: &str) -> &str {
    let Some(rest) = markdown
        .strip_prefix("---\n")
        .or_else(|| markdown.strip_prefix("---\r\n"))
    else {
        return markdown;
    };
    match rest.find("\n---") {
        Some(end) => rest[end + 4..].trim_start_matches(['\r', '\n']),
        None => markdown,
    }
}

fn takes_arguments(template: &str) -> bool {
    template.split('$').skip(1).any(|rest| {
        rest.starts_with("ARGUMENTS") || matches!(rest.as_bytes().first(), Some(b'1'..=b'9'))
    })
}

impl OpenCodeBackend for HttpBackend {
    fn turn_backend(&self) -> Option<Arc<dyn OpenCodeBackend>> {
        Some(Arc::new(Self::new(self.client()?)))
    }

    fn connection_info(&self) -> Option<(String, String)> {
        self.conn
            .client()
            .map(|client| (client.base_url().to_owned(), client.password().to_owned()))
    }

    fn recover_turn(&self, error: &anyhow::Error) -> BackendFuture<'_, bool> {
        let reconnect = is_connect_failure(error);
        Box::pin(async move {
            if reconnect {
                self.conn.ensure_ready().await?;
            }
            Ok(reconnect)
        })
    }
    fn ensure_ready(&self) -> BackendFuture<'_, ()> {
        Box::pin(async { Ok(self.conn.ensure_ready().await?) })
    }

    fn create_session(&self, cwd: &str) -> BackendFuture<'_, String> {
        let cwd = cwd.to_string();
        Box::pin(self.call(async move |client| {
            let req = SessionCreateRequest {
                location: Location {
                    directory: cwd.clone(),
                },
                ..Default::default()
            };
            Ok(client.create_session(&req).await?.id)
        }))
    }

    fn prompt(
        &self,
        session_id: &str,
        text: &str,
        files: &[dto::PromptFile],
        skills: &[String],
        resume: Option<bool>,
    ) -> BackendFuture<'_, Option<String>> {
        let session_id = session_id.to_string();
        let text = text.to_string();
        let files = files.to_vec();
        let skills = skills.to_vec();
        Box::pin(self.call_once(async move |client| {
            let req = dto::PromptRequest {
                text,
                files: (!files.is_empty()).then_some(files),
                skills: (!skills.is_empty()).then(|| {
                    skills
                        .iter()
                        .map(|id| serde_json::json!({ "id": id }))
                        .collect::<Vec<_>>()
                }),
                resume,
                ..Default::default()
            };
            let inbox = client.prompt(&session_id, &req).await?;
            Ok(inbox_id(inbox))
        }))
    }

    fn interrupt(&self, session_id: &str) -> BackendFuture<'_, ()> {
        let session_id = session_id.to_string();
        Box::pin(self.call(async move |client| {
            client.interrupt(&session_id).await?;
            Ok(())
        }))
    }

    fn command(
        &self,
        session_id: &str,
        name: &str,
        text: &str,
        files: &[dto::PromptFile],
    ) -> BackendFuture<'_, Option<String>> {
        let session_id = session_id.to_string();
        let name = name.to_string();
        let text = text.to_string();
        let files = files.to_vec();
        Box::pin(self.call_once(async move |client| {
            let req = crate::opencode::api::CommandRequest {
                name,
                text,
                files: (!files.is_empty()).then_some(files),
                agents: None,
                skills: None,
                delivery: Some("steer".to_string()),
            };
            client.command(&session_id, &req).await?;
            Ok(None)
        }))
    }

    fn compact(&self, session_id: &str) -> BackendFuture<'_, Option<String>> {
        let session_id = session_id.to_string();
        Box::pin(self.call_once(async move |client| {
            let inbox = client.compact(&session_id).await?;
            Ok(inbox_id(inbox))
        }))
    }

    fn messages(&self, session_id: &str) -> BackendFuture<'_, Vec<dto::MessageRecord>> {
        let session_id = session_id.to_string();
        Box::pin(self.call(async move |client| client.all_messages(&session_id).await))
    }

    fn cursor_messages(
        &self,
        session_id: &str,
        full_history: bool,
    ) -> BackendFuture<'_, Vec<dto::MessageRecord>> {
        let session_id = session_id.to_string();
        Box::pin(
            self.call(async move |client| client.cursor_messages(&session_id, full_history).await),
        )
    }

    fn rewind_session(&self, session_id: &str, message_id: &str) -> BackendFuture<'_, ()> {
        let session_id = session_id.to_string();
        let message_id = message_id.to_string();
        Box::pin(self.call_once(async move |client| {
            if client.get_session(&session_id).await?.revert.is_some() {
                return Err(dto::RevertPending.into());
            }
            let staged = client.revert_stage(&session_id, &message_id).await?;
            if let Some(other) = staged.messageID.as_deref()
                && other != message_id
            {
                let cleared = client.revert_clear(&session_id).await;
                return Err(anyhow::anyhow!(
                    "another client changed the staged revert boundary to {other}; cleared the stage: {}",
                    cleared.is_ok()
                ));
            }
            let commit_error = match client.revert_commit(&session_id).await {
                Ok(()) => return Ok(()),
                Err(error) => error,
            };
            match client.get_session(&session_id).await {
                Ok(info) if info.revert.is_some() => match client.revert_clear(&session_id).await {
                    Ok(()) => Err(commit_error.into()),
                    Err(clear_error) => Err(anyhow::anyhow!(
                        "the staged rewind could not be cleared and may cut the history on the next prompt (commit: {commit_error}; clear: {clear_error})"
                    )),
                },
                Ok(_) => Err(anyhow::anyhow!(
                    "the rewind may have been committed while the commit response failed: {commit_error}"
                )),
                Err(state_error) => {
                    let cleared = client.revert_clear(&session_id).await;
                    Err(anyhow::anyhow!(
                        "the rewind outcome is unknown (commit: {commit_error}; state: {state_error}); best-effort clear: {}",
                        cleared.is_ok()
                    ))
                }
            }
        }))
    }

    fn event_stream(&self, session_id: &str) -> BackendFuture<'_, EventStream> {
        let session_id = session_id.to_owned();
        Box::pin(self.call_once(move |client| async move {
            Ok(crate::opencode::sse::event_stream(client, session_id).await?)
        }))
    }

    fn event_stream_global(&self, attached: AttachedSessions) -> BackendFuture<'_, EventStream> {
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
                std::time::Duration::from_secs(1),
            )
            .await?)
        })
    }

    fn permission_reply(
        &self,
        session_id: &str,
        request_id: &str,
        decision: dto::PermissionReply,
    ) -> BackendFuture<'_, ()> {
        let session_id = session_id.to_string();
        let request_id = request_id.to_string();
        Box::pin(self.call(async move |client| {
            let req = dto::PermissionReplyRequest {
                decision,
                message: None,
            };
            client
                .permission_reply(&session_id, &request_id, &req)
                .await?;
            Ok(())
        }))
    }

    fn form_reply(
        &self,
        session_id: &str,
        form_id: &str,
        req: &dto::FormReplyRequest,
    ) -> BackendFuture<'_, ()> {
        let session_id = session_id.to_string();
        let form_id = form_id.to_string();
        let req = req.clone();
        Box::pin(
            self.call(async move |client| {
                Ok(client.form_reply(&session_id, &form_id, &req).await?)
            }),
        )
    }

    fn form_cancel(
        &self,
        session_id: &str,
        form_id: &str,
        message: Option<&str>,
    ) -> BackendFuture<'_, ()> {
        let session_id = session_id.to_string();
        let form_id = form_id.to_string();
        let message = message.map(str::to_string);
        Box::pin(self.call(async move |client| {
            client
                .form_cancel(&session_id, &form_id, message.as_deref())
                .await?;
            Ok(())
        }))
    }

    fn pending_jobs(&self, session_id: &str) -> BackendFuture<'_, Vec<dto::JobInfo>> {
        let session_id = session_id.to_string();
        Box::pin(self.call(async move |client| Ok(client.pending_jobs(&session_id).await?)))
    }

    fn active_sessions(&self) -> BackendFuture<'_, std::collections::HashSet<String>> {
        Box::pin(self.call(async |client| Ok(client.active_sessions().await?)))
    }

    fn has_pending_permissions(&self, session_id: &str) -> BackendFuture<'_, bool> {
        let session_id = session_id.to_string();
        Box::pin(
            self.call(async move |client| {
                Ok(!client.list_permissions(&session_id).await?.is_empty())
            }),
        )
    }

    fn inbox_empty(&self, session_id: &str) -> BackendFuture<'_, bool> {
        let session_id = session_id.to_string();
        Box::pin(
            self.call(async move |client| Ok(client.session_inbox(&session_id).await?.is_empty())),
        )
    }

    fn cancel_inbox_item(&self, session_id: &str, inbox_id: &str) -> BackendFuture<'_, ()> {
        let session_id = session_id.to_string();
        let inbox_id = inbox_id.to_string();
        Box::pin(
            self.call(async move |client| Ok(client.cancel_inbox(&session_id, &inbox_id).await?)),
        )
    }

    fn cancel_session_inbox(
        &self,
        session_id: &str,
        local_inbox_id: Option<&str>,
    ) -> BackendFuture<'_, ()> {
        let session_id = session_id.to_string();
        let local_inbox_id = local_inbox_id.map(str::to_string);
        Box::pin(self.call(async move |client| {
            if let Some(local) = &local_inbox_id {
                let _ = client.cancel_inbox(&session_id, local).await;
            }
            loop {
                if let Ok(items) = client.session_inbox(&session_id).await {
                    let ids: std::collections::HashSet<_> = items
                        .iter()
                        .filter_map(|item| item.get("id")?.as_str())
                        .collect();
                    if ids.is_empty() {
                        return Ok(());
                    }
                    for id in ids {
                        let _ = client.cancel_inbox(&session_id, id).await;
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }))
    }

    fn cancel_job(&self, job_id: &str) -> BackendFuture<'_, ()> {
        let job_id = job_id.to_string();
        Box::pin(self.call(async move |client| Ok(client.cancel_job(&job_id).await?)))
    }

    fn shell_output(
        &self,
        shell_id: &str,
        cwd: &str,
        cursor: Option<u64>,
        limit: Option<u64>,
    ) -> BackendFuture<'_, crate::opencode::api::ShellOutput> {
        let shell_id = shell_id.to_string();
        let cwd = cwd.to_string();
        Box::pin(self.call(async move |client| {
            Ok(client.shell_output(&shell_id, &cwd, cursor, limit).await?)
        }))
    }

    fn list_commands(&self, directory: &str) -> BoxFuture<'_, Option<Vec<serde_json::Value>>> {
        let directory = directory.to_string();
        self.best_effort(async move |c| c.commands(&directory).await)
    }

    fn argument_commands(&self, directory: &str) -> BoxFuture<'_, HashMap<String, bool>> {
        let directory = directory.to_string();
        Box::pin(async move {
            let fetched = self
                .best_effort(async move |c| {
                    let scan_local_directories = is_local_base_url(c.base_url());
                    let entries = c.config_in(&directory).await?;
                    Ok((entries, scan_local_directories))
                })
                .await;
            let Some((entries, scan_local_directories)) = fetched else {
                return HashMap::new();
            };
            tokio::task::spawn_blocking(move || {
                configured_argument_commands(&entries, scan_local_directories)
            })
            .await
            .unwrap_or_default()
        })
    }

    fn list_skills(&self, directory: &str) -> BoxFuture<'_, Option<Vec<serde_json::Value>>> {
        let directory = directory.to_string();
        self.best_effort(async move |c| c.skills(&directory).await)
    }

    fn list_sessions(
        &self,
        directory: Option<&str>,
        cursor: Option<&str>,
    ) -> BackendFuture<'_, SessionList> {
        let directory = directory.map(str::to_string);
        let cursor = cursor.map(|c| dto::Cursor {
            previous: None,
            next: Some(c.to_string()),
        });
        Box::pin(self.call(async move |client| {
            let env = client
                .list_sessions(directory.as_deref(), cursor.as_ref())
                .await?;
            let next = env.cursor.and_then(|c| c.next);
            Ok((env.data, next))
        }))
    }

    fn delete_session(&self, session_id: &str) -> BackendFuture<'_, ()> {
        let session_id = session_id.to_string();
        Box::pin(self.call(async move |client| Ok(client.delete_session(&session_id).await?)))
    }

    fn set_session_title(&self, session_id: &str, title: &str) -> BackendFuture<'_, ()> {
        let session_id = session_id.to_string();
        let title = title.to_string();
        Box::pin(
            self.call(async move |client| {
                Ok(client.patch_session(&session_id, Some(&title)).await?)
            }),
        )
    }

    fn fork_session(
        &self,
        session_id: &str,
        boundary: Option<dto::ForkBoundary>,
    ) -> BackendFuture<'_, dto::SessionInfo> {
        use dto::ForkBoundary;

        let session_id = session_id.to_string();
        Box::pin(self.call(async move |client| {
            let before = match &boundary {
                Some(ForkBoundary::Before(id)) => Some(id.as_str()),
                _ => None,
            };
            let fork = match client.fork(&session_id, before).await {
                Err(ApiError::Http { status: 404, .. }) if boundary.is_some() => {
                    return Err(dto::ForkBoundaryChanged.into());
                }
                result => result?,
            };
            if let Some(boundary) = &boundary
                && !fork.fork.as_ref().is_some_and(|lineage| {
                    lineage.sessionID == session_id && &lineage.boundary == boundary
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
                return Err(dto::ForkBoundaryChanged.into());
            }
            Ok(fork)
        }))
    }

    fn agents(&self, directory: &str) -> BackendFuture<'_, Vec<dto::AgentInfo>> {
        let directory = directory.to_string();
        Box::pin(self.call(async move |client| {
            let agents = client.agents(&directory).await?;
            if !agents.is_empty() {
                return Ok(agents);
            }
            if let Err(error) = client.resolve_location(&directory).await {
                tracing::warn!(%error, "could not resolve location for the empty agent catalog");
                return Ok(agents);
            }
            for delay in [0, 50, 100, 200, 400, 800] {
                tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                let agents = client.agents(&directory).await?;
                if !agents.is_empty() {
                    return Ok(agents);
                }
            }
            Ok(agents)
        }))
    }

    fn set_agent(&self, session_id: &str, agent: &str) -> BackendFuture<'_, ()> {
        let session_id = session_id.to_string();
        let agent = agent.to_string();
        Box::pin(
            self.call(async move |client| {
                Ok(client.set_session_agent(&session_id, &agent).await?)
            }),
        )
    }

    fn put_instruction_entry(
        &self,
        session_id: &str,
        key: &str,
        value: &str,
    ) -> BackendFuture<'_, ()> {
        let session_id = session_id.to_string();
        let key = key.to_string();
        let value = value.to_string();
        Box::pin(self.call(async move |client| {
            Ok(client
                .put_instruction_entry(&session_id, &key, &value)
                .await?)
        }))
    }

    fn list_models(&self, directory: &str) -> BoxFuture<'_, Option<Vec<dto::ModelInfo>>> {
        let directory = directory.to_owned();
        self.best_effort(async move |c| c.models(&directory).await)
    }

    fn default_model(&self, directory: &str) -> BoxFuture<'_, Option<dto::ModelInfo>> {
        let client = self.client();
        let directory = directory.to_owned();
        Box::pin(async move { client?.default_model(&directory).await.ok().flatten() })
    }

    fn view_terminal(&self, session_id: &str, message_id: &str) -> BackendFuture<'_, ()> {
        let session_id = session_id.to_string();
        let message_id = message_id.to_string();
        Box::pin(
            self.call(async move |client| {
                Ok(client.view_terminal(&session_id, &message_id).await?)
            }),
        )
    }

    fn get_session(&self, session_id: &str) -> BackendFuture<'_, dto::SessionInfo> {
        let session_id = session_id.to_string();
        Box::pin(self.call(async move |client| Ok(client.get_session(&session_id).await?)))
    }

    fn list_children(&self, parent_id: &str) -> BackendFuture<'_, Vec<dto::SessionInfo>> {
        let parent_id = parent_id.to_string();
        Box::pin(self.call(async move |client| Ok(client.list_children(&parent_id).await?)))
    }

    fn set_model(&self, session_id: &str, model: &dto::ModelRef) -> BackendFuture<'_, ()> {
        let session_id = session_id.to_string();
        let model = model.clone();
        Box::pin(self.call(async move |client| Ok(client.set_model(&session_id, &model).await?)))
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

    #[test]
    fn takes_arguments_detects_placeholders() {
        for template in [
            "Review $ARGUMENTS for bugs.",
            "Check $1. Focus on $2.",
            "Diff:\n!`git log --oneline -$1`",
            "cost $100",
        ] {
            assert!(takes_arguments(template), "{template:?} takes arguments");
        }
        for template in [
            "Explain this code.",
            "at $HOME with 100% scope",
            "$0 leaves it unset",
        ] {
            assert!(!takes_arguments(template), "{template:?} takes none");
        }
    }

    #[test]
    fn template_body_strips_a_frontmatter_block() {
        assert_eq!(
            template_body("---\ndescription: x\n---\nAudit $ARGUMENTS."),
            "Audit $ARGUMENTS."
        );
        assert_eq!(template_body("Audit $1."), "Audit $1.");
        assert_eq!(template_body("---\nno closing\n"), "---\nno closing\n");
    }

    #[test]
    fn configured_argument_commands_scan_documents_and_command_files() {
        let root = std::env::temp_dir().join(format!("oacb-arg-cmds-{}", std::process::id()));
        std::fs::create_dir_all(root.join("commands/team")).unwrap();
        std::fs::write(
            root.join("commands/review.md"),
            "---\ndescription: review\n---\nReview $ARGUMENTS.",
        )
        .unwrap();
        std::fs::write(root.join("commands/team/lint.md"), "Lint the code.").unwrap();

        let entries = vec![
            serde_json::json!({
                "type": "document",
                "path": "/global/opencode.json",
                "info": {"commands": {"review": {"template": "Review $1"}}}
            }),
            serde_json::json!({
                "type": "directory",
                "path": root.to_string_lossy(),
            }),
            serde_json::json!({
                "type": "document",
                "path": "/project/opencode.json",
                "info": {"commands": {"review": {"template": "Review only staged changes."}}}
            }),
        ];

        let commands = configured_argument_commands(&entries, true);
        std::fs::remove_dir_all(&root).unwrap();

        assert_eq!(commands.len(), 2, "{commands:?}");
        assert!(!commands["review"], "project override wins");
        assert!(!commands["team/lint"]);
    }

    fn temp_root(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("oacb-{name}-{}", std::process::id()))
    }

    fn directory_entry(root: &std::path::Path) -> serde_json::Value {
        serde_json::json!({
            "type": "directory",
            "path": root.to_string_lossy(),
        })
    }

    #[test]
    fn local_base_urls_are_loopback_hosts_only() {
        for url in [
            "http://127.0.0.1:4096",
            "http://localhost:4096",
            "http://service.localhost:4096",
            "http://[::1]:4096",
            "http://0.0.0.0:4096",
        ] {
            assert!(is_local_base_url(url), "{url}");
        }
        for url in [
            "http://192.168.1.20:4096",
            "https://opencode.example.com",
            "http://[2001:db8::2]:4096",
            "not a url",
            "/relative/path",
        ] {
            assert!(!is_local_base_url(url), "{url}");
        }
    }

    #[test]
    fn directory_scan_is_skipped_for_remote_servers() {
        let root = temp_root("remote-skip");
        std::fs::create_dir_all(root.join("commands")).unwrap();
        std::fs::write(root.join("commands/review.md"), "Review $ARGUMENTS.").unwrap();

        let entries = vec![
            directory_entry(&root),
            serde_json::json!({
                "type": "document",
                "path": "/global/opencode.json",
                "info": {"commands": {"lint": {"template": "Lint $1"}}}
            }),
        ];

        let commands = configured_argument_commands(&entries, false);
        std::fs::remove_dir_all(&root).unwrap();

        assert_eq!(commands, HashMap::from([("lint".to_string(), true)]));
    }

    #[test]
    fn directory_scan_stops_at_the_depth_limit() {
        let root = temp_root("depth-limit");
        let allowed = root.join("commands/a/b/c/d/allowed.md");
        let too_deep = root.join("commands/a/b/c/d/e/too-deep.md");
        std::fs::create_dir_all(allowed.parent().unwrap()).unwrap();
        std::fs::create_dir_all(too_deep.parent().unwrap()).unwrap();
        std::fs::write(&allowed, "Audit $ARGUMENTS.").unwrap();
        std::fs::write(&too_deep, "Audit $ARGUMENTS.").unwrap();

        let commands = configured_argument_commands(&[directory_entry(&root)], true);
        std::fs::remove_dir_all(&root).unwrap();

        assert_eq!(commands.get("a/b/c/d/allowed"), Some(&true), "{commands:?}");
        assert!(!commands.contains_key("a/b/c/d/e/too-deep"), "{commands:?}");
    }

    #[test]
    fn directory_scan_skips_oversized_files() {
        let root = temp_root("size-limit");
        std::fs::create_dir_all(root.join("commands")).unwrap();
        std::fs::write(
            root.join("commands/oversized.md"),
            format!("{} $ARGUMENTS", "x".repeat(64 * 1024)),
        )
        .unwrap();
        std::fs::write(root.join("commands/small.md"), "Audit $1.").unwrap();

        let commands = configured_argument_commands(&[directory_entry(&root)], true);
        std::fs::remove_dir_all(&root).unwrap();

        assert_eq!(commands, HashMap::from([("small".to_string(), true)]));
    }

    #[test]
    fn directory_scan_caps_the_markdown_file_count() {
        let root = temp_root("count-limit");
        std::fs::create_dir_all(root.join("commands")).unwrap();
        for index in 0..300 {
            std::fs::write(root.join(format!("commands/f{index:03}.md")), "plain").unwrap();
        }

        let commands = configured_argument_commands(&[directory_entry(&root)], true);
        std::fs::remove_dir_all(&root).unwrap();

        assert_eq!(commands.len(), 256, "{commands:?}");
    }

    #[cfg(unix)]
    #[test]
    fn directory_scan_never_follows_symlinks() {
        let root = temp_root("symlinks");
        std::fs::create_dir_all(root.join("commands/real")).unwrap();
        std::fs::create_dir_all(root.join("outside")).unwrap();
        std::fs::write(root.join("commands/real/inside.md"), "Audit $ARGUMENTS.").unwrap();
        std::fs::write(root.join("outside/secret.md"), "Run $1.").unwrap();
        std::os::unix::fs::symlink(root.join("outside"), root.join("commands/linked-dir")).unwrap();
        std::os::unix::fs::symlink(
            root.join("commands/real/inside.md"),
            root.join("commands/linked-file.md"),
        )
        .unwrap();

        let linked_root = temp_root("symlink-base");
        std::fs::create_dir_all(linked_root.join("real-commands")).unwrap();
        std::fs::write(
            linked_root.join("real-commands/base.md"),
            "Audit $ARGUMENTS.",
        )
        .unwrap();
        std::os::unix::fs::symlink(
            linked_root.join("real-commands"),
            linked_root.join("commands"),
        )
        .unwrap();

        let symlinked_root = temp_root("symlink-root");
        std::fs::create_dir_all(symlinked_root.join("real-root/commands")).unwrap();
        std::fs::write(
            symlinked_root.join("real-root/commands/root-link.md"),
            "Audit $ARGUMENTS.",
        )
        .unwrap();
        std::os::unix::fs::symlink(
            symlinked_root.join("real-root"),
            symlinked_root.join("link-root"),
        )
        .unwrap();

        let entries = vec![
            directory_entry(&root),
            directory_entry(&linked_root),
            directory_entry(&symlinked_root.join("link-root")),
        ];
        let commands = configured_argument_commands(&entries, true);
        std::fs::remove_dir_all(&root).unwrap();
        std::fs::remove_dir_all(&linked_root).unwrap();
        std::fs::remove_dir_all(&symlinked_root).unwrap();

        assert_eq!(
            commands,
            HashMap::from([
                ("real/inside".to_string(), true),
                ("root-link".to_string(), true),
            ]),
            "{commands:?}"
        );
    }

    fn flaky_op(
        calls: Arc<AtomicUsize>,
    ) -> impl AsyncFn(OpencodeClient) -> Result<(), anyhow::Error> {
        async move |_client: OpencodeClient| match calls.fetch_add(1, Ordering::SeqCst) {
            0 => Err(ApiError::Transport {
                method: "GET".into(),
                path: "/api/x".into(),
                source: crate::opencode::api::tests::connect_error().await,
            }
            .into()),
            _ => Ok(()),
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
        use crate::opencode::api::tests::mock_server;
        use dto::ForkBoundary;

        let fork = "POST /api/session/ses_parent/fork HTTP/1.1";
        let (client, server) = mock_server(vec![
            (
                fork.into(),
                Some(r#"{"data":{"id":"ses_exact","fork":{"sessionID":"ses_parent","boundary":{"type":"before","messageID":"msg_next"}}}}"#.into()),
            ),
            (
                fork.into(),
                Some(r#"{"data":{"id":"ses_raced","fork":{"sessionID":"ses_parent","boundary":{"type":"through","messageID":"msg_later"}}}}"#.into()),
            ),
            ("DELETE /api/session/ses_raced HTTP/1.1".into(), Some(String::new())),
        ]).await;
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
        assert!(error.is::<dto::ForkBoundaryChanged>());
        assert_eq!(
            server.await.unwrap(),
            [br#"{"before":"msg_next"}"#.as_slice(), b"{}", b""]
        );
    }

    #[tokio::test]
    async fn rewind_clears_a_staged_revert_when_the_commit_fails() {
        use crate::opencode::api::tests::mock_server_statuses;

        let (client, server) = mock_server_statuses(vec![
            (
                "GET /api/session/ses_x HTTP/1.1".into(),
                200,
                Some(r#"{"data":{"id":"ses_x"}}"#.into()),
            ),
            (
                "POST /api/session/ses_x/revert/stage HTTP/1.1".into(),
                200,
                Some(r#"{"data":{"messageID":"msg_2","files":[]}}"#.into()),
            ),
            (
                "POST /api/session/ses_x/revert/commit HTTP/1.1".into(),
                500,
                Some(r#"{"_tag":"UnknownError","message":"boom"}"#.into()),
            ),
            (
                "GET /api/session/ses_x HTTP/1.1".into(),
                200,
                Some(r#"{"data":{"id":"ses_x","revert":{"messageID":"msg_2"}}}"#.into()),
            ),
            (
                "DELETE /api/session/ses_x/revert HTTP/1.1".into(),
                204,
                None,
            ),
        ])
        .await;
        let backend = HttpBackend::new(client);

        let error = backend
            .rewind_session("ses_x", "msg_2")
            .await
            .expect_err("the commit failure is surfaced");
        assert!(!error.is::<dto::RevertPending>());

        let bodies = server.await.unwrap();
        let stage: serde_json::Value = serde_json::from_slice(&bodies[1]).unwrap();
        assert_eq!(
            stage,
            serde_json::json!({"messageID": "msg_2", "files": false})
        );
        assert!(bodies[4].is_empty(), "the clear carries no body");
    }

    #[tokio::test]
    async fn rewind_refuses_a_pending_revert_before_staging() {
        use crate::opencode::api::tests::mock_server_statuses;

        let (client, server) = mock_server_statuses(vec![(
            "GET /api/session/ses_x HTTP/1.1".into(),
            200,
            Some(r#"{"data":{"id":"ses_x","revert":{"messageID":"msg_9"}}}"#.into()),
        )])
        .await;
        let backend = HttpBackend::new(client);

        let error = backend
            .rewind_session("ses_x", "msg_2")
            .await
            .expect_err("a pending revert must block a history-only rewind");
        assert!(error.is::<dto::RevertPending>());
        server.abort();
    }

    #[tokio::test]
    async fn rewind_reports_a_stage_it_could_not_clear() {
        use crate::opencode::api::tests::mock_server_statuses;

        let (client, server) = mock_server_statuses(vec![
            (
                "GET /api/session/ses_x HTTP/1.1".into(),
                200,
                Some(r#"{"data":{"id":"ses_x"}}"#.into()),
            ),
            (
                "POST /api/session/ses_x/revert/stage HTTP/1.1".into(),
                200,
                Some(r#"{"data":{"messageID":"msg_2","files":[]}}"#.into()),
            ),
            (
                "POST /api/session/ses_x/revert/commit HTTP/1.1".into(),
                409,
                Some(r#"{"_tag":"SessionBusyError"}"#.into()),
            ),
            (
                "GET /api/session/ses_x HTTP/1.1".into(),
                200,
                Some(r#"{"data":{"id":"ses_x","revert":{"messageID":"msg_2"}}}"#.into()),
            ),
            (
                "DELETE /api/session/ses_x/revert HTTP/1.1".into(),
                409,
                Some(r#"{"_tag":"SessionBusyError"}"#.into()),
            ),
        ])
        .await;
        let backend = HttpBackend::new(client);

        let error = backend
            .rewind_session("ses_x", "msg_2")
            .await
            .expect_err("an uncleared stage is not a plain refusal");
        assert!(
            error.to_string().contains("could not be cleared"),
            "{error}"
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn rewind_abandons_a_boundary_another_client_staged() {
        use crate::opencode::api::tests::mock_server_statuses;

        let (client, server) = mock_server_statuses(vec![
            (
                "GET /api/session/ses_x HTTP/1.1".into(),
                200,
                Some(r#"{"data":{"id":"ses_x"}}"#.into()),
            ),
            (
                "POST /api/session/ses_x/revert/stage HTTP/1.1".into(),
                200,
                Some(r#"{"data":{"messageID":"msg_9","files":[]}}"#.into()),
            ),
            ("DELETE /api/session/ses_x/revert HTTP/1.1".into(), 204, None),
        ])
        .await;
        let backend = HttpBackend::new(client);

        let error = backend
            .rewind_session("ses_x", "msg_2")
            .await
            .expect_err("a foreign boundary must not be committed");
        assert!(
            error.to_string().contains("changed the staged revert boundary"),
            "{error}"
        );
        let bodies = server.await.unwrap();
        assert_eq!(bodies.len(), 3);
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
