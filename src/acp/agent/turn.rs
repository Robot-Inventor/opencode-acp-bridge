use super::*;

struct PromptStream {
    backend: Arc<dyn OpenCodeBackend>,
    events: EventStream,
}

impl AgentService {
    pub(super) fn spawn_turn(
        self: &Arc<Self>,
        req: acp::PromptRequest,
        responder: PromptResponder,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let svc = Arc::clone(self);
        let session_id = req.session_id.clone();
        let task_cx = cx.clone();
        cx.spawn(async move {
            let mut terminal_to_view = None;
            svc.run_prompt(req, responder, task_cx, &mut terminal_to_view)
                .await?;
            view_terminal_after(terminal_to_view, &session_id).await;
            Ok(())
        })
    }

    pub(super) async fn steer(
        self: &Arc<Self>,
        req: acp::PromptRequest,
        cx: ConnectionTo<Client>,
        responder: &mut Option<Responder<serde_json::Value>>,
    ) -> Result<Option<serde_json::Value>, AcpError> {
        let prompt_required = match req.meta.as_ref().and_then(|meta| meta.get("steering")) {
            None => false,
            Some(serde_json::Value::Object(steering)) => match steering.get("idleBehavior") {
                None => false,
                Some(value) if value == "promptRequired" => true,
                Some(_) => return Err(AcpError::invalid_params()),
            },
            Some(_) => return Err(AcpError::invalid_params()),
        };
        let (text, files) = Self::prompt_content(&req.prompt)?;
        let entry = self
            .session_entry(&req.session_id)
            .ok_or_else(AcpError::invalid_params)?;
        let cancel_epoch = entry.cancel_epoch.load(Ordering::Acquire);
        let cancelled = || entry.cancel_epoch.load(Ordering::Acquire) != cancel_epoch;
        let serial = Arc::clone(&entry.steering_lock).lock_owned().await;
        let session_id = req.session_id.clone();
        let session_id = session_id.0.as_ref();
        let backend = self.prompt_backend();
        let no_running_turn =
            serde_json::json!({"outcome": "promptRequired", "reason": "noRunningTurn"});
        let failed = serde_json::json!({"outcome": "failed"});
        let result = async {
            if cancelled() || !entry.background_cancel_done.load(Ordering::Acquire) {
                return Ok(Some(failed.clone()));
            }
            let stream = if backend.active_sessions().await?.contains(session_id) {
                Some(backend.event_stream(session_id).await?)
            } else {
                None
            };
            if let Some(mut stream) = stream && backend.active_sessions().await?.contains(session_id) {
                if prompt_required && backend.has_pending_permissions(session_id).await? {
                    return Ok(Some(no_running_turn));
                }
                if cancelled() {
                    return Ok(Some(failed.clone()));
                }
                let Some(id) = backend.prompt(session_id, &text, &files, &[], Some(false)).await? else {
                    return Ok(Some(failed.clone()));
                };
                let delivery_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
                let mut should_withdraw = cancelled() || matches!(
                    tokio::time::timeout(std::time::Duration::from_millis(500), backend.active_sessions()).await,
                    Ok(Ok(active)) if !active.contains(session_id)
                );
                let mut reconcile_until = None;
                loop {
                    should_withdraw |= cancelled() || tokio::time::Instant::now() >= delivery_deadline;
                    if should_withdraw && reconcile_until.is_none() {
                        let withdrawal = tokio::time::timeout(
                            std::time::Duration::from_millis(500),
                            backend.cancel_inbox_item(session_id, &id),
                        ).await;
                        if !matches!(withdrawal, Ok(Ok(()))) {
                            tracing::warn!(?withdrawal, "steering inbox withdrawal failed");
                        }
                        reconcile_until = Some(tokio::time::Instant::now() + std::time::Duration::from_secs(2));
                    }
                    let wait_until = reconcile_until.unwrap_or_else(|| {
                        delivery_deadline.min(tokio::time::Instant::now() + std::time::Duration::from_millis(100))
                    });
                    let event = match tokio::time::timeout_at(wait_until, stream.next()).await {
                        Ok(Some(event)) => event,
                        Err(_) if reconcile_until.is_none() => continue,
                        _ => return Ok(Some(failed.clone())),
                    };
                    let event = match &event {
                        dto::SessionEvent::TerminalRecord { event, .. } => event.as_ref(),
                        dto::SessionEvent::StreamDisconnected => return Ok(Some(failed.clone())),
                        event => event,
                    };
                    if event.session_id() != Some(session_id) {
                        continue;
                    }
                    match event {
                        dto::SessionEvent::InboxDelivered(delivery) if delivery.inboxID == id => {
                            return Ok(Some(serde_json::json!({"outcome": "injected"})));
                        }
                        dto::SessionEvent::InboxCancelled(item) if item.inboxID == id => {
                            if reconcile_until.is_none() || cancelled() || tokio::time::Instant::now() >= delivery_deadline {
                                return Ok(Some(failed.clone()));
                            }
                            break;
                        }
                        _ if reconcile_until.is_none()
                            && (updates::stop_update(event).is_some()
                                || (prompt_required && matches!(event, dto::SessionEvent::PermissionAsked(_)))) =>
                        {
                            should_withdraw = true;
                        }
                        _ => {}
                    }
                }
            }
            if prompt_required || detect_slash_command(&text).is_some_and(|(name, _)| name != "compact") {
                return Ok(Some(no_running_turn));
            }
            let responder = PromptResponder::Steering {
                started: Some((responder.take().expect("steering responder"), serial)),
                cancel_epoch,
                session_id: req.session_id.clone(),
                cx: cx.clone(),
            };
            self.spawn_turn(req, responder, cx.clone())?;
            Ok::<_, anyhow::Error>(None)
        }
        .await;
        result.or_else(|error| {
            tracing::warn!(?error, "steering outcome could not be confirmed");
            Ok(Some(failed))
        })
    }

    pub(super) fn prompt_content(
        blocks: &[acp::ContentBlock],
    ) -> Result<(String, Vec<dto::PromptFile>), AcpError> {
        let mut text = String::new();
        let mut files: Vec<dto::PromptFile> = Vec::new();
        for block in blocks {
            match block {
                acp::ContentBlock::Text(t) => text.push_str(&t.text),
                acp::ContentBlock::Image(img) => {
                    let uri = (!img.data.is_empty())
                        .then(|| format!("data:{};base64,{}", img.mime_type, img.data))
                        .or_else(|| {
                            img.uri.clone().filter(|uri| {
                                ["data:", "http://", "https://"]
                                    .iter()
                                    .any(|scheme| uri.starts_with(scheme))
                            })
                        });
                    let Some(uri) = uri else {
                        tracing::warn!(uri = ?img.uri, "dropping image prompt block: unsupported uri scheme");
                        continue;
                    };
                    let name = img
                        .uri
                        .as_deref()
                        .and_then(basename_of)
                        .unwrap_or_else(|| "image".into());
                    files.push(dto::PromptFile::new(uri, name, &img.mime_type));
                }
                acp::ContentBlock::ResourceLink(link) => {
                    let filename = if link.name.is_empty() {
                        basename_of(&link.uri).unwrap_or_else(|| "file".into())
                    } else {
                        link.name.clone()
                    };
                    let mime = link
                        .mime_type
                        .clone()
                        .unwrap_or_else(|| "text/plain".into());
                    files.push(dto::PromptFile::new(link.uri.clone(), filename, mime));
                }
                acp::ContentBlock::Resource(res) => match &res.resource {
                    acp::EmbeddedResourceResource::TextResourceContents(t) => {
                        let (path, line) = path_and_line(&t.uri);
                        if let Some(mut head) = path {
                            if let Some(line) = line {
                                head.push_str(&format!(":{line}"));
                            }
                            text.push_str(&format!("[{head}] {}", t.text));
                        } else if t.uri.starts_with("data:") {
                            let mime = t.mime_type.as_deref().unwrap_or("text/plain");
                            files.push(dto::PromptFile::new(&t.uri, "file", mime));
                        } else {
                            tracing::warn!(
                                uri = %t.uri,
                                "dropping text resource prompt block: unsupported uri scheme"
                            );
                        }
                    }
                    acp::EmbeddedResourceResource::BlobResourceContents(b) => {
                        if b.uri.starts_with("file://") || b.uri.starts_with("data:") {
                            let name = basename_of(&b.uri).unwrap_or_else(|| "file".into());
                            let mime = b
                                .mime_type
                                .clone()
                                .unwrap_or_else(|| "application/octet-stream".into());
                            files.push(dto::PromptFile::new(b.uri.clone(), name, mime));
                        } else {
                            tracing::warn!(
                                uri = %b.uri,
                                "dropping blob resource prompt block: unsupported uri scheme"
                            );
                        }
                    }
                    other => {
                        tracing::warn!(kind = ?other, "dropping unmappable resource prompt block")
                    }
                },
                other => tracing::warn!(kind = ?other, "dropping unmappable prompt content block"),
            }
        }
        if text.trim().is_empty() && files.is_empty() {
            return Err(AcpError::invalid_params());
        }
        Ok((text, files))
    }

    pub(super) async fn run_prompt(
        self: Arc<Self>,
        req: acp::PromptRequest,
        mut responder: PromptResponder,
        cx: ConnectionTo<Client>,
        terminal_to_view: &mut Option<(Arc<dyn OpenCodeBackend>, String)>,
    ) -> Result<(), AcpError> {
        let Some(entry) = self.session_entry(&req.session_id) else {
            return responder.respond_with_error(invalid(
                "unknown session (call session/new or session/load first)",
            ));
        };
        let _turn_slot = entry.turn_lock.lock().await;
        let detached = matches!(responder, PromptResponder::Steering { .. });
        let cancel_epoch = match &responder {
            PromptResponder::Client { cancel_epoch, .. }
            | PromptResponder::Steering { cancel_epoch, .. } => *cancel_epoch,
        };
        if entry.cancel_epoch.load(Ordering::Acquire) != cancel_epoch {
            return responder.respond(acp::PromptResponse::new(acp::StopReason::Cancelled));
        }
        entry.cancel.store(false, Ordering::Release);
        let cancelled = || {
            entry.cancel.load(Ordering::Acquire)
                || entry.cancel_epoch.load(Ordering::Acquire) != cancel_epoch
        };
        let _in_turn = InTurnGuard::new(Arc::clone(&entry), &req.session_id, &cx);
        let (text, files) = match Self::prompt_content(&req.prompt) {
            Ok(content) => content,
            Err(error) => return responder.respond_with_error(error),
        };
        if cancelled() {
            return responder.respond(acp::PromptResponse::new(acp::StopReason::Cancelled));
        }
        self.stage_pending(&req.session_id, None).await;
        // SSE has no replay: a fast failure can arrive before the POST returns.
        let subscription = match self.subscribe_prompt(&req.session_id.0).await {
            Ok(subscription) => subscription,
            Err(error) => return responder.respond_with_error(error),
        };
        entry
            .remote_inbox
            .lock()
            .expect("remote inbox lock")
            .publish_ready(&entry, &req.session_id, &cx)?;
        let (
            PromptStream {
                backend: turn_backend,
                events: mut stream,
            },
            inbox_id,
            command_submitted,
        ) = match self
            .submit_prompt(
                &req.session_id.0,
                &entry.cwd,
                (&text, &files),
                subscription,
                detached,
                cancelled,
            )
            .await
        {
            Ok(Some(submission)) => submission,
            Ok(None) => {
                return responder.respond(acp::PromptResponse::new(acp::StopReason::Cancelled));
            }
            Err(error) => return responder.respond_with_error(error),
        };
        let admission_deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        if let Some(id) = &inbox_id
            && !detached
        {
            entry
                .remote_inbox
                .lock()
                .expect("remote inbox lock")
                .finish(id);
        }
        *entry.local_inbox_id.lock().expect("inbox lock") = inbox_id.clone();
        let (mut execution_observed, mut first_delivery, mut own_delivery) = (false, false, false);
        let (mut own_prompt_delivered, mut command_pending) = (false, command_submitted);
        let mut own_command_inbox = None;
        let (mut synthetic_inboxes, mut detached_delivered, mut completed_record) =
            (HashSet::new(), false, None);
        let cancelled_during_submit = cancelled();
        if cancelled_during_submit {
            let sid = req.session_id.0.as_ref();
            let inbox_id = entry.local_inbox_id.lock().expect("inbox lock").clone();
            tokio::join!(
                self.cancel_step(
                    sid,
                    "inbox cancel failed",
                    "inbox cancel timed out",
                    self.backend.cancel_session_inbox(sid, inbox_id.as_deref())
                ),
                self.cancel_step(
                    sid,
                    "interrupt call failed",
                    "interrupt timed out",
                    self.backend.interrupt(sid)
                ),
            );
        }
        let terminal_registry = Arc::new(std::sync::Mutex::new(Vec::new()));
        let _terminal_guard = TerminalStopGuard(Arc::clone(&terminal_registry));
        let mut state = self
            .full_state(&entry, None)
            .with_terminal_registry(Arc::clone(&terminal_registry));
        state.open_compaction = Arc::clone(&entry.open_compaction);
        let mut child_states: HashMap<String, updates::MappingState> = HashMap::new();
        let mut permission_decisions = HashMap::<String, dto::PermissionReply>::new();
        let mut drain_deadline = cancelled_during_submit.then(|| {
            std::time::Instant::now() + self.drain_window.min(std::time::Duration::from_millis(500))
        });
        let parent_sid: &str = req.session_id.0.as_ref();
        let mut parent_finished = false;
        let mut job_poll_deadline: Option<std::time::Instant> = None;
        let mut waiting_for_recovery = false;
        let mut previously_quiet = false;
        let mut descendant_sessions = HashSet::new();
        loop {
            if detached && !detached_delivered && std::time::Instant::now() >= admission_deadline {
                if let Some(id) = &inbox_id {
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_millis(500),
                        turn_backend.cancel_inbox_item(parent_sid, id),
                    )
                    .await;
                }
                break;
            }
            let event = if let Some(deadline) = drain_deadline {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match tokio::time::timeout(remaining, stream.next()).await {
                    Ok(Some(event)) => event,
                    _ => break,
                }
            } else if let Some(deadline) = job_poll_deadline.filter(|_| !waiting_for_recovery) {
                let remaining = deadline
                    .saturating_duration_since(std::time::Instant::now())
                    .max(std::time::Duration::from_millis(1));
                match tokio::time::timeout(remaining, stream.next()).await {
                    Ok(Some(event)) => event,
                    Ok(None) => break,
                    Err(_) => {
                        if cancelled() {
                            drain_deadline = Some(std::time::Instant::now() + self.drain_window);
                            continue;
                        }
                        let mut relevant_sessions = descendant_sessions.clone();
                        relevant_sessions.insert(parent_sid.to_string());
                        tokio::select! {
                            biased;
                            maybe_event = stream.next() => match maybe_event {
                                Some(event) => event,
                                None => break,
                            },
                            probe = self.completion_probe(parent_sid) => {
                                let Some(probe) = probe else {
                                    tracing::warn!(session = %req.session_id, "completion probe timed out");
                                    previously_quiet = false;
                                    job_poll_deadline = Some(std::time::Instant::now() + self.job_poll_interval);
                                    continue;
                                };
                                if let Ok(jobs) = &probe.jobs {
                                    let mut observed = entry.active_jobs.lock().expect("jobs lock");
                                    observed.extend(jobs.iter().map(|job| job.id.clone()));
                                }
                                if let Err(e) = &probe.active {
                                    tracing::warn!(error = %e, "failed to inspect active sessions");
                                }
                                if let Err(e) = &probe.jobs {
                                    tracing::warn!(error = %e, "failed to inspect descendant jobs");
                                }
                                if let Err(e) = &probe.inbox_empty {
                                    tracing::warn!(error = %e, "failed to inspect session inbox");
                                }
                                if cancelled() {
                                    drain_deadline = Some(std::time::Instant::now() + self.drain_window);
                                    continue;
                                }
                                let quiet = probe.is_quiet(&relevant_sessions);
                                if !quiet || !previously_quiet {
                                    previously_quiet = quiet;
                                    job_poll_deadline = Some(std::time::Instant::now() + self.job_poll_interval);
                                    continue;
                                }
                                if let Ok(Some(event)) = tokio::time::timeout(
                                    std::time::Duration::from_millis(10),
                                    stream.next(),
                                ).await {
                                    job_poll_deadline = Some(std::time::Instant::now());
                                    event
                                } else {
                                    if cancelled() {
                                        drain_deadline = Some(std::time::Instant::now() + self.drain_window);
                                        continue;
                                    }
                                    if let Some(update) = state.settle_compaction(acp::CompactionStatus::Failed) {
                                        notify(&cx, &req.session_id, update)?;
                                    }
                                    if self.toks || self.cache_rate {
                                        self.emit_footer(&turn_backend, &req.session_id, &cx).await?;
                                    }
                                    entry.active_jobs.lock().expect("jobs lock").clear();
                                    tracing::info!(session = %req.session_id, "turn ended (end_turn)");
                                    *terminal_to_view = completed_record.take().map(|id| (Arc::clone(&turn_backend), id));
                                    return responder.respond(self.stop_response(acp::StopReason::EndTurn, &state));
                                }
                            }
                        }
                    }
                }
            } else {
                match tokio::time::timeout(std::time::Duration::from_millis(50), stream.next())
                    .await
                {
                    Ok(Some(event)) => event,
                    Ok(None) => break,
                    Err(_) => {
                        if cancelled() {
                            drain_deadline = Some(std::time::Instant::now() + self.drain_window);
                        }
                        continue;
                    }
                }
            };
            if drain_deadline.is_none() && cancelled() {
                drain_deadline = Some(std::time::Instant::now() + self.drain_window);
            }
            let draining = drain_deadline.is_some();
            if matches!(event, dto::SessionEvent::StreamDisconnected) {
                waiting_for_recovery = true;
                if !draining && state.has_open_compaction() {
                    previously_quiet = false;
                    job_poll_deadline = Some(std::time::Instant::now() + self.job_poll_interval);
                }
                continue;
            }
            if let dto::SessionEvent::StreamReconnected { complete } = event {
                if !complete {
                    entry.reset_cursor_timeline();
                    if !draining {
                        return responder.respond_with_internal_error(
                            "OpenCode reconnected, but missed session updates could not be recovered",
                        );
                    }
                }
                waiting_for_recovery = false;
                continue;
            }
            let (event, terminal_record) = match event {
                dto::SessionEvent::TerminalRecord { event, message_id } => {
                    (*event, Some(message_id))
                }
                event => (event, None),
            };
            let event_sid = event.session_id().map(str::to_string);
            let outcome = updates::stop_update(&event);
            let is_parent = event_sid.as_deref() == Some(parent_sid);
            if is_parent {
                match &event {
                    dto::SessionEvent::InboxCancelled(item)
                        if detached && inbox_id.as_deref() == Some(item.inboxID.as_str()) =>
                    {
                        break;
                    }
                    dto::SessionEvent::ExecutionStarted(_) => {
                        execution_observed = true;
                        first_delivery = true;
                        own_delivery = false;
                        completed_record = None;
                    }
                    dto::SessionEvent::InboxEnqueued(enqueued) => {
                        let kind = enqueued.item.as_ref().and_then(|item| item.kind.as_deref());
                        if kind == Some("synthetic") {
                            synthetic_inboxes.insert(enqueued.inboxID.clone());
                        } else if kind == Some("user")
                            && std::mem::take(&mut command_pending)
                            && own_command_inbox.is_none()
                        {
                            own_command_inbox = Some(enqueued.inboxID.clone());
                        }
                    }
                    dto::SessionEvent::InboxDelivered(delivery) => {
                        if std::mem::take(&mut first_delivery) {
                            self.publish_live_start(
                                &entry,
                                &req.session_id,
                                &delivery.inboxID,
                                &cx,
                            )
                            .await?;
                        }
                        let synthetic = synthetic_inboxes.remove(&delivery.inboxID);
                        let own = inbox_id.as_deref() == Some(delivery.inboxID.as_str())
                            || own_command_inbox.as_deref() == Some(delivery.inboxID.as_str());
                        if own {
                            own_prompt_delivered = true;
                            own_delivery = true;
                            if !cancelled_during_submit {
                                detached_delivered = true;
                                responder.started()?;
                            }
                        } else if own_prompt_delivered && execution_observed && synthetic {
                            own_delivery = true;
                        } else {
                            own_prompt_delivered = false;
                            execution_observed &= own_delivery;
                        }
                    }
                    _ if outcome.is_some() => {
                        completed_record = terminal_record
                            .as_ref()
                            .filter(|_| execution_observed && own_delivery)
                            .cloned();
                        execution_observed = false;
                        own_delivery = false;
                    }
                    _ => {}
                }
            }
            if cancelled_during_submit {
                if completed_record.is_none() {
                    continue;
                }
                break;
            }
            if detached && !detached_delivered && outcome.is_some() && !draining {
                continue;
            }
            if is_parent {
                entry
                    .remote_inbox
                    .lock()
                    .expect("remote inbox lock")
                    .observe(&event);
                if let dto::SessionEvent::InboxDelivered(delivery) = &event {
                    Self::publish_turn_delivery(&entry, delivery, &req.session_id, &cx).await?;
                }
            }
            if let dto::SessionEvent::SessionCreated(created) = &event {
                let child_started =
                    match (created.sessionID.as_deref(), created.parentID.as_deref()) {
                        (Some(child_id), Some(parent_id))
                            if parent_id == parent_sid
                                || descendant_sessions.contains(parent_id) =>
                        {
                            descendant_sessions.insert(child_id.to_string())
                        }
                        _ => false,
                    };
                if child_started {
                    previously_quiet = false;
                    job_poll_deadline = Some(std::time::Instant::now());
                }
                if created.parentID.as_deref() == Some(parent_sid) {
                    let outcome = {
                        let mut tracker = entry.subagents.lock().expect("subagents lock");
                        updates::track_event(&mut tracker, &event, parent_sid)
                    };
                    if let Some((child_id, call_id, meta)) = outcome.announce {
                        self.announce_subagent(
                            (&child_id, &call_id, Some(meta)),
                            &mut state,
                            &mut child_states,
                            &entry,
                            &req,
                            &cx,
                        )
                        .await?;
                    }
                }
                continue;
            }
            let is_child_event = event_sid.as_deref().is_some_and(|sid| {
                sid != parent_sid
                    && entry
                        .subagents
                        .lock()
                        .expect("subagents lock")
                        .is_child(sid)
            });
            let is_known_descendant = event_sid
                .as_deref()
                .is_some_and(|sid| descendant_sessions.contains(sid));
            let is_nested_request = is_known_descendant
                && matches!(
                    &event,
                    dto::SessionEvent::PermissionAsked(_) | dto::SessionEvent::FormCreated(_)
                );
            let is_relevant_job = matches!(
                &event,
                dto::SessionEvent::JobUpdated(job) if job.info.sessionID == parent_sid || descendant_sessions.contains(&job.info.sessionID)
            );
            if event_sid.as_deref().is_some_and(|sid| {
                sid != parent_sid && !is_child_event && !is_known_descendant && !is_relevant_job
            }) {
                continue;
            }
            if let (Some(id), Some(terminal)) = (&event_sid, terminal_record.as_ref()) {
                entry
                    .local_terminals
                    .lock()
                    .expect("local terminal lock")
                    .insert(id.clone(), terminal.clone());
            }
            if is_parent || is_child_event || is_known_descendant || is_relevant_job {
                previously_quiet = false;
            }
            if let dto::SessionEvent::JobUpdated(j) = &event {
                let tracker_outcome = {
                    let mut tracker = entry.subagents.lock().expect("subagents lock");
                    updates::track_event(&mut tracker, &event, parent_sid)
                };
                if let Some(settle) = tracker_outcome.settle {
                    self.settle_subagent_card(&req.session_id, &settle, &entry, &cx)?;
                }
                let mut active = entry.active_jobs.lock().expect("jobs lock");
                if j.info.status == "running" {
                    active.insert(j.info.id.clone());
                } else {
                    active.remove(&j.info.id);
                }
                continue;
            }
            if is_known_descendant && !is_child_event && !is_nested_request {
                continue;
            }
            tracing::debug!(session = %req.session_id, event = ?event, "sse event");
            if !draining && cancelled() {
                drain_deadline = Some(std::time::Instant::now() + self.drain_window);
                tracing::info!(
                    session = %req.session_id,
                    window_ms = self.drain_window.as_millis(),
                    "turn cancelled via session/cancel — draining in-flight events"
                );
            }
            let draining = drain_deadline.is_some();
            if !draining
                && self
                    .track_agent_model(&req.session_id, &event, &entry, &cx, false)
                    .await?
            {
                continue;
            }
            if let dto::SessionEvent::PermissionAsked(asked) = &event {
                if draining {
                    if let Err(e) = self
                        .backend
                        .permission_reply(&asked.sessionID, &asked.id, dto::PermissionReply::Reject)
                        .await
                    {
                        tracing::warn!(
                            error = %e,
                            session = %asked.sessionID,
                            request = %asked.id,
                            "drain-time permission reject failed"
                        );
                    }
                } else {
                    let child = entry
                        .subagents
                        .lock()
                        .expect("subagents lock")
                        .is_child(&asked.sessionID)
                        .then(|| asked.sessionID.clone());
                    if is_known_descendant && child.is_none() {
                        if let Err(e) = self
                            .backend
                            .permission_reply(
                                &asked.sessionID,
                                &asked.id,
                                dto::PermissionReply::Reject,
                            )
                            .await
                        {
                            tracing::warn!(
                                error = %e,
                                session = %asked.sessionID,
                                request = %asked.id,
                                "nested permission reject failed"
                            );
                        }
                    } else {
                        let decision = match permission_decisions.get(&asked.id) {
                            Some(decision) => *decision,
                            None => {
                                let decision = self
                                    .forward_permission(
                                        asked,
                                        child.as_deref(),
                                        &req.session_id,
                                        &mut state,
                                        &entry.cwd,
                                        &cx,
                                    )
                                    .await;
                                permission_decisions.insert(asked.id.clone(), decision);
                                decision
                            }
                        };
                        if let Err(error) = self
                            .backend
                            .permission_reply(&asked.sessionID, &asked.id, decision)
                            .await
                        {
                            tracing::warn!(
                                %error,
                                session = %asked.sessionID,
                                request = %asked.id,
                                "permission reply to opencode failed"
                            );
                        }
                    }
                }
                continue;
            }
            if let dto::SessionEvent::FormCreated(created) = &event {
                let schema = crate::acp::form::requested_schema(
                    &created.form,
                    self.form_elicitation_supported.load(Ordering::SeqCst),
                );
                match schema {
                    Some(schema) if !draining && !is_child_event && !is_known_descendant => {
                        self.forward_form(created, &req.session_id, schema, &mut state, &cx)
                            .await;
                    }
                    _ => {
                        if let Err(e) = self
                            .backend
                            .form_cancel(&created.form.sessionID, &created.form.id, None)
                            .await
                        {
                            tracing::warn!(
                                error = %e,
                                session = %created.form.sessionID,
                                form = %created.form.id,
                                "form cancel failed"
                            );
                        }
                    }
                }
                continue;
            }
            if let dto::SessionEvent::ToolProgress(p) = &event
                && !is_child_event
                && self.shell_terminal
                && let (Some(shell_id), Some(name)) = (
                    p.metadata.as_ref().and_then(|m| m.shellID.as_ref()),
                    state.tool_name(&p.base.id),
                )
                && updates::is_shell(name)
                && !state.terminal_streams.contains_key(&p.base.id)
            {
                let cwd = state.cwd.clone();
                self.spawn_shell_poller(
                    &req.session_id,
                    &p.base.id,
                    shell_id,
                    &cwd,
                    &mut state,
                    &cx,
                );
            }
            let mut tracker_outcome = {
                let mut tracker = entry.subagents.lock().expect("subagents lock");
                updates::track_event(&mut tracker, &event, parent_sid)
            };
            if let Some((child_id, call_id, meta)) = self.take_card_link(&mut tracker_outcome) {
                self.announce_subagent(
                    (&child_id, &call_id, meta),
                    &mut state,
                    &mut child_states,
                    &entry,
                    &req,
                    &cx,
                )
                .await?;
            }
            self.publish_tracker_completion(&req.session_id, &entry, &tracker_outcome, &cx)?;
            if is_child_event {
                let child_id = event_sid.expect("child events carry a session id");
                self.route_child_event(&event, &child_id, &mut child_states, &entry, &req, &cx)
                    .await?;
                continue;
            }
            match &event {
                dto::SessionEvent::ExecutionStarted(s) if s.sessionID == parent_sid => {
                    parent_finished = false;
                    job_poll_deadline = None;
                    previously_quiet = false;
                }
                dto::SessionEvent::ExecutionSucceeded(s) if s.sessionID == parent_sid => {
                    parent_finished = true
                }
                _ => {}
            }
            if is_parent && let Some(terminal) = terminal_record.as_deref() {
                entry.publish_cursor(&req.session_id, &cx, |timeline| timeline.end(terminal))?;
            }
            if is_parent
                && outcome.is_some()
                && (draining || !matches!(outcome, Some(updates::TurnEnd::EndTurn)))
            {
                *terminal_to_view = completed_record
                    .take()
                    .map(|id| (Arc::clone(&turn_backend), id));
            }
            if draining && outcome.is_some() {
                return self
                    .finish_cancelled(responder, &req, &entry, &mut state, &cx)
                    .await;
            }
            if draining
                && matches!(&event, dto::SessionEvent::CompactionFailed(_))
                && let Some(update) = state.settle_compaction(acp::CompactionStatus::Cancelled)
            {
                notify(&cx, &req.session_id, update)?;
                continue;
            }
            if outcome.is_some()
                && !matches!(outcome, Some(updates::TurnEnd::Cancelled))
                && let Some(update) = state.settle_compaction(acp::CompactionStatus::Failed)
            {
                notify(&cx, &req.session_id, update)?;
            }
            match outcome {
                Some(updates::TurnEnd::EndTurn) => {}
                Some(updates::TurnEnd::Cancelled) => {
                    tracing::info!(session = %req.session_id, "turn cancelled (interrupted)");
                    return self
                        .finish_cancelled(responder, &req, &entry, &mut state, &cx)
                        .await;
                }
                Some(updates::TurnEnd::MaxTokens) => {
                    tracing::info!(session = %req.session_id, "turn ended (max_tokens)");
                    return responder
                        .respond(self.stop_response(acp::StopReason::MaxTokens, &state));
                }
                Some(updates::TurnEnd::Refusal) => {
                    tracing::info!(session = %req.session_id, "turn ended (refusal)");
                    return responder.respond(self.stop_response(acp::StopReason::Refusal, &state));
                }
                Some(updates::TurnEnd::AuthRequired { message }) => {
                    let mut err = AcpError::auth_required();
                    if let Some(msg) = message {
                        err = err.data(serde_json::json!({ "message": msg }));
                    }
                    tracing::info!(session = %req.session_id, "turn failed (auth required)");
                    return responder.respond_with_error(err);
                }
                Some(updates::TurnEnd::Error { message }) => {
                    let msg = message.unwrap_or_else(|| "execution failed".to_string());
                    tracing::info!(session = %req.session_id, error = %msg, "turn failed");
                    return responder.respond_with_internal_error(msg);
                }
                None => {
                    if matches!(
                        &event,
                        dto::SessionEvent::ModelUpdated(_) | dto::SessionEvent::ProviderUpdated(_)
                    ) {
                        self.push_config_options(&req.session_id, &entry, &cx).await;
                    }
                    if let Some(outcome) = updates::step_failed_outcome(&event) {
                        tracing::info!(session = %req.session_id, step_outcome = ?outcome, "step failed");
                    }
                    if matches!(&event, dto::SessionEvent::UsageUpdated(_)) {
                        state.context_limit =
                            *entry.context_limit.lock().expect("context_limit lock");
                    }
                    let terminal_call_id = match &event {
                        dto::SessionEvent::ToolSuccess(t) => Some(t.base.id.clone()),
                        dto::SessionEvent::ToolFailed(t) => Some(t.base.id.clone()),
                        _ => None,
                    };
                    if let Some(id) = terminal_call_id
                        && state.stop_terminal(&id)
                        && let Some(drained) = state
                            .terminal_streams
                            .get(&id)
                            .and_then(|s| s.take_drained())
                        && tokio::time::timeout(std::time::Duration::from_secs(2), drained)
                            .await
                            .is_err()
                    {
                        tracing::warn!(
                            session = %req.session_id,
                            call = %id,
                            "terminal drain wait timed out"
                        );
                    }
                    let updates = tracker_outcome.project(&event, &mut state);
                    self.collect_step_files(parent_sid, &event, &entry);
                    self.publish_tracked_updates(&req.session_id, &entry, updates, &cx)?;
                }
            }
            if parent_finished && job_poll_deadline.is_none() {
                job_poll_deadline = Some(std::time::Instant::now());
            }
        }
        if drain_deadline.is_some() {
            *terminal_to_view = completed_record.map(|id| (Arc::clone(&turn_backend), id));
            if cancelled_during_submit {
                return responder.respond(acp::PromptResponse::new(acp::StopReason::Cancelled));
            }
            return self
                .finish_cancelled(responder, &req, &entry, &mut state, &cx)
                .await;
        }
        tracing::warn!(session = %req.session_id, "event stream ended without a terminal event");
        if let Some(update) = state.settle_compaction(acp::CompactionStatus::Failed) {
            notify(&cx, &req.session_id, update)?;
        }
        responder.respond_with_internal_error(
            "event stream ended before the execution completed".to_string(),
        )
    }

    async fn submit_prompt(
        &self,
        session_id: &str,
        cwd: &str,
        (text, files): (&str, &[dto::PromptFile]),
        (mut stream, recovered): (PromptStream, bool),
        detached: bool,
        cancelled: impl Fn() -> bool,
    ) -> Result<Option<(PromptStream, Option<String>, bool)>, AcpError> {
        #[derive(Clone, Copy)]
        enum Submission<'a> {
            Compact,
            Command { name: &'a str, args: &'a str },
            Prompt { skill: Option<&'a String> },
        }
        let slash = detect_slash_command(text);
        let submission = match slash.as_ref() {
            Some((name, _)) if name == "compact" => Submission::Compact,
            Some((name, args)) => {
                let commands = self.backend.list_commands(cwd).await.unwrap_or_default();
                if commands.iter().any(|c| c["name"] == *name) {
                    Submission::Command { name, args }
                } else {
                    let skills = self.backend.list_skills(cwd).await.unwrap_or_default();
                    Submission::Prompt {
                        skill: skills.iter().any(|s| s["id"] == *name).then_some(name),
                    }
                }
            }
            None => Submission::Prompt { skill: None },
        };
        let submit = async |backend: &dyn OpenCodeBackend| match submission {
            Submission::Compact => backend.compact(session_id).await,
            Submission::Command { name, args } => {
                backend.command(session_id, name, args, files).await
            }
            Submission::Prompt { skill } => {
                let skills = skill.map(std::slice::from_ref).unwrap_or_default();
                backend.prompt(session_id, text, files, skills, None).await
            }
        };
        if detached
            && !matches!(
                tokio::time::timeout(std::time::Duration::from_secs(1), async {
                    while !cancelled()
                        && stream.backend.active_sessions().await?.contains(session_id)
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                    Ok::<_, anyhow::Error>(())
                })
                .await,
                Ok(Ok(()))
            )
        {
            return Err(AcpError::internal_error().data("steering fallback session is not idle"));
        }
        if cancelled() {
            return Ok(None);
        }
        let mut submitted = submit(stream.backend.as_ref()).await;
        if let Err(error) = &submitted
            && !recovered
            && !detached
            && self.backend.recover_turn(error).await.map_err(|e| {
                AcpError::new(
                    agent_client_protocol::ErrorCode::INTERNAL_ERROR,
                    format!("prompt failed: {error}; {e}"),
                )
            })?
        {
            stream.backend = self.prompt_backend();
            stream.events = stream
                .backend
                .event_stream(session_id)
                .await
                .map_err(|error| {
                    AcpError::internal_error().data(format!(
                        "failed to subscribe to events after reconnecting: {error}"
                    ))
                })?;
            if cancelled() {
                return Ok(None);
            }
            submitted = submit(stream.backend.as_ref()).await;
        }
        let inbox_id = submitted
            .map_err(|e| {
                tracing::error!(error = %e, "backend prompt failed");
                AcpError::internal_error().data(format!("prompt failed: {e}"))
            })?
            .filter(|id| !id.is_empty());
        if detached && inbox_id.is_none() {
            return Err(
                AcpError::internal_error().data("steering fallback did not return an inbox ID")
            );
        }
        Ok(Some((
            stream,
            inbox_id,
            matches!(submission, Submission::Command { .. }),
        )))
    }

    async fn finish_cancelled(
        self: &Arc<Self>,
        responder: PromptResponder,
        req: &acp::PromptRequest,
        entry: &SessionEntry,
        state: &mut updates::MappingState,
        cx: &ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        self.wait_for_background_cancel(entry).await;
        self.abandon_open_tools(req, state, cx)?;
        responder.respond(self.stop_response(acp::StopReason::Cancelled, state))
    }

    fn prompt_backend(&self) -> Arc<dyn OpenCodeBackend> {
        self.backend
            .turn_backend()
            .unwrap_or_else(|| Arc::clone(&self.backend))
    }

    async fn subscribe_prompt(&self, session_id: &str) -> Result<(PromptStream, bool), AcpError> {
        let mut backend = self.prompt_backend();
        let mut stream = backend.event_stream(session_id).await;
        let mut recovered = false;
        if let Err(error) = &stream {
            recovered = self.backend.recover_turn(error).await.map_err(|recovery| {
                AcpError::new(
                    agent_client_protocol::ErrorCode::INTERNAL_ERROR,
                    format!("failed to subscribe to events: {error}; {recovery}"),
                )
            })?;
            if recovered {
                backend = self.prompt_backend();
                stream = backend.event_stream(session_id).await;
            }
        }
        let stream = stream.map_err(|error| {
            tracing::error!(error = %error, "backend event_stream failed");
            AcpError::new(
                agent_client_protocol::ErrorCode::INTERNAL_ERROR,
                format!("failed to subscribe to events: {error}"),
            )
        })?;
        Ok((
            PromptStream {
                backend,
                events: stream,
            },
            recovered,
        ))
    }
}
