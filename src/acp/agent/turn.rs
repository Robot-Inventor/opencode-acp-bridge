use super::*;

struct PromptStream {
    backend: Arc<dyn OpenCodeBackend>,
    events: EventStream,
}

impl AgentService {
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
                _ => return Err(AcpError::invalid_params()),
            },
            _ => return Err(AcpError::invalid_params()),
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
        let backend = self
            .backend
            .turn_backend()
            .unwrap_or_else(|| Arc::clone(&self.backend));
        let no_running_turn = serde_json::json!({
            "outcome": "promptRequired", "reason": "noRunningTurn"
        });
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
            if let Some(mut stream) = stream
                && backend.active_sessions().await?.contains(session_id)
            {
                if prompt_required && backend.has_pending_permissions(session_id).await? {
                    return Ok(Some(no_running_turn));
                }
                if cancelled() {
                    return Ok(Some(failed.clone()));
                }
                let Some(id) = backend
                    .prompt(session_id, &text, &files, &[], Some(false))
                    .await?
                else {
                    return Ok(Some(failed.clone()));
                };
                let delivery_deadline =
                    tokio::time::Instant::now() + std::time::Duration::from_secs(120);
                let mut should_withdraw = cancelled()
                    || matches!(
                        tokio::time::timeout(
                            std::time::Duration::from_millis(500),
                            backend.active_sessions(),
                        )
                        .await,
                        Ok(Ok(active)) if !active.contains(session_id)
                    );
                let mut reconcile_until = None;
                loop {
                    should_withdraw |=
                        cancelled() || tokio::time::Instant::now() >= delivery_deadline;
                    if should_withdraw && reconcile_until.is_none() {
                        let withdrawal = tokio::time::timeout(
                            std::time::Duration::from_millis(500),
                            backend.cancel_inbox_item(session_id, &id),
                        )
                        .await;
                        if !matches!(withdrawal, Ok(Ok(()))) {
                            tracing::warn!(?withdrawal, "steering inbox withdrawal failed");
                        }
                        reconcile_until =
                            Some(tokio::time::Instant::now() + std::time::Duration::from_secs(2));
                    }
                    let wait_until = reconcile_until.unwrap_or_else(|| {
                        delivery_deadline.min(
                            tokio::time::Instant::now() + std::time::Duration::from_millis(100),
                        )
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
                    if updates::event_session_id(event) != Some(session_id) {
                        continue;
                    }
                    match event {
                        dto::SessionEvent::InboxDelivered(delivery) if delivery.inboxID == id => {
                            return Ok(Some(serde_json::json!({"outcome": "injected"})));
                        }
                        dto::SessionEvent::InboxCancelled(item) if item.inboxID == id => {
                            if reconcile_until.is_none()
                                || cancelled()
                                || tokio::time::Instant::now() >= delivery_deadline
                            {
                                return Ok(Some(failed.clone()));
                            }
                            break;
                        }
                        _ if reconcile_until.is_none()
                            && (updates::stop_update(event).is_some()
                                || (prompt_required
                                    && matches!(event, dto::SessionEvent::PermissionAsked(_)))) =>
                        {
                            should_withdraw = true;
                        }
                        _ => {}
                    }
                }
            }
            if prompt_required {
                return Ok(Some(no_running_turn));
            }
            let svc = Arc::clone(self);
            let cx_task = cx.clone();
            let turn_session_id = req.session_id.clone();
            let responder = PromptResponder::Steering {
                started: Some((responder.take().expect("steering responder"), serial)),
                cancel_epoch,
                session_id: req.session_id.clone(),
                cx: cx.clone(),
            };
            cx.spawn(async move {
                let mut terminal_to_view = None;
                svc.run_prompt(req, responder, cx_task, &mut terminal_to_view)
                    .await?;
                if let Some((backend, message_id)) = terminal_to_view {
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_millis(500),
                        backend.view_terminal(&turn_session_id.0, &message_id),
                    )
                    .await;
                }
                Ok(())
            })?;
            Ok::<_, anyhow::Error>(None)
        }
        .await;
        match result {
            Ok(outcome) => Ok(outcome),
            Err(error) => {
                tracing::warn!(?error, "steering outcome could not be confirmed");
                Ok(Some(failed))
            }
        }
    }

    fn prompt_content(
        blocks: &[acp::ContentBlock],
    ) -> Result<(String, Vec<dto::PromptFile>), AcpError> {
        // ACP prompt block → opencode prompt body mapping (official 2.0.21
        // adapter semantics): Text appends to `text`; Image / ResourceLink /
        // blob Resource become `files[]` entries; text file:// Resources
        // append `[path] content` to `text`; anything unmappable (Audio,
        // future variants) is dropped with a warning — a mappable block must
        // never kill the turn.
        let mut text = String::new();
        let mut files: Vec<dto::PromptFile> = Vec::new();
        for block in blocks {
            match block {
                acp::ContentBlock::Text(t) => text.push_str(&t.text),
                acp::ContentBlock::Image(img) => {
                    if !img.data.is_empty() {
                        files.push(dto::PromptFile::new(
                            format!("data:{};base64,{}", img.mime_type, img.data),
                            basename_of(img.uri.as_deref()).unwrap_or_else(|| "image".to_string()),
                            img.mime_type.clone(),
                        ));
                    } else {
                        match img.uri.as_deref() {
                            Some(uri)
                                if uri.starts_with("data:")
                                    || uri.starts_with("http://")
                                    || uri.starts_with("https://") =>
                            {
                                files.push(dto::PromptFile::new(
                                    uri.to_string(),
                                    basename_of(Some(uri)).unwrap_or_else(|| "image".to_string()),
                                    img.mime_type.clone(),
                                ));
                            }
                            other => {
                                tracing::warn!(uri = ?other, "dropping image prompt block: unsupported uri scheme");
                            }
                        }
                        continue;
                    }
                }
                acp::ContentBlock::ResourceLink(link) => {
                    // The BUG: Zed @-mentions arrive as resource_link. The
                    // uri goes into `url` verbatim — the opencode server
                    // resolves file:// locally (server co-located with the
                    // client).
                    let filename = if link.name.is_empty() {
                        basename_of(Some(&link.uri)).unwrap_or_else(|| "file".to_string())
                    } else {
                        link.name.clone()
                    };
                    files.push(dto::PromptFile::new(
                        link.uri.clone(),
                        filename,
                        link.mime_type
                            .clone()
                            .unwrap_or_else(|| "text/plain".to_string()),
                    ));
                }
                acp::ContentBlock::Resource(res) => {
                    // Rare from Zed (it prefers resource_link): text
                    // file:// resources fold into `text` as `[path] content`
                    // (official emits `[${path}${line? ":"+line : ""}]`),
                    // data:/blob resources become files entries.
                    match &res.resource {
                        acp::EmbeddedResourceResource::TextResourceContents(t) => {
                            let (path, line) = path_and_line(&t.uri);
                            if t.uri.starts_with("file://") {
                                let mut head = path.unwrap_or_default();
                                if let Some(line) = line {
                                    head.push(':');
                                    head.push_str(&line);
                                }
                                text.push_str(&format!("[{head}] {}", t.text));
                            } else if t.uri.starts_with("data:") {
                                files.push(dto::PromptFile::new(
                                    t.uri.clone(),
                                    basename_of(Some(&t.uri)).unwrap_or_else(|| "file".to_string()),
                                    t.mime_type
                                        .clone()
                                        .unwrap_or_else(|| "text/plain".to_string()),
                                ));
                            } else {
                                tracing::warn!(uri = %t.uri, "dropping text resource prompt block: unsupported uri scheme");
                            }
                        }
                        acp::EmbeddedResourceResource::BlobResourceContents(b) => {
                            if b.uri.starts_with("file://") || b.uri.starts_with("data:") {
                                files.push(dto::PromptFile::new(
                                    b.uri.clone(),
                                    basename_of(Some(&b.uri)).unwrap_or_else(|| "file".to_string()),
                                    b.mime_type
                                        .clone()
                                        .unwrap_or_else(|| "application/octet-stream".to_string()),
                                ));
                            } else {
                                tracing::warn!(uri = %b.uri, "dropping blob resource prompt block: unsupported uri scheme");
                            }
                        }
                        other => {
                            // Future resource content kinds: drop, never fail
                            // the turn.
                            tracing::warn!(kind = ?other, "dropping unmappable resource prompt block");
                        }
                    }
                }
                other => {
                    // Audio and any future variant: no official mapping, a
                    // dropped block must NOT kill the turn.
                    tracing::warn!(kind = ?other, "dropping unmappable prompt content block");
                }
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
            return responder.respond_with_error(AcpError::invalid_params().data(
                serde_json::json!({
                    "message": "unknown session (call session/new or session/load first)"
                }),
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

        // Subscribe BEFORE posting the prompt: the SSE stream has no replay
        // (no Last-Event-ID), and a fast-failing turn — bad provider token,
        // model outage — can emit its terminal `session.execution.failed`
        // event within milliseconds of the POST, i.e. before a
        // post-then-subscribe sequence connects. The loop would then wait
        // forever and the ACP `session/prompt` response never arrives. A
        // subscribe failure also leaves no orphaned turn server-side.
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
        let mut execution_observed = false;
        let mut first_delivery = false;
        let mut own_delivery = false;
        let mut detached_delivered = false;
        let mut completed_record = None;
        let cancelled_during_submit = cancelled();
        if cancelled_during_submit {
            let inbox_id = entry.local_inbox_id.lock().expect("inbox lock").clone();
            let _ = tokio::join!(
                tokio::time::timeout(
                    std::time::Duration::from_millis(500),
                    self.backend
                        .cancel_session_inbox(&req.session_id.0, inbox_id.as_deref()),
                ),
                tokio::time::timeout(
                    std::time::Duration::from_millis(500),
                    self.backend.interrupt(&req.session_id.0),
                ),
            );
        }

        let terminal_registry = Arc::new(std::sync::Mutex::new(Vec::new()));
        let _terminal_guard = TerminalStopGuard(Arc::clone(&terminal_registry));
        let mut state = self
            .mapping_state(&entry, None)
            .with_compaction(
                entry.kind == SessionKind::Root && self.compaction_supported.load(Ordering::SeqCst),
            )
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
                            maybe_event = stream.next() => {
                                if let Some(event) = maybe_event {
                                    event
                                } else {
                                    break;
                                }
                            }
                            probe = self.completion_probe(parent_sid) => {
                                let Some(probe) = probe else {
                                    tracing::warn!(session = %req.session_id, "completion probe timed out");
                                    previously_quiet = false;
                                    job_poll_deadline = Some(
                                        std::time::Instant::now()
                                            + std::time::Duration::from_millis(500),
                                    );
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
                                     drain_deadline =
                                         Some(std::time::Instant::now() + self.drain_window);
                                     continue;
                                 }
                                 let quiet = probe.is_quiet(&relevant_sessions);
                                 if !quiet || !previously_quiet {
                                     previously_quiet = quiet;
                                    job_poll_deadline = Some(
                                        std::time::Instant::now()
                                            + std::time::Duration::from_millis(500),
                                     );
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
                                         drain_deadline =
                                             Some(std::time::Instant::now() + self.drain_window);
                                         continue;
                                     }
                                     if let Some(update) = state.settle_compaction(acp::CompactionStatus::Failed) {
                                         cx.send_notification(acp::SessionNotification::new(req.session_id.clone(), update))?;
                                     }
                                     entry.active_jobs.lock().expect("jobs lock").clear();
                                     tracing::info!(session = %req.session_id, "turn ended (end_turn)");
                                     *terminal_to_view = completed_record
                                         .take()
                                         .map(|id| (Arc::clone(&turn_backend), id));
                                     return responder.respond(
                                         self.stop_response(acp::StopReason::EndTurn, &state),
                                     );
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
                    job_poll_deadline =
                        Some(std::time::Instant::now() + std::time::Duration::from_millis(500));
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
            let event_sid = updates::event_session_id(&event).map(str::to_string);
            let outcome = updates::stop_update(&event);
            if event_sid.as_deref() == Some(parent_sid) {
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
                        if inbox_id.as_deref() == Some(delivery.inboxID.as_str()) {
                            own_delivery = true;
                            if !cancelled_during_submit {
                                detached_delivered = true;
                                responder.started()?;
                            }
                        } else if !own_delivery {
                            execution_observed = false;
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
                if completed_record.is_some() {
                    break;
                }
                continue;
            }
            if detached && !detached_delivered && outcome.is_some() && !draining {
                continue;
            }

            if event_sid.as_deref() == Some(parent_sid) {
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
                let mut child_started = false;
                if let (Some(child_id), Some(parent_id)) =
                    (created.sessionID.as_deref(), created.parentID.as_deref())
                    && (parent_id == parent_sid || descendant_sessions.contains(parent_id))
                {
                    child_started = descendant_sessions.insert(child_id.to_string());
                }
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
                dto::SessionEvent::JobUpdated(job)
                    if job.info.sessionID == parent_sid
                        || descendant_sessions.contains(&job.info.sessionID)
            );
            if matches!(
                event_sid.as_deref(),
                Some(sid) if sid != parent_sid
                    && !is_child_event
                    && !is_known_descendant
                    && !is_relevant_job
            ) {
                continue;
            }
            if let (Some(id), Some(terminal)) = (&event_sid, terminal_record.as_ref()) {
                entry
                    .local_terminals
                    .lock()
                    .expect("local terminal lock")
                    .insert(id.clone(), terminal.clone());
            }

            if event_sid.as_deref() == Some(parent_sid)
                || is_child_event
                || is_known_descendant
                || is_relevant_job
            {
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
                    let child = {
                        let tracker = entry.subagents.lock().expect("subagents lock");
                        tracker
                            .is_child(&asked.sessionID)
                            .then(|| asked.sessionID.clone())
                    };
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
                        let decision = if let Some(decision) = permission_decisions.get(&asked.id) {
                            *decision
                        } else {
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

            // ---------- form → elicitation bridging (Release 0.8.5) ----------
            // `form.created` (the `question` tool's forms.ask) is a
            // turn-level signal, not an update: ask the ACP client via
            // `elicitation/create` (form mode) and settle the form
            // server-side before the turn resumes — the server holds the
            // asker until a reply or cancel, with NO TTL, so an unhandled
            // form hangs the tool forever. Auto-cancel when the client
            // lacks the capability, the form is not representable, the
            // turn is draining, or the form belongs to a CHILD session
            // (native child ids are plain — the official child-namespaced
            // toolCallId would match nothing the client has seen; see
            // `forward_form` docs).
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
                    parent_finished = true;
                }
                _ => {}
            }

            if event_sid.as_deref() == Some(parent_sid)
                && let Some(terminal) = terminal_record.as_deref()
            {
                entry.publish_cursor(&req.session_id, &cx, |timeline| {
                    timeline.end(&req.session_id, terminal)
                })?;
            }

            if event_sid.as_deref() == Some(parent_sid)
                && outcome.is_some()
                && (draining || !matches!(outcome, Some(updates::TurnEnd::EndTurn)))
            {
                *terminal_to_view = completed_record
                    .take()
                    .map(|id| (Arc::clone(&turn_backend), id));
            }

            if draining && outcome.is_some() {
                self.wait_for_background_cancel(&entry).await;
                self.abandon_open_tools(&req, &mut state, &cx)?;
                return responder.respond(self.stop_response(acp::StopReason::Cancelled, &state));
            }
            if draining
                && matches!(&event, dto::SessionEvent::CompactionFailed(_))
                && let Some(update) = state.settle_compaction(acp::CompactionStatus::Cancelled)
            {
                cx.send_notification(acp::SessionNotification::new(
                    req.session_id.clone(),
                    update,
                ))?;
                continue;
            }
            if outcome.is_some()
                && !matches!(outcome, Some(updates::TurnEnd::Cancelled))
                && let Some(update) = state.settle_compaction(acp::CompactionStatus::Failed)
            {
                cx.send_notification(acp::SessionNotification::new(
                    req.session_id.clone(),
                    update,
                ))?;
            }
            match outcome {
                Some(updates::TurnEnd::EndTurn) => {}
                Some(updates::TurnEnd::Cancelled) => {
                    tracing::info!(session = %req.session_id, "turn cancelled (interrupted)");
                    self.wait_for_background_cancel(&entry).await;
                    self.abandon_open_tools(&req, &mut state, &cx)?;
                    return responder
                        .respond(self.stop_response(acp::StopReason::Cancelled, &state));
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
                        tracing::info!(
                            session = %req.session_id,
                            step_outcome = ?outcome,
                            "step failed"
                        );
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
            self.wait_for_background_cancel(&entry).await;
            self.abandon_open_tools(&req, &mut state, &cx)?;
            return responder.respond(self.stop_response(acp::StopReason::Cancelled, &state));
        }
        tracing::warn!(session = %req.session_id, "event stream ended without a terminal event");
        if let Some(update) = state.settle_compaction(acp::CompactionStatus::Failed) {
            cx.send_notification(acp::SessionNotification::new(
                req.session_id.clone(),
                update,
            ))?;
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
    ) -> Result<Option<(PromptStream, Option<String>)>, AcpError> {
        // Release 0.8.5: slash-command routing — official
        // `detectSlashCommand` + catalog. `/compact` is a builtin; a listed
        // command runs as a command; an advertised skill id (Release 0.9.0)
        // attaches the skill over a normal prompt with the text VERBATIM
        // (official parity: "as an @skill mention does elsewhere" — the
        // server loads the skill from the structured attachment, it does not
        // parse text); anything else prompts normally. Fetch failures
        // degrade to a normal prompt.
        let slash = detect_slash_command(text);
        let (command, skill_id) = match &slash {
            Some((name, args)) if name != "compact" => {
                let commands = self.backend.list_commands(cwd).await.unwrap_or_default();
                if commands.iter().any(|c| {
                    c.get("name").and_then(serde_json::Value::as_str) == Some(name.as_str())
                }) {
                    (Some((name, args)), None)
                } else {
                    let skills = self.backend.list_skills(cwd).await.unwrap_or_default();
                    let is_skill = skills.iter().any(|s| {
                        s.get("id").and_then(serde_json::Value::as_str) == Some(name.as_str())
                    });
                    (None, is_skill.then_some(name))
                }
            }
            _ => (None, None),
        };
        let submit = async |backend: &dyn OpenCodeBackend| {
            if slash.as_ref().is_some_and(|(n, _)| n == "compact") {
                backend.compact(session_id).await
            } else if let Some((name, args)) = command {
                backend.command(session_id, name, args, files).await
            } else {
                let skills = skill_id.map(std::slice::from_ref).unwrap_or_default();
                backend.prompt(session_id, text, files, skills, None).await
            }
        };
        if detached {
            let settled = tokio::time::timeout(std::time::Duration::from_secs(1), async {
                while !cancelled() && stream.backend.active_sessions().await?.contains(session_id) {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
                Ok::<_, anyhow::Error>(())
            })
            .await;
            if !matches!(settled, Ok(Ok(()))) {
                return Err(
                    AcpError::internal_error().data("steering fallback session is not idle")
                );
            }
        }
        if cancelled() {
            return Ok(None);
        }
        let mut submitted = submit(stream.backend.as_ref()).await;
        if let Err(error) = &submitted
            && !recovered
            && !detached
        {
            match self.backend.recover_turn(error).await {
                Ok(true) => {
                    stream.backend = self.prompt_backend();
                    stream.events =
                        stream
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
                Ok(false) => {}
                Err(e) => {
                    return Err(AcpError::new(
                        agent_client_protocol::ErrorCode::INTERNAL_ERROR,
                        format!("prompt failed: {error}; {e}"),
                    ));
                }
            }
        }
        let inbox_id = match submitted {
            Ok(id) => id,
            Err(e) => {
                tracing::error!(error = %e, "backend prompt failed");
                return Err(AcpError::internal_error().data(format!("prompt failed: {e}")));
            }
        };
        let inbox_id = inbox_id.filter(|id| !id.is_empty());
        if detached && inbox_id.is_none() {
            return Err(
                AcpError::internal_error().data("steering fallback did not return an inbox ID")
            );
        }
        Ok(Some((stream, inbox_id)))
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
