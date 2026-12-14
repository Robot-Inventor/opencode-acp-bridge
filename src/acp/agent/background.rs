use super::*;

impl AgentService {
    pub(super) fn spawn_background_listener(
        self: &Arc<Self>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let svc = Arc::clone(self);
        let task_cx = cx.clone();
        cx.spawn(async move { svc.background_listener_loop(task_cx).await })
    }

    async fn background_listener_loop(
        self: Arc<Self>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let mut attempt = 0u32;
        let attached: AttachedSessions = {
            let agent = Arc::downgrade(&self);
            Arc::new(move |gap_start| {
                agent.upgrade().map_or_else(Vec::new, |agent| {
                    agent
                        .sessions
                        .lock()
                        .expect("sessions lock")
                        .iter()
                        .filter(|(_, entry)| {
                            gap_start.is_none() || !entry.in_turn.load(Ordering::Acquire)
                        })
                        .flat_map(|(id, entry)| {
                            let mut attached = vec![(id.0.to_string(), None)];
                            attached.extend(entry.recovery_floors.iter().map(|(id, floor)| {
                                (id.clone(), Some(RecoveryFloor::Loaded(floor.clone())))
                            }));
                            if gap_start.is_some_and(|start| {
                                entry
                                    .last_local_turn
                                    .lock()
                                    .expect("local turn lock")
                                    .is_some_and(|finished| finished >= start)
                            }) {
                                attached.extend(
                                    entry
                                        .local_terminals
                                        .lock()
                                        .expect("local terminal lock")
                                        .iter()
                                        .map(|(id, terminal)| {
                                            (
                                                id.clone(),
                                                Some(RecoveryFloor::Terminal(terminal.clone())),
                                            )
                                        }),
                                );
                            }
                            attached
                        })
                        .collect()
                })
            })
        };
        let mut stream = loop {
            match self.backend.event_stream_global(attached.clone()).await {
                Ok(stream) => break stream,
                Err(e) => {
                    tracing::warn!(
                        attempt,
                        error = %e,
                        "background listener: server-wide event stream connect failed"
                    );
                    attempt += 1;
                    tokio::time::sleep(crate::opencode::sse::backoff(attempt)).await;
                }
            }
        };
        tracing::debug!("background listener: server-wide event stream connected");
        let mut projectors: HashMap<acp::SessionId, updates::MappingState> = HashMap::new();
        let mut child_parents = HashMap::new();
        while let Some(event) = stream.next().await {
            let (event, terminal) = match &event {
                dto::SessionEvent::TerminalRecord { event, message_id } => {
                    (event.as_ref(), Some(message_id.as_str()))
                }
                event => (event, None),
            };
            if matches!(
                event,
                dto::SessionEvent::StreamReconnected { complete: false }
            ) {
                for entry in self.sessions.lock().expect("sessions lock").values() {
                    if !entry.in_turn.load(Ordering::Acquire) {
                        entry.reset_cursor_timeline();
                    }
                }
                continue;
            }
            if self
                .handle_background_event(event, terminal, &mut projectors, &mut child_parents, &cx)
                .await
                .is_err()
            {
                tracing::debug!("background listener ending: client connection gone");
                break;
            }
        }
        Ok(())
    }

    async fn handle_background_event(
        self: &Arc<Self>,
        event: &dto::SessionEvent,
        terminal: Option<&str>,
        projectors: &mut HashMap<acp::SessionId, updates::MappingState>,
        child_parents: &mut HashMap<String, String>,
        cx: &ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        if let dto::SessionEvent::CatalogUpdated(catalog) = event {
            tracing::debug!(
                kind = %catalog.kind,
                directory = ?catalog.location.as_ref().map(|l| &l.directory),
                "catalog source changed — reloading command/skill catalogs"
            );
            let directory = catalog.location.as_ref().map(|l| l.directory.clone());
            let targets: Vec<acp::SessionId> = {
                let sessions = self.sessions.lock().expect("sessions lock");
                let matched = directory
                    .as_deref()
                    .map(|dir| {
                        sessions
                            .iter()
                            .filter(|(_, e)| e.cwd == dir)
                            .map(|(id, _)| id.clone())
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                if matched.is_empty() {
                    sessions.keys().cloned().collect()
                } else {
                    matched
                }
            };
            for session_id in targets {
                self.spawn_commands_push(&session_id, cx, false);
            }
            return Ok(());
        }
        if let dto::SessionEvent::SessionCreated(created) = event {
            if let (Some(child_id), Some(parent_id)) =
                (created.sessionID.as_deref(), created.parentID.as_deref())
            {
                child_parents.insert(child_id.to_owned(), parent_id.to_owned());
                tracing::debug!(
                    parent = %parent_id,
                    child = %child_id,
                    "background listener learned a child session"
                );
                let parent_sid = acp::SessionId::from(parent_id.to_string());
                let parent_entry = self.session_entry(&parent_sid);
                if let Some(parent_entry) =
                    parent_entry.filter(|e| !e.in_turn.load(Ordering::Acquire))
                {
                    let outcome = {
                        let mut tracker = parent_entry.subagents.lock().expect("subagents lock");
                        updates::track_event(&mut tracker, event, parent_id)
                    };
                    if let Some((child_id, call_id, meta)) = outcome.announce {
                        self.background_announce(
                            &parent_sid,
                            &parent_entry,
                            (&child_id, &call_id, Some(meta)),
                            projectors,
                            cx,
                        )
                        .await?;
                    }
                }
            }
            return Ok(());
        }

        if matches!(
            event,
            dto::SessionEvent::ModelUpdated(_) | dto::SessionEvent::ProviderUpdated(_)
        ) {
            let idle: Vec<(acp::SessionId, Arc<SessionEntry>)> = self
                .sessions
                .lock()
                .expect("sessions lock")
                .iter()
                .filter(|(_, entry)| !entry.in_turn.load(Ordering::Acquire))
                .map(|(sid, entry)| (sid.clone(), entry.clone()))
                .collect();
            for (sid, entry) in idle {
                self.push_config_options(&sid, &entry, cx).await;
            }
            return Ok(());
        }

        let Some(session_id) = updates::event_session_id(event) else {
            return Ok(());
        };

        if let dto::SessionEvent::RevertCommitted(revert) = event {
            let Some(entry) = self.session_entry(&acp::SessionId::from(revert.sessionID.clone()))
            else {
                return Ok(());
            };
            if entry.in_turn.load(Ordering::Acquire) {
                entry.rewind_reset_pending.store(true, Ordering::Release);
                tracing::debug!(
                    session = %revert.sessionID,
                    "remote rewind committed during a turn — resetting after the turn ends"
                );
                return Ok(());
            }
            entry.reset_after_rewind();
            tracing::info!(
                session = %revert.sessionID,
                "remote rewind committed — dropped stale cursors, staged paths, and undelivered prompts"
            );
            return Ok(());
        }

        if let Some(parent_id) = child_parents.get(session_id) {
            let parent_sid = acp::SessionId::from(parent_id.clone());
            let child_sid = acp::SessionId::from(session_id.to_string());
            self.project_registered_child_inbox(event, &child_sid, cx)?;
            if let Some(parent_entry) = self.session_entry(&parent_sid) {
                if parent_entry.in_turn.load(Ordering::Acquire) {
                    return Ok(());
                }
                return self
                    .route_background_child(event, session_id, &parent_entry, projectors, cx)
                    .await;
            }
        }

        let session_id = acp::SessionId::from(session_id.to_string());
        let Some(entry) = self.session_entry(&session_id) else {
            return Ok(());
        };

        let (ready_prompt, stage_remote_turn) = {
            let mut inbox = entry.remote_inbox.lock().expect("remote inbox lock");
            let stage = inbox.background_starts_user_turn(event);
            let id = inbox.observe(event);
            if id.is_some() {
                entry.inbox_changed.notify_waiters();
            }
            let ready = id.filter(|id| inbox.is_ready(id));
            (
                ready,
                stage && ready.is_some() && !entry.in_turn.load(Ordering::Acquire),
            )
        };
        if let Some(id) = ready_prompt {
            if stage_remote_turn {
                self.stage_pending(&session_id, Some(child_parents)).await;
                self.publish_live_start(&entry, &session_id, id, cx).await?;
            }
            let mut inbox = entry.remote_inbox.lock().expect("remote inbox lock");
            if !entry.in_turn.load(Ordering::Acquire)
                && let Some(payload) = inbox.take_delivered(id)
            {
                return publish_inbox_message(&entry, &payload, id, &session_id, cx);
            }
            return Ok(());
        }

        if entry.in_turn.load(Ordering::Acquire) {
            return Ok(());
        }

        let mut tracker_outcome = {
            let mut tracker = entry.subagents.lock().expect("subagents lock");
            updates::track_event(&mut tracker, event, session_id.0.as_ref())
        };
        if let Some((child_id, call_id, meta)) = self.take_card_link(&mut tracker_outcome) {
            self.background_announce(
                &session_id,
                &entry,
                (&child_id, &call_id, meta),
                projectors,
                cx,
            )
            .await?;
        }
        self.publish_tracker_completion(&session_id, &entry, &tracker_outcome, cx)?;

        if let dto::SessionEvent::InboxEnqueued(inbox) = event {
            if self.show_synthetic
                && let Some(payload) = inbox
                    .item
                    .as_ref()
                    .filter(|item| item.kind.as_deref() == Some("synthetic"))
                    .and_then(|item| item.payload.as_ref())
                    .filter(|payload| payload.text.is_some())
            {
                return publish_inbox_message(&entry, payload, &inbox.inboxID, &session_id, cx);
            }
            return Ok(());
        }

        if self
            .track_agent_model(&session_id, event, &entry, cx, true)
            .await?
        {
            return Ok(());
        }

        if matches!(
            event,
            dto::SessionEvent::ExecutionSucceeded(_)
                | dto::SessionEvent::ExecutionFailed(_)
                | dto::SessionEvent::ExecutionInterrupted(_)
        ) {
            if let Some(mut state) = projectors.remove(&session_id) {
                let status = match updates::stop_update(event) {
                    Some(updates::TurnEnd::Cancelled) => acp::CompactionStatus::Cancelled,
                    _ => acp::CompactionStatus::Failed,
                };
                if let Some(update) = state.settle_compaction(status) {
                    entry.publish_update(&session_id, update, cx)?;
                }
            }
            if let Some(terminal) = terminal {
                entry.publish_cursor(&session_id, cx, |timeline| timeline.end(terminal))?;
            }
            return Ok(());
        }

        let state = projectors
            .entry(session_id.clone())
            .or_insert_with(|| self.background_mapping_state(&session_id, &entry));
        state.open_compaction = Arc::clone(&entry.open_compaction);
        self.collect_step_files(&session_id.0, event, &entry);
        if matches!(event, dto::SessionEvent::UsageUpdated(_)) {
            state.context_limit = *entry.context_limit.lock().expect("context_limit lock");
        }
        self.publish_tracked_updates(
            &session_id,
            &entry,
            tracker_outcome.project(event, state),
            cx,
        )
    }

    async fn route_background_child(
        self: &Arc<Self>,
        event: &dto::SessionEvent,
        child_id: &str,
        parent_entry: &Arc<SessionEntry>,
        projectors: &mut HashMap<acp::SessionId, updates::MappingState>,
        cx: &ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let child_sid = acp::SessionId::from(child_id.to_string());
        if matches!(
            event,
            dto::SessionEvent::ExecutionSucceeded(_)
                | dto::SessionEvent::ExecutionFailed(_)
                | dto::SessionEvent::ExecutionInterrupted(_)
        ) {
            projectors.remove(&child_sid);
            let Some(end) = updates::child_end_of(event) else {
                return Ok(());
            };
            let settle = {
                let mut tracker = parent_entry.subagents.lock().expect("subagents lock");
                tracker.mark_child_finished(child_id, end)
            };
            if let Some(settle) = settle
                && let Some(parent_sid) = self.attached_session_id(parent_entry)
            {
                self.settle_subagent_card(&parent_sid, &settle, parent_entry, cx)?;
            }
            return Ok(());
        }
        let child_state = projectors.entry(child_sid.clone()).or_insert_with(|| {
            self.mapping_state(parent_entry, parent_entry.replayed_message(child_id))
        });
        if self.zed_git_add
            && matches!(event, dto::SessionEvent::StepEnded(_))
            && let Some(root_sid) = self.attached_session_id(parent_entry)
        {
            self.collect_step_files(&root_sid.0, event, parent_entry);
        }
        let Some((child_updates, card)) = parent_entry.project_child(event, child_id, child_state)
        else {
            return Ok(());
        };
        let registered_inbox = self.project_registered_child_inbox(event, &child_sid, cx)?;
        publish_child_updates(child_updates, &child_sid, registered_inbox, cx)?;
        if let Some(card) = card
            && let Some(parent_sid) = self.attached_session_id(parent_entry).filter(|sid| {
                projectors
                    .get(sid)
                    .is_some_and(|state| state.is_introduced(&card.0))
            })
        {
            notify(cx, &parent_sid, self.child_card_update(child_id, card))?;
        }
        Ok(())
    }

    fn attached_session_id(&self, entry: &Arc<SessionEntry>) -> Option<acp::SessionId> {
        self.sessions
            .lock()
            .expect("sessions lock")
            .iter()
            .find(|(_, candidate)| Arc::ptr_eq(candidate, entry))
            .map(|(id, _)| id.clone())
    }

    async fn background_announce(
        self: &Arc<Self>,
        parent_sid: &acp::SessionId,
        entry: &Arc<SessionEntry>,
        card: CardLink<&str>,
        projectors: &mut HashMap<acp::SessionId, updates::MappingState>,
        cx: &ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let state = projectors
            .entry(parent_sid.clone())
            .or_insert_with(|| self.background_mapping_state(parent_sid, entry));
        let child_id = card.0;
        if self
            .publish_subagent_card(parent_sid, entry, card, state, cx)
            .is_ok()
        {
            for event in entry.drain_child(child_id) {
                self.route_background_child(&event, child_id, entry, projectors, cx)
                    .await?;
            }
        }
        Ok(())
    }

    fn background_mapping_state(
        &self,
        session: &acp::SessionId,
        entry: &SessionEntry,
    ) -> updates::MappingState {
        self.full_state(entry, entry.replayed_message(&session.0))
    }
}
