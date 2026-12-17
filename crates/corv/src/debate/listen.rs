use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::{sync::oneshot, time::Instant};
use turso::Connection;

use super::actor::{Actor, Deadline, DeadlineKind};
use super::messages::{
    DebateActionOutcome, DebateContribution, DebateParticipantView, DebateProposalSummary, DebateResponse,
    DebateRoomStateView, DebateRoomStatus, DebateToolKind, DebateToolReply, resolve_hint,
};
use super::storage::{self, LedgerKind, MicRow};
use super::types::{
    DebateEndKind, DebateError, DebateMember, DebateParticipantId, DebateRefusal, DebateRoomChange, DebateRoomId,
};

const LISTEN_WAIT: Duration = Duration::from_secs(30);

struct ListenOptions {
    force: bool,
    timed_out: bool,
    allow_grant: bool,
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

pub(super) async fn room_for(
    conn: &Connection,
    caller: Option<DebateParticipantId>,
) -> Result<(DebateParticipantId, DebateRoomId), DebateError> {
    let participant = caller.ok_or(DebateError::NotParticipant)?;
    let room = storage::participant_room(conn, participant)
        .await?
        .ok_or(DebateError::NotParticipant)?;
    Ok((participant, room))
}

pub(super) async fn view(
    conn: &Connection,
    room_id: DebateRoomId,
    caller: DebateParticipantId,
) -> Result<DebateRoomStateView, DebateError> {
    let room = storage::load_room(conn, room_id)
        .await?
        .ok_or(DebateError::UnknownRoom)?;
    let participants = storage::load_participants(conn, room_id).await?;
    let participant = participants
        .iter()
        .find(|p| p.id == caller)
        .ok_or(DebateError::NotParticipant)?;
    let queue = storage::queue_list(conn, room_id).await?;
    let mic = storage::mic_load(conn, room_id).await?;
    let proposals = storage::proposals(conn, room_id).await?;
    let ledger = storage::read_ledger_since(conn, room_id, 0).await?;
    let completed = ledger
        .iter()
        .filter(|entry| entry.kind == LedgerKind::Speak)
        .count()
        .min(u32::MAX as usize) as u32;
    let live_proposals: Vec<_> = proposals
        .into_iter()
        .filter(|p| p.live)
        .map(|p| DebateProposalSummary {
            id: p.id,
            title: p.title,
        })
        .collect();
    let holder = mic.as_ref().and_then(|m| m.holder_id);
    let remaining = mic.as_ref().and_then(|m| {
        m.granted_at.map(|at| {
            (at.saturating_add(m.window_seconds.saturating_mul(1000))
                .saturating_sub(now_ms())
                .max(0) as u64)
                .div_ceil(1000)
        })
    });
    let paused = matches!(room.status, DebateRoomStatus::Paused);
    let has_mic = holder == Some(caller);
    let can_propose = !paused
        && !participant.muted
        && has_mic
        && completed >= room.config.min_completed_speaks
        && live_proposals.len() < room.config.max_live_proposals as usize;
    Ok(DebateRoomStateView {
        question: room.question,
        caller_roles: participant.roles.clone(),
        participants: participants
            .iter()
            .map(|p| DebateParticipantView {
                id: p.id,
                label: p.label.clone(),
                roles: p.roles.clone(),
            })
            .collect(),
        completed_speaking_turns: completed,
        min_completed_speaks: room.config.min_completed_speaks,
        max_live_proposals: room.config.max_live_proposals,
        live_proposals,
        current_agreement: storage::current_agreement(conn, room_id, caller).await?,
        config: room.config,
        mic_holder: holder.map(DebateMember::Participant),
        caller_has_mic: has_mic,
        mic_remaining_secs: remaining,
        queue: queue
            .iter()
            .map(|entry| DebateMember::Participant(entry.participant_id))
            .collect(),
        caller_queue_position: queue
            .iter()
            .position(|entry| entry.participant_id == caller)
            .map(|index| index as u32 + 1),
        paused,
        muted: participant.muted,
        can_propose,
        outcome: room.outcome,
    })
}

fn reply(room: DebateRoomStateView, outcome: DebateActionOutcome, tool: DebateToolKind) -> DebateToolReply {
    let hint = resolve_hint(&room, &outcome, tool);
    DebateToolReply {
        outcome,
        room,
        _hint: hint,
    }
}

impl Actor {
    pub(super) async fn handle_listen(
        &mut self,
        caller: Option<DebateParticipantId>,
        reply_to: oneshot::Sender<Result<DebateResponse, DebateError>>,
    ) {
        let conn = match self.database.connect() {
            Ok(conn) => conn,
            Err(error) => {
                let _ = reply_to.send(Err(error.into()));
                return;
            }
        };
        let (participant, room) = match room_for(&conn, caller).await {
            Ok(pair) => pair,
            Err(error) => {
                let _ = reply_to.send(Err(error));
                return;
            }
        };
        if let Some(old) = self.listen_waiters.remove(&participant) {
            let result = view(&conn, room, participant).await.map(|state| {
                DebateResponse::Listen(reply(
                    state,
                    DebateActionOutcome::ListenSuperseded,
                    DebateToolKind::Listen,
                ))
            });
            let _ = old.send(result);
            self.deadlines
                .retain(|d| !matches!(d.kind, DeadlineKind::ListenWait(id) if id == participant));
        }
        if self
            .deliver_listen(
                conn,
                reply_to,
                participant,
                room,
                ListenOptions {
                    force: false,
                    timed_out: false,
                    allow_grant: true,
                },
            )
            .await
        {
            self.wake_waiters(room).await;
        }
    }

    async fn deliver_listen(
        &mut self,
        mut conn: Connection,
        reply_to: oneshot::Sender<Result<DebateResponse, DebateError>>,
        participant: DebateParticipantId,
        room: DebateRoomId,
        options: ListenOptions,
    ) -> bool {
        let ListenOptions {
            force,
            timed_out,
            allow_grant,
        } = options;
        if reply_to.is_closed() {
            return false;
        }
        let prepared = async {
            let cursor = storage::read_cursor(&conn, room, participant).await?;
            let entries = storage::read_ledger_since(&conn, room, cursor.unwrap_or(0)).await?;
            let mut state = view(&conn, room, participant).await?;
            let interrupted = storage::mic_load(&conn, room)
                .await?
                .is_some_and(|mic| mic.interrupted_grant && mic.holder_id == Some(participant));
            let should_grant = allow_grant
                && !state.paused
                && !state.muted
                && state.outcome.is_none()
                && (interrupted || (state.mic_holder.is_none() && state.caller_queue_position == Some(1)));
            if cursor.is_some() && entries.is_empty() && !force && !should_grant {
                return Ok(None);
            }
            let sequence = entries
                .last()
                .map(|e| e.sequence)
                .unwrap_or(cursor.unwrap_or(0));
            let proposals = storage::proposals(&conn, room).await?;
            let new_proposals = entries
                .iter()
                .filter_map(|e| {
                    e.proposal_id.and_then(|id| {
                        proposals
                            .iter()
                            .find(|p| p.id == id)
                            .map(|p| DebateProposalSummary {
                                id,
                                title: p.title.clone(),
                            })
                    })
                })
                .collect();
            let contributions = entries
                .iter()
                .filter(|e| matches!(e.kind, LedgerKind::Speak | LedgerKind::OperatorComment))
                .map(|e| DebateContribution {
                    speaker: e
                        .author_id
                        .map(DebateMember::Participant)
                        .unwrap_or(DebateMember::User),
                    timestamp: e.created_at,
                    markdown: e.markdown.clone(),
                })
                .collect();
            if should_grant {
                let window = i64::try_from(state.config.mic_timeout_secs).unwrap_or(i64::MAX);
                let tx = conn.transaction().await?;
                storage::mic_set(
                    &tx,
                    &MicRow {
                        room_id: room,
                        holder_id: Some(participant),
                        granted_at: Some(now_ms()),
                        window_seconds: window,
                        interrupted_grant: false,
                    },
                )
                .await?;
                storage::queue_remove(&tx, room, participant).await?;
                state = view(&tx, room, participant).await?;
                tx.commit().await?;
            }
            let outcome = if timed_out && entries.is_empty() {
                DebateActionOutcome::NothingNew
            } else {
                DebateActionOutcome::Briefing {
                    contributions,
                    new_proposals,
                }
            };
            Ok(Some((
                reply(state, outcome, DebateToolKind::Listen),
                sequence,
                should_grant,
            )))
        }
        .await;
        match prepared {
            Err(error) => {
                let _ = reply_to.send(Err(error));
            }
            Ok(None) => {
                self.listen_waiters.insert(participant, reply_to);
                self.deadlines.push(Deadline {
                    at: Instant::now() + LISTEN_WAIT,
                    kind: DeadlineKind::ListenWait(participant),
                });
            }
            Ok(Some((result, sequence, granted))) => {
                let grant_duration = Duration::from_secs(result.room.config.mic_timeout_secs.min(i64::MAX as u64));
                if reply_to.send(Ok(DebateResponse::Listen(result))).is_ok() {
                    if let Err(error) = storage::advance_cursor(&conn, room, participant, sequence).await {
                        tracing::warn!(error = %error, "Debate cursor advance failed");
                    }
                    if granted {
                        let now = Instant::now();
                        self.deadlines.push(Deadline {
                            at: now.checked_add(grant_duration).unwrap_or(now),
                            kind: DeadlineKind::MicExpiry(room),
                        });
                        self.emit_room_changed(room, DebateRoomChange::MicChanged);
                        self.emit_room_changed(room, DebateRoomChange::QueueChanged);
                        return true;
                    }
                } else if granted {
                    if let Err(error) = self.release_mic(room).await {
                        tracing::warn!(error = %error, "Debate mic rollback failed");
                    }
                    self.emit_room_changed(room, DebateRoomChange::QueueChanged);
                    return true;
                }
            }
        }
        false
    }

    pub(super) async fn handle_raise_hand(
        &mut self,
        caller: Option<DebateParticipantId>,
    ) -> Result<DebateResponse, DebateError> {
        self.hand(caller, true).await
    }
    pub(super) async fn handle_lower_hand(
        &mut self,
        caller: Option<DebateParticipantId>,
    ) -> Result<DebateResponse, DebateError> {
        self.hand(caller, false).await
    }

    async fn hand(&mut self, caller: Option<DebateParticipantId>, raise: bool) -> Result<DebateResponse, DebateError> {
        let result = async {
            let conn = self.database.connect()?;
            let (participant, room) = room_for(&conn, caller).await?;
            let state = view(&conn, room, participant).await?;
            let refusal = if state.outcome.is_some() {
                Some(DebateRefusal::RoomClosed)
            } else if raise && state.paused {
                Some(DebateRefusal::Paused)
            } else if raise && state.muted {
                Some(DebateRefusal::Muted)
            } else {
                None
            };
            let changed = refusal.is_none()
                && if raise {
                    state.caller_queue_position.is_none() && !state.caller_has_mic
                } else {
                    state.caller_queue_position.is_some()
                };
            if changed {
                if raise {
                    storage::queue_push(&conn, room, participant, now_ms()).await?;
                } else {
                    storage::queue_remove(&conn, room, participant).await?;
                }
                self.emit_room_changed(room, DebateRoomChange::QueueChanged);
            }
            let state = view(&conn, room, participant).await?;
            let outcome = match refusal {
                Some(refusal) => DebateActionOutcome::Refused {
                    refusal,
                    current_agreement: state.current_agreement,
                    proposal: None,
                    mic_remaining_secs: state.mic_remaining_secs,
                },
                None => DebateActionOutcome::Accepted,
            };
            let tool = if raise {
                DebateToolKind::RaiseHand
            } else {
                DebateToolKind::LowerHand
            };
            let result = reply(state, outcome, tool);
            Ok::<_, DebateError>((
                if raise {
                    DebateResponse::RaiseHand(result)
                } else {
                    DebateResponse::LowerHand(result)
                },
                changed,
                room,
            ))
        }
        .await;
        let (response, changed, room) = result?;
        if changed {
            self.wake_waiters(room).await;
        }
        Ok(response)
    }

    pub(super) async fn wake_waiters(&mut self, room: DebateRoomId) {
        self.wake_waiters_with_grant(room, true).await;
    }

    pub(super) async fn wake_waiters_without_grant(&mut self, room: DebateRoomId) {
        self.wake_waiters_with_grant(room, false).await;
    }

    async fn wake_waiters_with_grant(&mut self, room: DebateRoomId, allow_grant: bool) {
        let Ok(conn) = self.database.connect() else { return };
        let Ok(queue) = storage::queue_list(&conn, room).await else {
            return;
        };
        let mut ids: Vec<_> = queue.iter().map(|entry| entry.participant_id).collect();
        for participant in self.listen_waiters.keys() {
            if !ids.contains(participant) {
                ids.push(*participant);
            }
        }
        for participant in ids {
            let Ok(conn) = self.database.connect() else { continue };
            if !matches!(storage::participant_room(&conn, participant).await, Ok(Some(id)) if id == room) {
                continue;
            }
            if let Some(request) = self.listen_waiters.remove(&participant) {
                self.deadlines
                    .retain(|d| !matches!(d.kind, DeadlineKind::ListenWait(id) if id == participant));
                let _ = self
                    .deliver_listen(
                        conn,
                        request,
                        participant,
                        room,
                        ListenOptions {
                            force: true,
                            timed_out: false,
                            allow_grant,
                        },
                    )
                    .await;
            }
        }
    }

    pub(super) async fn release_mic(&mut self, room: DebateRoomId) -> Result<(), DebateError> {
        let conn = self.database.connect()?;
        if let Some(mut mic) = storage::mic_load(&conn, room).await?
            && mic.holder_id.is_some()
        {
            mic.holder_id = None;
            mic.granted_at = None;
            mic.interrupted_grant = false;
            storage::mic_set(&conn, &mic).await?;
            self.deadlines
                .retain(|d| !matches!(d.kind, DeadlineKind::MicExpiry(id) if id == room));
            self.emit_room_changed(room, DebateRoomChange::MicChanged);
        }
        Ok(())
    }

    pub(super) async fn handle_expiry(&mut self, kind: DeadlineKind) {
        match kind {
            DeadlineKind::MicExpiry(room) => {
                if let Err(error) = self.release_mic(room).await {
                    tracing::warn!(error = %error, "Debate mic expiry failed");
                }
                self.wake_waiters(room).await;
            }
            DeadlineKind::ListenWait(participant) => {
                if let Some(request) = self.listen_waiters.remove(&participant) {
                    match self.database.connect() {
                        Ok(conn) => match room_for(&conn, Some(participant)).await {
                            Ok((_, room)) => {
                                if self
                                    .deliver_listen(
                                        conn,
                                        request,
                                        participant,
                                        room,
                                        ListenOptions {
                                            force: true,
                                            timed_out: true,
                                            allow_grant: true,
                                        },
                                    )
                                    .await
                                {
                                    self.wake_waiters(room).await;
                                }
                            }
                            Err(error) => {
                                let _ = request.send(Err(error));
                            }
                        },
                        Err(error) => {
                            let _ = request.send(Err(error.into()));
                        }
                    }
                }
            }
            DeadlineKind::FlowTimeout(room) => {
                if let Err(error) = self.end_room(room, DebateEndKind::Timeout).await {
                    tracing::warn!(%error, "Debate Flow timeout failed");
                }
            }
        }
    }
}
