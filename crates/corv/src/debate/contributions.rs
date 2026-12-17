use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::oneshot;

use super::actor::{Actor, OffLoopResult};
use super::listen::{room_for, view};
use super::messages::{
    DebateActionOutcome, DebateContent, DebateContribution, DebateLedgerEntry, DebateProposalSummary,
    DebateProposalView, DebateResponse, DebateRoomStateView, DebateToolKind, DebateToolReply, resolve_hint,
};
use super::storage::{self, LedgerEntry, LedgerKind, ProposalRow};
use super::types::{
    DebateError, DebateMember, DebateParticipantId, DebateProposalId, DebateRefusal, DebateRoomChange, DebateRoomId,
};

pub(super) struct PendingContribution {
    reply_to: oneshot::Sender<Result<DebateResponse, DebateError>>,
    proposal: Option<(String, String)>,
    room: DebateRoomId,
    grant: i64,
    received_at: i64,
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

fn refused(state: &DebateRoomStateView, refusal: DebateRefusal) -> DebateActionOutcome {
    DebateActionOutcome::Refused {
        refusal,
        current_agreement: state.current_agreement,
        proposal: None,
        mic_remaining_secs: if state.caller_has_mic {
            state.mic_remaining_secs
        } else {
            None
        },
    }
}

fn reply(state: DebateRoomStateView, outcome: DebateActionOutcome, propose: bool) -> DebateResponse {
    let tool = if propose {
        DebateToolKind::Propose
    } else {
        DebateToolKind::Speak
    };
    let hint = resolve_hint(&state, &outcome, tool);
    let reply = DebateToolReply {
        outcome,
        room: state,
        _hint: hint,
    };
    if propose {
        DebateResponse::Propose(reply)
    } else {
        DebateResponse::Speak(reply)
    }
}

/// An intermediate directory may still be replaced between canonicalization and opening.
fn read_file(root: PathBuf, input: String) -> Result<String, DebateRefusal> {
    let has_scheme = input.split_once(':').is_some_and(|(scheme, _)| {
        !scheme.is_empty()
            && scheme
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    });
    if input.trim().is_empty() || has_scheme || input.contains('\0') || input.starts_with('[') || input.starts_with('<')
    {
        return Err(DebateRefusal::InvalidInput);
    }
    let root = std::fs::canonicalize(root).map_err(|_| DebateRefusal::InvalidInput)?;
    let path = Path::new(&input);
    let path = if path.is_absolute() {
        path.to_path_buf()
    } else {
        root.join(path)
    };
    let path = std::fs::canonicalize(path).map_err(|_| DebateRefusal::InvalidInput)?;
    if !path.starts_with(&root) {
        return Err(DebateRefusal::FileOutsideWorkspace);
    }
    std::fs::read_to_string(path).map_err(|_| DebateRefusal::InvalidInput)
}

impl Actor {
    pub(super) async fn handle_speak(
        &mut self,
        caller: Option<DebateParticipantId>,
        content: DebateContent,
        reply_to: oneshot::Sender<Result<DebateResponse, DebateError>>,
    ) {
        self.submit_contribution(caller, content, None, reply_to)
            .await;
    }
    pub(super) async fn handle_propose(
        &mut self,
        caller: Option<DebateParticipantId>,
        title: String,
        answer: String,
        argument: DebateContent,
        reply_to: oneshot::Sender<Result<DebateResponse, DebateError>>,
    ) {
        self.submit_contribution(caller, argument, Some((title, answer)), reply_to)
            .await;
    }

    async fn submit_contribution(
        &mut self,
        caller: Option<DebateParticipantId>,
        content: DebateContent,
        proposal: Option<(String, String)>,
        reply_to: oneshot::Sender<Result<DebateResponse, DebateError>>,
    ) {
        let propose = proposal.is_some();
        let received_at = now_ms();
        let prepared = async {
            let conn = self.database.connect()?;
            let (participant, room) = room_for(&conn, caller).await?;
            let state = view(&conn, room, participant).await?;
            let mic = storage::mic_load(&conn, room).await?;
            let grant = mic
                .as_ref()
                .filter(|m| m.holder_id == Some(participant))
                .and_then(|m| m.granted_at);
            let expired = mic
                .as_ref()
                .and_then(|m| {
                    m.granted_at
                        .map(|at| received_at >= at.saturating_add(m.window_seconds.saturating_mul(1000)))
                })
                .unwrap_or(false);
            let refusal = if state.outcome.is_some() {
                Some(DebateRefusal::RoomClosed)
            } else if state.paused {
                Some(DebateRefusal::Paused)
            } else if state.muted {
                Some(DebateRefusal::Muted)
            } else if grant.is_none() {
                Some(DebateRefusal::MicNotHeld)
            } else if expired {
                Some(DebateRefusal::MicExpired)
            } else if self.pending_contributions.contains_key(&participant) {
                Some(DebateRefusal::InvalidInput)
            } else if propose && state.completed_speaking_turns < state.min_completed_speaks {
                Some(DebateRefusal::ProposalMinimumNotMet)
            } else {
                None
            };
            if let Some(reason) = refusal {
                return Ok::<_, DebateError>(Err(reply(state.clone(), refused(&state, reason), propose)));
            }
            if let Some((title, answer)) = &proposal
                && (title.trim().is_empty() || answer.trim().is_empty())
            {
                return Ok(Err(reply(
                    state.clone(),
                    refused(&state, DebateRefusal::InvalidInput),
                    propose,
                )));
            }
            let root = match &content {
                DebateContent::File(_) => storage::load_participants(&conn, room)
                    .await?
                    .into_iter()
                    .find(|p| p.id == participant)
                    .and_then(|p| p.workspace_root),
                _ => None,
            };
            if matches!(&content, DebateContent::File(_)) && root.is_none() {
                return Ok(Err(reply(
                    state.clone(),
                    refused(&state, DebateRefusal::NoAuthorizedWorkspace),
                    propose,
                )));
            }
            Ok(Ok((
                participant,
                room,
                grant.unwrap_or_default(),
                content.clone(),
                root,
            )))
        }
        .await;
        match prepared {
            Err(error) => {
                let _ = reply_to.send(Err(error));
            }
            Ok(Err(response)) => {
                let _ = reply_to.send(Ok(response));
            }
            Ok(Ok((participant, room, grant, content, root))) => {
                let pending = PendingContribution {
                    reply_to,
                    proposal,
                    room,
                    grant,
                    received_at,
                };
                match content {
                    DebateContent::Markdown(text) => {
                        self.finish_contribution(participant, pending, Ok(text))
                            .await
                    }
                    DebateContent::File(path) => {
                        self.pending_contributions.insert(participant, pending);
                        let root = PathBuf::from(root.unwrap_or_default());
                        self.spawn_off_loop(async move {
                            let result = tokio::task::spawn_blocking(move || read_file(root, path))
                                .await
                                .unwrap_or(Err(DebateRefusal::InvalidInput));
                            OffLoopResult::FileRead { participant, result }
                        });
                    }
                }
            }
        }
    }

    pub(super) async fn on_file_read(
        &mut self,
        participant: DebateParticipantId,
        result: Result<String, DebateRefusal>,
    ) {
        if let Some(pending) = self.pending_contributions.remove(&participant) {
            self.finish_contribution(participant, pending, result).await;
        }
    }

    async fn finish_contribution(
        &mut self,
        participant: DebateParticipantId,
        pending: PendingContribution,
        content: Result<String, DebateRefusal>,
    ) {
        let PendingContribution {
            reply_to,
            proposal,
            room,
            grant,
            received_at,
        } = pending;
        let propose = proposal.is_some();
        let result = async {
            let mut conn = self.database.connect()?;
            let state = view(&conn, room, participant).await?;
            let refusal = if state.outcome.is_some() { Some(DebateRefusal::RoomClosed) }
                else if state.paused { Some(DebateRefusal::Paused) }
                else if state.muted { Some(DebateRefusal::Muted) }
                else { None };
            if let Some(reason) = refusal { return Ok(reply(state.clone(), refused(&state, reason), propose)); }
            let markdown = match content {
                Ok(text) if !text.trim().is_empty() => text,
                Err(reason) => return Ok(reply(state.clone(), refused(&state, reason), propose)),
                _ => return Ok(reply(state.clone(), refused(&state, DebateRefusal::InvalidInput), propose)),
            };
            let outcome = match &proposal {
                None => {
                    let entry = LedgerEntry { room_id: room, sequence: 0, kind: LedgerKind::Speak, author_id: Some(participant), proposal_id: None, markdown, created_at: received_at };
                    storage::append_ledger(&conn, &entry).await?;
                    self.emit_ledger_entry(room, DebateLedgerEntry::Contribution {
                        contribution: DebateContribution {
                            speaker: DebateMember::Participant(participant),
                            timestamp: entry.created_at,
                            markdown: entry.markdown,
                        },
                    });
                    DebateActionOutcome::Accepted
                }
                Some((title, answer)) => {
                    if let Some(existing) = storage::find_live_by_answer(&conn, room, answer).await? {
                        let id = existing.id;
                        let mut response = reply(state, DebateActionOutcome::Proposal { proposal: proposal_detail(&conn, existing).await? }, true);
                        if let DebateResponse::Propose(ref mut result) = response {
                            result._hint = format!("Proposal {} already has this answer. Call get_proposal to inspect it or agree to support it. {}", id.0.0, result._hint);
                        }
                        return Ok(response);
                    }
                    let displaced = match self.admit_new_proposal(room, participant).await? {
                        Ok(displaced) => displaced,
                        Err(reason) => return Ok(reply(state.clone(), refused(&state, reason), true)),
                    };
                    let id = DebateProposalId::new();
                    let proposal = ProposalRow { id, room_id: room, author_id: participant, title: title.clone(), answer: answer.clone(), supporting_markdown: markdown, live: true, created_at: received_at, updated_at: received_at };
                    let entry = LedgerEntry { room_id: room, sequence: 0, kind: LedgerKind::Proposal, author_id: Some(participant), proposal_id: Some(id), markdown: String::new(), created_at: received_at };
                    let tx = conn.transaction().await?;
                    if let Some(old) = displaced { storage::set_proposal_live(&tx, room, old, false, received_at).await?; }
                    storage::insert_proposal(&tx, &proposal).await?;
                    storage::append_ledger(&tx, &entry).await?;
                    tx.commit().await?;
                    self.emit_ledger_entry(room, DebateLedgerEntry::Proposal {
                        proposal: DebateProposalSummary { id, title: proposal.title },
                        timestamp: entry.created_at,
                    });
                    self.apply_agreement(room, DebateMember::Participant(participant), id).await?;
                    self.emit_room_changed(room, DebateRoomChange::ProposalChanged);
                    self.emit_room_changed(room, DebateRoomChange::VoteChanged);
                    self.after_proposal_or_vote(room).await?;
                    let proposal = storage::read_proposal(&conn, room, id).await?.ok_or(DebateError::UnknownRoom)?;
                    DebateActionOutcome::Proposal { proposal: proposal_detail(&conn, proposal).await? }
                }
            };
            if storage::mic_load(&conn, room).await?.is_some_and(|m| m.holder_id == Some(participant) && m.granted_at == Some(grant)) {
                self.release_mic(room).await?;
            }
            self.wake_waiters(room).await;
            let state = view(&conn, room, participant).await?;
            Ok::<_, DebateError>(reply(state, outcome, propose))
        }.await;
        let _ = reply_to.send(result);
    }
}

async fn proposal_detail(conn: &turso::Connection, proposal: ProposalRow) -> Result<DebateProposalView, DebateError> {
    let members: Vec<_> = storage::load_participants(conn, proposal.room_id)
        .await?
        .into_iter()
        .map(|p| DebateMember::Participant(p.id))
        .collect();
    let votes = storage::voter_lists(conn, proposal.room_id, proposal.id, &members).await?;
    Ok(DebateProposalView {
        id: proposal.id,
        title: proposal.title,
        author: DebateMember::Participant(proposal.author_id),
        answer: proposal.answer,
        argument: proposal.supporting_markdown,
        active: proposal.live,
        agree: votes.agree,
        disagree: votes.disagree,
        undecided: votes.undecided,
    })
}
