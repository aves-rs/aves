use std::time::{SystemTime, UNIX_EPOCH};

use turso::Connection;

use super::actor::Actor;
use super::listen::{room_for, view};
use super::messages::{
    DebateActionOutcome, DebateProposalView, DebateResponse, DebateToolKind, DebateToolReply, resolve_hint,
};
use super::policy::quorum_met;
use super::storage::{self, LedgerEntry, LedgerKind, ProposalRow, Vote};
use super::types::{
    DebateError, DebateMember, DebateOutcome, DebateParticipantId, DebateProposalId, DebateRefusal, DebateRoomChange,
    DebateRoomId,
};

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

async fn proposal_view(conn: &Connection, proposal: ProposalRow) -> Result<DebateProposalView, DebateError> {
    let participants = storage::load_participants(conn, proposal.room_id).await?;
    let members: Vec<_> = participants
        .iter()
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

impl Actor {
    /// Admit a new proposal or return the caller's sole-supported replacement.
    /// The propose path must inactivate the returned proposal in the same
    /// transaction that inserts its replacement; admission itself writes nothing.
    pub(super) async fn admit_new_proposal(
        &self,
        room: DebateRoomId,
        caller: DebateParticipantId,
    ) -> Result<Result<Option<DebateProposalId>, DebateRefusal>, DebateError> {
        let conn = self.database.connect()?;
        let room_row = storage::load_room(&conn, room)
            .await?
            .ok_or(DebateError::UnknownRoom)?;
        if room_row.outcome.is_some() {
            return Ok(Err(DebateRefusal::RoomClosed));
        }
        let proposals = storage::proposals(&conn, room).await?;
        let live: Vec<_> = proposals.iter().filter(|p| p.live).collect();
        if live.len() < room_row.config.max_live_proposals as usize {
            return Ok(Ok(None));
        }
        if let Some(id) = storage::current_agreement(&conn, room, caller).await?
            && live.iter().any(|proposal| proposal.id == id)
        {
            let votes = storage::voter_lists(&conn, room, id, &[]).await?;
            if votes.agree == [DebateMember::Participant(caller)] {
                return Ok(Ok(Some(id)));
            }
        }
        Ok(Err(DebateRefusal::ProposalCapacity))
    }

    pub(super) async fn handle_agree(
        &mut self,
        caller: Option<DebateParticipantId>,
        proposal_id: DebateProposalId,
    ) -> Result<DebateResponse, DebateError> {
        self.proposal_action(caller, proposal_id, DebateToolKind::Agree)
            .await
    }
    pub(super) async fn handle_disagree(
        &mut self,
        caller: Option<DebateParticipantId>,
        proposal_id: DebateProposalId,
    ) -> Result<DebateResponse, DebateError> {
        self.proposal_action(caller, proposal_id, DebateToolKind::Disagree)
            .await
    }
    pub(super) async fn handle_get_proposal(
        &mut self,
        caller: Option<DebateParticipantId>,
        proposal_id: DebateProposalId,
    ) -> Result<DebateResponse, DebateError> {
        self.proposal_action(caller, proposal_id, DebateToolKind::GetProposal)
            .await
    }

    async fn proposal_action(
        &mut self,
        caller: Option<DebateParticipantId>,
        id: DebateProposalId,
        tool: DebateToolKind,
    ) -> Result<DebateResponse, DebateError> {
        async {
            let mut conn = self.database.connect()?;
            let (participant, room) = room_for(&conn, caller).await?;
            let state = view(&conn, room, participant).await?;
            let proposal = storage::read_proposal(&conn, room, id).await?;
            let is_read = matches!(tool, DebateToolKind::GetProposal);
            let refusal = if !is_read && state.outcome.is_some() {
                Some(DebateRefusal::RoomClosed)
            } else if !is_read && state.paused {
                Some(DebateRefusal::Paused)
            } else if proposal.is_none() {
                Some(DebateRefusal::UnknownProposal)
            } else if !is_read && proposal.as_ref().is_some_and(|p| !p.live) {
                Some(DebateRefusal::ProposalInactive)
            } else {
                None
            };
            let outcome = if let Some(refusal) = refusal {
                let detail = if refusal == DebateRefusal::ProposalInactive {
                    match proposal {
                        Some(p) => Some(proposal_view(&conn, p).await?),
                        None => None,
                    }
                } else {
                    None
                };
                DebateActionOutcome::Refused {
                    refusal,
                    current_agreement: state.current_agreement,
                    proposal: detail,
                    mic_remaining_secs: state.mic_remaining_secs,
                }
            } else {
                if !is_read {
                    let voter = DebateMember::Participant(participant);
                    if matches!(tool, DebateToolKind::Agree) {
                        self.apply_agreement(room, voter, id).await?;
                    } else {
                        storage::set_vote(&mut conn, room, id, &voter, Vote::Disagree, now_ms()).await?;
                    }
                    self.emit_room_changed(room, DebateRoomChange::VoteChanged);
                    self.after_proposal_or_vote(room).await?;
                    self.wake_waiters(room).await;
                }
                let proposal = storage::read_proposal(&conn, room, id)
                    .await?
                    .ok_or(DebateError::UnknownRoom)?;
                DebateActionOutcome::Proposal {
                    proposal: proposal_view(&conn, proposal).await?,
                }
            };
            let state = view(&conn, room, participant).await?;
            let hint = resolve_hint(&state, &outcome, tool);
            let reply = DebateToolReply {
                outcome,
                room: state,
                _hint: hint,
            };
            Ok::<_, DebateError>(match tool {
                DebateToolKind::Agree => DebateResponse::Agree(reply),
                DebateToolKind::Disagree => DebateResponse::Disagree(reply),
                _ => DebateResponse::GetProposal(reply),
            })
        }
        .await
    }

    /// Move a voter's sole agreement to the selected live proposal.
    pub(super) async fn apply_agreement(
        &mut self,
        room: DebateRoomId,
        voter: DebateMember,
        proposal: DebateProposalId,
    ) -> Result<(), DebateError> {
        let mut conn = self.database.connect()?;
        let row = storage::load_room(&conn, room)
            .await?
            .ok_or(DebateError::UnknownRoom)?;
        if row.outcome.is_some() {
            return Err(DebateError::RoomTerminal);
        }
        if !storage::read_proposal(&conn, room, proposal)
            .await?
            .is_some_and(|p| p.live)
        {
            return Err(DebateError::Infrastructure {
                kind: "invalid_proposal".into(),
                message: "Proposal is not active".into(),
            });
        }
        storage::move_agreement(&mut conn, room, proposal, &voter, now_ms()).await
    }

    /// Evaluate all live proposals after an accepted proposal or vote.
    pub(super) async fn after_proposal_or_vote(&mut self, room: DebateRoomId) -> Result<(), DebateError> {
        let mut conn = self.database.connect()?;
        let row = storage::load_room(&conn, room)
            .await?
            .ok_or(DebateError::UnknownRoom)?;
        if row.outcome.is_some() {
            return Ok(());
        }
        let participants = storage::load_participants(&conn, room).await?;
        let members: Vec<_> = participants
            .iter()
            .map(|p| DebateMember::Participant(p.id))
            .collect();
        let mut changed = false;
        for proposal in storage::proposals(&conn, room)
            .await?
            .into_iter()
            .filter(|p| p.live)
        {
            let votes = storage::voter_lists(&conn, room, proposal.id, &members).await?;
            let with_roles = |voters: &[DebateMember]| -> Vec<_> {
                voters
                    .iter()
                    .map(|voter| {
                        let roles = match voter {
                            DebateMember::Participant(id) => participants
                                .iter()
                                .find(|p| p.id == *id)
                                .map(|p| p.roles.as_slice())
                                .unwrap_or(&[]),
                            DebateMember::User => &[],
                        };
                        (voter.clone(), roles)
                    })
                    .collect()
            };
            if !votes.agree.is_empty() && quorum_met(&row.config.agreement, &with_roles(&votes.agree)).is_some() {
                let backers = votes.agree.clone();
                let outcome = DebateOutcome::Consensus {
                    proposal_id: proposal.id,
                    answer: proposal.answer,
                    backers,
                };
                let now = now_ms();
                let entry = LedgerEntry {
                    room_id: room,
                    sequence: 0,
                    kind: LedgerKind::System,
                    author_id: None,
                    proposal_id: None,
                    markdown: "Consensus reached.".into(),
                    created_at: now,
                };
                storage::terminalize_consensus(&mut conn, room, proposal.id, &outcome, now, &entry).await?;
                self.emit_room_changed(room, DebateRoomChange::ProposalChanged);
                self.emit_room_changed(room, DebateRoomChange::LedgerAppended);
                self.emit_room_changed(room, DebateRoomChange::Ended);
                self.wake_waiters(room).await;
                return Ok(());
            }
            if votes.agree.is_empty()
                || (!votes.disagree.is_empty()
                    && quorum_met(&row.config.disagreement, &with_roles(&votes.disagree)).is_some())
            {
                storage::set_proposal_live(&conn, room, proposal.id, false, now_ms()).await?;
                self.emit_room_changed(room, DebateRoomChange::ProposalChanged);
                changed = true;
            }
        }
        if changed {
            self.wake_waiters(room).await;
        }
        Ok(())
    }
}
