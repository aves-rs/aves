use std::collections::HashSet;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use aves::utils::uuid::SpectaUuid;
use turso::Connection;
use uuid::Uuid;

use super::actor::{Actor, OffLoopResult};
use super::messages::{
    DebateContribution, DebateLedgerEntry, DebateOperatorParticipant, DebateOperatorRoomView, DebateParticipantView,
    DebateProposalSummary, DebateProposalView, DebateResponse as R, DebateRoomStatus, DebateRoomSummary,
};
use super::storage::{self, LedgerEntry, LedgerKind, MicRow, ParticipantRow, RoomRow, Vote};
use super::types::{
    DebateEndKind, DebateError, DebateMember, DebateOutcome, DebateParticipantId, DebateParticipantSelection,
    DebateParticipantSession, DebateProposalId, DebateRolePolicy, DebateRoomChange, DebateRoomConfig, DebateRoomId,
};
use crate::discuss::{DiscussSessionId, GetSavedSessionWorkspaceInput, SavedSessionWorkspaceOutput};

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

fn invalid(_: &str) -> DebateError {
    DebateError::InvalidRoomSetup
}

fn validate_policy(policy: &DebateRolePolicy, participants: &[DebateParticipantSelection]) -> Result<(), DebateError> {
    let mut names = HashSet::new();
    if policy.roles.is_empty() || policy.rules.is_empty() {
        return Err(invalid("Policy requires roles and rules"));
    }
    for role in &policy.roles {
        if role.name.trim().is_empty() || !names.insert(&role.name) {
            return Err(invalid("Invalid policy role"));
        }
    }
    for rule in &policy.rules {
        let Some(role) = policy.roles.iter().find(|r| r.name == rule.role) else {
            return Err(invalid("Unknown policy role"));
        };
        let eligible = participants
            .iter()
            .filter(|p| p.roles.contains(&role.name))
            .count()
            + usize::from(role.includes_user);
        if rule.required == 0 || rule.required as usize > eligible {
            return Err(invalid("Invalid quorum requirement"));
        }
    }
    Ok(())
}

async fn active(conn: &Connection, id: DebateRoomId) -> Result<RoomRow, DebateError> {
    let room = storage::load_room(conn, id)
        .await?
        .ok_or(DebateError::UnknownRoom)?;
    if room.outcome.is_some() || matches!(room.status, DebateRoomStatus::Ended) {
        return Err(DebateError::RoomTerminal);
    }
    Ok(room)
}

async fn operator_view(conn: &Connection, id: DebateRoomId) -> Result<DebateOperatorRoomView, DebateError> {
    let room = storage::load_room(conn, id)
        .await?
        .ok_or(DebateError::UnknownRoom)?;
    let participants = storage::load_participants(conn, id).await?;
    let mut members: Vec<_> = participants
        .iter()
        .map(|p| DebateMember::Participant(p.id))
        .collect();
    if room
        .config
        .agreement
        .roles
        .iter()
        .chain(&room.config.disagreement.roles)
        .any(|r| r.includes_user)
    {
        members.push(DebateMember::User);
    }
    let rows = storage::proposals(conn, id).await?;
    let mut proposals = Vec::new();
    for p in &rows {
        let votes = storage::voter_lists(conn, id, p.id, &members).await?;
        proposals.push(DebateProposalView {
            id: p.id,
            title: p.title.clone(),
            author: DebateMember::Participant(p.author_id),
            answer: p.answer.clone(),
            argument: p.supporting_markdown.clone(),
            active: p.live,
            agree: votes.agree,
            disagree: votes.disagree,
            undecided: votes.undecided,
        });
    }
    let ledger = storage::read_ledger_since(conn, id, 0)
        .await?
        .into_iter()
        .filter_map(|entry| match entry.kind {
            LedgerKind::Speak | LedgerKind::OperatorComment => Some(DebateLedgerEntry::Contribution {
                contribution: DebateContribution {
                    speaker: entry
                        .author_id
                        .map(DebateMember::Participant)
                        .unwrap_or(DebateMember::User),
                    timestamp: entry.created_at,
                    markdown: entry.markdown,
                },
            }),
            LedgerKind::Proposal => entry.proposal_id.and_then(|id| {
                rows.iter()
                    .find(|p| p.id == id)
                    .map(|p| DebateLedgerEntry::Proposal {
                        proposal: DebateProposalSummary {
                            id,
                            title: p.title.clone(),
                        },
                        timestamp: entry.created_at,
                    })
            }),
            _ => None,
        })
        .collect();
    let mic = storage::mic_load(conn, id).await?;
    let remaining = mic.as_ref().and_then(|m| {
        m.granted_at.map(|at| {
            (at.saturating_add(m.window_seconds.saturating_mul(1000))
                .saturating_sub(now_ms())
                .max(0) as u64)
                .div_ceil(1000)
        })
    });
    Ok(DebateOperatorRoomView {
        id,
        question: room.question,
        config: room.config,
        status: room.status,
        archived: room.archived,
        participants: participants
            .into_iter()
            .map(|p| DebateOperatorParticipant {
                participant: DebateParticipantView {
                    id: p.id,
                    label: p.label,
                    roles: p.roles,
                },
                muted: p.muted,
            })
            .collect(),
        ledger,
        proposals,
        queue: storage::queue_list(conn, id)
            .await?
            .into_iter()
            .map(|q| DebateMember::Participant(q.participant_id))
            .collect(),
        mic_holder: mic.and_then(|m| m.holder_id).map(DebateMember::Participant),
        mic_remaining_secs: remaining,
        outcome: room.outcome,
    })
}

impl Actor {
    /// Create a room for an operator or Flow node, using the node's question, config and participant selections.
    /// Flow correlation values are the durable string identities used by storage.
    pub(super) async fn create_room_from_config(
        &mut self,
        question: String,
        config: DebateRoomConfig,
        participants: Vec<DebateParticipantSelection>,
        flow: Option<(String, String)>,
        workspace: Option<PathBuf>,
    ) -> Result<DebateRoomId, DebateError> {
        if question.trim().is_empty()
            || participants.is_empty()
            || config.mic_timeout_secs == 0
            || config.mic_timeout_secs > i64::MAX as u64
            || config.max_live_proposals == 0
            || config.flow_timeout_secs == 0
        {
            return Err(invalid("Invalid room configuration"));
        }
        validate_policy(&config.agreement, &participants)?;
        validate_policy(&config.disagreement, &participants)?;
        for p in &participants {
            if p.label.trim().is_empty()
                || p.roles.is_empty()
                || p.roles.iter().any(|name| {
                    !config
                        .agreement
                        .roles
                        .iter()
                        .chain(&config.disagreement.roles)
                        .any(|role| role.name == *name)
                })
            {
                return Err(invalid("Invalid participant roles or label"));
            }
            if matches!(&p.session, DebateParticipantSession::New { agent_key, .. } if agent_key.trim().is_empty()) {
                return Err(invalid("Invalid provider"));
            }
        }
        let id = DebateRoomId::new();
        let now = now_ms();
        let (flow_execution_id, node_execution_id) = flow
            .map(|(f, n)| (Some(f), Some(n)))
            .unwrap_or((None, None));
        let room = RoomRow {
            id,
            question,
            config,
            status: DebateRoomStatus::Active,
            outcome: None,
            flow_execution_id,
            node_execution_id,
            archived: false,
            created_at: now,
            updated_at: now,
        };
        let mut conn = self.database.connect()?;
        let tx = conn.transaction().await?;
        storage::create_room(&tx, &room).await?;
        for p in participants {
            let session_id = match &p.session {
                DebateParticipantSession::New { .. } => DiscussSessionId(SpectaUuid(Uuid::new_v4())),
                DebateParticipantSession::Reuse { session_id } => *session_id,
            };
            let workspace_root = if matches!(&p.session, DebateParticipantSession::New { .. }) {
                workspace
                    .as_ref()
                    .map(|path| path.to_string_lossy().into_owned())
            } else {
                None
            };
            storage::add_participant(
                &tx,
                &ParticipantRow {
                    id: DebateParticipantId::new(),
                    room_id: id,
                    session_id,
                    label: p.label,
                    roles: p.roles,
                    muted: false,
                    spawn_provenance: p.session,
                    workspace_root,
                },
            )
            .await?;
        }
        tx.commit().await?;
        for participant in storage::load_participants(&conn, id).await? {
            if matches!(participant.spawn_provenance, DebateParticipantSession::Reuse { .. }) {
                let service = self.saved_workspace.clone();
                self.spawn_off_loop(async move {
                    let workspace = service
                        .get_saved_session_workspace(GetSavedSessionWorkspaceInput {
                            discuss_session_id: participant.session_id,
                        })
                        .await
                        .ok()
                        .and_then(|SavedSessionWorkspaceOutput { workspace }| workspace);
                    OffLoopResult::SavedWorkspace {
                        participant: participant.id,
                        workspace,
                    }
                });
            }
        }
        self.spawn_participants(id).await?;
        self.send_opening_prompts(id).await?;
        self.emit_room_changed(id, DebateRoomChange::LedgerAppended);
        Ok(id)
    }

    /// End a room without consensus, for a user or Flow deadline.
    pub(super) async fn end_room(&mut self, room: DebateRoomId, kind: DebateEndKind) -> Result<(), DebateError> {
        let reason = match kind {
            DebateEndKind::UserEnded => "Ended by user",
            DebateEndKind::Timeout => "Flow timeout",
        };
        self.end_with_reason(room, kind, reason.to_owned()).await
    }

    pub(super) async fn cancel_room(&mut self, room: DebateRoomId) -> Result<(), DebateError> {
        let mut conn = self.database.connect()?;
        let current = storage::load_room(&conn, room)
            .await?
            .ok_or(DebateError::UnknownRoom)?;
        if current.outcome.is_some() {
            return Ok(());
        }
        let now = now_ms();
        let entry = LedgerEntry {
            room_id: room,
            sequence: 0,
            kind: LedgerKind::System,
            author_id: None,
            proposal_id: None,
            markdown: "Flow cancelled".into(),
            created_at: now,
        };
        storage::set_outcome_with_ledger(&mut conn, room, &DebateOutcome::Cancelled, now, &entry).await?;
        self.release_mic(room).await?;
        self.emit_room_changed(room, DebateRoomChange::Ended);
        self.wake_waiters(room).await;
        Ok(())
    }

    async fn end_with_reason(
        &mut self,
        room: DebateRoomId,
        kind: DebateEndKind,
        reason: String,
    ) -> Result<(), DebateError> {
        let mut conn = self.database.connect()?;
        active(&conn, room).await?;
        let now = now_ms();
        let outcome = DebateOutcome::NoConsensus {
            reason: reason.clone(),
            end_kind: kind,
        };
        let entry = LedgerEntry {
            room_id: room,
            sequence: 0,
            kind: LedgerKind::System,
            author_id: None,
            proposal_id: None,
            markdown: reason,
            created_at: now,
        };
        storage::set_outcome_with_ledger(&mut conn, room, &outcome, now, &entry).await?;
        self.release_mic(room).await?;
        self.emit_room_changed(room, DebateRoomChange::Ended);
        self.wake_waiters(room).await;
        Ok(())
    }

    pub(super) async fn handle_setup_room(
        &mut self,
        question: String,
        config: DebateRoomConfig,
        participants: Vec<DebateParticipantSelection>,
    ) -> Result<R, DebateError> {
        async {
            let room_id = self
                .create_room_from_config(question, config, participants, None, None)
                .await?;
            let room = operator_view(&self.database.connect()?, room_id).await?;
            Ok(R::SetupRoom { room_id, room })
        }
        .await
    }
    pub(super) async fn handle_get_room(&mut self, room_id: DebateRoomId) -> Result<R, DebateError> {
        async {
            Ok(R::GetRoom {
                room: operator_view(&self.database.connect()?, room_id).await?,
            })
        }
        .await
    }
    pub(super) async fn handle_list_rooms(&mut self) -> Result<R, DebateError> {
        async {
            let rooms = storage::list_rooms(&self.database.connect()?)
                .await?
                .into_iter()
                .filter(|r| !r.archived && r.flow_execution_id.is_none())
                .map(|r| DebateRoomSummary {
                    id: r.id,
                    question: r.question,
                    status: r.status,
                    archived: r.archived,
                    created_at: r.created_at,
                })
                .collect();
            Ok(R::ListRooms { rooms })
        }
        .await
    }
    pub(super) async fn handle_operator_comment(
        &mut self,
        room_id: DebateRoomId,
        content: String,
    ) -> Result<R, DebateError> {
        async {
            let conn = self.database.connect()?;
            active(&conn, room_id).await?;
            if content.trim().is_empty() {
                return Err(invalid("Empty comment"));
            }
            let entry = LedgerEntry {
                room_id,
                sequence: 0,
                kind: LedgerKind::OperatorComment,
                author_id: None,
                proposal_id: None,
                markdown: content,
                created_at: now_ms(),
            };
            storage::append_ledger(&conn, &entry).await?;
            self.emit_ledger_entry(
                room_id,
                DebateLedgerEntry::Contribution {
                    contribution: DebateContribution {
                        speaker: DebateMember::User,
                        timestamp: entry.created_at,
                        markdown: entry.markdown,
                    },
                },
            );
            self.wake_waiters_without_grant(room_id).await;
            Ok(R::AddOperatorComment {
                room: operator_view(&conn, room_id).await?,
            })
        }
        .await
    }
    pub(super) async fn handle_cast_user_vote(
        &mut self,
        room_id: DebateRoomId,
        proposal_id: DebateProposalId,
        agree: bool,
    ) -> Result<R, DebateError> {
        async {
            let mut conn = self.database.connect()?;
            let room = active(&conn, room_id).await?;
            if !room
                .config
                .agreement
                .roles
                .iter()
                .chain(&room.config.disagreement.roles)
                .any(|r| r.includes_user)
            {
                return Err(invalid("User is not a policy member"));
            }
            if !storage::read_proposal(&conn, room_id, proposal_id)
                .await?
                .is_some_and(|p| p.live)
            {
                return Err(invalid("Proposal is not active"));
            }
            if agree {
                self.apply_agreement(room_id, DebateMember::User, proposal_id)
                    .await?;
            } else {
                storage::set_vote(
                    &mut conn,
                    room_id,
                    proposal_id,
                    &DebateMember::User,
                    Vote::Disagree,
                    now_ms(),
                )
                .await?;
            }
            self.emit_room_changed(room_id, DebateRoomChange::VoteChanged);
            self.after_proposal_or_vote(room_id).await?;
            self.wake_waiters(room_id).await;
            Ok(R::CastUserVote {
                room: operator_view(&conn, room_id).await?,
            })
        }
        .await
    }
    pub(super) async fn handle_reorder_queue(
        &mut self,
        room_id: DebateRoomId,
        queue: Vec<DebateParticipantId>,
    ) -> Result<R, DebateError> {
        async {
            let mut conn = self.database.connect()?;
            active(&conn, room_id).await?;
            storage::queue_reorder(&mut conn, room_id, &queue).await?;
            self.emit_room_changed(room_id, DebateRoomChange::QueueChanged);
            self.wake_waiters(room_id).await;
            Ok(R::ReorderQueue {
                room: operator_view(&conn, room_id).await?,
            })
        }
        .await
    }
    pub(super) async fn handle_grant_mic(
        &mut self,
        room_id: DebateRoomId,
        member: DebateParticipantId,
    ) -> Result<R, DebateError> {
        async {
            let mut conn = self.database.connect()?;
            let room = active(&conn, room_id).await?;
            if matches!(room.status, DebateRoomStatus::Paused) {
                return Err(invalid("Room is paused"));
            }
            if !storage::load_participants(&conn, room_id)
                .await?
                .iter()
                .any(|p| p.id == member && !p.muted)
            {
                return Err(invalid("Participant unavailable"));
            }
            if storage::mic_load(&conn, room_id)
                .await?
                .is_some_and(|m| m.holder_id.is_some())
            {
                return Err(invalid("Mic already granted"));
            }
            let tx = conn.transaction().await?;
            storage::queue_remove(&tx, room_id, member).await?;
            storage::mic_set(
                &tx,
                &MicRow {
                    room_id,
                    holder_id: Some(member),
                    granted_at: None,
                    window_seconds: room.config.mic_timeout_secs as i64,
                    interrupted_grant: true,
                },
            )
            .await?;
            tx.commit().await?;
            self.emit_room_changed(room_id, DebateRoomChange::MicChanged);
            self.wake_waiters(room_id).await;
            Ok(R::GrantMic {
                room: operator_view(&conn, room_id).await?,
            })
        }
        .await
    }
    pub(super) async fn handle_set_muted(
        &mut self,
        room_id: DebateRoomId,
        participant_id: DebateParticipantId,
        muted: bool,
    ) -> Result<R, DebateError> {
        async {
            let conn = self.database.connect()?;
            active(&conn, room_id).await?;
            if !storage::load_participants(&conn, room_id)
                .await?
                .iter()
                .any(|p| p.id == participant_id)
            {
                return Err(DebateError::NotParticipant);
            }
            storage::set_muted(&conn, room_id, participant_id, muted).await?;
            if muted {
                storage::queue_remove(&conn, room_id, participant_id).await?;
                if storage::mic_load(&conn, room_id)
                    .await?
                    .is_some_and(|m| m.holder_id == Some(participant_id))
                {
                    self.release_mic(room_id).await?;
                }
            }
            self.emit_room_changed(room_id, DebateRoomChange::QueueChanged);
            self.wake_waiters(room_id).await;
            Ok(R::SetMuted {
                room: operator_view(&conn, room_id).await?,
            })
        }
        .await
    }
    pub(super) async fn handle_pause(&mut self, room_id: DebateRoomId) -> Result<R, DebateError> {
        self.change_pause(room_id, true).await
    }
    pub(super) async fn handle_resume(&mut self, room_id: DebateRoomId) -> Result<R, DebateError> {
        self.change_pause(room_id, false).await
    }
    async fn change_pause(&mut self, room_id: DebateRoomId, pause: bool) -> Result<R, DebateError> {
        async {
            let conn = self.database.connect()?;
            active(&conn, room_id).await?;
            storage::set_room_status(
                &conn,
                room_id,
                &if pause {
                    DebateRoomStatus::Paused
                } else {
                    DebateRoomStatus::Active
                },
                now_ms(),
            )
            .await?;
            self.emit_room_changed(
                room_id,
                if pause {
                    DebateRoomChange::Paused
                } else {
                    DebateRoomChange::Resumed
                },
            );
            self.wake_waiters(room_id).await;
            let room = operator_view(&conn, room_id).await?;
            Ok(if pause {
                R::PauseRoom { room }
            } else {
                R::ResumeRoom { room }
            })
        }
        .await
    }
    pub(super) async fn handle_end_room(&mut self, room_id: DebateRoomId, reason: String) -> Result<R, DebateError> {
        async {
            self.end_with_reason(room_id, DebateEndKind::UserEnded, reason)
                .await?;
            Ok(R::EndRoom {
                room: operator_view(&self.database.connect()?, room_id).await?,
            })
        }
        .await
    }
    pub(super) async fn handle_archive_room(&mut self, room_id: DebateRoomId) -> Result<R, DebateError> {
        async {
            storage::archive_room(&self.database.connect()?, room_id, now_ms()).await?;
            self.emit_room_changed(room_id, DebateRoomChange::Archived);
            Ok(R::ArchiveRoom { room_id })
        }
        .await
    }
    pub(super) async fn handle_delete_room(&mut self, room_id: DebateRoomId) -> Result<R, DebateError> {
        async {
            storage::delete_room(&self.database.connect()?, room_id).await?;
            self.emit_room_changed(room_id, DebateRoomChange::Deleted);
            Ok(R::DeleteRoom { room_id })
        }
        .await
    }
}
