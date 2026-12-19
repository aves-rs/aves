use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use aves::auth::AuthProjection;
use aves::flow::{FlowExecutionId, FlowId, FlowNodeId, LifecycleCorrelation, NodeExecutionId, NodeKind};
use aves::utils::database::open_database_at_path;
use aves::utils::uuid::SpectaUuid;
use aves::{BusRpcContext, Jwt};
use tempfile::{TempDir, tempdir};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, timeout};
use turso::Connection;
use uuid::Uuid;

use crate::debate::actor::{
    Actor, Deadline, DeadlineKind, DebateBootOptions, OffLoopResult, PromptDelivery, ResolvedRequest, run_actor,
};
use crate::debate::handle::admit;
use crate::debate::messages::{
    DebateActionOutcome, DebateContent, DebateLedgerEntry, DebateNodeTickResult, DebateRequest, DebateRequestPayload,
    DebateRequestPayload as P, DebateResponse, DebateResponse as R, DebateRoomStatus, DebateToolReply,
};
use crate::debate::migration::DEBATE_MIGRATION_RUNNER;
use crate::debate::nodes;
use crate::debate::policy::quorum_met;
use crate::debate::storage::{self, LedgerEntry, LedgerKind, MicRow, ParticipantRow, ProposalRow, RoomRow, Vote};
use crate::debate::types::{
    DebateEndKind, DebateError, DebateMember, DebateNodeConfig, DebateOutcome, DebateParticipantId,
    DebateParticipantSelection, DebateParticipantSession, DebatePolicyCombinator, DebateProposalId, DebateRefusal,
    DebateRole, DebateRolePolicy, DebateRoleRule, DebateRoomChange, DebateRoomConfig, DebateRoomId, DebateStreamEvent,
};
use crate::discuss::{
    self, DiscussError, DiscussIdentityService, DiscussSavedWorkspaceService, DiscussSessionId,
    DiscussStreamingService, ResolveSessionIdentityInput, SavedSessionWorkspaceOutput, SessionIdentityResolvedOutput,
};

// fixtures
async fn database() -> (TempDir, Connection) {
    let dir = tempfile::tempdir().unwrap();
    let db = open_database_at_path(&dir.path().join("discuss.db"))
        .await
        .unwrap();
    DEBATE_MIGRATION_RUNNER.apply(&db).await.unwrap();
    let conn = db.connect().unwrap();
    conn.execute("PRAGMA foreign_keys = ON", ()).await.unwrap();
    (dir, conn)
}

fn room() -> RoomRow {
    RoomRow {
        id: DebateRoomId::new(),
        question: "Question?".into(),
        config: DebateRoomConfig::new(
            1,
            DebateRolePolicy {
                roles: vec![],
                rules: vec![],
                combinator: DebatePolicyCombinator::All,
            },
        ),
        status: DebateRoomStatus::Active,
        outcome: None,
        flow_execution_id: None,
        node_execution_id: None,
        archived: false,
        created_at: 1,
        updated_at: 1,
    }
}

fn participant(room_id: DebateRoomId, session_id: DiscussSessionId) -> ParticipantRow {
    ParticipantRow {
        id: DebateParticipantId::new(),
        room_id,
        session_id,
        label: "Agent".into(),
        roles: vec![],
        muted: false,
        spawn_provenance: DebateParticipantSession::Reuse { session_id },
        workspace_root: None,
    }
}

fn entry(room_id: DebateRoomId) -> LedgerEntry {
    LedgerEntry {
        room_id,
        sequence: 0,
        kind: LedgerKind::System,
        author_id: None,
        proposal_id: None,
        markdown: "Ended".into(),
        created_at: 2,
    }
}

fn proposal(room_id: DebateRoomId, author_id: DebateParticipantId) -> ProposalRow {
    ProposalRow {
        id: DebateProposalId::new(),
        room_id,
        author_id,
        title: "Title".into(),
        answer: "Answer".into(),
        supporting_markdown: "Argument".into(),
        live: true,
        created_at: 1,
        updated_at: 1,
    }
}

/// Discuss double for tests that never prompt a session or read a reused workspace.
struct MockDiscuss;

macro_rules! mock_methods {
    ($( $method:ident($input:ident) -> $output:ident ),* $(,)?) => {
        #[async_trait::async_trait]
        impl DiscussStreamingService for MockDiscuss {
            $(async fn $method(&self, _: discuss::$input) -> Result<discuss::$output, DiscussError> {
                panic!("unexpected Discuss call")
            })*
        }
    };
}

mock_methods! {
    import_custom_agent_from_url(ImportCustomAgentFromUrlInput) -> GetCustomAgentOutput,
    import_custom_skill_from_url(ImportCustomSkillFromUrlInput) -> GetCustomSkillOutput,
    create_custom_mcp(CreateCustomMcpInput) -> SuccessOutput,
    update_custom_mcp(UpdateCustomMcpInput) -> SuccessOutput,
    delete_custom_mcp(DeleteCustomMcpInput) -> SuccessOutput,
    assign_mcp(AssignMcpInput) -> SuccessOutput,
    unassign_mcp(UnassignMcpInput) -> SuccessOutput,
    send_user_turn(SendUserTurnInput) -> SuccessOutput,
    answer_permission(AnswerPermissionInput) -> SuccessOutput,
    answer_elicitation(AnswerElicitationInput) -> SuccessOutput,
    cancel_elicitation(CancelElicitationInput) -> SuccessOutput,
    cancel_turn(CancelTurnInput) -> SuccessOutput,
    cancel_session(CancelSessionInput) -> SuccessOutput,
    change_session_working_dir(ChangeSessionWorkingDirInput) -> SuccessOutput,
    ensure_attached_session(EnsureAttachedSessionInput) -> AttachedSessionEnsuredOutput,
    get_session_connection(GetSessionConnectionInput) -> SessionConnectionOutput,
    export_session_history(ExportSessionHistoryInput) -> SessionHistoryOutput,
    reserve_inspector(ReserveInspectorInput) -> ReserveInspectorOutput,
    start_inspector(StartInspectorInput) -> SuccessOutput,
    dispose_inspector(DisposeInspectorInput) -> SuccessOutput,
}

#[async_trait::async_trait]
impl DiscussSavedWorkspaceService for MockDiscuss {
    async fn get_saved_session_workspace(
        &self,
        _: discuss::GetSavedSessionWorkspaceInput,
    ) -> Result<SavedSessionWorkspaceOutput, DiscussError> {
        Ok(SavedSessionWorkspaceOutput { workspace: None })
    }
}

// policy
fn policy(combinator: DebatePolicyCombinator) -> DebateRolePolicy {
    DebateRolePolicy {
        roles: vec![
            DebateRole {
                name: "research".into(),
                includes_user: true,
            },
            DebateRole {
                name: "risk".into(),
                includes_user: false,
            },
        ],
        rules: vec![
            DebateRoleRule {
                role: "research".into(),
                required: 2,
            },
            DebateRoleRule {
                role: "risk".into(),
                required: 1,
            },
        ],
        combinator,
    }
}

#[test]
fn role_counts_combine_with_all_or_any() {
    let researcher = DebateMember::Participant(DebateParticipantId::new());
    let risk = DebateMember::Participant(DebateParticipantId::new());
    let research_roles = vec!["research".to_owned()];
    let risk_roles = vec!["risk".to_owned()];
    let votes = [
        (researcher.clone(), research_roles.as_slice()),
        (risk.clone(), risk_roles.as_slice()),
    ];
    assert_eq!(quorum_met(&policy(DebatePolicyCombinator::All), &votes), None);
    assert_eq!(
        quorum_met(&policy(DebatePolicyCombinator::Any), &votes),
        Some(vec![researcher.clone(), risk.clone()])
    );
    let votes_with_user = [
        (researcher.clone(), research_roles.as_slice()),
        (risk.clone(), risk_roles.as_slice()),
        (DebateMember::User, &[][..]),
    ];
    assert_eq!(
        quorum_met(&policy(DebatePolicyCombinator::All), &votes_with_user),
        Some(vec![researcher, risk, DebateMember::User])
    );
}

#[test]
fn duplicate_votes_count_once_and_user_requires_explicit_eligible_vote() {
    let member = DebateMember::Participant(DebateParticipantId::new());
    let roles = vec!["research".to_owned()];
    let mut rule = policy(DebatePolicyCombinator::Any);
    rule.rules.truncate(1);
    let duplicate = [(member.clone(), roles.as_slice()), (member.clone(), roles.as_slice())];
    assert_eq!(quorum_met(&rule, &duplicate), None);
    let explicit = [(member.clone(), roles.as_slice()), (DebateMember::User, &[][..])];
    assert_eq!(quorum_met(&rule, &explicit), Some(vec![member, DebateMember::User]));
    rule.roles[0].includes_user = false;
    assert_eq!(quorum_met(&rule, &explicit), None);
}

#[test]
fn disagreement_defaults_to_a_copy_of_agreement() {
    let agreement = policy(DebatePolicyCombinator::All);
    let mut config = DebateRoomConfig::new(2, agreement.clone());
    assert_eq!(config.disagreement, agreement);
    config.disagreement.rules[0].required = 1;
    assert_ne!(config.disagreement, config.agreement);
}

// proposals
struct ProposalFixture {
    _temp: TempDir,
    actor: Actor,
    room: DebateRoomId,
    participants: [DebateParticipantId; 3],
}

impl ProposalFixture {
    async fn new(agreement: u32, disagreement: u32, capacity: u32) -> Self {
        let temp = tempdir().unwrap();
        let (_, receiver) = mpsc::channel(8);
        let (_, inbound) = mpsc::channel(8);
        let (_, idle) = mpsc::channel(8);
        let (stream_tx, _) = mpsc::channel(32);
        let (bus, _) = mpsc::channel(8);
        let context = BusRpcContext::authenticated(bus, Jwt::from_opaque("test".into()));
        let mock = Arc::new(MockDiscuss);
        let actor = Actor::new(
            receiver,
            inbound,
            idle,
            DebateBootOptions {
                config_dir: temp.path().to_owned(),
                stream_tx,
            },
            context,
            mock.clone(),
            mock,
        )
        .await;
        let role_policy = |required| DebateRolePolicy {
            roles: vec![DebateRole {
                name: "team".into(),
                includes_user: true,
            }],
            rules: vec![DebateRoleRule {
                role: "team".into(),
                required,
            }],
            combinator: DebatePolicyCombinator::All,
        };
        let mut config = DebateRoomConfig::new(3, role_policy(agreement));
        config.disagreement = role_policy(disagreement);
        config.max_live_proposals = capacity;
        config.min_completed_speaks = 0;
        let room = DebateRoomId::new();
        let participants = [
            DebateParticipantId::new(),
            DebateParticipantId::new(),
            DebateParticipantId::new(),
        ];
        let conn = actor.database.connect().unwrap();
        storage::create_room(
            &conn,
            &RoomRow {
                id: room,
                question: "private question".into(),
                config,
                status: DebateRoomStatus::Active,
                outcome: None,
                flow_execution_id: None,
                node_execution_id: None,
                archived: false,
                created_at: 1,
                updated_at: 1,
            },
        )
        .await
        .unwrap();
        for id in participants {
            let session_id = discuss::DiscussSessionId(SpectaUuid(Uuid::new_v4()));
            storage::add_participant(
                &conn,
                &ParticipantRow {
                    id,
                    room_id: room,
                    session_id,
                    label: "member".into(),
                    roles: vec!["team".into()],
                    muted: false,
                    spawn_provenance: DebateParticipantSession::Reuse { session_id },
                    workspace_root: None,
                },
            )
            .await
            .unwrap();
        }
        Self {
            _temp: temp,
            actor,
            room,
            participants,
        }
    }

    async fn insert(&self, author: DebateParticipantId, title: &str) -> DebateProposalId {
        let id = DebateProposalId::new();
        let conn = self.actor.database.connect().unwrap();
        storage::insert_proposal(
            &conn,
            &ProposalRow {
                id,
                room_id: self.room,
                author_id: author,
                title: title.into(),
                answer: format!("{title} answer"),
                supporting_markdown: format!("{title} argument"),
                live: true,
                created_at: 1,
                updated_at: 1,
            },
        )
        .await
        .unwrap();
        id
    }

    async fn request(
        &mut self,
        caller: Option<DebateParticipantId>,
        payload: DebateRequestPayload,
    ) -> Result<DebateResponse, DebateError> {
        let (reply_to, rx) = oneshot::channel();
        let request = ResolvedRequest {
            caller,
            payload,
            reply_to,
        };
        self.actor.handle_message(request).await;
        rx.await.unwrap()
    }

    async fn vote(&mut self, caller: DebateParticipantId, id: DebateProposalId, agree: bool) -> DebateToolReply {
        let payload = if agree {
            DebateRequestPayload::Agree { proposal_id: id }
        } else {
            DebateRequestPayload::Disagree { proposal_id: id }
        };
        match self.request(Some(caller), payload).await.unwrap() {
            DebateResponse::Agree(reply) | DebateResponse::Disagree(reply) => reply,
            _ => panic!("unexpected response"),
        }
    }

    async fn propose(&mut self, caller: DebateParticipantId, title: &str) -> DebateToolReply {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let conn = self.actor.database.connect().unwrap();
        storage::mic_set(
            &conn,
            &MicRow {
                room_id: self.room,
                holder_id: Some(caller),
                granted_at: Some(now),
                window_seconds: 30,
                interrupted_grant: false,
            },
        )
        .await
        .unwrap();
        match self
            .request(
                Some(caller),
                DebateRequestPayload::Propose {
                    title: title.into(),
                    answer: format!("{title} answer"),
                    argument: DebateContent::Markdown("argument".into()),
                },
            )
            .await
            .unwrap()
        {
            DebateResponse::Propose(reply) => reply,
            _ => panic!("unexpected response"),
        }
    }
}

#[tokio::test]
async fn votes_replace_opposites_move_agreement_and_keep_multiple_disagreements() {
    let mut f = ProposalFixture::new(4, 4, 3).await;
    let [a, b, c] = f.participants;
    let first = f.insert(a, "first").await;
    let second = f.insert(b, "second").await;
    f.actor
        .apply_agreement(f.room, DebateMember::Participant(a), first)
        .await
        .unwrap();
    f.actor
        .apply_agreement(f.room, DebateMember::Participant(b), second)
        .await
        .unwrap();
    f.vote(c, first, false).await;
    f.vote(c, second, false).await;
    let conn = f.actor.database.connect().unwrap();
    assert!(
        storage::voter_lists(&conn, f.room, first, &[])
            .await
            .unwrap()
            .disagree
            .contains(&DebateMember::Participant(c))
    );
    assert!(
        storage::voter_lists(&conn, f.room, second, &[])
            .await
            .unwrap()
            .disagree
            .contains(&DebateMember::Participant(c))
    );
    let reply = f.vote(c, first, true).await;
    let DebateActionOutcome::Proposal { proposal } = reply.outcome else {
        panic!("expected proposal")
    };
    assert!(proposal.agree.contains(&DebateMember::Participant(c)));
    assert!(!proposal.disagree.contains(&DebateMember::Participant(c)));
    assert!(proposal.undecided.contains(&DebateMember::Participant(b)));
    f.vote(c, second, true).await;
    let first_votes = storage::voter_lists(&conn, f.room, first, &[])
        .await
        .unwrap();
    let second_votes = storage::voter_lists(&conn, f.room, second, &[])
        .await
        .unwrap();
    assert!(!first_votes.agree.contains(&DebateMember::Participant(c)));
    assert!(second_votes.agree.contains(&DebateMember::Participant(c)));
    assert!(
        !second_votes
            .disagree
            .contains(&DebateMember::Participant(c))
    );
    f.vote(c, second, false).await;
    let votes = storage::voter_lists(&conn, f.room, second, &[])
        .await
        .unwrap();
    assert!(votes.disagree.contains(&DebateMember::Participant(c)));
    assert!(!votes.agree.contains(&DebateMember::Participant(c)));
}

#[tokio::test]
async fn capacity_displaces_only_sole_supported_proposal() {
    let mut f = ProposalFixture::new(4, 4, 1).await;
    let [a, b, _] = f.participants;
    let first = f.insert(a, "first").await;
    f.actor
        .apply_agreement(f.room, DebateMember::Participant(a), first)
        .await
        .unwrap();
    assert_eq!(
        f.actor
            .admit_new_proposal(f.room, a)
            .await
            .unwrap()
            .unwrap(),
        Some(first)
    );
    assert_eq!(
        f.actor.admit_new_proposal(f.room, b).await.unwrap(),
        Err(DebateRefusal::ProposalCapacity)
    );
    f.actor
        .apply_agreement(f.room, DebateMember::Participant(b), first)
        .await
        .unwrap();
    assert_eq!(
        f.actor.admit_new_proposal(f.room, a).await.unwrap(),
        Err(DebateRefusal::ProposalCapacity)
    );
    let denied = f.propose(a, "replacement").await;
    assert!(matches!(
        denied.outcome,
        DebateActionOutcome::Refused {
            refusal: DebateRefusal::ProposalCapacity,
            ..
        }
    ));
    let conn = f.actor.database.connect().unwrap();
    let mut writable = f.actor.database.connect().unwrap();
    storage::set_vote(
        &mut writable,
        f.room,
        first,
        &DebateMember::Participant(b),
        Vote::Disagree,
        2,
    )
    .await
    .unwrap();
    let accepted = f.propose(a, "replacement").await;
    let DebateActionOutcome::Proposal { proposal } = accepted.outcome else {
        panic!("expected replacement")
    };
    assert_ne!(proposal.id, first);
    assert!(proposal.agree.contains(&DebateMember::Participant(a)));
    assert!(
        !storage::read_proposal(&conn, f.room, first)
            .await
            .unwrap()
            .unwrap()
            .live
    );
    assert_eq!(
        storage::proposals(&conn, f.room)
            .await
            .unwrap()
            .iter()
            .filter(|p| p.live)
            .count(),
        1
    );
}

#[tokio::test]
async fn disagreement_or_no_support_inactivates_and_frees_capacity() {
    let mut f = ProposalFixture::new(4, 1, 1).await;
    let [a, b, _] = f.participants;
    let id = f.insert(a, "first").await;
    f.actor
        .apply_agreement(f.room, DebateMember::Participant(a), id)
        .await
        .unwrap();
    f.vote(b, id, false).await;
    let conn = f.actor.database.connect().unwrap();
    assert!(
        !storage::read_proposal(&conn, f.room, id)
            .await
            .unwrap()
            .unwrap()
            .live
    );
    assert_eq!(
        f.actor
            .admit_new_proposal(f.room, b)
            .await
            .unwrap()
            .unwrap(),
        None
    );
    let reply = f.vote(b, id, true).await;
    assert!(matches!(
        reply.outcome,
        DebateActionOutcome::Refused {
            refusal: DebateRefusal::ProposalInactive,
            ..
        }
    ));
    let next = f.insert(a, "unsupported").await;
    f.actor.after_proposal_or_vote(f.room).await.unwrap();
    assert!(
        !storage::read_proposal(&conn, f.room, next)
            .await
            .unwrap()
            .unwrap()
            .live
    );
}

#[tokio::test]
async fn consensus_freezes_exact_answer_and_backers_against_later_votes() {
    let mut f = ProposalFixture::new(2, 4, 2).await;
    let [a, b, c] = f.participants;
    let id = f.insert(a, "winner").await;
    f.actor
        .apply_agreement(f.room, DebateMember::Participant(a), id)
        .await
        .unwrap();
    f.vote(b, id, true).await;
    let conn = f.actor.database.connect().unwrap();
    let outcome = storage::load_room(&conn, f.room)
        .await
        .unwrap()
        .unwrap()
        .outcome
        .unwrap();
    let DebateOutcome::Consensus {
        proposal_id,
        answer,
        backers,
    } = &outcome
    else {
        panic!("expected consensus")
    };
    assert_eq!(*proposal_id, id);
    assert_eq!(answer, "winner answer");
    assert_eq!(backers.len(), 2);
    assert!(backers.contains(&DebateMember::Participant(a)));
    assert!(backers.contains(&DebateMember::Participant(b)));
    let refused = f.vote(c, id, false).await;
    assert!(matches!(
        refused.outcome,
        DebateActionOutcome::Refused {
            refusal: DebateRefusal::RoomClosed,
            ..
        }
    ));
    f.actor.after_proposal_or_vote(f.room).await.unwrap();
    assert_eq!(
        storage::load_room(&conn, f.room)
            .await
            .unwrap()
            .unwrap()
            .outcome,
        Some(outcome)
    );
}

#[tokio::test]
async fn user_counts_only_after_explicit_vote() {
    let mut f = ProposalFixture::new(2, 4, 2).await;
    let a = f.participants[0];
    let id = f.insert(a, "user-backed").await;
    f.actor
        .apply_agreement(f.room, DebateMember::Participant(a), id)
        .await
        .unwrap();
    f.actor.after_proposal_or_vote(f.room).await.unwrap();
    let conn = f.actor.database.connect().unwrap();
    assert!(
        storage::load_room(&conn, f.room)
            .await
            .unwrap()
            .unwrap()
            .outcome
            .is_none()
    );
    let (reply_to, rx) = oneshot::channel();
    f.actor
        .handle_message(ResolvedRequest {
            caller: None,
            payload: DebateRequestPayload::CastUserVote {
                room_id: f.room,
                proposal_id: id,
                agree: true,
            },
            reply_to,
        })
        .await;
    assert!(matches!(
        rx.await.unwrap().unwrap(),
        DebateResponse::CastUserVote { .. }
    ));
    let outcome = storage::load_room(&conn, f.room)
        .await
        .unwrap()
        .unwrap()
        .outcome
        .unwrap();
    let DebateOutcome::Consensus {
        proposal_id,
        answer,
        backers,
    } = outcome
    else {
        panic!("expected consensus")
    };
    assert_eq!(proposal_id, id);
    assert_eq!(answer, "user-backed answer");
    assert_eq!(backers.len(), 2);
    assert!(backers.contains(&DebateMember::Participant(a)));
    assert!(backers.contains(&DebateMember::User));
}

#[tokio::test]
async fn failures_reveal_only_authorized_room_data_and_do_not_change_votes() {
    let mut f = ProposalFixture::new(4, 4, 2).await;
    let [a, b, _] = f.participants;
    let id = f.insert(a, "live title").await;
    f.actor
        .apply_agreement(f.room, DebateMember::Participant(a), id)
        .await
        .unwrap();
    let conn = f.actor.database.connect().unwrap();
    let unknown = f.vote(a, DebateProposalId::new(), false).await;
    assert!(
        matches!(unknown.outcome, DebateActionOutcome::Refused { refusal: DebateRefusal::UnknownProposal, current_agreement: Some(current), .. } if current == id)
    );
    assert!(
        unknown
            .room
            .live_proposals
            .iter()
            .any(|p| p.id == id && p.title == "live title")
    );
    assert_eq!(storage::current_agreement(&conn, f.room, a).await.unwrap(), Some(id));
    storage::set_proposal_live(&conn, f.room, id, false, 2)
        .await
        .unwrap();
    let inactive = f.vote(b, id, true).await;
    let DebateActionOutcome::Refused {
        refusal: DebateRefusal::ProposalInactive,
        proposal: Some(detail),
        ..
    } = inactive.outcome
    else {
        panic!("expected inactive details")
    };
    assert_eq!(detail.id, id);
    assert_eq!(detail.title, "live title");
    assert_eq!(detail.answer, "live title answer");
    assert!(!detail.active);
    assert_eq!(detail.agree, vec![DebateMember::Participant(a)]);
    assert_eq!(storage::current_agreement(&conn, f.room, b).await.unwrap(), None);
    for caller in [None, Some(DebateParticipantId::new())] {
        let error = f
            .request(caller, DebateRequestPayload::Agree { proposal_id: id })
            .await
            .unwrap_err();
        assert!(matches!(error, DebateError::NotParticipant));
        assert_eq!(
            error.into_wire_error(),
            serde_json::json!({"DomainError": {"domain":"debate", "code":"not_participant", "message":"Not a participant", "details":{}}})
        );
    }
    assert_eq!(
        DebateError::UnboundCaller.into_wire_error(),
        serde_json::json!({"DomainError": {"domain":"debate", "code":"unbound_caller", "message":"Caller is not bound to a session", "details":{}}})
    );
}

#[tokio::test]
async fn get_proposal_keeps_cursor_and_returns_full_detail() {
    let mut f = ProposalFixture::new(4, 4, 2).await;
    let a = f.participants[0];
    let id = f.insert(a, "detail").await;
    let conn = f.actor.database.connect().unwrap();
    storage::advance_cursor(&conn, f.room, a, 7).await.unwrap();
    let response = f
        .request(Some(a), DebateRequestPayload::GetProposal { proposal_id: id })
        .await
        .unwrap();
    let DebateResponse::GetProposal(reply) = response else {
        panic!("expected get proposal")
    };
    let DebateActionOutcome::Proposal { proposal } = reply.outcome else {
        panic!("expected detail")
    };
    assert_eq!(proposal.id, id);
    assert_eq!(proposal.author, DebateMember::Participant(a));
    assert_eq!(proposal.answer, "detail answer");
    assert_eq!(proposal.argument, "detail argument");
    assert_eq!(proposal.undecided.len(), 3);
    assert_eq!(storage::read_cursor(&conn, f.room, a).await.unwrap(), Some(7));
}

// ledger
async fn fixture() -> (tempfile::TempDir, Actor, DebateRoomId, DebateParticipantId) {
    let temp = tempfile::tempdir().unwrap();
    let (_, receiver) = mpsc::channel(8);
    let (_, inbound) = mpsc::channel(8);
    let (_, idle) = mpsc::channel(8);
    let (stream_tx, _) = mpsc::channel(32);
    let (bus, _) = mpsc::channel(8);
    let context = aves::BusRpcContext::authenticated(bus, aves::Jwt::from_opaque("fixture".into()));
    let actor = Actor::new(
        receiver,
        inbound,
        idle,
        DebateBootOptions {
            config_dir: temp.path().to_path_buf(),
            stream_tx,
        },
        context,
        Arc::new(MockDiscuss),
        Arc::new(MockDiscuss),
    )
    .await;
    let room = DebateRoomId::new();
    let participant = DebateParticipantId::new();
    let policy = DebateRolePolicy {
        roles: vec![DebateRole {
            name: "member".into(),
            includes_user: true,
        }],
        rules: vec![DebateRoleRule {
            role: "member".into(),
            required: 2,
        }],
        combinator: DebatePolicyCombinator::All,
    };
    let conn = actor.database.connect().unwrap();
    storage::create_room(
        &conn,
        &RoomRow {
            id: room,
            question: "Question?".into(),
            config: DebateRoomConfig::new(1, policy),
            status: DebateRoomStatus::Active,
            outcome: None,
            flow_execution_id: None,
            node_execution_id: None,
            archived: false,
            created_at: 0,
            updated_at: 0,
        },
    )
    .await
    .unwrap();
    let session = DiscussSessionId(SpectaUuid(Uuid::new_v4()));
    storage::add_participant(
        &conn,
        &ParticipantRow {
            id: participant,
            room_id: room,
            session_id: session,
            label: "member".into(),
            roles: vec!["member".into()],
            muted: false,
            spawn_provenance: DebateParticipantSession::Reuse { session_id: session },
            workspace_root: None,
        },
    )
    .await
    .unwrap();
    (temp, actor, room, participant)
}

fn request(
    payload: P,
    caller: Option<DebateParticipantId>,
) -> (ResolvedRequest, oneshot::Receiver<Result<R, DebateError>>) {
    let (reply_to, receiver) = oneshot::channel();
    (
        ResolvedRequest {
            payload,
            caller,
            reply_to,
        },
        receiver,
    )
}

async fn append(actor: &Actor, room: DebateRoomId, text: &str) {
    storage::append_ledger(
        &actor.database.connect().unwrap(),
        &LedgerEntry {
            room_id: room,
            sequence: 0,
            kind: LedgerKind::OperatorComment,
            author_id: None,
            proposal_id: None,
            markdown: text.into(),
            created_at: 1,
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn dropped_listen_receiver_leaves_cursor_unchanged() {
    let (_temp, mut actor, room, participant) = fixture().await;
    append(&actor, room, "one").await;
    let (req, receiver) = request(P::Listen, Some(participant));
    drop(receiver);
    actor.handle_listen(req.caller, req.reply_to).await;
    assert!(
        storage::read_cursor(&actor.database.connect().unwrap(), room, participant)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn failed_cursor_write_repeats_unread_slice() {
    let (_temp, mut actor, room, participant) = fixture().await;
    append(&actor, room, "repeat me").await;
    let conn = actor.database.connect().unwrap();
    conn.execute("CREATE TRIGGER fail_cursor BEFORE INSERT ON debate_cursors BEGIN SELECT RAISE(ABORT, 'test cursor failure'); END", ()).await.unwrap();
    let (req, rx) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    assert!(
        matches!(rx.await.unwrap().unwrap(), R::Listen(reply) if matches!(&reply.outcome, DebateActionOutcome::Briefing { contributions, .. } if contributions.len() == 1 && contributions[0].markdown == "repeat me"))
    );
    assert!(
        storage::read_cursor(&conn, room, participant)
            .await
            .unwrap()
            .is_none()
    );
    conn.execute("DROP TRIGGER fail_cursor", ()).await.unwrap();
    let (req, rx) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    assert!(
        matches!(rx.await.unwrap().unwrap(), R::Listen(reply) if matches!(&reply.outcome, DebateActionOutcome::Briefing { contributions, .. } if contributions.len() == 1 && contributions[0].markdown == "repeat me"))
    );
}

#[tokio::test]
async fn listen_reads_only_new_contributions_in_order() {
    let (_temp, mut actor, room, participant) = fixture().await;
    append(&actor, room, "first").await;
    append(&actor, room, "second").await;
    let (req, rx) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    assert!(
        matches!(rx.await.unwrap().unwrap(), R::Listen(reply) if matches!(&reply.outcome, DebateActionOutcome::Briefing { contributions, .. } if contributions.iter().map(|entry| entry.markdown.as_str()).collect::<Vec<_>>() == ["first", "second"]))
    );
    append(&actor, room, "third").await;
    let (req, rx) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    assert!(
        matches!(rx.await.unwrap().unwrap(), R::Listen(reply) if matches!(&reply.outcome, DebateActionOutcome::Briefing { contributions, .. } if contributions.len() == 1 && contributions[0].markdown == "third"))
    );
}

#[tokio::test]
async fn second_listen_supersedes_parked_waiter() {
    let (_temp, mut actor, _room, participant) = fixture().await;
    let (req, receiver) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    assert!(matches!(receiver.await.unwrap().unwrap(), R::Listen(_)));
    let (req, first) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    let (req, _second) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    assert!(
        matches!(first.await.unwrap().unwrap(), R::Listen(reply) if matches!(reply.outcome, DebateActionOutcome::ListenSuperseded))
    );
}

#[tokio::test]
async fn discarded_waiter_does_not_advance_cursor() {
    let (_temp, mut actor, room, participant) = fixture().await;
    let (req, receiver) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    receiver.await.unwrap().unwrap();
    let (req, receiver) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    drop(receiver);
    append(&actor, room, "unread").await;
    actor.wake_waiters(room).await;
    assert_eq!(
        storage::read_cursor(&actor.database.connect().unwrap(), room, participant)
            .await
            .unwrap(),
        Some(0)
    );
}

#[tokio::test]
async fn dropped_queued_waiter_never_holds_mic_or_advances_cursor() {
    let (_temp, mut actor, room, participant) = fixture().await;
    let conn = actor.database.connect().unwrap();
    let other = DebateParticipantId::new();
    let session = DiscussSessionId(SpectaUuid(Uuid::new_v4()));
    storage::add_participant(
        &conn,
        &ParticipantRow {
            id: other,
            room_id: room,
            session_id: session,
            label: "other".into(),
            roles: vec!["member".into()],
            muted: false,
            spawn_provenance: DebateParticipantSession::Reuse { session_id: session },
            workspace_root: None,
        },
    )
    .await
    .unwrap();
    let (req, rx) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    rx.await.unwrap().unwrap();
    storage::mic_set(
        &conn,
        &MicRow {
            room_id: room,
            holder_id: Some(other),
            granted_at: Some(1),
            window_seconds: 30,
            interrupted_grant: false,
        },
    )
    .await
    .unwrap();
    let (req, rx) = request(P::RaiseHand, Some(participant));
    req.reply_to
        .send(actor.handle_raise_hand(req.caller).await)
        .unwrap();
    rx.await.unwrap().unwrap();
    let (req, rx) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    drop(rx);
    actor.handle_expiry(DeadlineKind::MicExpiry(room)).await;
    assert_ne!(
        storage::mic_load(&conn, room)
            .await
            .unwrap()
            .unwrap()
            .holder_id,
        Some(participant)
    );
    assert_eq!(
        storage::read_cursor(&conn, room, participant)
            .await
            .unwrap(),
        Some(0)
    );
}

#[tokio::test]
async fn listen_without_participant_is_rejected() {
    let (_temp, mut actor, _, _) = fixture().await;
    let (req, receiver) = request(P::Listen, None);
    actor.handle_listen(req.caller, req.reply_to).await;
    assert!(matches!(receiver.await.unwrap(), Err(DebateError::NotParticipant)));
}

#[tokio::test]
async fn timed_wait_reports_nothing_new() {
    let (_temp, mut actor, _, participant) = fixture().await;
    let (req, receiver) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    receiver.await.unwrap().unwrap();
    let (req, receiver) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    actor
        .handle_expiry(DeadlineKind::ListenWait(participant))
        .await;
    assert!(
        matches!(receiver.await.unwrap().unwrap(), R::Listen(reply) if matches!(reply.outcome, DebateActionOutcome::NothingNew) && reply._hint.contains("raise_hand") && reply._hint.contains("listen()"))
    );
}

#[tokio::test]
async fn hand_queue_deduplicates_and_grant_expires() {
    let (_temp, mut actor, room, participant) = fixture().await;
    for _ in 0..2 {
        let (req, rx) = request(P::RaiseHand, Some(participant));
        req.reply_to
            .send(actor.handle_raise_hand(req.caller).await)
            .unwrap();
        rx.await.unwrap().unwrap();
    }
    let conn = actor.database.connect().unwrap();
    assert_eq!(storage::queue_list(&conn, room).await.unwrap().len(), 1);
    assert!(storage::mic_load(&conn, room).await.unwrap().is_none());
    let (req, rx) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    assert!(
        matches!(rx.await.unwrap().unwrap(), R::Listen(reply) if reply.room.caller_has_mic && reply.room.mic_remaining_secs.is_some())
    );
    let mic = storage::mic_load(&conn, room).await.unwrap().unwrap();
    assert_eq!(mic.holder_id, Some(participant));
    assert!(mic.granted_at.is_some());
    let (req, rx) = request(
        P::GrantMic {
            room_id: room,
            member: participant,
        },
        None,
    );
    actor.handle_message(req).await;
    assert!(matches!(rx.await.unwrap(), Err(DebateError::InvalidRoomSetup)));
    actor.handle_expiry(DeadlineKind::MicExpiry(room)).await;
    assert!(
        storage::mic_load(&conn, room)
            .await
            .unwrap()
            .unwrap()
            .holder_id
            .is_none()
    );
}

#[tokio::test]
async fn lowering_hand_is_idempotent() {
    let (_temp, mut actor, room, participant) = fixture().await;
    let (req, rx) = request(P::RaiseHand, Some(participant));
    req.reply_to
        .send(actor.handle_raise_hand(req.caller).await)
        .unwrap();
    rx.await.unwrap().unwrap();
    for _ in 0..2 {
        let (req, rx) = request(P::LowerHand, Some(participant));
        req.reply_to
            .send(actor.handle_lower_hand(req.caller).await)
            .unwrap();
        rx.await.unwrap().unwrap();
    }
    assert!(
        storage::queue_list(&actor.database.connect().unwrap(), room)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn nonholder_and_late_speak_are_refused() {
    let (_temp, mut actor, room, participant) = fixture().await;
    let content = || DebateContent::Markdown("point".into());
    let (req, rx) = request(P::Speak { content: content() }, Some(participant));
    actor.handle_message(req).await;
    assert!(
        matches!(rx.await.unwrap().unwrap(), R::Speak(reply) if matches!(reply.outcome, DebateActionOutcome::Refused { refusal: DebateRefusal::MicNotHeld, mic_remaining_secs: None, .. }))
    );
    let (req, rx) = request(
        P::Propose {
            title: "title".into(),
            answer: "answer".into(),
            argument: DebateContent::Markdown("argument".into()),
        },
        Some(participant),
    );
    actor.handle_message(req).await;
    assert!(
        matches!(rx.await.unwrap().unwrap(), R::Propose(reply) if matches!(reply.outcome, DebateActionOutcome::Refused { refusal: DebateRefusal::MicNotHeld, mic_remaining_secs: None, .. }))
    );
    let conn = actor.database.connect().unwrap();
    storage::mic_set(
        &conn,
        &MicRow {
            room_id: room,
            holder_id: Some(participant),
            granted_at: Some(0),
            window_seconds: 1,
            interrupted_grant: false,
        },
    )
    .await
    .unwrap();
    let (req, rx) = request(P::Speak { content: content() }, Some(participant));
    actor.handle_message(req).await;
    assert!(
        matches!(rx.await.unwrap().unwrap(), R::Speak(reply) if matches!(reply.outcome, DebateActionOutcome::Refused { refusal: DebateRefusal::MicExpired, mic_remaining_secs: Some(0), .. }))
    );
    assert!(
        storage::read_ledger_since(&conn, room, 0)
            .await
            .unwrap()
            .is_empty()
    );
    let (req, rx) = request(
        P::Propose {
            title: "title".into(),
            answer: "answer".into(),
            argument: DebateContent::Markdown("argument".into()),
        },
        Some(participant),
    );
    actor.handle_message(req).await;
    assert!(
        matches!(rx.await.unwrap().unwrap(), R::Propose(reply) if matches!(reply.outcome, DebateActionOutcome::Refused { refusal: DebateRefusal::MicExpired, mic_remaining_secs: Some(0), .. }))
    );
}

#[tokio::test]
async fn pause_and_mute_refuse_hand_but_listen_stays_available() {
    let (_temp, mut actor, room, participant) = fixture().await;
    let (req, rx) = request(P::PauseRoom { room_id: room }, None);
    actor.handle_message(req).await;
    rx.await.unwrap().unwrap();
    let (req, rx) = request(P::RaiseHand, Some(participant));
    req.reply_to
        .send(actor.handle_raise_hand(req.caller).await)
        .unwrap();
    assert!(
        matches!(rx.await.unwrap().unwrap(), R::RaiseHand(reply) if matches!(reply.outcome, DebateActionOutcome::Refused { refusal: DebateRefusal::Paused, .. }))
    );
    let (req, rx) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    assert!(matches!(rx.await.unwrap().unwrap(), R::Listen(reply) if reply.room.paused));
    let (req, rx) = request(P::ResumeRoom { room_id: room }, None);
    actor.handle_message(req).await;
    rx.await.unwrap().unwrap();
    let (req, rx) = request(
        P::SetMuted {
            room_id: room,
            participant_id: participant,
            muted: true,
        },
        None,
    );
    actor.handle_message(req).await;
    rx.await.unwrap().unwrap();
    let (req, rx) = request(P::RaiseHand, Some(participant));
    req.reply_to
        .send(actor.handle_raise_hand(req.caller).await)
        .unwrap();
    assert!(
        matches!(rx.await.unwrap().unwrap(), R::RaiseHand(reply) if matches!(reply.outcome, DebateActionOutcome::Refused { refusal: DebateRefusal::Muted, .. }))
    );
}

#[tokio::test]
async fn operator_comment_wakes_waiter_without_granting_mic() {
    let (_temp, mut actor, room, participant) = fixture().await;
    let (req, rx) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    rx.await.unwrap().unwrap();
    let (req, waiting) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    let (req, result) = request(
        P::AddOperatorComment {
            room_id: room,
            content: "public".into(),
        },
        None,
    );
    actor.handle_message(req).await;
    result.await.unwrap().unwrap();
    assert!(
        matches!(waiting.await.unwrap().unwrap(), R::Listen(reply) if matches!(&reply.outcome, DebateActionOutcome::Briefing { contributions, .. } if contributions.len() == 1 && contributions[0].markdown == "public") && !reply.room.caller_has_mic)
    );
}

#[tokio::test]
async fn muted_participant_can_listen_and_vote() {
    let (_temp, mut actor, room, participant) = fixture().await;
    let conn = actor.database.connect().unwrap();
    let proposal = DebateProposalId::new();
    storage::insert_proposal(
        &conn,
        &ProposalRow {
            id: proposal,
            room_id: room,
            author_id: participant,
            title: "title".into(),
            answer: "answer".into(),
            supporting_markdown: "argument".into(),
            live: true,
            created_at: 0,
            updated_at: 0,
        },
    )
    .await
    .unwrap();
    storage::set_room_status(&conn, room, &DebateRoomStatus::Paused, 0)
        .await
        .unwrap();
    let (req, rx) = request(P::Agree { proposal_id: proposal }, Some(participant));
    actor.handle_message(req).await;
    assert!(
        matches!(rx.await.unwrap().unwrap(), R::Agree(reply) if matches!(reply.outcome, DebateActionOutcome::Refused { refusal: DebateRefusal::Paused, .. }))
    );
    storage::set_room_status(&conn, room, &DebateRoomStatus::Active, 0)
        .await
        .unwrap();
    storage::set_muted(&conn, room, participant, true)
        .await
        .unwrap();
    let (req, rx) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    assert!(matches!(rx.await.unwrap().unwrap(), R::Listen(reply) if reply.room.muted));
    let (req, rx) = request(P::Agree { proposal_id: proposal }, Some(participant));
    actor.handle_message(req).await;
    assert!(
        matches!(rx.await.unwrap().unwrap(), R::Agree(reply) if matches!(reply.outcome, DebateActionOutcome::Proposal { .. }))
    );
}

#[tokio::test]
async fn identical_answer_keeps_existing_grant() {
    use std::time::{SystemTime, UNIX_EPOCH};
    let (_temp, mut actor, room, participant) = fixture().await;
    let conn = actor.database.connect().unwrap();
    storage::append_ledger(
        &conn,
        &LedgerEntry {
            room_id: room,
            sequence: 0,
            kind: LedgerKind::Speak,
            author_id: Some(participant),
            proposal_id: None,
            markdown: "point".into(),
            created_at: 0,
        },
    )
    .await
    .unwrap();
    let proposal = DebateProposalId::new();
    storage::insert_proposal(
        &conn,
        &ProposalRow {
            id: proposal,
            room_id: room,
            author_id: participant,
            title: "existing".into(),
            answer: "answer".into(),
            supporting_markdown: "argument".into(),
            live: true,
            created_at: 0,
            updated_at: 0,
        },
    )
    .await
    .unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    storage::mic_set(
        &conn,
        &MicRow {
            room_id: room,
            holder_id: Some(participant),
            granted_at: Some(now),
            window_seconds: 30,
            interrupted_grant: false,
        },
    )
    .await
    .unwrap();
    let (req, rx) = request(
        P::Propose {
            title: "another".into(),
            answer: "answer".into(),
            argument: DebateContent::Markdown("argument".into()),
        },
        Some(participant),
    );
    actor.handle_message(req).await;
    assert!(
        matches!(rx.await.unwrap().unwrap(), R::Propose(reply) if matches!(&reply.outcome, DebateActionOutcome::Proposal { proposal: existing } if existing.id == proposal) && reply.room.caller_has_mic)
    );
    assert_eq!(storage::proposals(&conn, room).await.unwrap().len(), 1);
    assert_eq!(
        storage::mic_load(&conn, room)
            .await
            .unwrap()
            .unwrap()
            .holder_id,
        Some(participant)
    );
}

#[tokio::test]
async fn speak_counts_and_proposal_minimum_does_not_consume_grant() {
    use std::time::{SystemTime, UNIX_EPOCH};
    let (_temp, mut actor, room, participant) = fixture().await;
    let conn = actor.database.connect().unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    storage::mic_set(
        &conn,
        &MicRow {
            room_id: room,
            holder_id: Some(participant),
            granted_at: Some(now),
            window_seconds: 30,
            interrupted_grant: false,
        },
    )
    .await
    .unwrap();
    let (req, rx) = request(
        P::Propose {
            title: "title".into(),
            answer: "answer".into(),
            argument: DebateContent::Markdown("argument".into()),
        },
        Some(participant),
    );
    actor.handle_message(req).await;
    assert!(
        matches!(rx.await.unwrap().unwrap(), R::Propose(reply) if matches!(reply.outcome, DebateActionOutcome::Refused { refusal: DebateRefusal::ProposalMinimumNotMet, mic_remaining_secs: Some(_), .. }))
    );
    let (req, rx) = request(
        P::Speak {
            content: DebateContent::File("note.md".into()),
        },
        Some(participant),
    );
    actor.handle_message(req).await;
    assert!(
        matches!(rx.await.unwrap().unwrap(), R::Speak(reply) if matches!(reply.outcome, DebateActionOutcome::Refused { refusal: DebateRefusal::NoAuthorizedWorkspace, .. }))
    );
    let (req, rx) = request(
        P::Speak {
            content: DebateContent::Markdown("public point".into()),
        },
        Some(participant),
    );
    actor.handle_message(req).await;
    assert!(
        matches!(rx.await.unwrap().unwrap(), R::Speak(reply) if matches!(reply.outcome, DebateActionOutcome::Accepted) && reply.room.completed_speaking_turns == 1 && !reply.room.caller_has_mic)
    );
    assert_eq!(
        storage::read_ledger_since(&conn, room, 0)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn ledger_briefing_and_events_exclude_private_session_data() {
    use std::time::{SystemTime, UNIX_EPOCH};
    let (_temp, mut actor, room, participant) = fixture().await;
    let (stream, mut events) = mpsc::channel(32);
    actor.stream_tx = stream;
    let conn = actor.database.connect().unwrap();
    conn.execute("CREATE TABLE private_session_fixture (history TEXT NOT NULL)", ())
        .await
        .unwrap();
    conn.execute(
        "INSERT INTO private_session_fixture VALUES ('private-history-marker')",
        (),
    )
    .await
    .unwrap();
    storage::set_participant_workspace_root(&conn, participant, "/private/session-history-marker")
        .await
        .unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    storage::mic_set(
        &conn,
        &MicRow {
            room_id: room,
            holder_id: Some(participant),
            granted_at: Some(now),
            window_seconds: 30,
            interrupted_grant: false,
        },
    )
    .await
    .unwrap();
    let (req, rx) = request(
        P::Speak {
            content: DebateContent::Markdown("shared point".into()),
        },
        Some(participant),
    );
    actor.handle_message(req).await;
    rx.await.unwrap().unwrap();
    let entries = storage::read_ledger_since(&conn, room, 0).await.unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].markdown, "shared point");
    let (req, rx) = request(P::Listen, Some(participant));
    actor.handle_listen(req.caller, req.reply_to).await;
    let R::Listen(briefing) = rx.await.unwrap().unwrap() else {
        panic!("expected briefing")
    };
    let rendered = serde_json::to_string(&briefing).unwrap();
    assert!(rendered.contains("shared point"));
    assert!(!rendered.contains("session-history-marker"));
    assert!(!rendered.contains("private-history-marker"));
    let mut posted = 0;
    while let Ok(event) = events.try_recv() {
        if let DebateStreamEvent::LedgerEntryAppended { room_id, entry, .. } = &event {
            assert_eq!(*room_id, room);
            let DebateLedgerEntry::Contribution { contribution } = entry else {
                panic!("expected the posted contribution");
            };
            assert_eq!(contribution.speaker, DebateMember::Participant(participant));
            assert_eq!(contribution.markdown, entries[0].markdown);
            assert_eq!(contribution.timestamp, entries[0].created_at);
            posted += 1;
        }
        let rendered = serde_json::to_string(&event).unwrap();
        assert!(!rendered.contains("session-history-marker"));
        assert!(!rendered.contains("private-history-marker"));
    }
    assert_eq!(posted, 1);
}

#[test]
fn listen_is_published_for_mcp() {
    assert!(
        super::super::messages::DEBATE_REQUEST_PAYLOAD_OPERATIONS
            .iter()
            .any(|operation| operation.operation == "listen" && operation.mcp_eligible)
    );
}

#[cfg(unix)]
#[tokio::test]
async fn symlink_outside_workspace_is_refused() {
    use std::os::unix::fs::symlink;
    use std::time::{SystemTime, UNIX_EPOCH};

    let (temp, mut actor, room, participant) = fixture().await;
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("secret.md"), "secret").unwrap();
    symlink(outside.path().join("secret.md"), temp.path().join("escape.md")).unwrap();
    let conn = actor.database.connect().unwrap();
    storage::set_participant_workspace_root(&conn, participant, temp.path().to_str().unwrap())
        .await
        .unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    storage::mic_set(
        &conn,
        &MicRow {
            room_id: room,
            holder_id: Some(participant),
            granted_at: Some(now),
            window_seconds: 30,
            interrupted_grant: false,
        },
    )
    .await
    .unwrap();
    let (req, rx) = request(
        P::Speak {
            content: DebateContent::File("escape.md".into()),
        },
        Some(participant),
    );
    actor.handle_message(req).await;
    let completion = actor.off_loop_rx.recv().await.unwrap();
    if let OffLoopResult::FileRead { participant, result } = completion {
        actor.on_file_read(participant, result).await;
    } else {
        panic!("unexpected completion");
    }
    assert!(
        matches!(rx.await.unwrap().unwrap(), R::Speak(reply) if matches!(reply.outcome, DebateActionOutcome::Refused { refusal: DebateRefusal::FileOutsideWorkspace, .. }))
    );
    assert!(
        storage::read_ledger_since(&conn, room, 0)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn file_paths_and_urls_are_confined() {
    use std::time::{SystemTime, UNIX_EPOCH};
    let (temp, mut actor, room, participant) = fixture().await;
    let outside = tempfile::tempdir().unwrap();
    let file = outside.path().join("outside.md");
    std::fs::write(&file, "outside").unwrap();
    let conn = actor.database.connect().unwrap();
    storage::set_participant_workspace_root(&conn, participant, temp.path().to_str().unwrap())
        .await
        .unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    storage::mic_set(
        &conn,
        &MicRow {
            room_id: room,
            holder_id: Some(participant),
            granted_at: Some(now),
            window_seconds: 30,
            interrupted_grant: false,
        },
    )
    .await
    .unwrap();
    for (path, expected) in [
        (file.to_string_lossy().into_owned(), DebateRefusal::FileOutsideWorkspace),
        ("https://example.invalid/file.md".into(), DebateRefusal::InvalidInput),
    ] {
        let (req, rx) = request(
            P::Speak {
                content: DebateContent::File(path),
            },
            Some(participant),
        );
        actor.handle_message(req).await;
        match actor.off_loop_rx.recv().await.unwrap() {
            OffLoopResult::FileRead { participant, result } => actor.on_file_read(participant, result).await,
            _ => panic!("unexpected completion"),
        }
        assert!(
            matches!(rx.await.unwrap().unwrap(), R::Speak(reply) if matches!(&reply.outcome, DebateActionOutcome::Refused { refusal, .. } if *refusal == expected))
        );
    }
    assert!(
        storage::read_ledger_since(&conn, room, 0)
            .await
            .unwrap()
            .is_empty()
    );
}

// storage
#[tokio::test]
async fn active_rooms_cannot_be_archived_or_deleted_and_session_overlap_is_rejected() {
    let (_dir, conn) = database().await;
    let first = room();
    let second = room();
    storage::create_room(&conn, &first).await.unwrap();
    storage::create_room(&conn, &second).await.unwrap();
    let session = DiscussSessionId(SpectaUuid(Uuid::new_v4()));
    let first_member = participant(first.id, session);
    let second_member = participant(second.id, session);
    storage::add_participant(&conn, &first_member)
        .await
        .unwrap();
    assert!(matches!(
        storage::add_participant(&conn, &second_member).await,
        Err(DebateError::SessionAlreadyActive)
    ));
    let duplicate = conn.execute(
        "INSERT INTO debate_participants (id, room_id, discuss_session_id, label, role_names_json, muted, spawn_provenance_json, active) SELECT ?1, ?2, discuss_session_id, label, role_names_json, muted, spawn_provenance_json, 1 FROM debate_participants WHERE id = ?3",
        (second_member.id.0.0.to_string(), second.id.0.0.to_string(), first_member.id.0.0.to_string()),
    ).await;
    assert!(matches!(duplicate, Err(turso::Error::Constraint(_))));
    assert!(
        storage::load_participants(&conn, second.id)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        storage::archive_room(&conn, first.id, 2).await,
        Err(DebateError::RoomStillActive)
    ));
    assert!(matches!(
        storage::delete_room(&conn, first.id).await,
        Err(DebateError::RoomStillActive)
    ));
    assert!(
        !storage::load_room(&conn, first.id)
            .await
            .unwrap()
            .unwrap()
            .archived
    );
    storage::set_outcome(&conn, first.id, &DebateOutcome::Cancelled, 3)
        .await
        .unwrap();
    storage::add_participant(&conn, &second_member)
        .await
        .unwrap();
    storage::archive_room(&conn, first.id, 4).await.unwrap();
    assert!(
        storage::load_room(&conn, first.id)
            .await
            .unwrap()
            .unwrap()
            .archived
    );
}

#[tokio::test]
async fn terminal_delete_cascades_debate_state_without_touching_discuss() {
    let (_dir, mut conn) = database().await;
    conn.execute(
        "CREATE TABLE discuss_fixture (id TEXT PRIMARY KEY, body TEXT NOT NULL)",
        (),
    )
    .await
    .unwrap();
    conn.execute("INSERT INTO discuss_fixture VALUES ('session', 'private history')", ())
        .await
        .unwrap();
    let room = room();
    storage::create_room(&conn, &room).await.unwrap();
    let member = participant(room.id, DiscussSessionId(SpectaUuid(Uuid::new_v4())));
    storage::add_participant(&conn, &member).await.unwrap();
    let proposal = proposal(room.id, member.id);
    storage::insert_proposal(&conn, &proposal).await.unwrap();
    storage::set_vote(
        &mut conn,
        room.id,
        proposal.id,
        &DebateMember::Participant(member.id),
        Vote::Agree,
        1,
    )
    .await
    .unwrap();
    let seq = storage::append_ledger(&conn, &entry(room.id))
        .await
        .unwrap();
    storage::advance_cursor(&conn, room.id, member.id, seq)
        .await
        .unwrap();
    storage::queue_push(&conn, room.id, member.id, 1)
        .await
        .unwrap();
    storage::mic_set(
        &conn,
        &storage::MicRow {
            room_id: room.id,
            holder_id: Some(member.id),
            granted_at: Some(1),
            window_seconds: 30,
            interrupted_grant: false,
        },
    )
    .await
    .unwrap();
    storage::set_outcome(&conn, room.id, &DebateOutcome::Cancelled, 2)
        .await
        .unwrap();
    storage::delete_room(&conn, room.id).await.unwrap();
    for table in [
        "debate_rooms",
        "debate_participants",
        "debate_ledger",
        "debate_proposals",
        "debate_agreements",
        "debate_votes",
        "debate_cursors",
        "debate_queue",
        "debate_mic",
    ] {
        let mut rows = conn
            .query(&format!("SELECT COUNT(*) FROM {table}"), ())
            .await
            .unwrap();
        assert_eq!(rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 0, "{table}");
    }
    let mut rows = conn
        .query("SELECT body FROM discuss_fixture WHERE id = 'session'", ())
        .await
        .unwrap();
    assert_eq!(
        rows.next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap(),
        "private history"
    );
}

#[tokio::test]
async fn agreement_moves_and_consensus_rolls_back_when_ledger_write_fails() {
    let (_dir, mut conn) = database().await;
    let room = room();
    storage::create_room(&conn, &room).await.unwrap();
    let member = participant(room.id, DiscussSessionId(SpectaUuid(Uuid::new_v4())));
    storage::add_participant(&conn, &member).await.unwrap();
    let first = proposal(room.id, member.id);
    let second = proposal(room.id, member.id);
    storage::insert_proposal(&conn, &first).await.unwrap();
    storage::insert_proposal(&conn, &second).await.unwrap();
    let voter = DebateMember::Participant(member.id);
    storage::move_agreement(&mut conn, room.id, first.id, &voter, 1)
        .await
        .unwrap();
    storage::move_agreement(&mut conn, room.id, second.id, &voter, 2)
        .await
        .unwrap();
    assert_eq!(
        storage::current_agreement(&conn, room.id, member.id)
            .await
            .unwrap(),
        Some(second.id)
    );
    let mut rows = conn
        .query("SELECT COUNT(*) FROM debate_agreements", ())
        .await
        .unwrap();
    assert_eq!(rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 1);
    drop(rows);
    let outcome = DebateOutcome::Consensus {
        proposal_id: second.id,
        answer: second.answer.clone(),
        backers: vec![voter],
    };
    conn.execute("CREATE TRIGGER reject_ledger BEFORE INSERT ON debate_ledger BEGIN SELECT RAISE(ABORT, 'injected failure'); END", ()).await.unwrap();
    assert!(
        storage::terminalize_consensus(&mut conn, room.id, second.id, &outcome, 3, &entry(room.id))
            .await
            .is_err()
    );
    assert!(
        storage::read_proposal(&conn, room.id, second.id)
            .await
            .unwrap()
            .unwrap()
            .live
    );
    assert!(
        storage::load_room(&conn, room.id)
            .await
            .unwrap()
            .unwrap()
            .outcome
            .is_none()
    );
    assert!(
        storage::read_ledger_since(&conn, room.id, 0)
            .await
            .unwrap()
            .is_empty()
    );
    conn.execute("DROP TRIGGER reject_ledger", ())
        .await
        .unwrap();
    storage::terminalize_consensus(&mut conn, room.id, second.id, &outcome, 4, &entry(room.id))
        .await
        .unwrap();
    assert_eq!(
        storage::load_room(&conn, room.id)
            .await
            .unwrap()
            .unwrap()
            .outcome,
        Some(outcome)
    );
    assert!(
        !storage::read_proposal(&conn, room.id, second.id)
            .await
            .unwrap()
            .unwrap()
            .live
    );
    assert_eq!(
        storage::read_ledger_since(&conn, room.id, 0)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn ledger_and_cursor_changes_obey_transaction_rollback() {
    let (_dir, mut conn) = database().await;
    let room = room();
    storage::create_room(&conn, &room).await.unwrap();
    let member = participant(room.id, DiscussSessionId(SpectaUuid(Uuid::new_v4())));
    storage::add_participant(&conn, &member).await.unwrap();
    let tx = conn.transaction().await.unwrap();
    let seq = storage::append_ledger(&tx, &entry(room.id)).await.unwrap();
    storage::advance_cursor(&tx, room.id, member.id, seq)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert!(
        storage::read_ledger_since(&conn, room.id, 0)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        storage::read_cursor(&conn, room.id, member.id)
            .await
            .unwrap(),
        None
    );
    let tx = conn.transaction().await.unwrap();
    let seq = storage::append_ledger(&tx, &entry(room.id)).await.unwrap();
    storage::advance_cursor(&tx, room.id, member.id, seq)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        storage::read_ledger_since(&conn, room.id, 0)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        storage::read_cursor(&conn, room.id, member.id)
            .await
            .unwrap(),
        Some(seq)
    );
}

// prompts
struct PromptDiscuss {
    sends: AtomicUsize,
    mode: AtomicUsize,
}

macro_rules! unused_methods {
    ($( $method:ident($input:ident) -> $output:ident ),* $(,)?) => {
        #[async_trait::async_trait]
        impl DiscussStreamingService for PromptDiscuss {
        $(async fn $method(&self, _: discuss::$input) -> Result<discuss::$output, DiscussError> {
            panic!("unexpected Discuss call")
        })*
        async fn send_user_turn(&self, _: discuss::SendUserTurnInput) -> Result<discuss::SuccessOutput, DiscussError> {
            self.sends.fetch_add(1, Ordering::SeqCst);
            match self.mode.load(Ordering::SeqCst) {
                1 => Err(DiscussError::ProviderSessionNotFound),
                2 => Err(DiscussError::ShuttingDown),
                _ => std::future::pending().await,
            }
        }
        }
    };
}

unused_methods! {
        import_custom_agent_from_url(ImportCustomAgentFromUrlInput) -> GetCustomAgentOutput,
        import_custom_skill_from_url(ImportCustomSkillFromUrlInput) -> GetCustomSkillOutput,
        create_custom_mcp(CreateCustomMcpInput) -> SuccessOutput,
        update_custom_mcp(UpdateCustomMcpInput) -> SuccessOutput,
        delete_custom_mcp(DeleteCustomMcpInput) -> SuccessOutput,
        assign_mcp(AssignMcpInput) -> SuccessOutput,
        unassign_mcp(UnassignMcpInput) -> SuccessOutput,
        answer_permission(AnswerPermissionInput) -> SuccessOutput,
        answer_elicitation(AnswerElicitationInput) -> SuccessOutput,
        cancel_elicitation(CancelElicitationInput) -> SuccessOutput,
        cancel_turn(CancelTurnInput) -> SuccessOutput,
        cancel_session(CancelSessionInput) -> SuccessOutput,
        change_session_working_dir(ChangeSessionWorkingDirInput) -> SuccessOutput,
        ensure_attached_session(EnsureAttachedSessionInput) -> AttachedSessionEnsuredOutput,
        get_session_connection(GetSessionConnectionInput) -> SessionConnectionOutput,
        export_session_history(ExportSessionHistoryInput) -> SessionHistoryOutput,
        reserve_inspector(ReserveInspectorInput) -> ReserveInspectorOutput,
        start_inspector(StartInspectorInput) -> SuccessOutput,
        dispose_inspector(DisposeInspectorInput) -> SuccessOutput,
}

#[async_trait::async_trait]
impl DiscussSavedWorkspaceService for PromptDiscuss {
    async fn get_saved_session_workspace(
        &self,
        _: discuss::GetSavedSessionWorkspaceInput,
    ) -> Result<SavedSessionWorkspaceOutput, DiscussError> {
        panic!("unexpected workspace lookup")
    }
}

struct PromptFixture {
    _temp: TempDir,
    actor: Actor,
    mock: Arc<PromptDiscuss>,
    _bus: mpsc::Receiver<aves::OpaqueRequestEnvelope>,
    requests: mpsc::Sender<ResolvedRequest>,
    _inbound: mpsc::Sender<DebateRequest>,
    room: DebateRoomId,
    participant: DebateParticipantId,
    session: discuss::DiscussSessionId,
}

impl PromptFixture {
    async fn new() -> Self {
        Self::with_flow(false).await
    }

    async fn with_flow(flow: bool) -> Self {
        let temp = tempdir().unwrap();
        let (requests, receiver) = mpsc::channel(8);
        let (inbound_tx, inbound) = mpsc::channel(8);
        let (_, idle) = mpsc::channel(8);
        let (stream_tx, _) = mpsc::channel(8);
        let (bus, bus_rx) = mpsc::channel(8);
        let mock = Arc::new(PromptDiscuss {
            sends: AtomicUsize::new(0),
            mode: AtomicUsize::new(0),
        });
        let actor = Actor::new(
            receiver,
            inbound,
            idle,
            DebateBootOptions {
                config_dir: temp.path().to_owned(),
                stream_tx,
            },
            BusRpcContext::authenticated(bus, Jwt::from_opaque("test".into())),
            mock.clone(),
            mock.clone(),
        )
        .await;
        let policy = DebateRolePolicy {
            roles: vec![DebateRole {
                name: "team".into(),
                includes_user: false,
            }],
            rules: vec![DebateRoleRule {
                role: "team".into(),
                required: 1,
            }],
            combinator: DebatePolicyCombinator::All,
        };
        let room = DebateRoomId::new();
        let participant = DebateParticipantId::new();
        let session = discuss::DiscussSessionId(SpectaUuid(Uuid::new_v4()));
        let conn = actor.database.connect().unwrap();
        let mut config = DebateRoomConfig::new(1, policy);
        config.mic_timeout_secs = 1;
        config.flow_timeout_secs = 2;
        storage::create_room(
            &conn,
            &RoomRow {
                id: room,
                question: "question".into(),
                config,
                status: DebateRoomStatus::Active,
                outcome: None,
                flow_execution_id: flow.then(|| Uuid::new_v4().to_string()),
                node_execution_id: flow.then(|| Uuid::new_v4().to_string()),
                archived: false,
                created_at: 1,
                updated_at: 1,
            },
        )
        .await
        .unwrap();
        storage::add_participant(
            &conn,
            &ParticipantRow {
                id: participant,
                room_id: room,
                session_id: session,
                label: "member".into(),
                roles: vec!["team".into()],
                muted: false,
                spawn_provenance: DebateParticipantSession::Reuse { session_id: session },
                workspace_root: None,
            },
        )
        .await
        .unwrap();
        Self {
            _temp: temp,
            actor,
            mock,
            _bus: bus_rx,
            requests,
            _inbound: inbound_tx,
            room,
            participant,
            session,
        }
    }

    async fn queue(&mut self) {
        self.actor.send_opening_prompts(self.room).await.unwrap();
        assert!(self.actor.in_flight_prompts.contains(&self.participant));
    }
}

#[tokio::test]
async fn unknown_delivery_is_never_retried_on_later_idle() {
    let mut f = PromptFixture::new().await;
    f.mock.mode.store(1, Ordering::SeqCst);
    f.queue().await;
    f.actor
        .handle_off_loop_result(OffLoopResult::ActivitySnapshot {
            session: f.session,
            result: Ok(false),
        })
        .await;
    let completion = f.actor.off_loop_rx.recv().await.unwrap();
    assert!(matches!(
        completion,
        OffLoopResult::PromptSend {
            result: PromptDelivery::Unknown,
            ..
        }
    ));
    f.actor.handle_off_loop_result(completion).await;
    f.actor.on_idle(f.session).await;
    f.actor.on_deferred_prompt(f.participant).await;
    assert!(!f.actor.prompt_pending_ids.contains(&f.participant));
    assert!(!f.actor.in_flight_prompts.contains(&f.participant));
    assert_eq!(f.mock.sends.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn busy_and_typed_spawn_failure_keep_prompt_pending_without_cancelling() {
    let mut f = PromptFixture::new().await;
    f.queue().await;
    f.actor
        .handle_off_loop_result(OffLoopResult::ActivitySnapshot {
            session: f.session,
            result: Ok(true),
        })
        .await;
    assert!(f.actor.prompt_pending_ids.contains(&f.participant));
    assert!(!f.actor.in_flight_prompts.contains(&f.participant));
    f.actor.on_idle(f.session).await;
    f.mock.mode.store(2, Ordering::SeqCst);
    f.actor
        .handle_off_loop_result(OffLoopResult::ActivitySnapshot {
            session: f.session,
            result: Ok(false),
        })
        .await;
    let completion = f.actor.off_loop_rx.recv().await.unwrap();
    assert!(matches!(
        completion,
        OffLoopResult::PromptSend {
            result: PromptDelivery::Deferred,
            ..
        }
    ));
    f.actor.handle_off_loop_result(completion).await;
    assert!(f.actor.prompt_pending_ids.contains(&f.participant));
    f.actor
        .handle_off_loop_result(OffLoopResult::SessionSpawn {
            participant: f.participant,
            result: Err(crate::debate::types::DebateError::InvalidRoomSetup),
        })
        .await;
    assert!(f.actor.prompt_pending_ids.contains(&f.participant));
}

#[tokio::test]
async fn stalled_prompt_keeps_its_slot_and_does_not_block_expiry() {
    let mut f = PromptFixture::new().await;
    f.queue().await;
    f.actor
        .handle_off_loop_result(OffLoopResult::ActivitySnapshot {
            session: f.session,
            result: Ok(false),
        })
        .await;
    tokio::task::yield_now().await;
    assert_eq!(f.mock.sends.load(Ordering::SeqCst), 1);
    f.actor.on_idle(f.session).await;
    assert!(f.actor.in_flight_prompts.contains(&f.participant));
    assert_eq!(f.mock.sends.load(Ordering::SeqCst), 1);
    let conn = f.actor.database.connect().unwrap();
    let spawning = DebateParticipantId::new();
    let session_id = discuss::DiscussSessionId(SpectaUuid(Uuid::new_v4()));
    storage::add_participant(
        &conn,
        &ParticipantRow {
            id: spawning,
            room_id: f.room,
            session_id,
            label: "new member".into(),
            roles: vec!["team".into()],
            muted: false,
            spawn_provenance: DebateParticipantSession::New {
                agent_key: "mock".into(),
                setup: discuss::DiscussSessionSetup::Agent {
                    agent_id: "agent".into(),
                },
            },
            workspace_root: None,
        },
    )
    .await
    .unwrap();
    f.actor.spawn_participants(f.room).await.unwrap();
    tokio::task::yield_now().await;
    assert!(f.actor.spawning_sessions.contains(&spawning));
    storage::mic_set(
        &conn,
        &MicRow {
            room_id: f.room,
            holder_id: Some(f.participant),
            granted_at: Some(1),
            window_seconds: 30,
            interrupted_grant: false,
        },
    )
    .await
    .unwrap();
    f.actor.handle_expiry(DeadlineKind::MicExpiry(f.room)).await;
    assert_eq!(
        storage::mic_load(&conn, f.room)
            .await
            .unwrap()
            .unwrap()
            .holder_id,
        None
    );
    f.actor
        .handle_expiry(DeadlineKind::FlowTimeout(f.room))
        .await;
    assert!(matches!(
        storage::load_room(&conn, f.room)
            .await
            .unwrap()
            .unwrap()
            .outcome,
        Some(DebateOutcome::NoConsensus {
            end_kind: DebateEndKind::Timeout,
            ..
        })
    ));
    assert!(f.actor.in_flight_prompts.contains(&f.participant));
    assert!(f.actor.spawning_sessions.contains(&spawning));
}

#[tokio::test]
async fn actor_timers_run_while_prompt_and_spawn_are_stalled() {
    let mut f = PromptFixture::with_flow(true).await;
    let conn = f.actor.database.connect().unwrap();
    let spawning = DebateParticipantId::new();
    let session_id = discuss::DiscussSessionId(SpectaUuid(Uuid::new_v4()));
    storage::add_participant(
        &conn,
        &ParticipantRow {
            id: spawning,
            room_id: f.room,
            session_id,
            label: "new member".into(),
            roles: vec!["team".into()],
            muted: false,
            spawn_provenance: DebateParticipantSession::New {
                agent_key: "mock".into(),
                setup: discuss::DiscussSessionSetup::Agent {
                    agent_id: "agent".into(),
                },
            },
            workspace_root: None,
        },
    )
    .await
    .unwrap();
    f.actor.spawn_participants(f.room).await.unwrap();
    f.queue().await;
    f.actor
        .handle_off_loop_result(OffLoopResult::ActivitySnapshot {
            session: f.session,
            result: Ok(false),
        })
        .await;
    tokio::task::yield_now().await;
    assert_eq!(f.mock.sends.load(Ordering::SeqCst), 1);
    assert!(f.actor.spawning_sessions.contains(&spawning));
    assert!(f.actor.in_flight_prompts.contains(&f.participant));
    let task = tokio::spawn(run_actor(f.actor));
    let (reply_to, reply) = oneshot::channel();
    f.requests
        .send(ResolvedRequest {
            payload: DebateRequestPayload::GrantMic {
                room_id: f.room,
                member: f.participant,
            },
            caller: None,
            reply_to,
        })
        .await
        .unwrap();
    reply.await.unwrap().unwrap();
    let (reply_to, reply) = oneshot::channel();
    f.requests
        .send(ResolvedRequest {
            payload: DebateRequestPayload::Listen,
            caller: Some(f.participant),
            reply_to,
        })
        .await
        .unwrap();
    reply.await.unwrap().unwrap();
    assert_eq!(
        storage::mic_load(&conn, f.room)
            .await
            .unwrap()
            .unwrap()
            .holder_id,
        Some(f.participant)
    );
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if storage::mic_load(&conn, f.room)
                .await
                .unwrap()
                .unwrap()
                .holder_id
                .is_none()
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        storage::load_room(&conn, f.room)
            .await
            .unwrap()
            .unwrap()
            .outcome
            .is_none()
    );
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if storage::load_room(&conn, f.room)
                .await
                .unwrap()
                .unwrap()
                .outcome
                .is_some()
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        storage::load_room(&conn, f.room)
            .await
            .unwrap()
            .unwrap()
            .outcome,
        Some(DebateOutcome::NoConsensus {
            end_kind: DebateEndKind::Timeout,
            ..
        })
    ));
    assert_eq!(f.mock.sends.load(Ordering::SeqCst), 1);
    task.abort();
}

// resume
struct ResumeFixture {
    _temp: TempDir,
    actor: Actor,
    room: DebateRoomId,
    participants: [DebateParticipantId; 2],
    flow: FlowExecutionId,
    node: NodeExecutionId,
}
impl ResumeFixture {
    async fn new(status: DebateRoomStatus) -> Self {
        let temp = tempdir().unwrap();
        let (_, receiver) = mpsc::channel(8);
        let (_, inbound) = mpsc::channel(8);
        let (_, idle) = mpsc::channel(8);
        let (stream_tx, _) = mpsc::channel(8);
        let (bus, _) = mpsc::channel(8);
        let mock = Arc::new(MockDiscuss);
        let actor = Actor::new(
            receiver,
            inbound,
            idle,
            DebateBootOptions {
                config_dir: temp.path().to_owned(),
                stream_tx,
            },
            BusRpcContext::authenticated(bus, Jwt::from_opaque("test".into())),
            mock.clone(),
            mock,
        )
        .await;
        let policy = DebateRolePolicy {
            roles: vec![DebateRole {
                name: "team".into(),
                includes_user: false,
            }],
            rules: vec![DebateRoleRule {
                role: "team".into(),
                required: 1,
            }],
            combinator: DebatePolicyCombinator::All,
        };
        let room = DebateRoomId::new();
        let participants = [DebateParticipantId::new(), DebateParticipantId::new()];
        let flow = FlowExecutionId(Uuid::new_v4());
        let node = NodeExecutionId(Uuid::new_v4());
        let mut config = DebateRoomConfig::new(2, policy);
        config.flow_timeout_secs = 90;
        config.mic_timeout_secs = 25;
        let conn = actor.database.connect().unwrap();
        storage::create_room(
            &conn,
            &RoomRow {
                id: room,
                question: "question".into(),
                config,
                status,
                outcome: None,
                flow_execution_id: Some(flow.to_string()),
                node_execution_id: Some(node.to_string()),
                archived: false,
                created_at: 1,
                updated_at: 1,
            },
        )
        .await
        .unwrap();
        for id in participants {
            let session_id = discuss::DiscussSessionId(SpectaUuid(Uuid::new_v4()));
            storage::add_participant(
                &conn,
                &ParticipantRow {
                    id,
                    room_id: room,
                    session_id,
                    label: "member".into(),
                    roles: vec!["team".into()],
                    muted: false,
                    spawn_provenance: DebateParticipantSession::Reuse { session_id },
                    workspace_root: None,
                },
            )
            .await
            .unwrap();
        }
        storage::mic_set(
            &conn,
            &MicRow {
                room_id: room,
                holder_id: Some(participants[0]),
                granted_at: Some(1),
                window_seconds: 25,
                interrupted_grant: false,
            },
        )
        .await
        .unwrap();
        Self {
            _temp: temp,
            actor,
            room,
            participants,
            flow,
            node,
        }
    }

    async fn reboot(&mut self) {
        let (_, receiver) = mpsc::channel(8);
        let (_, inbound) = mpsc::channel(8);
        let (_, idle) = mpsc::channel(8);
        let (stream_tx, _) = mpsc::channel(8);
        let (bus, _) = mpsc::channel(8);
        let mock = Arc::new(MockDiscuss);
        self.actor = Actor::new(
            receiver,
            inbound,
            idle,
            DebateBootOptions {
                config_dir: self._temp.path().to_owned(),
                stream_tx,
            },
            BusRpcContext::authenticated(bus, Jwt::from_opaque("test".into())),
            mock.clone(),
            mock,
        )
        .await;
    }
}

#[tokio::test]
async fn reboot_rearms_flow_and_preserves_interrupted_holder_without_terminalizing() {
    for status in [DebateRoomStatus::Active, DebateRoomStatus::Paused] {
        let mut f = ResumeFixture::new(status).await;
        f.actor.deadlines.push(Deadline {
            at: Instant::now(),
            kind: DeadlineKind::FlowTimeout(f.room),
        });
        f.actor.deadlines.push(Deadline {
            at: Instant::now(),
            kind: DeadlineKind::MicExpiry(f.room),
        });
        f.reboot().await;
        let before = Instant::now();
        f.actor.resume_rooms().await;
        let after = Instant::now();
        let flow_deadlines: Vec<_> = f
            .actor
            .deadlines
            .iter()
            .filter(|d| matches!(d.kind, DeadlineKind::FlowTimeout(id) if id == f.room))
            .collect();
        assert_eq!(flow_deadlines.len(), 1);
        assert!(flow_deadlines[0].at >= before + Duration::from_secs(90));
        assert!(flow_deadlines[0].at <= after + Duration::from_secs(90));
        assert!(
            !f.actor
                .deadlines
                .iter()
                .any(|d| matches!(d.kind, DeadlineKind::MicExpiry(id) if id == f.room))
        );
        let conn = f.actor.database.connect().unwrap();
        let mic = storage::mic_load(&conn, f.room).await.unwrap().unwrap();
        assert_eq!(mic.holder_id, Some(f.participants[0]));
        assert_eq!(mic.granted_at, None);
        assert!(mic.interrupted_grant);
        assert_eq!(f.actor.prompt_pending_ids.len(), 1);
        assert!(f.actor.prompt_pending_ids.contains(&f.participants[0]));
        assert!(!f.actor.prompt_pending_ids.contains(&f.participants[1]));
        assert!(
            storage::load_room(&conn, f.room)
                .await
                .unwrap()
                .unwrap()
                .outcome
                .is_none()
        );
        assert_eq!(f.actor.reattach_flow_room(f.flow, f.node).await.unwrap(), Some(f.room));
        let room_config = storage::load_room(&conn, f.room)
            .await
            .unwrap()
            .unwrap()
            .config;
        let correlation = LifecycleCorrelation {
            node_kind: NodeKind::parse("DebateNode").unwrap(),
            flow_id: FlowId(Uuid::new_v4()),
            flow_node_id: FlowNodeId(Uuid::new_v4()),
            flow_execution_id: f.flow,
            node_execution_id: f.node,
        };
        let (reply_to, rx) = oneshot::channel();
        f.actor
            .handle_message(ResolvedRequest {
                caller: None,
                payload: DebateRequestPayload::StartNode {
                    correlation,
                    config: DebateNodeConfig {
                        question: "question".into(),
                        room: room_config,
                        participants: Vec::new(),
                    },
                    workspace: f._temp.path().to_owned(),
                },
                reply_to,
            })
            .await;
        assert!(matches!(rx.await.unwrap().unwrap(), DebateResponse::NodeStarted { room_id } if room_id == f.room));
        assert_eq!(storage::list_rooms(&conn).await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn resumed_listen_starts_full_mic_window_for_same_holder() {
    let mut f = ResumeFixture::new(DebateRoomStatus::Active).await;
    f.reboot().await;
    f.actor.resume_rooms().await;
    let before = Instant::now();
    let (reply_to, rx) = oneshot::channel();
    f.actor
        .handle_message(ResolvedRequest {
            payload: DebateRequestPayload::Listen,
            caller: Some(f.participants[0]),
            reply_to,
        })
        .await;
    let after = Instant::now();
    assert!(matches!(rx.await.unwrap().unwrap(), DebateResponse::Listen(_)));
    let conn = f.actor.database.connect().unwrap();
    let mic = storage::mic_load(&conn, f.room).await.unwrap().unwrap();
    assert_eq!(mic.holder_id, Some(f.participants[0]));
    assert!(mic.granted_at.is_some());
    assert!(!mic.interrupted_grant);
    let deadline = f
        .actor
        .deadlines
        .iter()
        .find(|d| matches!(d.kind, DeadlineKind::MicExpiry(id) if id == f.room))
        .unwrap();
    assert!(deadline.at >= before + Duration::from_secs(25));
    assert!(deadline.at <= after + Duration::from_secs(25));
}

// admission
struct Identity {
    participant: DiscussSessionId,
    outsider: DiscussSessionId,
}

#[async_trait::async_trait]
impl DiscussIdentityService for Identity {
    async fn resolve_session_identity(
        &self,
        input: ResolveSessionIdentityInput,
    ) -> Result<SessionIdentityResolvedOutput, DiscussError> {
        assert!(!input.allow_provider_label);
        let (session, node_execution_id) = match input.subject.as_str() {
            "participant" => (self.participant, None),
            "outsider" => (self.outsider, None),
            "flow" => (self.participant, Some(aves::flow::NodeExecutionId(Uuid::new_v4()))),
            _ => return Err(DiscussError::SessionIdentityUnknown),
        };
        Ok(SessionIdentityResolvedOutput {
            discuss_session_id: session,
            agent_provider: "mock".into(),
            agent_name: "mock".into(),
            active_agent: None,
            node_execution_id,
        })
    }
}

fn projection(subject: &str) -> AuthProjection {
    AuthProjection::new(
        "5866666666666666666666666666666666666666666666666666666666666666"
            .parse()
            .unwrap(),
        subject.into(),
        vec![],
    )
}

#[tokio::test]
async fn admission_resolves_canonical_session_and_rejects_public_privileged_requests() {
    let deadline = Duration::from_secs(5);
    let temp = tempfile::tempdir().unwrap();
    let db = Arc::new(
        open_database_at_path(&temp.path().join("discuss.db"))
            .await
            .unwrap(),
    );
    DEBATE_MIGRATION_RUNNER.apply(&db).await.unwrap();
    let conn = db.connect().unwrap();
    let room = DebateRoomId::new();
    let participant = DebateParticipantId::new();
    let session = DiscussSessionId(SpectaUuid(Uuid::new_v4()));
    let outsider = DiscussSessionId(SpectaUuid(Uuid::new_v4()));
    let config = DebateRoomConfig::new(
        1,
        DebateRolePolicy {
            roles: vec![],
            rules: vec![],
            combinator: DebatePolicyCombinator::All,
        },
    );
    storage::create_room(
        &conn,
        &RoomRow {
            id: room,
            question: "private question".into(),
            config,
            status: DebateRoomStatus::Active,
            outcome: None,
            flow_execution_id: None,
            node_execution_id: None,
            archived: false,
            created_at: 1,
            updated_at: 1,
        },
    )
    .await
    .unwrap();
    storage::add_participant(
        &conn,
        &ParticipantRow {
            id: participant,
            room_id: room,
            session_id: session,
            label: "private participant".into(),
            roles: vec![],
            muted: false,
            spawn_provenance: DebateParticipantSession::Reuse { session_id: session },
            workspace_root: None,
        },
    )
    .await
    .unwrap();
    let (tx, rx) = mpsc::channel(8);
    let (resolved_tx, mut resolved_rx) = mpsc::channel(8);
    let task = tokio::spawn(admit(
        rx,
        resolved_tx,
        Arc::new(Identity {
            participant: session,
            outsider,
        }),
        db,
    ));

    for (subject, expected) in [
        ("unbound", "unbound_caller"),
        ("root", "unbound_caller"),
        ("flow", "unbound_caller"),
        ("outsider", "not_participant"),
    ] {
        let (reply_to, reply) = oneshot::channel();
        tx.send((
            DebateRequest {
                payload: DebateRequestPayload::RaiseHand,
                reply_to,
            },
            projection(subject),
        ))
        .await
        .unwrap();
        let error = timeout(deadline, reply)
            .await
            .expect("admission must refuse the caller")
            .unwrap()
            .unwrap_err();
        assert_eq!(error.rpc_code(), expected);
        let wire = error.into_wire_error().to_string();
        assert!(!wire.contains("private question") && !wire.contains("private participant"));
    }
    for payload in [
        DebateRequestPayload::GetRoom { room_id: room },
        DebateRequestPayload::CancelNode {
            node_execution_id: aves::flow::NodeExecutionId(Uuid::new_v4()),
        },
    ] {
        let (reply_to, reply) = oneshot::channel();
        tx.send((DebateRequest { payload, reply_to }, projection("participant")))
            .await
            .unwrap();
        let result = timeout(deadline, reply)
            .await
            .expect("admission must refuse privileged requests")
            .unwrap();
        assert!(matches!(result, Err(DebateError::NotParticipant)));
    }
    let (reply_to, _reply) = oneshot::channel();
    tx.send((
        DebateRequest {
            payload: DebateRequestPayload::Listen,
            reply_to,
        },
        projection("participant"),
    ))
    .await
    .unwrap();
    let forwarded = timeout(deadline, resolved_rx.recv())
        .await
        .expect("admission must forward listen")
        .unwrap();
    assert_eq!(forwarded.caller, Some(participant));
    assert!(matches!(forwarded.payload, DebateRequestPayload::Listen));
    drop(tx);
    timeout(deadline, task)
        .await
        .expect("admission must stop when ingress closes")
        .unwrap();
}

// stream
struct DropSubscriber(Arc<AtomicUsize>);

impl tracing::Subscriber for DropSubscriber {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Visitor(bool);
        impl tracing::field::Visit for Visitor {
            fn record_debug(&mut self, _: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0 |= format!("{value:?}").contains("Debate room event dropped");
            }
        }
        let mut visitor = Visitor(false);
        event.record(&mut visitor);
        if visitor.0 {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

async fn actor(stream_tx: mpsc::Sender<DebateStreamEvent>, path: &std::path::Path) -> Actor {
    let (_, receiver) = mpsc::channel(1);
    let (_, inbound) = mpsc::channel(1);
    let (_, idle) = mpsc::channel(1);
    let (bus, _) = mpsc::channel(1);
    let context = BusRpcContext::authenticated(bus, Jwt::from_opaque("test".into()));
    let mock = Arc::new(MockDiscuss);
    Actor::new(
        receiver,
        inbound,
        idle,
        DebateBootOptions {
            config_dir: path.to_owned(),
            stream_tx,
        },
        context,
        mock.clone(),
        mock,
    )
    .await
}

#[tokio::test]
async fn sequence_gaps_are_visible_and_events_contain_only_safe_fields() {
    let temp = tempfile::tempdir().unwrap();
    let (tx, mut rx) = mpsc::channel(1);
    let mut actor = actor(tx, temp.path()).await;
    let room = DebateRoomId::new();
    let drops = Arc::new(AtomicUsize::new(0));
    tracing::subscriber::with_default(DropSubscriber(drops.clone()), || {
        actor.emit_room_changed(room, DebateRoomChange::QueueChanged);
        actor.emit_room_changed(room, DebateRoomChange::LedgerAppended);
    });
    assert_eq!(drops.load(Ordering::Relaxed), 1);
    let first = rx.recv().await.unwrap();
    assert_eq!(
        first,
        DebateStreamEvent::RoomChanged {
            room_id: room,
            sequence: 1,
            change: DebateRoomChange::QueueChanged
        }
    );
    let json = serde_json::to_value(first).unwrap();
    let object = json.as_object().unwrap();
    assert_eq!(object.len(), 4);
    assert!(
        object.contains_key("kind")
            && object.contains_key("roomId")
            && object.contains_key("sequence")
            && object.contains_key("change")
    );
    actor.emit_room_changed(room, DebateRoomChange::Paused);
    assert_eq!(
        rx.recv().await.unwrap(),
        DebateStreamEvent::RoomChanged {
            room_id: room,
            sequence: 3,
            change: DebateRoomChange::Paused
        }
    );
    let other = DebateRoomId::new();
    actor.emit_room_changed(other, DebateRoomChange::Resumed);
    assert_eq!(
        rx.recv().await.unwrap(),
        DebateStreamEvent::RoomChanged {
            room_id: other,
            sequence: 1,
            change: DebateRoomChange::Resumed
        }
    );
}

#[tokio::test]
async fn full_cli_channel_and_closed_channel_do_not_block_emission() {
    let temp = tempfile::tempdir().unwrap();
    let (tx, rx) = mpsc::channel(16);
    let mut actor = actor(tx, temp.path()).await;
    let room = DebateRoomId::new();
    tokio::time::timeout(Duration::from_secs(1), async {
        for _ in 0..100 {
            actor.emit_room_changed(room, DebateRoomChange::QueueChanged);
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    })
    .await
    .expect("full stream must not block timers");
    drop(rx);
    tokio::time::timeout(Duration::from_secs(1), async {
        actor.emit_room_changed(room, DebateRoomChange::Ended);
        tokio::time::sleep(Duration::from_millis(1)).await;
    })
    .await
    .expect("closed stream must not block timers");
}

#[tokio::test]
async fn participant_refusal_is_structured_and_accepted_action_emits_once() {
    let temp = tempfile::tempdir().unwrap();
    let (tx, mut rx) = mpsc::channel(16);
    let mut actor = actor(tx, temp.path()).await;
    let room = DebateRoomId::new();
    let participant = DebateParticipantId::new();
    let session = discuss::DiscussSessionId(SpectaUuid(Uuid::new_v4()));
    let config = DebateRoomConfig::new(
        1,
        DebateRolePolicy {
            roles: vec![],
            rules: vec![],
            combinator: DebatePolicyCombinator::All,
        },
    );
    let conn = actor.database.connect().unwrap();
    storage::create_room(
        &conn,
        &RoomRow {
            id: room,
            question: "question".into(),
            config,
            status: DebateRoomStatus::Active,
            outcome: None,
            flow_execution_id: None,
            node_execution_id: None,
            archived: false,
            created_at: 1,
            updated_at: 1,
        },
    )
    .await
    .unwrap();
    storage::add_participant(
        &conn,
        &ParticipantRow {
            id: participant,
            room_id: room,
            session_id: session,
            label: "member".into(),
            roles: vec![],
            muted: false,
            spawn_provenance: DebateParticipantSession::Reuse { session_id: session },
            workspace_root: None,
        },
    )
    .await
    .unwrap();
    let (reply_to, reply) = oneshot::channel();
    actor
        .handle_message(ResolvedRequest {
            caller: Some(participant),
            payload: DebateRequestPayload::Speak {
                content: DebateContent::Markdown("content".into()),
            },
            reply_to,
        })
        .await;
    let DebateResponse::Speak(reply) = reply.await.unwrap().unwrap() else {
        panic!("expected speak response")
    };
    assert!(matches!(
        reply.outcome,
        DebateActionOutcome::Refused {
            refusal: DebateRefusal::MicNotHeld,
            ..
        }
    ));
    assert_eq!(reply.room.question, "question");
    assert!(!reply._hint.is_empty());
    assert!(rx.try_recv().is_err());
    let (reply_to, reply) = oneshot::channel();
    actor
        .handle_message(ResolvedRequest {
            caller: Some(participant),
            payload: DebateRequestPayload::RaiseHand,
            reply_to,
        })
        .await;
    assert!(matches!(reply.await.unwrap(), Ok(DebateResponse::RaiseHand(_))));
    assert_eq!(
        rx.try_recv().unwrap(),
        DebateStreamEvent::RoomChanged {
            room_id: room,
            sequence: 1,
            change: DebateRoomChange::QueueChanged
        }
    );
    assert!(rx.try_recv().is_err());
    for _ in 0..16 {
        actor.emit_room_changed(room, DebateRoomChange::VoteChanged);
    }
    let (reply_to, reply) = oneshot::channel();
    tokio::time::timeout(
        Duration::from_secs(1),
        actor.handle_message(ResolvedRequest {
            caller: Some(participant),
            payload: DebateRequestPayload::LowerHand,
            reply_to,
        }),
    )
    .await
    .unwrap();
    assert!(matches!(reply.await.unwrap(), Ok(DebateResponse::LowerHand(_))));
    drop(rx);
    let (reply_to, reply) = oneshot::channel();
    tokio::time::timeout(
        Duration::from_secs(1),
        actor.handle_message(ResolvedRequest {
            caller: Some(participant),
            payload: DebateRequestPayload::RaiseHand,
            reply_to,
        }),
    )
    .await
    .unwrap();
    assert!(matches!(reply.await.unwrap(), Ok(DebateResponse::RaiseHand(_))));
}

// nodes
struct NodeFixture {
    temp: TempDir,
    actor: Actor,
    correlation: LifecycleCorrelation,
    config: DebateNodeConfig,
}

impl NodeFixture {
    async fn new() -> Self {
        let temp = tempdir().unwrap();
        let (_, receiver) = mpsc::channel(8);
        let (_, inbound) = mpsc::channel(8);
        let (_, idle) = mpsc::channel(8);
        let (stream_tx, _) = mpsc::channel(32);
        let (bus, _) = mpsc::channel(8);
        let context = BusRpcContext::authenticated(bus, Jwt::from_opaque("test".into()));
        let mock = Arc::new(MockDiscuss);
        let actor = Actor::new(
            receiver,
            inbound,
            idle,
            DebateBootOptions {
                config_dir: temp.path().to_owned(),
                stream_tx,
            },
            context,
            mock.clone(),
            mock,
        )
        .await;
        let policy = DebateRolePolicy {
            roles: vec![DebateRole {
                name: "team".into(),
                includes_user: false,
            }],
            rules: vec![DebateRoleRule {
                role: "team".into(),
                required: 1,
            }],
            combinator: DebatePolicyCombinator::All,
        };
        let config = DebateNodeConfig {
            question: "What should we do?".into(),
            room: DebateRoomConfig::new(1, policy),
            participants: vec![DebateParticipantSelection {
                label: "member".into(),
                roles: vec!["team".into()],
                session: DebateParticipantSession::Reuse {
                    session_id: discuss::DiscussSessionId(SpectaUuid(Uuid::new_v4())),
                },
            }],
        };
        let correlation = LifecycleCorrelation {
            node_kind: NodeKind::parse("DebateNode").unwrap(),
            flow_id: FlowId(Uuid::new_v4()),
            flow_node_id: FlowNodeId(Uuid::new_v4()),
            flow_execution_id: FlowExecutionId(Uuid::new_v4()),
            node_execution_id: NodeExecutionId(Uuid::new_v4()),
        };
        Self {
            temp,
            actor,
            correlation,
            config,
        }
    }

    async fn request(&mut self, payload: DebateRequestPayload) -> Result<DebateResponse, DebateError> {
        let (reply_to, reply) = oneshot::channel();
        self.actor
            .handle_message(ResolvedRequest {
                payload,
                caller: None,
                reply_to,
            })
            .await;
        reply.await.unwrap()
    }

    async fn start(&mut self) -> DebateRoomId {
        let payload = DebateRequestPayload::StartNode {
            correlation: self.correlation.clone(),
            config: self.config.clone(),
            workspace: self.temp.path().to_owned(),
        };
        let DebateResponse::NodeStarted { room_id } = self.request(payload).await.unwrap() else {
            panic!("expected node start")
        };
        room_id
    }

    async fn tick(&mut self) -> DebateNodeTickResult {
        let payload = DebateRequestPayload::TickNode {
            correlation: self.correlation.clone(),
        };
        let DebateResponse::NodeTicked { result } = self.request(payload).await.unwrap() else {
            panic!("expected node tick")
        };
        result
    }
}

#[tokio::test]
async fn validates_node_configuration() {
    let f = NodeFixture::new().await;
    assert!(nodes::validate(&f.config).is_ok());
    let mut invalid = f.config.clone();
    invalid.question.clear();
    assert!(nodes::validate(&invalid).is_err());
    let mut invalid = f.config.clone();
    invalid.room.flow_timeout_secs = 0;
    assert!(nodes::validate(&invalid).is_err());
    let mut invalid = f.config.clone();
    invalid.room.agreement.rules[0].required = 2;
    assert!(nodes::validate(&invalid).is_err());
}

#[tokio::test]
async fn recovered_start_reattaches_original_correlated_room() {
    let mut f = NodeFixture::new().await;
    let room = f.start().await;
    let conn = f.actor.database.connect().unwrap();
    let stored = storage::load_room(&conn, room).await.unwrap().unwrap();
    assert_eq!(
        stored.flow_execution_id,
        Some(f.correlation.flow_execution_id.to_string())
    );
    assert_eq!(
        stored.node_execution_id,
        Some(f.correlation.node_execution_id.to_string())
    );
    f.actor.resume_rooms().await;
    assert_eq!(f.start().await, room);
    assert_eq!(storage::list_rooms(&conn).await.unwrap().len(), 1);
}

#[tokio::test]
async fn flow_timeout_produces_no_consensus_not_failure() {
    let mut f = NodeFixture::new().await;
    let room = f.start().await;
    assert!(matches!(f.tick().await, DebateNodeTickResult::Running));
    f.actor.handle_expiry(DeadlineKind::FlowTimeout(room)).await;
    assert!(
        matches!(f.tick().await, DebateNodeTickResult::Complete(DebateOutcome::NoConsensus { reason, end_kind: DebateEndKind::Timeout }) if reason == "Flow timeout")
    );
}

#[tokio::test]
async fn cancellation_is_distinct_from_no_consensus() {
    let mut f = NodeFixture::new().await;
    f.start().await;
    let result = f
        .request(DebateRequestPayload::CancelNode {
            node_execution_id: f.correlation.node_execution_id,
        })
        .await
        .unwrap();
    assert!(matches!(result, DebateResponse::NodeCancelled));
    assert!(matches!(
        f.tick().await,
        DebateNodeTickResult::Complete(DebateOutcome::Cancelled)
    ));
}

#[tokio::test]
async fn user_end_keeps_reason_without_winner() {
    let mut f = NodeFixture::new().await;
    let room = f.start().await;
    let result = f
        .request(DebateRequestPayload::EndRoom {
            room_id: room,
            reason: "Enough discussion".into(),
        })
        .await
        .unwrap();
    let DebateResponse::EndRoom { room } = result else {
        panic!("expected ended room")
    };
    assert_eq!(
        room.outcome,
        Some(DebateOutcome::NoConsensus {
            reason: "Enough discussion".into(),
            end_kind: DebateEndKind::UserEnded
        })
    );
    assert!(room.proposals.is_empty());
    assert!(
        matches!(f.tick().await, DebateNodeTickResult::Complete(DebateOutcome::NoConsensus { reason, end_kind: DebateEndKind::UserEnded }) if reason == "Enough discussion")
    );
}

#[tokio::test]
async fn tick_preserves_consensus_answer_and_backers_and_failed_outcome() {
    let mut f = NodeFixture::new().await;
    let room = f.start().await;
    let outcome = DebateOutcome::Consensus {
        proposal_id: DebateProposalId::new(),
        answer: "the answer".into(),
        backers: vec![DebateMember::User],
    };
    let mut conn = f.actor.database.connect().unwrap();
    let entry = storage::LedgerEntry {
        room_id: room,
        sequence: 0,
        kind: storage::LedgerKind::System,
        author_id: None,
        proposal_id: None,
        markdown: "consensus".into(),
        created_at: 1,
    };
    storage::set_outcome_with_ledger(&mut conn, room, &outcome, 1, &entry)
        .await
        .unwrap();
    assert!(matches!(f.tick().await, DebateNodeTickResult::Complete(actual) if actual == outcome));

    let mut failed = NodeFixture::new().await;
    let room = failed.start().await;
    let mut conn = failed.actor.database.connect().unwrap();
    let entry = storage::LedgerEntry {
        room_id: room,
        sequence: 0,
        kind: storage::LedgerKind::System,
        author_id: None,
        proposal_id: None,
        markdown: "failure".into(),
        created_at: 1,
    };
    storage::set_outcome_with_ledger(&mut conn, room, &DebateOutcome::Failed, 1, &entry)
        .await
        .unwrap();
    assert!(matches!(
        failed.tick().await,
        DebateNodeTickResult::Complete(DebateOutcome::Failed)
    ));
}
