//! Debate request and response contracts.

use aves::bus::BusRpcContext;
use aves::flow::{LifecycleCorrelation, NodeExecutionId};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use specta::Type;
use tokio::sync::oneshot;

use crate::{McpGuidedError, McpOperationGuidance};

use super::domain::DebateDomain;
use super::types::{
    DebateError, DebateMember, DebateNodeConfig, DebateOutcome, DebateParticipantId, DebateParticipantSelection,
    DebateProposalId, DebateRefusal, DebateRoomConfig, DebateRoomId,
};

/// Internal actor request and reply channel.
pub(super) struct DebateRequest {
    /// Request to execute.
    pub(super) payload: DebateRequestPayload,
    /// Receiver for the result.
    pub(super) reply_to: oneshot::Sender<Result<DebateResponse, DebateError>>,
}

/// Participant operations and privileged operator and Flow controls.
#[aves::bus_requests(marker = DebateDomain, context = BusRpcContext, root_error = DebateError, domain_error = DebateError)]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DebateRequestPayload {
    /// Read the room's unread briefing, waiting for an update when nothing is new.
    #[operation(name = "listen", kind = "mutation", response = ListenOutput, response_variant = "Listen")]
    Listen,
    /// Request a place in the speaking queue.
    #[operation(name = "raiseHand", kind = "mutation", response = RaiseHandOutput, response_variant = "RaiseHand")]
    RaiseHand,
    /// Leave the speaking queue.
    #[operation(name = "lowerHand", kind = "mutation", response = LowerHandOutput, response_variant = "LowerHand")]
    LowerHand,
    /// Submit a contribution while holding the mic.
    #[operation(name = "speak", kind = "mutation", response = SpeakOutput, response_variant = "Speak")]
    Speak {
        /// Inline Markdown or a workspace file path.
        content: DebateContent,
    },
    /// Submit an immutable proposed answer while holding the mic.
    #[operation(name = "propose", kind = "mutation", response = ProposeOutput, response_variant = "Propose")]
    Propose {
        /// Short proposal title.
        title: String,
        /// Complete answer to the room question.
        answer: String,
        /// Supporting Markdown or a workspace file path.
        argument: DebateContent,
    },
    /// Agree with a proposal.
    #[operation(name = "agree", kind = "mutation", response = AgreeOutput, response_variant = "Agree")]
    Agree {
        /// Proposal to support.
        proposal_id: DebateProposalId,
    },
    /// Disagree with a proposal.
    #[operation(name = "disagree", kind = "mutation", response = DisagreeOutput, response_variant = "Disagree")]
    Disagree {
        /// Proposal to oppose.
        proposal_id: DebateProposalId,
    },
    /// Inspect an active or inactive proposal.
    #[operation(name = "getProposal", kind = "query", response = GetProposalOutput, response_variant = "GetProposal")]
    GetProposal {
        /// Proposal to inspect.
        proposal_id: DebateProposalId,
    },
    /// Create a room with independently selected participant sessions.
    #[privileged(reason = "Room setup is an operator action")]
    SetupRoom {
        /// Question the room must answer.
        question: String,
        /// Room policy and limits.
        config: DebateRoomConfig,
        /// Participant labels, roles and session selections.
        participants: Vec<DebateParticipantSelection>,
    },
    /// Retrieve an operator room view.
    #[privileged(reason = "Room administration is operator-only")]
    GetRoom {
        /// Room to retrieve.
        room_id: DebateRoomId,
    },
    /// List rooms visible to the operator.
    #[privileged(reason = "Room administration is operator-only")]
    ListRooms,
    /// Post an operator contribution.
    #[privileged(reason = "Room administration is operator-only")]
    AddOperatorComment {
        /// Target room.
        room_id: DebateRoomId,
        /// Markdown contribution.
        content: String,
    },
    /// Record the supervising user's position.
    #[privileged(reason = "Room administration is operator-only")]
    CastUserVote {
        /// Target room.
        room_id: DebateRoomId,
        /// Target proposal.
        proposal_id: DebateProposalId,
        /// Whether the user agrees rather than disagrees.
        agree: bool,
    },
    /// Replace the order of the speaking queue.
    #[privileged(reason = "Room administration is operator-only")]
    ReorderQueue {
        /// Target room.
        room_id: DebateRoomId,
        /// Ordered queued participants.
        queue: Vec<DebateParticipantId>,
    },
    /// Grant the mic to a member.
    #[privileged(reason = "Room administration is operator-only")]
    GrantMic {
        /// Target room.
        room_id: DebateRoomId,
        /// Participant receiving the mic.
        member: DebateParticipantId,
    },
    /// Change a participant's muted state.
    #[privileged(reason = "Room administration is operator-only")]
    SetMuted {
        /// Target room.
        room_id: DebateRoomId,
        /// Participant to change.
        participant_id: DebateParticipantId,
        /// Whether the participant is muted.
        muted: bool,
    },
    /// Pause a room.
    #[privileged(reason = "Room administration is operator-only")]
    PauseRoom {
        /// Target room.
        room_id: DebateRoomId,
    },
    /// Resume a room.
    #[privileged(reason = "Room administration is operator-only")]
    ResumeRoom {
        /// Target room.
        room_id: DebateRoomId,
    },
    /// End a room without consensus.
    #[privileged(reason = "Room administration is operator-only")]
    EndRoom {
        /// Target room.
        room_id: DebateRoomId,
        /// Reason for ending the room.
        reason: String,
    },
    /// Archive a terminal room.
    #[privileged(reason = "Room administration is operator-only")]
    ArchiveRoom {
        /// Target room.
        room_id: DebateRoomId,
    },
    /// Delete a terminal room.
    #[privileged(reason = "Room administration is operator-only")]
    DeleteRoom {
        /// Target room.
        room_id: DebateRoomId,
    },
    /// Start a Flow node execution.
    #[privileged(reason = "Node lifecycle is admitted only from Flow")]
    StartNode {
        /// Flow lifecycle identity.
        correlation: LifecycleCorrelation,
        /// Debate node configuration.
        config: DebateNodeConfig,
        /// Execution workspace for newly spawned participants.
        workspace: std::path::PathBuf,
    },
    /// Tick a Flow node execution.
    #[privileged(reason = "Node lifecycle is admitted only from Flow")]
    TickNode {
        /// Flow lifecycle identity.
        correlation: LifecycleCorrelation,
    },
    /// Cancel a Flow node execution.
    #[privileged(reason = "Node lifecycle is admitted only from Flow")]
    CancelNode {
        /// Execution to cancel.
        node_execution_id: NodeExecutionId,
    },
}

/// Markdown input supplied inline or from an authorized workspace file.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
#[serde(tag = "kind", content = "value", rename_all = "camelCase")]
pub enum DebateContent {
    /// Inline Markdown.
    Markdown(String),
    /// Path to a workspace file.
    File(String),
}

/// Participant identity and role assignments visible to the room.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DebateParticipantView {
    /// Room-local participant identity.
    pub id: DebateParticipantId,
    /// Human-readable label.
    pub label: String,
    /// Named roles assigned at setup.
    pub roles: Vec<String>,
}

/// A live proposal's identity and title.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DebateProposalSummary {
    /// Proposal identity.
    pub id: DebateProposalId,
    /// Proposal title.
    pub title: String,
}

/// Public proposal detail, including explicit positions.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DebateProposalView {
    /// Proposal identity.
    pub id: DebateProposalId,
    /// Proposal title.
    pub title: String,
    /// Author of the proposal.
    pub author: DebateMember,
    /// Immutable complete answer.
    pub answer: String,
    /// Supporting Markdown.
    pub argument: String,
    /// Whether this proposal can receive votes.
    pub active: bool,
    /// Members explicitly agreeing.
    pub agree: Vec<DebateMember>,
    /// Members explicitly disagreeing.
    pub disagree: Vec<DebateMember>,
    /// Members without a position.
    pub undecided: Vec<DebateMember>,
}

/// A room contribution in chronological order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DebateContribution {
    /// Author of the contribution.
    pub speaker: DebateMember,
    /// Contribution time in Unix epoch milliseconds.
    pub timestamp: i64,
    /// Markdown shared with the room.
    pub markdown: String,
}

/// A committed public room ledger entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(tag = "kind", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum DebateLedgerEntry {
    /// A contribution shared with the room.
    Contribution {
        /// Contribution content and author.
        contribution: DebateContribution,
    },
    /// A proposal announced to the room.
    Proposal {
        /// Proposal identity and title.
        proposal: DebateProposalSummary,
        /// Announcement time in Unix epoch milliseconds.
        timestamp: i64,
    },
}

/// Operator-visible participant state.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DebateOperatorParticipant {
    /// Participant identity, label and assigned roles.
    pub participant: DebateParticipantView,
    /// Whether the participant is muted.
    pub muted: bool,
}

/// Durable room lifecycle state.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum DebateRoomStatus {
    /// Room is accepting actions.
    Active,
    /// Room is temporarily paused.
    Paused,
    /// Room has reached a terminal outcome.
    Ended,
}

/// Room summary for operator listings.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DebateRoomSummary {
    /// Room identity.
    pub id: DebateRoomId,
    /// Question under discussion.
    pub question: String,
    /// Current lifecycle status.
    pub status: DebateRoomStatus,
    /// Whether the room has been archived.
    pub archived: bool,
    /// Creation time in Unix epoch milliseconds.
    pub created_at: i64,
}

/// Authoritative operator-only room detail.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DebateOperatorRoomView {
    /// Room identity.
    pub id: DebateRoomId,
    /// Question under discussion.
    pub question: String,
    /// Configured policies and limits.
    pub config: DebateRoomConfig,
    /// Current lifecycle status.
    pub status: DebateRoomStatus,
    /// Whether the room has been archived.
    pub archived: bool,
    /// Room participants with roles and mute state.
    pub participants: Vec<DebateOperatorParticipant>,
    /// Public room ledger entries in chronological order.
    pub ledger: Vec<DebateLedgerEntry>,
    /// Active and inactive proposals and their positions.
    pub proposals: Vec<DebateProposalView>,
    /// Current speaking queue.
    pub queue: Vec<DebateMember>,
    /// Current mic holder, if any.
    pub mic_holder: Option<DebateMember>,
    /// Remaining mic time in seconds, if a grant is active.
    pub mic_remaining_secs: Option<u64>,
    /// Terminal result, if the room has ended.
    pub outcome: Option<DebateOutcome>,
}

/// Current result of a Flow node tick.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
#[serde(tag = "kind", content = "outcome", rename_all = "camelCase")]
pub enum DebateNodeTickResult {
    /// The debate is still running.
    Running,
    /// The debate reached a terminal result.
    Complete(DebateOutcome),
}

/// Participant-safe room state, without private session or cursor data.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DebateRoomStateView {
    /// Question being debated.
    pub question: String,
    /// Roles assigned to the caller.
    pub caller_roles: Vec<String>,
    /// Participants and their roles.
    pub participants: Vec<DebateParticipantView>,
    /// Number of completed speaking contributions.
    pub completed_speaking_turns: u32,
    /// Minimum completed speaking contributions needed to propose.
    pub min_completed_speaks: u32,
    /// Maximum number of live proposals.
    pub max_live_proposals: u32,
    /// Live proposals, with no answer or vote details.
    pub live_proposals: Vec<DebateProposalSummary>,
    /// Caller's current agreement, if any.
    pub current_agreement: Option<DebateProposalId>,
    /// Agreement and disagreement rules and time limits.
    pub config: DebateRoomConfig,
    /// Current mic holder, if any.
    pub mic_holder: Option<DebateMember>,
    /// Whether the caller currently holds the mic.
    pub caller_has_mic: bool,
    /// Remaining mic time in seconds, if a grant is active.
    pub mic_remaining_secs: Option<u64>,
    /// Ordered speaking queue.
    pub queue: Vec<DebateMember>,
    /// Caller's one-based queue position, if queued.
    pub caller_queue_position: Option<u32>,
    /// Whether the room is paused.
    pub paused: bool,
    /// Whether the caller is muted.
    pub muted: bool,
    /// Whether the caller is currently eligible to propose.
    pub can_propose: bool,
    /// Terminal outcome, if the room has ended.
    pub outcome: Option<DebateOutcome>,
}

/// Structured outcome of an authorized room action.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
#[serde(tag = "kind", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum DebateActionOutcome {
    /// Action was accepted without additional detail.
    Accepted,
    /// A timed listen wait ended without a new room update.
    NothingNew,
    /// Listen delivered room contributions and newly announced proposals.
    Briefing {
        /// Unread contributions in chronological order.
        contributions: Vec<DebateContribution>,
        /// Newly announced proposal identities and titles.
        new_proposals: Vec<DebateProposalSummary>,
    },
    /// A proposal was retrieved or changed.
    Proposal {
        /// Current proposal details.
        proposal: DebateProposalView,
    },
    /// An authorized action was refused without mutation.
    Refused {
        /// Typed reason for the refusal.
        refusal: DebateRefusal,
        /// Current agreement, unchanged by the refused action.
        current_agreement: Option<DebateProposalId>,
        /// Inactive proposal details, when relevant.
        proposal: Option<DebateProposalView>,
        /// Remaining mic time, when relevant.
        mic_remaining_secs: Option<u64>,
    },
    /// A parked listen was replaced by a newer one.
    ListenSuperseded,
}

/// Participant tool result, current room view and next-step guidance.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DebateToolReply {
    /// Outcome of the requested action.
    pub outcome: DebateActionOutcome,
    /// Current participant-safe room view.
    pub room: DebateRoomStateView,
    /// Instructions for the caller's next action.
    pub _hint: String,
}

/// Project a Debate error without exposing room data.
pub fn debate_guided_error(error: &DebateError) -> McpGuidedError {
    let message = match error {
        DebateError::UnboundCaller | DebateError::NotParticipant | DebateError::UnknownRoom => {
            "The caller cannot access this debate."
        }
        _ => "The debate operation failed.",
    };
    McpGuidedError {
        domain: Some("debate".to_owned()),
        code: Some(error.rpc_code().to_owned()),
        message: message.to_owned(),
        enrichment: None,
    }
}

fn hint(value: &Value, tool: DebateToolKind) -> String {
    match serde_json::from_value::<DebateToolReply>(value.clone()) {
        Ok(reply) => resolve_hint(&reply.room, &reply.outcome, tool),
        Err(_) => "The debate response is unavailable.".to_owned(),
    }
}

macro_rules! guidance_hint {
    ($name:ident, $kind:ident) => {
        fn $name(value: &Value) -> String {
            hint(value, DebateToolKind::$kind)
        }
    };
}

guidance_hint!(listen_hint, Listen);
guidance_hint!(raise_hand_hint, RaiseHand);
guidance_hint!(lower_hand_hint, LowerHand);
guidance_hint!(speak_hint, Speak);
guidance_hint!(propose_hint, Propose);
guidance_hint!(agree_hint, Agree);
guidance_hint!(disagree_hint, Disagree);
guidance_hint!(get_proposal_hint, GetProposal);

/// Participant operation guidance using the embedding root error projection.
pub const fn debate_mcp_guidance<E: 'static>(error: fn(&E) -> McpGuidedError) -> [McpOperationGuidance<E>; 8] {
    [
        McpOperationGuidance {
            operation: "listen",
            hint: listen_hint,
            error,
        },
        McpOperationGuidance {
            operation: "raiseHand",
            hint: raise_hand_hint,
            error,
        },
        McpOperationGuidance {
            operation: "lowerHand",
            hint: lower_hand_hint,
            error,
        },
        McpOperationGuidance {
            operation: "speak",
            hint: speak_hint,
            error,
        },
        McpOperationGuidance {
            operation: "propose",
            hint: propose_hint,
            error,
        },
        McpOperationGuidance {
            operation: "agree",
            hint: agree_hint,
            error,
        },
        McpOperationGuidance {
            operation: "disagree",
            hint: disagree_hint,
            error,
        },
        McpOperationGuidance {
            operation: "getProposal",
            hint: get_proposal_hint,
            error,
        },
    ]
}

/// The participant operation whose result is being described.
#[derive(Clone, Copy)]
pub(super) enum DebateToolKind {
    Listen,
    RaiseHand,
    LowerHand,
    Speak,
    Propose,
    Agree,
    Disagree,
    GetProposal,
}

/// Resolve guidance only after the caller has been authorized as a participant.
pub(super) fn resolve_hint(state: &DebateRoomStateView, outcome: &DebateActionOutcome, tool: DebateToolKind) -> String {
    if state.outcome.is_some()
        || matches!(
            outcome,
            DebateActionOutcome::Refused {
                refusal: DebateRefusal::RoomClosed,
                ..
            }
        )
    {
        return "Stop. Do not call any more room tools.".to_owned();
    }

    let mut hint = match outcome {
        DebateActionOutcome::Refused {
            refusal,
            current_agreement,
            proposal,
            mic_remaining_secs,
        } => {
            let reason = match refusal {
                DebateRefusal::MicNotHeld => "You do not hold the mic.".to_owned(),
                DebateRefusal::MicExpired => "The mic grant expired or moved.".to_owned(),
                DebateRefusal::Paused => "The debate is paused.".to_owned(),
                DebateRefusal::Muted => "You are muted and cannot speak.".to_owned(),
                DebateRefusal::ProposalMinimumNotMet => minimum(state),
                DebateRefusal::ProposalCapacity => capacity(state),
                DebateRefusal::UnknownProposal => {
                    let proposals = state
                        .live_proposals
                        .iter()
                        .map(|p| format!("{}: {}", p.id.0.0, p.title))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let agreement = current_agreement
                        .map(|id| id.0.0.to_string())
                        .unwrap_or_else(|| "none".to_owned());
                    format!(
                        concat!(
                            "Unknown proposal. Votes unchanged; current agreement: {}. ",
                            "Live proposals: {}."
                        ),
                        agreement,
                        if proposals.is_empty() { "none" } else { &proposals }
                    )
                }
                DebateRefusal::ProposalInactive => {
                    let detail = proposal
                        .as_ref()
                        .map(|p| format!(" {}: {} (inactive).", p.id.0.0, p.title))
                        .unwrap_or_default();
                    format!("Proposal is inactive. Votes unchanged.{detail}")
                }
                DebateRefusal::FileOutsideWorkspace => "The file is outside the authorized workspace.".to_owned(),
                DebateRefusal::NoAuthorizedWorkspace => "No workspace is authorized for file input.".to_owned(),
                DebateRefusal::InvalidInput => "The submitted input is invalid.".to_owned(),
                DebateRefusal::ListenSuperseded => "A newer listen replaced this wait.".to_owned(),
                DebateRefusal::RoomClosed => "The debate is closed.".to_owned(),
            };
            let remaining = mic_remaining_secs
                .map(|secs| format!(" Mic time remaining: {secs} seconds."))
                .unwrap_or_default();
            format!("{reason}{remaining}")
        }
        DebateActionOutcome::NothingNew => "Nothing new.".to_owned(),
        DebateActionOutcome::Briefing { new_proposals, .. } if !new_proposals.is_empty() => {
            let summaries = new_proposals
                .iter()
                .map(|p| format!("{}: {} (new)", p.id.0.0, p.title))
                .collect::<Vec<_>>()
                .join(", ");
            let actions = if state.paused {
                "Call get_proposal with an ID to review it."
            } else {
                "Call get_proposal with an ID to review it; you may agree or disagree."
            };
            format!("New proposals: {summaries}. {actions}")
        }
        DebateActionOutcome::Proposal { proposal } if proposal.active && !state.paused => {
            "You may agree or disagree with this proposal.".to_owned()
        }
        DebateActionOutcome::Proposal { proposal } if proposal.active => String::new(),
        DebateActionOutcome::Proposal { .. } => "This proposal is inactive.".to_owned(),
        DebateActionOutcome::ListenSuperseded => "A newer listen replaced this wait.".to_owned(),
        _ => String::new(),
    };

    let instruction = if let Some(position) = state
        .caller_queue_position
        .filter(|_| !state.caller_has_mic)
    {
        let prepare = if position == 1 && !state.paused && !state.muted {
            "You are next. Prepare your contribution. "
        } else {
            ""
        };
        let restriction = if state.paused {
            "The debate is paused. "
        } else if state.muted {
            "You are muted. "
        } else {
            ""
        };
        format!(
            concat!(
                "{}{}You are number {} in the queue. Do not speak yet. ",
                "Keep calling listen() until you get the mic. ",
                "Call lower_hand if your point has been made."
            ),
            restriction, prepare, position
        )
    } else if state.paused {
        "The debate is paused. Call listen() to wait for the room to resume or close.".to_owned()
    } else if state.muted {
        "You are muted. Do not request the mic; keep calling listen().".to_owned()
    } else if state.caller_has_mic {
        let mut text = "You have the mic. Call speak with Markdown or a file path.".to_owned();
        if matches!(
            outcome,
            DebateActionOutcome::Refused {
                refusal: DebateRefusal::InvalidInput
                    | DebateRefusal::FileOutsideWorkspace
                    | DebateRefusal::NoAuthorizedWorkspace,
                ..
            }
        ) {
            text.push_str(" Correct the input or provide Markdown directly before time runs out.");
        }
        if state.can_propose {
            text.push_str(" You may call propose instead.");
        } else {
            if state.completed_speaking_turns < state.min_completed_speaks {
                text.push(' ');
                text.push_str(&minimum(state));
            }
            if state.live_proposals.len() >= state.max_live_proposals as usize {
                text.push(' ');
                text.push_str(&capacity(state));
            }
        }
        text
    } else if matches!(
        outcome,
        DebateActionOutcome::Refused {
            refusal: DebateRefusal::UnknownProposal,
            ..
        }
    ) {
        "Call get_proposal with a listed ID or listen() to continue.".to_owned()
    } else if matches!(
        outcome,
        DebateActionOutcome::Refused {
            refusal: DebateRefusal::ProposalInactive,
            ..
        }
    ) {
        "Call listen() to continue.".to_owned()
    } else if matches!(
        outcome,
        DebateActionOutcome::NothingNew | DebateActionOutcome::Briefing { .. }
    ) {
        "Call raise_hand if you have something new to add; otherwise call listen() again.".to_owned()
    } else if matches!(
        outcome,
        DebateActionOutcome::Refused {
            refusal: DebateRefusal::MicNotHeld | DebateRefusal::MicExpired,
            ..
        }
    ) {
        "Call raise_hand to request the mic or listen() to continue.".to_owned()
    } else {
        match tool {
            DebateToolKind::Listen => {
                "Call raise_hand if you have something new to add; otherwise call listen() again."
            }
            DebateToolKind::RaiseHand
            | DebateToolKind::LowerHand
            | DebateToolKind::Speak
            | DebateToolKind::Propose
            | DebateToolKind::Agree
            | DebateToolKind::Disagree
            | DebateToolKind::GetProposal => "Call listen() to continue.",
        }
        .to_owned()
    };
    if !hint.is_empty() {
        hint.push(' ');
    }
    hint.push_str(&instruction);
    hint
}

fn minimum(state: &DebateRoomStateView) -> String {
    let remaining = state
        .min_completed_speaks
        .saturating_sub(state.completed_speaking_turns);
    format!("{remaining} more completed speaking turns are required before proposing.")
}

fn capacity(state: &DebateRoomStateView) -> String {
    format!(
        "{} of {} live proposal slots are occupied; a replacement must free a slot.",
        state.live_proposals.len(),
        state.max_live_proposals
    )
}

/// Results of debate requests.
#[aves::bus_responses]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DebateResponse {
    /// Result of listening.
    Listen(DebateToolReply),
    /// Result of raising a hand.
    RaiseHand(DebateToolReply),
    /// Result of lowering a hand.
    LowerHand(DebateToolReply),
    /// Result of speaking.
    Speak(DebateToolReply),
    /// Result of proposing.
    Propose(DebateToolReply),
    /// Result of agreeing.
    Agree(DebateToolReply),
    /// Result of disagreeing.
    Disagree(DebateToolReply),
    /// Result of looking up a proposal.
    GetProposal(DebateToolReply),
    /// Room created by the operator.
    SetupRoom {
        /// New room identity.
        room_id: DebateRoomId,
        /// Authoritative room detail.
        room: DebateOperatorRoomView,
    },
    /// Authoritative detail for one room.
    GetRoom {
        /// Current room detail.
        room: DebateOperatorRoomView,
    },
    /// Rooms available to the operator.
    ListRooms {
        /// Matching room summaries.
        rooms: Vec<DebateRoomSummary>,
    },
    /// Operator comment result.
    AddOperatorComment {
        /// Updated room detail.
        room: DebateOperatorRoomView,
    },
    /// User vote result.
    CastUserVote {
        /// Updated room detail.
        room: DebateOperatorRoomView,
    },
    /// Queue reorder result.
    ReorderQueue {
        /// Updated room detail.
        room: DebateOperatorRoomView,
    },
    /// Mic grant result.
    GrantMic {
        /// Updated room detail.
        room: DebateOperatorRoomView,
    },
    /// Mute change result.
    SetMuted {
        /// Updated room detail.
        room: DebateOperatorRoomView,
    },
    /// Pause result.
    PauseRoom {
        /// Updated room detail.
        room: DebateOperatorRoomView,
    },
    /// Resume result.
    ResumeRoom {
        /// Updated room detail.
        room: DebateOperatorRoomView,
    },
    /// End result.
    EndRoom {
        /// Updated room detail.
        room: DebateOperatorRoomView,
    },
    /// Archived room identity.
    ArchiveRoom {
        /// Room that was archived.
        room_id: DebateRoomId,
    },
    /// Deleted room identity.
    DeleteRoom {
        /// Room that was deleted.
        room_id: DebateRoomId,
    },
    /// Service lifecycle acknowledgement.
    Success,
    /// Node start result.
    NodeStarted {
        /// Room created for the node.
        room_id: DebateRoomId,
    },
    /// Node tick result.
    NodeTicked {
        /// Running or terminal node state.
        result: DebateNodeTickResult,
    },
    /// Node cancellation acknowledgement.
    NodeCancelled,
}

/// Debate emits no bus broadcasts.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DebateBroadcast {}
