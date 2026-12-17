//! Typed debate identities, policies, outcomes and live room events.

use aves::bus::DispatchContextError;
use aves::runtime::GeneratedCallError;
use aves::utils::errors::SharedInfraError;
use aves::utils::uuid::SpectaUuid;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use specta::Type;
use thiserror::Error;
use uuid::Uuid;

use crate::discuss::{DiscussSessionId, DiscussSessionSetup};

use super::messages::DebateLedgerEntry;

/// Failures outside an authorized participant action; never includes room data.
#[derive(Error, Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
pub enum DebateError {
    /// The authenticated caller is not a room participant.
    #[error("Not a participant")]
    NotParticipant,
    /// No session is bound to the authenticated caller.
    #[error("Caller is not bound to a session")]
    UnboundCaller,
    /// The room is unknown or unavailable to the caller.
    #[error("Room not found")]
    UnknownRoom,
    /// A selected session already belongs to an active debate.
    #[error("Session already in an active debate")]
    SessionAlreadyActive,
    /// An operator action requires an active room.
    #[error("Room is terminal")]
    RoomTerminal,
    /// Archiving or deleting an active room is forbidden.
    #[error("Room is still active")]
    RoomStillActive,
    /// Queue ordering must contain each queued participant exactly once.
    #[error("Invalid queue order")]
    InvalidQueueOrder,
    /// Room setup or operator input is invalid.
    #[error("Invalid room setup or operator input")]
    InvalidRoomSetup,
    /// A persistence operation failed without exposing room content.
    #[error("Debate persistence error [{code}]: {message}")]
    Persistence {
        /// Stable low-cardinality database failure category.
        code: String,
        /// Safe failure description that contains no database input.
        message: String,
    },
    /// Serializing or deserializing room data failed.
    #[error("Debate serialization error: {message}")]
    Serialization {
        /// Safe failure description that contains no serialized content.
        message: String,
    },
    /// Bus authentication, dispatch, or response routing failed.
    #[error("Debate bus error")]
    Bus,
    /// The request channel is closed.
    #[error("Debate channel send error")]
    ChannelSend,
    /// The reply channel closed before a response arrived.
    #[error("Debate oneshot reply channel closed")]
    OneshotReply,
    /// Shared transport infrastructure failed.
    #[error("Debate infrastructure error [{kind}]: {message}")]
    Infrastructure {
        /// Stable low-cardinality transport failure category.
        kind: String,
        /// Safe failure description that contains no room data.
        message: String,
    },
}

impl DebateError {
    /// Stable low-cardinality code in the `debate` domain.
    pub fn rpc_code(&self) -> &'static str {
        match self {
            Self::NotParticipant => "not_participant",
            Self::UnboundCaller => "unbound_caller",
            Self::UnknownRoom => "unknown_room",
            Self::SessionAlreadyActive => "session_already_active",
            Self::RoomTerminal => "room_terminal",
            Self::RoomStillActive => "room_still_active",
            Self::InvalidQueueOrder => "invalid_queue_order",
            Self::InvalidRoomSetup => "invalid_room_setup",
            Self::Persistence { .. } => "persistence",
            Self::Serialization { .. } => "serialization",
            Self::Bus => "bus",
            Self::ChannelSend => "channel_send",
            Self::OneshotReply => "oneshot_reply",
            Self::Infrastructure { .. } => "infrastructure",
        }
    }

    /// Project a safe domain error without room content.
    pub fn into_wire_error(self) -> serde_json::Value {
        serde_json::json!({"DomainError": {
            "domain": "debate", "code": self.rpc_code(),
            "message": self.to_string(), "details": {}
        }})
    }
}

impl From<GeneratedCallError<DebateError>> for DebateError {
    fn from(error: GeneratedCallError<DebateError>) -> Self {
        match error {
            GeneratedCallError::DomainError(error) => error,
            GeneratedCallError::Authentication(_) => Self::Bus,
            GeneratedCallError::InputClosed => Self::ChannelSend,
            GeneratedCallError::ReplyDropped => Self::OneshotReply,
            GeneratedCallError::UnexpectedResponse { .. } => Self::Bus,
        }
    }
}

impl From<DispatchContextError> for DebateError {
    fn from(_: DispatchContextError) -> Self {
        Self::Bus
    }
}

impl From<SharedInfraError> for DebateError {
    fn from(error: SharedInfraError) -> Self {
        let kind = match error {
            SharedInfraError::ChannelSend { .. } => "channel_send",
            SharedInfraError::ChannelRecv { .. } => "channel_recv",
            SharedInfraError::OneshotReplyTimeout { .. } => "oneshot_reply_timeout",
            SharedInfraError::OneshotReplyMissing { .. } => "oneshot_reply_missing",
        };
        Self::Infrastructure {
            kind: kind.to_owned(),
            message: "Shared transport failed".to_owned(),
        }
    }
}

impl From<turso::Error> for DebateError {
    fn from(error: turso::Error) -> Self {
        let code = match error {
            turso::Error::Constraint(_) => "db_constraint",
            turso::Error::Busy(_) | turso::Error::BusySnapshot(_) | turso::Error::Interrupt(_) => "db_timeout",
            turso::Error::Readonly(_)
            | turso::Error::DatabaseFull(_)
            | turso::Error::NotAdb(_)
            | turso::Error::Corrupt(_) => "db_unavailable",
            _ => "db_query",
        };
        Self::Persistence {
            code: code.to_owned(),
            message: "Database operation failed".to_owned(),
        }
    }
}

impl From<serde_json::Error> for DebateError {
    fn from(_: serde_json::Error) -> Self {
        Self::Serialization {
            message: "JSON serialization or deserialization failed".to_owned(),
        }
    }
}

/// An authorized participant action declined without changing the room.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DebateRefusal {
    /// The participant does not hold the mic.
    MicNotHeld,
    /// The mic grant expired or moved before the action arrived.
    MicExpired,
    /// The room is paused.
    Paused,
    /// The participant is muted.
    Muted,
    /// More completed contributions are required before proposing.
    ProposalMinimumNotMet,
    /// The room has no available live proposal slot.
    ProposalCapacity,
    /// The proposal does not exist.
    UnknownProposal,
    /// The proposal is no longer active.
    ProposalInactive,
    /// The supplied file is outside the authorized workspace.
    FileOutsideWorkspace,
    /// No workspace is authorized for file input.
    NoAuthorizedWorkspace,
    /// The supplied action input is invalid.
    InvalidInput,
    /// The room has ended.
    RoomClosed,
    /// A newer listen replaced this pending listen.
    ListenSuperseded,
}

macro_rules! debate_id {
    ($name:ident, $description:literal) => {
        #[doc = $description]
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, Type, JsonSchema)]
        #[serde(transparent)]
        pub struct $name(
            /// The UUID value.
            #[schemars(with = "String")]
            pub SpectaUuid,
        );

        impl $name {
            /// Generate a fresh random UUID v4 identity.
            pub fn new() -> Self {
                Self(SpectaUuid(Uuid::new_v4()))
            }
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }
    };
}

debate_id!(DebateRoomId, "Unguessable, randomly generated room identity.");
debate_id!(DebateParticipantId, "Room-local participant identity.");
debate_id!(DebateProposalId, "Immutable proposal identity.");

/// Identity of a counted voter in the room, not a caller assertion.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(tag = "kind", content = "participantId", rename_all = "camelCase")]
pub enum DebateMember {
    /// The supervising user.
    User,
    /// A room participant identified independently of its Discuss session.
    Participant(DebateParticipantId),
}

/// A named group of eligible members.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DebateRole {
    /// Role name referenced by rules.
    pub name: String,
    /// Whether the supervising user's vote counts toward this role.
    pub includes_user: bool,
}

/// Minimum votes required from one named role.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DebateRoleRule {
    /// Name of the role being counted.
    pub role: String,
    /// Required number of votes from distinct role members.
    pub required: u32,
}

/// How the role rules combine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DebatePolicyCombinator {
    /// Every rule must be satisfied.
    All,
    /// At least one rule must be satisfied.
    Any,
}

/// Named roles and Yach-style per-role quorum rules.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DebateRolePolicy {
    /// Named member groups.
    pub roles: Vec<DebateRole>,
    /// Required count for each selected role.
    pub rules: Vec<DebateRoleRule>,
    /// Whether all or any rules must pass.
    pub combinator: DebatePolicyCombinator,
}

/// Room controls resolved when participants are known.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DebateRoomConfig {
    /// Time allowed for a delivered mic grant, in seconds.
    pub mic_timeout_secs: u64,
    /// Maximum number of concurrently live proposals.
    pub max_live_proposals: u32,
    /// Completed speaks required before proposing; zero disables the minimum.
    pub min_completed_speaks: u32,
    /// Maximum Flow debate duration, in seconds.
    pub flow_timeout_secs: u64,
    /// Policy that accepts an answer.
    pub agreement: DebateRolePolicy,
    /// Independent policy that inactivates a proposal.
    pub disagreement: DebateRolePolicy,
}

impl DebateRoomConfig {
    /// Resolve participant-dependent defaults, initially sharing both policies.
    pub fn new(participant_count: u32, agreement: DebateRolePolicy) -> Self {
        Self {
            mic_timeout_secs: 30,
            max_live_proposals: participant_count,
            min_completed_speaks: participant_count,
            flow_timeout_secs: 60 * 60,
            disagreement: agreement.clone(),
            agreement,
        }
    }
}

/// How a debate ended without consensus.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DebateEndKind {
    /// The user ended the room.
    UserEnded,
    /// The Flow deadline elapsed.
    Timeout,
}

/// Terminal result of a debate.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(tag = "kind", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum DebateOutcome {
    /// An explicit agreement quorum accepted this immutable answer.
    Consensus {
        /// Accepted proposal identity.
        proposal_id: DebateProposalId,
        /// Accepted answer.
        answer: String,
        /// Members who backed the accepted proposal, including the user when voting.
        backers: Vec<DebateMember>,
    },
    /// The room ended without reaching agreement.
    NoConsensus {
        /// Human-readable reason for ending the debate.
        reason: String,
        /// Source of the terminal decision.
        end_kind: DebateEndKind,
    },
    /// The room was cancelled.
    Cancelled,
    /// The room failed before producing an outcome.
    Failed,
}

/// Identity-free classification of a committed room change.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DebateRoomChange {
    /// The ledger gained an entry.
    LedgerAppended,
    /// Proposal state changed.
    ProposalChanged,
    /// A vote changed.
    VoteChanged,
    /// The speaking queue changed.
    QueueChanged,
    /// Mic ownership changed.
    MicChanged,
    /// The room was paused.
    Paused,
    /// The room resumed.
    Resumed,
    /// The room ended.
    Ended,
    /// The room was archived.
    Archived,
    /// The room was deleted.
    Deleted,
}

/// Live event for an authorized room subscriber.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(tag = "kind", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum DebateStreamEvent {
    /// A committed contribution or proposal announcement shared with the room.
    LedgerEntryAppended {
        /// Room that owns the entry.
        room_id: DebateRoomId,
        /// Strictly increasing per-room stream sequence used to detect missed changes.
        sequence: u64,
        /// Entry shown in the operator's room ledger.
        entry: DebateLedgerEntry,
    },
    /// One committed room change.
    RoomChanged {
        /// Room whose authorized view should be refreshed.
        room_id: DebateRoomId,
        /// Strictly increasing per-room sequence used to detect missed changes.
        sequence: u64,
        /// Identity-free classification of the change.
        change: DebateRoomChange,
    },
}

/// Operator-selected session source for a debate participant.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(tag = "kind", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum DebateParticipantSession {
    /// Start a new session with the selected provider.
    New {
        /// Installed provider key used to start the session.
        agent_key: String,
        /// Operator-selected persona and session configuration.
        setup: DiscussSessionSetup,
    },
    /// Reuse an existing Discuss session.
    Reuse {
        /// Canonical identity of the session to reuse.
        session_id: DiscussSessionId,
    },
}

/// Operator-selected participant shared by room setup and Flow nodes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DebateParticipantSelection {
    /// Human-readable participant label, not an authentication identity.
    pub label: String,
    /// Participant role assignments; each name must be defined in the policies.
    pub roles: Vec<String>,
    /// Session to start or reuse for this participant.
    pub session: DebateParticipantSession,
}

/// Flow node configuration for a debate.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DebateNodeConfig {
    /// Question the room is asked to resolve.
    pub question: String,
    /// Room policy and time limits.
    pub room: DebateRoomConfig,
    /// Participants whose sessions are started or reused for this room.
    pub participants: Vec<DebateParticipantSelection>,
}
