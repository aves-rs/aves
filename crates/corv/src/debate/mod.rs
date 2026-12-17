//! Debate domain.

mod actor;
mod contributions;
mod domain;
mod handle;
mod listen;
mod messages;
mod migration;
mod nodes;
mod operator;
mod policy;
mod prompts;
mod proposals;
mod resume;
mod storage;
mod types;

pub use actor::DebateBootOptions;
pub use domain::{DebateDomain, DebateNodeLifecycleService, DebateOperatorService};
pub use messages::{
    AddOperatorCommentInput, AddOperatorCommentOutput, ArchiveRoomInput, ArchiveRoomOutput, CancelNodeInput,
    CastUserVoteInput, CastUserVoteOutput, DebateActionOutcome, DebateBroadcast, DebateContent, DebateContribution,
    DebateLedgerEntry, DebateNodeTickResult, DebateOperatorParticipant, DebateOperatorRoomView, DebateParticipantView,
    DebateProposalSummary, DebateProposalView, DebateRoomStateView, DebateRoomStatus, DebateRoomSummary,
    DebateToolReply, DeleteRoomInput, DeleteRoomOutput, EndRoomInput, EndRoomOutput, GetRoomInput, GetRoomOutput,
    GrantMicInput, GrantMicOutput, ListRoomsInput, ListRoomsOutput, ListenInput, ListenOutput, NodeCancelledOutput,
    NodeStartedOutput, NodeTickedOutput, PauseRoomInput, PauseRoomOutput, ReorderQueueInput, ReorderQueueOutput,
    ResumeRoomInput, ResumeRoomOutput, SetMutedInput, SetMutedOutput, SetupRoomInput, SetupRoomOutput, StartNodeInput,
    TickNodeInput, debate_guided_error, debate_mcp_guidance, debate_operation_descriptors_with_root_error,
    debate_specta_operations,
};
pub use types::{
    DebateEndKind, DebateError, DebateMember, DebateNodeConfig, DebateOutcome, DebateParticipantId,
    DebateParticipantSelection, DebateParticipantSession, DebatePolicyCombinator, DebateProposalId, DebateRefusal,
    DebateRole, DebateRolePolicy, DebateRoleRule, DebateRoomChange, DebateRoomConfig, DebateRoomId, DebateStreamEvent,
};
