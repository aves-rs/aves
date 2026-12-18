//! Application-neutral chain coordination and host integration for Malachite 0.8.2.
//!
//! Aves owns typed coordination messages, committed record projections, and the ABCI host
//! interface. It knows no Yach transaction enum and imports no Corv or Yach code.

mod abci;
mod actor;
mod application;
mod chain;
mod domain;
mod handle;
mod network;
mod persistence;
mod roster;
mod serialization;
mod signing;
mod transaction;
mod types;

pub mod messages;

pub use application::{
    ApplicationTransaction, CommitCandidate, CoordinationApp, CoordinationAppFactory, CoordinationAppRejection,
    MachineRecordEnvelope, MachineSigningPlan, NeutralBookkeeping, NeutralEventSets, ParticipantKeys, PayloadOutcome,
    PendingPayload, RejectionReason, RestoredState, SuccessorPlan, ValidatorInputs,
};
pub use chain::validate_validator_roster;
pub use domain::CoordinationSigningService;
pub use domain::{CoordinationAppInput, CoordinationDomain};
pub use handle::CoordinationAppService;
pub use messages::{CoordinationBroadcast, CoordinationRequestPayload, CoordinationResponse};
pub use roster::roster_from_inputs;
pub use types::{
    AUTHORITY_RULES_VERSION, BlobHash, ChainHalted, ChainKind, ChainRecord, CommittedSnapshot, CoordinationError,
    CoordinationEventId, CoordinationExecutionId, CoordinationFlowId, DomainId, EffectiveValidator, EncKey,
    GenesisDescriptor, GenesisFingerprint, Height, InvitationId, MachineId, PublicKey, RecordHash,
    RegisteredTransaction, SignedBody, SnapshotDecided, UserId, ValidatorSet,
};
