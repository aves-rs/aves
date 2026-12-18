use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use crate::bus::BusRpcContext;

use super::application::{MachineRecordEnvelope, RejectionReason};
use super::domain::CoordinationDomain;
use super::types::{
    ChainHalted, ChainRecord, CommittedSnapshot, CoordinationError, CoordinationEventId, DomainId, EffectiveValidator,
    GenesisDescriptor, Height, PublicKey, RecordHash, SignedBody,
};

/// Request routed from the generated coordination handler to the chain host owner.
pub struct CoordinationRequest {
    pub payload: CoordinationRequestPayload,
    pub reply_to: oneshot::Sender<Result<CoordinationResponse, CoordinationError>>,
}

/// Operations over the neutral chain host.
#[aves::bus_requests(
    marker = CoordinationDomain,
    context = BusRpcContext,
    root_error = CoordinationError,
    domain_error = CoordinationError
)]
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum CoordinationRequestPayload {
    /// Reads a chain's effective roster at the requested height, or its next height.
    #[operation(name = "getEffectiveRoster", kind = "query", response = EffectiveRosterOutput, response_variant = "EffectiveRoster")]
    GetEffectiveRoster { domain: DomainId, height: Option<u64> },
    /// Signs an authorized machine record with the local machine key.
    #[privileged(reason = "Machine-key signing is security authority")]
    #[operation(name = "signMachineRecord", kind = "mutation", response = SignedMachineRecordOutput, response_variant = "SignedMachineRecord")]
    SignMachineRecord {
        domain: DomainId,
        record: MachineRecordEnvelope,
    },
    /// Starts every locally hosted chain during runtime startup.
    #[privileged(reason = "coordination runtime lifecycle is owned by Aves")]
    #[operation(name = "startAllServers", kind = "mutation", response = ServerStartedOutput, response_variant = "ServerStarted")]
    StartAllServers,
    /// Stops every locally hosted chain during runtime shutdown.
    #[privileged(reason = "coordination runtime lifecycle is owned by Aves")]
    #[operation(name = "stopAllServers", kind = "mutation", response = ServerStoppedOutput, response_variant = "ServerStopped")]
    StopAllServers,
    /// Starts the coordination server and its configured chain hosts.
    #[operation(name = "startServer", kind = "mutation", response = ServerStartedOutput, response_variant = "ServerStarted")]
    StartServer { domain: DomainId },
    /// Stops the coordination server and its running chain hosts.
    #[operation(name = "stopServer", kind = "mutation", response = ServerStoppedOutput, response_variant = "ServerStopped")]
    StopServer { domain: DomainId },
    /// Creates a new empty chain with the caller-selected initial validator powers.
    #[operation(name = "genesis", kind = "mutation", response = ChainOutput, response_variant = "Chain")]
    Genesis {
        domain: DomainId,
        genesis: SignedBody<GenesisDescriptor>,
    },
    /// Locally pins and joins a delivered chain; this operation is not remotely published.
    #[operation(name = "joinChain", kind = "mutation", response = ChainOutput, response_variant = "Chain")]
    JoinChain {
        descriptor: SignedBody<GenesisDescriptor>,
        expected_snapshot_hash: Option<RecordHash>,
        participants: Vec<PublicKey>,
    },
    /// Exports committed state for the active chain or a retired predecessor.
    #[operation(name = "exportSnapshot", kind = "query", response = SnapshotOutput, response_variant = "Snapshot")]
    ExportSnapshot { domain: DomainId },
    /// Adopts a snapshot against an independently trusted expected hash.
    #[operation(name = "adoptSnapshot", kind = "mutation", response = ChainOutput, response_variant = "Chain")]
    AdoptSnapshot {
        domain: DomainId,
        snapshot: CommittedSnapshot,
        expected_hash: RecordHash,
    },
    /// Reads the chain identifier and committed tip.
    #[operation(name = "getChain", kind = "query", response = ChainOutput, response_variant = "Chain")]
    GetChain { domain: DomainId },
    /// Reads the durable disposition of a submitted event.
    #[operation(name = "getSubmissionStatus", kind = "query", response = SubmissionStatusOutput, response_variant = "SubmissionStatus")]
    GetSubmissionStatus {
        domain: DomainId,
        event_id: CoordinationEventId,
    },
}

/// Durable disposition of an event on one hosted chain.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema)]
pub enum SubmissionStatus {
    /// No admission or commitment is recorded.
    Absent,
    /// The event is durably admitted but not decided.
    Pending,
    /// The event was applied at this height.
    Committed { height: Height },
    /// The event was deterministically rejected at this height.
    Rejected {
        reason: SubmissionRejectionReason,
        height: Height,
    },
}

/// Deterministic reason a submitted event was rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema)]
pub enum SubmissionRejectionReason {
    /// The signer lacked authority at application time.
    UnauthorizedSigner,
    /// The payload was invalid at application time.
    InvalidPayload,
    /// The same action revision has a different payload.
    ConflictingAction,
    /// The action does not advance the previous revision.
    StaleRevision,
}

impl From<RejectionReason> for SubmissionRejectionReason {
    fn from(reason: RejectionReason) -> Self {
        match reason {
            RejectionReason::UnauthorizedSigner => Self::UnauthorizedSigner,
            RejectionReason::InvalidPayload => Self::InvalidPayload,
            RejectionReason::ConflictingAction => Self::ConflictingAction,
            RejectionReason::StaleRevision => Self::StaleRevision,
        }
    }
}

/// Coordination server lifecycle notifications.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum CoordinationBroadcast {
    /// The coordination engine has started.
    ServerStarted { domain: DomainId },
    /// The coordination engine and its transport have stopped.
    ServerStopped { domain: DomainId },
    /// A durable commit advanced this chain; consumers must query its state.
    ChainAdvanced { domain: DomainId, height: Height },
}

/// Responses produced by coordination operations.
#[aves::bus_responses]
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum CoordinationResponse {
    /// Height-specific validators and the chain's current halted state.
    EffectiveRoster {
        height: u64,
        validators: Vec<EffectiveValidator>,
        halted: Option<ChainHalted>,
    },
    /// Immutable signed body bytes and their durable event identity.
    SignedMachineRecord {
        signed_bytes: Vec<u8>,
        event_id: CoordinationEventId,
    },
    /// Coordination server startup completed.
    ServerStarted,
    /// Coordination server shutdown completed.
    ServerStopped,
    /// Durable admission or decision status.
    SubmissionStatus { status: SubmissionStatus },
    /// Chain identity and current committed tip.
    Chain { record: ChainRecord },
    /// Committed state and complete decided history.
    Snapshot { snapshot: CommittedSnapshot },
}
