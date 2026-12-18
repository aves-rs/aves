//! Application extension contract for a Coordination chain.
//!
//! `CoordinationApp` supplies `genesis_state(&self) -> Value`,
//! `validate_payload(&self, body: &Value) -> Result<(), CoordinationAppRejection>`,
//! `apply(&self, state: &mut Value, body: &Value, height: Height) -> Result<(), CoordinationAppRejection>`,
//! and `query(&self, state: &Value, key: &str) -> Option<Value>`.
//! `CoordinationAppFactory` is an `Arc<dyn Fn() -> Arc<dyn CoordinationApp> + Send + Sync>`.

use std::{
    any::Any,
    collections::{BTreeMap, HashSet},
    sync::Arc,
};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::signing::{ChainSigningScheme, ChainVerifier};
use super::types::{
    ChainKind, CoordinationError, CoordinationEventId, DomainId, Height, PublicKey, RecordHash, RegisteredTransaction,
    SignedBody, UserId,
};

/// Durable reason for rejecting an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RejectionReason {
    /// The signer is not authorized.
    UnauthorizedSigner,
    /// The payload is invalid.
    InvalidPayload,
    /// The action conflicts with an existing action.
    ConflictingAction,
    /// The revision is stale.
    StaleRevision,
}

impl From<CoordinationAppRejection> for RejectionReason {
    fn from(value: CoordinationAppRejection) -> Self {
        match value {
            CoordinationAppRejection::InvalidPayload => Self::InvalidPayload,
            CoordinationAppRejection::ConflictingAction => Self::ConflictingAction,
        }
    }
}

/// Outcome of applying a payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadOutcome {
    Applied,
    Rejected(RejectionReason),
}

/// Previously committed event identities.
pub struct NeutralEventSets<'a> {
    pub applied: &'a HashSet<CoordinationEventId>,
    pub rejected: &'a BTreeMap<CoordinationEventId, RejectionReason>,
}

/// Runtime-owned committed bookkeeping.
pub struct NeutralBookkeeping {
    pub roster_history: BTreeMap<u64, Vec<(PublicKey, u64)>>,
    pub roster_owners: BTreeMap<u64, Vec<(PublicKey, UserId)>>,
    pub height: Height,
    pub applied_events: HashSet<CoordinationEventId>,
    pub rejected_events: BTreeMap<CoordinationEventId, RejectionReason>,
    pub event_heights: BTreeMap<CoordinationEventId, Height>,
}

/// Restored host bookkeeping and extension slot.
pub struct RestoredState {
    pub bookkeeping: NeutralBookkeeping,
    pub extension: Value,
    pub candidate: CommitCandidate,
}

/// Application contributions to validator calculation.
#[derive(Default)]
pub struct ValidatorInputs {
    pub fractions: Vec<(PublicKey, u128, u128)>,
    pub initial_roster: Vec<(PublicKey, u64)>,
    pub owners: Vec<(PublicKey, UserId)>,
    pub successor: Option<Vec<(PublicKey, u64)>>,
}

/// An application-authorized successor transition.
pub struct SuccessorPlan {
    pub event_id: CoordinationEventId,
    pub predecessor: DomainId,
    pub successor: DomainId,
    pub predecessor_height: Height,
    pub snapshot_hash: RecordHash,
    pub validators: Vec<(PublicKey, u64)>,
    pub already_committed: bool,
}

/// Application-owned keys eligible for participation in a hosted chain.
#[derive(Default)]
pub struct ParticipantKeys {
    pub members: Vec<PublicKey>,
    pub owner_machines: Vec<PublicKey>,
    pub has_initial_roster: bool,
}

/// Uncommitted extension slot and opaque application projection.
pub struct CommitCandidate {
    extension: Value,
    app_state: Box<dyn Any + Send + Sync>,
}
impl CommitCandidate {
    pub fn new(extension: Value, app_state: Box<dyn Any + Send + Sync>) -> Self {
        Self { extension, app_state }
    }
    pub fn extension(&self) -> &Value {
        &self.extension
    }
    pub fn into_parts(self) -> (Value, Box<dyn Any + Send + Sync>) {
        (self.extension, self.app_state)
    }
    pub fn app_state(&self) -> &(dyn Any + Send + Sync) {
        self.app_state.as_ref()
    }
}

/// Opaque machine record submitted for application authorization.
#[derive(Clone, Debug, Serialize, Deserialize, specta::Type, schemars::JsonSchema)]
pub struct MachineRecordEnvelope {
    pub kind: String,
    pub record: Value,
}
/// Application-authorized signing material, used only by the host.
pub struct MachineSigningPlan {
    pub purpose: String,
    pub body_json: Vec<u8>,
    pub token: Value,
}
/// An admitted opaque payload and its durable body encoding.
#[derive(Clone)]
pub struct PendingPayload {
    pub event_id: CoordinationEventId,
    pub payload: Value,
    pub event_json: String,
    pub body_json: String,
}

#[derive(Serialize, Deserialize)]
enum ApplicationPayload {
    Application(SignedBody<ApplicationTransaction>),
}

fn application_payload(payload: &Value) -> Result<ApplicationPayload, CoordinationError> {
    serde_json::from_value(payload.clone()).map_err(|_| CoordinationError::InvalidJson)
}

// This wire shape is kept here solely for chains written by the original slot host.
#[derive(Serialize, Deserialize)]
struct HistoricalRecovery {
    #[serde(default, skip_serializing_if = "Value::is_null")]
    application: Value,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    changes: Vec<Value>,
    #[serde(default)]
    roster_history: Vec<(u64, Vec<(PublicKey, u64)>)>,
    #[serde(default)]
    roster_owners: Vec<(u64, Vec<(PublicKey, UserId)>)>,
    #[serde(default)]
    sharing_notices: Vec<Value>,
    #[serde(default)]
    sharing_notice_signers: Vec<Value>,
    #[serde(default)]
    share_grants: Vec<Value>,
    #[serde(default)]
    publications: Vec<Value>,
    #[serde(default)]
    envelope_additions: Vec<Value>,
    #[serde(default)]
    verification_reports: Vec<Value>,
    #[serde(default)]
    owner_actions: Vec<Value>,
    #[serde(default)]
    owner_registration: Option<Value>,
    #[serde(default)]
    invitations: Vec<Value>,
    #[serde(default)]
    members: Vec<Value>,
    #[serde(default)]
    member_power: Vec<Value>,
    #[serde(default)]
    member_splits: Vec<Value>,
    #[serde(default)]
    member_machine_certs: Vec<Value>,
    #[serde(default)]
    member_authorities: Vec<Value>,
    #[serde(default)]
    policy: Option<Value>,
    users: Vec<Value>,
    machines: Vec<Value>,
    executions: Vec<Value>,
    schemas: Vec<Value>,
    regenesis: Option<Value>,
    height: Height,
    applied_events: Vec<CoordinationEventId>,
    #[serde(default)]
    rejected_events: Vec<(CoordinationEventId, RejectionReason)>,
    #[serde(default)]
    event_heights: Vec<(CoordinationEventId, Height)>,
}

fn historical_recovery(extension: &Value, book: &NeutralBookkeeping) -> Result<String, CoordinationError> {
    let record = HistoricalRecovery {
        application: extension.clone(),
        changes: vec![],
        roster_history: book
            .roster_history
            .iter()
            .map(|(k, v)| (*k, v.clone()))
            .collect(),
        roster_owners: book
            .roster_owners
            .iter()
            .map(|(k, v)| (*k, v.clone()))
            .collect(),
        sharing_notices: vec![],
        sharing_notice_signers: vec![],
        share_grants: vec![],
        publications: vec![],
        envelope_additions: vec![],
        verification_reports: vec![],
        owner_actions: vec![],
        owner_registration: None,
        invitations: vec![],
        members: vec![],
        member_power: vec![],
        member_splits: vec![],
        member_machine_certs: vec![],
        member_authorities: vec![],
        policy: None,
        users: vec![],
        machines: vec![],
        executions: vec![],
        schemas: vec![],
        regenesis: None,
        height: book.height,
        applied_events: book.applied_events.iter().copied().collect(),
        rejected_events: book.rejected_events.iter().map(|(k, v)| (*k, *v)).collect(),
        event_heights: book.event_heights.iter().map(|(k, v)| (*k, *v)).collect(),
    };
    serde_json::to_string(&record).map_err(|_| CoordinationError::Encoding)
}

fn restore_historical_recovery(json: &str) -> Result<RestoredState, CoordinationError> {
    let r: HistoricalRecovery = serde_json::from_str(json).map_err(|_| CoordinationError::Encoding)?;
    if !r.changes.is_empty()
        || !r.sharing_notices.is_empty()
        || !r.sharing_notice_signers.is_empty()
        || !r.share_grants.is_empty()
        || !r.publications.is_empty()
        || !r.envelope_additions.is_empty()
        || !r.verification_reports.is_empty()
        || !r.owner_actions.is_empty()
        || r.owner_registration.is_some()
        || !r.invitations.is_empty()
        || !r.members.is_empty()
        || !r.member_power.is_empty()
        || !r.member_splits.is_empty()
        || !r.member_machine_certs.is_empty()
        || !r.member_authorities.is_empty()
        || r.policy.is_some()
        || !r.users.is_empty()
        || !r.machines.is_empty()
        || !r.executions.is_empty()
        || !r.schemas.is_empty()
        || r.regenesis.is_some()
    {
        return Err(CoordinationError::Encoding);
    }
    fn unique<K: Ord, V>(entries: Vec<(K, V)>) -> Result<BTreeMap<K, V>, CoordinationError> {
        let len = entries.len();
        let map: BTreeMap<_, _> = entries.into_iter().collect();
        if map.len() != len {
            return Err(CoordinationError::Encoding);
        }
        Ok(map)
    }
    let len = r.applied_events.len();
    let applied_events: HashSet<_> = r.applied_events.into_iter().collect();
    let rejected_events = unique(r.rejected_events)?;
    if applied_events.len() != len || rejected_events.keys().any(|id| applied_events.contains(id)) {
        return Err(CoordinationError::Encoding);
    }
    Ok(RestoredState {
        candidate: CommitCandidate::new(r.application.clone(), Box::new(())),
        extension: r.application,
        bookkeeping: NeutralBookkeeping {
            roster_history: unique(r.roster_history)?,
            roster_owners: unique(r.roster_owners)?,
            height: r.height,
            applied_events,
            rejected_events,
            event_heights: unique(r.event_heights)?,
        },
    })
}

/// Deterministic, replay-pure application extension over a chain-owned JSON slot.
pub trait CoordinationApp: Send + Sync + 'static {
    /// Returns application-owned participant keys.
    fn participant_keys(&self) -> ParticipantKeys {
        ParticipantKeys::default()
    }
    /// Checks whether a peer is admitted by the application's policy.
    fn admits_peer(&self, _key: PublicKey) -> bool {
        false
    }
    /// Informs the application of the chain's genesis identity and initial roster.
    fn on_genesis(
        &self,
        _owner: UserId,
        _owner_root: PublicKey,
        _kind: ChainKind,
        _initial_roster: &[(PublicKey, u64)],
    ) {
    }
    /// Validates and authorizes an opaque successor record.
    fn authorize_successor(&self, _payload: &Value) -> Result<SuccessorPlan, CoordinationError> {
        Err(CoordinationError::InvalidSnapshot)
    }
    /// Prepares an isolated successor projection.
    fn successor_candidate(&self, _extension: &Value, _payload: &Value) -> Result<CommitCandidate, CoordinationError> {
        Err(CoordinationError::InvalidSnapshot)
    }
    /// Returns the initial application state for a new chain.
    fn genesis_state(&self) -> Value;
    /// Checks an application payload before admission.
    fn validate_payload(&self, body: &Value) -> Result<(), CoordinationAppRejection>;
    /// Applies a committed payload at its canonical height; errors leave state unchanged.
    fn apply(&self, state: &mut Value, body: &Value, height: Height) -> Result<(), CoordinationAppRejection>;
    /// Projects a value from committed application state.
    fn query(&self, state: &Value, key: &str) -> Option<Value>;

    /// Called when this instance becomes a hosted application.
    fn on_install(&self, _domain: DomainId) {}
    /// Called when this instance ceases to be hosted.
    fn on_remove(&self, _domain: DomainId) {}
    /// Derives the identity of a tagged application payload.
    fn payload_event_id(&self, payload: &Value) -> Result<CoordinationEventId, CoordinationError> {
        let payload = application_payload(payload)?;
        let bytes = serde_json::to_vec(&payload).map_err(|_| CoordinationError::Encoding)?;
        Ok(CoordinationEventId::from_bytes(Sha256::digest(bytes).into()))
    }
    /// Encodes the signed body without its outer tag.
    fn payload_body_json(&self, payload: &Value) -> Result<String, CoordinationError> {
        let ApplicationPayload::Application(body) = application_payload(payload)?;
        serde_json::to_string(&body).map_err(|_| CoordinationError::Encoding)
    }
    /// Encodes the canonical tagged payload with its original field order.
    fn payload_json(&self, payload: &Value) -> Result<String, CoordinationError> {
        serde_json::to_string(&application_payload(payload)?).map_err(|_| CoordinationError::Encoding)
    }
    /// Verifies the machine signature and domain binding.
    fn verify_payload(&self, domain: DomainId, payload: &Value) -> Result<(), CoordinationError> {
        let ApplicationPayload::Application(body) = application_payload(payload)?;
        let mut bytes = ApplicationTransaction::PURPOSE.as_bytes().to_vec();
        bytes.extend_from_slice(domain.as_bytes());
        serde_json::to_writer(&mut bytes, &body.body).map_err(|_| CoordinationError::Encoding)?;
        let key =
            ChainSigningScheme::decode_public_key(&body.signer.0).map_err(|_| CoordinationError::SignatureInvalid)?;
        let signature =
            ChainSigningScheme::decode_signature(&body.sig).map_err(|_| CoordinationError::SignatureInvalid)?;
        if ChainVerifier.verify(&key, &bytes, &signature) {
            Ok(())
        } else {
            Err(CoordinationError::SignatureInvalid)
        }
    }
    /// Validates a payload before admission.
    fn validate_admission(&self, payload: &Value) -> Result<(), CoordinationError> {
        let ApplicationPayload::Application(body) = application_payload(payload)?;
        self.validate_payload(&body.body.body)
            .map_err(|_| CoordinationError::InvalidJson)
    }
    /// Validates a batch against an isolated copy of the extension.
    fn validate_value(
        &self,
        domain: DomainId,
        height: Height,
        extension: &Value,
        payloads: &[(CoordinationEventId, Value)],
        sets: &NeutralEventSets<'_>,
    ) -> Result<(), CoordinationError> {
        self.begin_commit(domain, height, extension, payloads, sets)
            .map(|_| ())
    }
    /// Builds an isolated candidate without changing committed state.
    fn begin_commit(
        &self,
        domain: DomainId,
        height: Height,
        extension: &Value,
        payloads: &[(CoordinationEventId, Value)],
        sets: &NeutralEventSets<'_>,
    ) -> Result<(CommitCandidate, Vec<(CoordinationEventId, PayloadOutcome)>), CoordinationError> {
        let mut next = extension.clone();
        let mut seen = HashSet::new();
        let mut outcomes = Vec::new();
        for (id, payload) in payloads {
            if sets.applied.contains(id) || sets.rejected.contains_key(id) || !seen.insert(*id) {
                continue;
            }
            let outcome = match application_payload(payload) {
                Err(CoordinationError::InvalidJson) => PayloadOutcome::Rejected(RejectionReason::InvalidPayload),
                Err(error) => return Err(error),
                Ok(ApplicationPayload::Application(body)) => {
                    if let Err(reason) = self.validate_payload(&body.body.body) {
                        PayloadOutcome::Rejected(reason.into())
                    } else if let Err(error) = self.verify_payload(domain, payload) {
                        match error {
                            CoordinationError::SignatureInvalid => {
                                PayloadOutcome::Rejected(RejectionReason::UnauthorizedSigner)
                            }
                            error => return Err(error),
                        }
                    } else {
                        let mut candidate = next.clone();
                        match self.apply(&mut candidate, &body.body.body, height) {
                            Ok(()) => {
                                next = candidate;
                                PayloadOutcome::Applied
                            }
                            Err(reason) => PayloadOutcome::Rejected(reason.into()),
                        }
                    }
                }
            };
            outcomes.push((*id, outcome));
        }
        Ok((CommitCandidate::new(next, Box::new(())), outcomes))
    }
    /// Called only after the candidate is durable and installed.
    fn confirm_commit(&self, _candidate: CommitCandidate) {}
    /// Discards a candidate that was not committed.
    fn discard_commit(&self, _candidate: CommitCandidate) {}
    /// Returns inputs for neutral roster calculation.
    fn validator_inputs(
        &self,
        _extension: &Value,
        _candidate: Option<&CommitCandidate>,
    ) -> Result<ValidatorInputs, CoordinationError> {
        Ok(ValidatorInputs::default())
    }
    /// Encodes the historical committed recovery shape.
    fn recovery_json(
        &self,
        extension: &Value,
        book: &NeutralBookkeeping,
        _candidate: Option<&CommitCandidate>,
    ) -> Result<String, CoordinationError> {
        historical_recovery(extension, book)
    }
    /// Parses a recovery projection without modifying committed application state.
    fn restore_recovery(&self, state_json: &str) -> Result<RestoredState, CoordinationError> {
        restore_historical_recovery(state_json)
    }
    /// Authorizes a closed machine-record operation; the neutral default refuses it.
    fn authorize_machine_record(
        &self,
        _domain: DomainId,
        _record: &MachineRecordEnvelope,
        _signer: PublicKey,
        _hosted: bool,
        _pending: &[(CoordinationEventId, Value)],
    ) -> Result<MachineSigningPlan, CoordinationError> {
        Err(CoordinationError::SignatureInvalid)
    }
    /// Assembles an authorized signed record; the neutral default refuses it.
    fn assemble_signed_record(
        &self,
        _domain: DomainId,
        _plan: &MachineSigningPlan,
        _signer: PublicKey,
        _signature: [u8; 64],
    ) -> Result<(Vec<u8>, CoordinationEventId), CoordinationError> {
        Err(CoordinationError::SignatureInvalid)
    }
}

/// Deterministic application rejection, mapped to existing chain rejection reasons.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoordinationAppRejection {
    /// The payload is invalid.
    InvalidPayload,
    /// An existing action conflicts with the payload.
    ConflictingAction,
}

/// Builds one application extension per hosted chain.
pub type CoordinationAppFactory = Arc<dyn Fn() -> Arc<dyn CoordinationApp> + Send + Sync>;

/// Opaque application payload signed using the chain's machine-key scheme.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplicationTransaction {
    /// Application-defined JSON payload.
    pub body: Value,
}

impl RegisteredTransaction for ApplicationTransaction {
    const PURPOSE: &'static str = "aves.coordination.application.v1";
}
