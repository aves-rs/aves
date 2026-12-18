//! Actor-owned coordination application state, queries, persistence, and recovery.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use arc_malachitebft_app_channel::app::types::sync::RawDecidedValue;
use arc_malachitebft_core_types::{ThresholdParams, ValidatorSet as _};
use arc_malachitebft_signing::VerifierExt;
use serde::de::{MapAccess, Visitor};
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};

use super::application::{CommitCandidate, CoordinationApp, NeutralEventSets, PendingPayload, RejectionReason};
use super::chain::validate_validator_roster;
use super::persistence::{CoordinationStore, DecidedRow, RecoveryState};
use super::signing::CoordinationVerifier;
use super::transaction::{IdleValueReply, NeutralRecovery, ProposalPartAssembly, ProposalRecovery, decode_payloads};
use super::types::{
    ChainRecord, CommittedSnapshot, ConsensusValue, CoordinationContext, CoordinationError, CoordinationEventId,
    DomainId, GenesisDescriptor, GenesisFingerprint, Height, PublicKey, RecordHash, SignedBody, SnapshotDecided,
    UserId,
};

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct StoredGenesis {
    pub(super) descriptor: SignedBody<GenesisDescriptor>,
    pub(super) fingerprint: GenesisFingerprint,
    #[serde(default, skip_serializing_if = "is_false")]
    pub(super) joined: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) expected_snapshot_hash: Option<RecordHash>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) participants: Vec<PublicKey>,
}

fn is_false(value: &bool) -> bool {
    !value
}

// Retain the application's field order and raw fragments: snapshot hashes include these bytes.
struct SnapshotCommitted(Vec<(String, Box<RawValue>)>);

impl<'de> Deserialize<'de> for SnapshotCommitted {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Fields;
        impl<'de> Visitor<'de> for Fields {
            type Value = SnapshotCommitted;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a committed recovery object")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut fields = Vec::new();
                while let Some(entry) = map.next_entry()? {
                    fields.push(entry);
                }
                Ok(SnapshotCommitted(fields))
            }
        }
        deserializer.deserialize_map(Fields)
    }
}

impl Serialize for SnapshotCommitted {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (key, value) in &self.0 {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

fn normalize_snapshot_committed(value: &RawValue) -> Result<Box<RawValue>, CoordinationError> {
    let mut committed: SnapshotCommitted =
        serde_json::from_str(value.get()).map_err(|_| CoordinationError::Encoding)?;
    let raw = committed
        .0
        .iter_mut()
        .find(|(key, _)| key == "applied_events")
        .ok_or(CoordinationError::Encoding)?;
    let mut applied: Vec<CoordinationEventId> =
        serde_json::from_str(raw.1.get()).map_err(|_| CoordinationError::Encoding)?;
    applied.sort_by_key(|event| *event.as_bytes());
    raw.1 = serde_json::value::to_raw_value(&applied).map_err(|_| CoordinationError::Encoding)?;
    serde_json::value::to_raw_value(&committed).map_err(|_| CoordinationError::Encoding)
}

#[derive(Clone)]
pub(super) struct CommittedState {
    pub(super) application: serde_json::Value,
    pub(super) initial_roster: Vec<(PublicKey, u64)>,
    pub(super) roster_history: BTreeMap<u64, Vec<(PublicKey, u64)>>,
    pub(super) roster_owners: BTreeMap<u64, Vec<(PublicKey, UserId)>>,
    pub(super) rejected_events: BTreeMap<CoordinationEventId, RejectionReason>,
    pub(super) event_heights: BTreeMap<CoordinationEventId, Height>,
    pub(super) height: Height,
    pub(super) applied_events: HashSet<CoordinationEventId>,
}

impl Default for CommittedState {
    fn default() -> Self {
        Self {
            application: serde_json::Value::Null,
            initial_roster: Vec::new(),
            roster_history: BTreeMap::new(),
            roster_owners: BTreeMap::new(),
            rejected_events: BTreeMap::new(),
            event_heights: BTreeMap::new(),
            height: Height(0),
            applied_events: HashSet::new(),
        }
    }
}

#[derive(Clone, Default)]
pub(super) struct ApplicationState {
    pub(super) domain: Option<DomainId>,
    pub(super) legacy: bool,
    pub(super) genesis: Option<StoredGenesis>,
    pub(super) genesis_validators: Option<Vec<(PublicKey, u64)>>,
    pub(super) committed: CommittedState,
    pub(super) pending: Vec<(CoordinationEventId, PendingPayload)>,
    pub(super) proposals: BTreeMap<(u64, Vec<u8>), ProposalRecovery>,
    pub(super) committed_values: BTreeMap<u64, RawDecidedValue<CoordinationContext>>,
    pub(super) proposal_parts: HashMap<(String, Vec<u8>), ProposalPartAssembly>,
    pub(super) restream_nonce: u64,
}

/// Actor-owned application projection and pending admission queue.
///
/// Committed fields represent only applied values. The store persists projection, admissions,
/// decided values, and proposal replay data; consensus and transport remain engine-owned.
pub(super) struct CoordinationApplication {
    pub(super) state: ApplicationState,
    pub(super) app: Arc<dyn CoordinationApp>,
    store: Arc<CoordinationStore>,
    pub(super) idle_value_replies: Vec<IdleValueReply>,
}

impl CoordinationApplication {
    /// Prepares a successor from the committed tip without requiring predecessor consensus.
    pub(super) async fn begin_successor(
        &mut self,
        payload: serde_json::Value,
    ) -> Result<CoordinationEventId, CoordinationError> {
        if let Some(domain) = self.state.domain {
            self.ensure_live_rules(domain)?;
        }
        let plan = self.app.authorize_successor(&payload)?;
        if self.state.domain == Some(plan.successor) {
            if plan.already_committed && self.state.committed.applied_events.contains(&plan.event_id) {
                return Ok(plan.event_id);
            }
            return Err(CoordinationError::InvalidSnapshot);
        }
        let snapshot = self.export_snapshot(None)?;
        if plan.predecessor != snapshot.domain
            || plan.predecessor == plan.successor
            || plan.predecessor_height != snapshot.height
            || plan.snapshot_hash != snapshot.hash
        {
            return Err(CoordinationError::InvalidSnapshot);
        }
        if self.store.load_retired(plan.successor).await?.is_some() {
            return Err(CoordinationError::InvalidSnapshot);
        }
        validate_validator_roster(&plan.validators)?;
        let retained = self
            .state
            .genesis_validators
            .as_deref()
            .ok_or(CoordinationError::InvalidValidatorSet)?;
        if plan
            .validators
            .iter()
            .any(|entry| !retained.contains(entry))
        {
            return Err(CoordinationError::InvalidValidatorSet);
        }
        let previous = Self::recovery_state(&self.state, self.app.as_ref(), None)?;
        let app_candidate = self
            .app
            .successor_candidate(&self.state.committed.application, &payload)?;
        let mut candidate = ApplicationState {
            domain: Some(plan.successor),
            genesis_validators: Some(plan.validators.clone()),
            committed: self.state.committed.clone(),
            ..ApplicationState::default()
        };
        candidate.committed.application = app_candidate.extension().clone();
        candidate.committed.height = Height(0);
        candidate.committed.applied_events.insert(plan.event_id);
        candidate
            .committed
            .event_heights
            .insert(plan.event_id, Height(0));
        let successor = match Self::recovery_state(&candidate, self.app.as_ref(), Some(&app_candidate)) {
            Ok(recovery) => recovery,
            Err(error) => {
                self.app.discard_commit(app_candidate);
                return Err(error);
            }
        };
        if let Err(error) = self
            .store
            .save_successor(plan.predecessor, &previous, plan.successor, &successor)
            .await
        {
            self.app.discard_commit(app_candidate);
            return Err(error);
        }
        self.state = candidate;
        self.app.confirm_commit(app_candidate);
        self.cancel_value_requests();
        Ok(plan.event_id)
    }

    /// Exports only committed state. The hash requires an independently trusted anchor.
    pub(super) fn export_snapshot(&self, domain: Option<DomainId>) -> Result<CommittedSnapshot, CoordinationError> {
        Self::snapshot_from_state(&self.state, domain, self.app.as_ref(), None)
    }

    /// Exports either the active chain or an archived predecessor.
    pub(super) async fn export_chain_snapshot(
        &self,
        domain: Option<DomainId>,
    ) -> Result<CommittedSnapshot, CoordinationError> {
        if domain.is_none() || domain == self.state.domain {
            return self.export_snapshot(domain);
        }
        let requested = domain.ok_or(CoordinationError::InvalidSnapshot)?;
        let recovery = self
            .store
            .load_retired(requested)
            .await?
            .ok_or(CoordinationError::InvalidSnapshot)?;
        let (state, candidate) = Self::restore_recovery(recovery, self.app.as_ref())?;
        let result = Self::snapshot_from_state(&state, Some(requested), self.app.as_ref(), Some(&candidate));
        self.app.discard_commit(candidate);
        result
    }

    fn snapshot_from_state(
        state: &ApplicationState,
        domain: Option<DomainId>,
        app: &dyn CoordinationApp,
        candidate: Option<&CommitCandidate>,
    ) -> Result<CommittedSnapshot, CoordinationError> {
        let active = state.domain.ok_or(CoordinationError::InvalidSnapshot)?;
        if domain.is_some_and(|requested| requested != active) {
            return Err(CoordinationError::InvalidSnapshot);
        }
        let recovery = Self::recovery_state(state, app, candidate)?;
        let mut application: NeutralRecovery =
            serde_json::from_str(&recovery.state_json).map_err(|_| CoordinationError::Encoding)?;
        if let Some(genesis) = &mut application.genesis {
            genesis.joined = false;
            genesis.expected_snapshot_hash = None;
            genesis.participants.clear();
        }
        application.restream_nonce = 0;
        application.committed = normalize_snapshot_committed(&application.committed)?;
        let application_json = serde_json::to_string(&application).map_err(|_| CoordinationError::Encoding)?;
        let decided = recovery
            .decided
            .into_iter()
            .map(|row| SnapshotDecided {
                height: Height(row.height),
                value_bytes: row.value_bytes,
                certificate_json: row.certificate_json,
            })
            .collect();
        let mut snapshot = CommittedSnapshot {
            domain: active,
            height: state.committed.height,
            application_json,
            decided,
            hash: RecordHash([0; 32]),
        };
        snapshot.hash = Self::snapshot_hash(&snapshot)?;
        Ok(snapshot)
    }

    /// Adopts caller-trusted state after integrity, recovery and certificate validation.
    pub(super) async fn adopt_snapshot(
        &mut self,
        snapshot: CommittedSnapshot,
        expected_hash: RecordHash,
    ) -> Result<ChainRecord, CoordinationError> {
        if snapshot.hash != expected_hash || Self::snapshot_hash(&snapshot)? != expected_hash {
            return Err(CoordinationError::InvalidSnapshot);
        }
        let application: NeutralRecovery =
            serde_json::from_str(&snapshot.application_json).map_err(|_| CoordinationError::InvalidSnapshot)?;
        if application.domain != Some(snapshot.domain) || application.restream_nonce != 0 {
            return Err(CoordinationError::InvalidSnapshot);
        }
        let recovery = RecoveryState {
            state_json: snapshot.application_json.clone(),
            pending: Vec::new(),
            proposals: Vec::new(),
            decided: snapshot
                .decided
                .iter()
                .map(|row| DecidedRow {
                    height: row.height.0,
                    value_bytes: row.value_bytes.clone(),
                    certificate_json: row.certificate_json.clone(),
                })
                .collect(),
        };
        let (mut candidate, restored) = Self::restore_recovery(recovery, self.app.as_ref())?;
        let mut installed = false;
        let result = async {
            if candidate.committed.height != snapshot.height {
                return Err(CoordinationError::InvalidSnapshot);
            }
            if candidate.legacy {
                return Err(CoordinationError::LegacyChainReadOnly {
                    domain: snapshot.domain,
                });
            }
            if let Some(genesis) = &candidate.genesis
                && genesis.descriptor.body.rules_version != super::types::AUTHORITY_RULES_VERSION
            {
                return Err(CoordinationError::UnsupportedRulesVersion {
                    found: genesis.descriptor.body.rules_version,
                });
            }
            let roster = candidate
                .genesis_validators
                .as_deref()
                .ok_or(CoordinationError::InvalidSnapshot)?;
            let validators = Self::validator_set(roster)?;
            // Malachite's threshold arithmetic multiplies total power by three.
            if validators.total_voting_power() > u64::MAX / 3 {
                return Err(CoordinationError::InvalidValidatorSet);
            }
            let verifier = CoordinationVerifier::new(snapshot.domain);
            for value in candidate.committed_values.values() {
                let height = value.certificate.height.0;
                let validators = match candidate.committed.roster_history.get(&height) {
                    Some(roster) => Self::validator_set(roster)?,
                    None if candidate.committed.roster_history.is_empty() => validators.clone(),
                    None => return Err(CoordinationError::InvalidSnapshot),
                };
                if validators.total_voting_power() > u64::MAX / 3 {
                    return Err(CoordinationError::InvalidValidatorSet);
                }
                verifier
                    .verify_commit_certificate(
                        &CoordinationContext,
                        &value.certificate.trim_vote_extensions(),
                        &validators,
                        ThresholdParams::default(),
                    )
                    .await
                    .map_err(|_| CoordinationError::SignatureInvalid)?;
            }
            let joined = self.state.genesis.as_ref().filter(|genesis| genesis.joined);
            if let Some(pin) = joined {
                if pin
                    .expected_snapshot_hash
                    .is_some_and(|hash| hash != expected_hash)
                    || candidate
                        .genesis
                        .as_ref()
                        .is_none_or(|genesis| genesis.fingerprint != pin.fingerprint)
                    || self.state.committed.height != Height(0)
                    || !self.state.pending.is_empty()
                    || !self.state.committed_values.is_empty()
                {
                    return Err(CoordinationError::InvalidSnapshot);
                }
                let genesis = candidate
                    .genesis
                    .as_mut()
                    .ok_or(CoordinationError::InvalidSnapshot)?;
                genesis.joined = true;
                genesis.expected_snapshot_hash = None;
                genesis.participants.clone_from(&pin.participants);
            } else if self.state.domain.is_some() {
                let current = self.export_snapshot(None)?;
                if current.domain == snapshot.domain
                    && current.height == snapshot.height
                    && current.hash == snapshot.hash
                {
                    return Ok(ChainRecord {
                        domain: snapshot.domain,
                        height: snapshot.height,
                    });
                }
                return Err(CoordinationError::SnapshotHostNotEmpty);
            }
            let existing = &self.state;
            if joined.is_none()
                && (existing.genesis_validators.is_some()
                    || existing.committed.height != Height(0)
                    || !existing.committed.applied_events.is_empty()
                    || !existing.committed.rejected_events.is_empty()
                    || !existing.pending.is_empty()
                    || !existing.proposals.is_empty()
                    || !existing.committed_values.is_empty()
                    || !existing.proposal_parts.is_empty()
                    || existing.restream_nonce != 0
                    || !self.idle_value_replies.is_empty())
            {
                return Err(CoordinationError::SnapshotHostNotEmpty);
            }
            let recovery = Self::recovery_state(&candidate, self.app.as_ref(), Some(&restored))?;
            self.store.save(snapshot.domain, &recovery).await?;
            self.state = candidate;
            installed = true;
            Ok(ChainRecord {
                domain: snapshot.domain,
                height: snapshot.height,
            })
        }
        .await;
        match result {
            Ok(record) => {
                if installed {
                    self.app.confirm_commit(restored);
                    if let Some(genesis) = &self.state.genesis {
                        let body = &genesis.descriptor.body;
                        self.app
                            .on_genesis(body.owner_user, body.owner_root, body.kind, &body.initial_roster);
                    }
                } else {
                    self.app.discard_commit(restored);
                }
                Ok(record)
            }
            Err(error) => {
                self.app.discard_commit(restored);
                Err(error)
            }
        }
    }

    fn snapshot_hash(snapshot: &CommittedSnapshot) -> Result<RecordHash, CoordinationError> {
        let values: Vec<_> = snapshot
            .decided
            .iter()
            .map(|row| (row.height, &row.value_bytes))
            .collect();
        let bytes = serde_json::to_vec(&(snapshot.domain, snapshot.height, &snapshot.application_json, values))
            .map_err(|_| CoordinationError::Encoding)?;
        Ok(RecordHash(Sha256::digest(bytes).into()))
    }

    /// Creates an application instance with the actor-opened store.
    pub(super) fn with_store(
        store: Arc<CoordinationStore>,
        app: Arc<dyn CoordinationApp>,
        domain: Option<DomainId>,
    ) -> Self {
        let mut state = ApplicationState {
            domain,
            ..ApplicationState::default()
        };
        state.committed.application = app.genesis_state();
        Self {
            state,
            app,
            store,
            idle_value_replies: Vec::new(),
        }
    }

    pub(super) async fn save_state(&self, state: &ApplicationState) -> Result<(), CoordinationError> {
        let recovery = Self::recovery_state(state, self.app.as_ref(), None)?;
        self.store
            .save(state.domain.ok_or(CoordinationError::Encoding)?, &recovery)
            .await
    }

    pub(super) async fn save_candidate_state(
        &self,
        state: &ApplicationState,
        candidate: &super::application::CommitCandidate,
    ) -> Result<(), CoordinationError> {
        let recovery = Self::recovery_state(state, self.app.as_ref(), Some(candidate))?;
        self.store
            .save(state.domain.ok_or(CoordinationError::Encoding)?, &recovery)
            .await
    }

    /// Builds a JSON application value only when admitted transactions exist.
    pub(super) fn build_application_value(&self) -> Result<Option<ConsensusValue>, CoordinationError> {
        if self.state.pending.is_empty() {
            return Ok(None);
        }
        let parts: Vec<_> = self
            .state
            .pending
            .iter()
            .map(|(_, pending)| pending.event_json.as_str())
            .collect();
        let value = ConsensusValue(["[", &parts.join(","), "]"].concat());
        let height = Height(
            self.state
                .committed
                .height
                .0
                .checked_add(1)
                .ok_or(CoordinationError::Encoding)?,
        );
        Self::validate_application_value_in_state(&self.state, &value, height, self.app.as_ref())?;
        Ok(Some(value))
    }

    pub(super) fn validate_application_value_in_state(
        state: &ApplicationState,
        value: &ConsensusValue,
        height: Height,
        app: &dyn CoordinationApp,
    ) -> Result<(), CoordinationError> {
        let payloads = decode_payloads(app, value)?;
        let domain = state.domain.ok_or(CoordinationError::NotImplemented)?;
        let values: Vec<_> = payloads
            .into_iter()
            .map(|payload| (payload.event_id, payload.payload))
            .collect();
        let sets = NeutralEventSets {
            applied: &state.committed.applied_events,
            rejected: &state.committed.rejected_events,
        };
        app.validate_value(domain, height, &state.committed.application, &values, &sets)
    }
}

#[cfg(test)]
#[path = "actor/snapshot_tests.rs"]
mod snapshot_tests;

#[cfg(test)]
#[path = "actor/recovery_tests.rs"]
mod recovery_tests;
