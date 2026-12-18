//! Neutral consensus payloads and recovery records.

use std::collections::{BTreeMap, HashSet};

use arc_malachitebft_app_channel::Reply;
use arc_malachitebft_app_channel::app::types::LocallyProposedValue;
use arc_malachitebft_app_channel::app::types::core::Round;
use arc_malachitebft_engine::host::HostMsg;
use ractor::{Actor as RactorActor, ActorProcessingErr, ActorRef};
use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};
use tokio::sync::mpsc;

use super::abci::StoredGenesis;
use super::application::{CommitCandidate, CoordinationApp, NeutralEventSets, PayloadOutcome, PendingPayload};
use super::types::{
    ConsensusProposalPart, ConsensusValue, CoordinationContext, CoordinationError, CoordinationEventId, DomainId,
    Height, PublicKey,
};

/// Forwards Malachite's application requests into the coordination actor's channel.
pub(super) struct ConsensusMessageAdapter;

#[async_trait::async_trait]
impl RactorActor for ConsensusMessageAdapter {
    type Msg = HostMsg<CoordinationContext>;
    type State = mpsc::Sender<Self::Msg>;
    type Arguments = Self::State;

    async fn pre_start(
        &self,
        _: ActorRef<Self::Msg>,
        sender: Self::Arguments,
    ) -> Result<Self::State, ActorProcessingErr> {
        Ok(sender)
    }

    async fn handle(
        &self,
        _: ActorRef<Self::Msg>,
        message: Self::Msg,
        sender: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        sender.send(message).await.map_err(Into::into)
    }
}

/// Decodes the opaque payloads without interpreting application record types.
pub(super) fn decode_payloads(
    app: &dyn CoordinationApp,
    value: &ConsensusValue,
) -> Result<Vec<PendingPayload>, CoordinationError> {
    let payloads: Vec<Value> = serde_json::from_str(&value.0).map_err(|_| CoordinationError::Encoding)?;
    payloads
        .into_iter()
        .map(|payload| {
            Ok(PendingPayload {
                event_id: app.payload_event_id(&payload)?,
                event_json: app.payload_json(&payload)?,
                body_json: app.payload_body_json(&payload)?,
                payload,
            })
        })
        .collect()
}

/// Builds an isolated candidate and reports each new event's deterministic outcome.
/// Pending removal must consider every input ID, including already-decided events.
pub(super) fn commit_payloads(
    app: &dyn CoordinationApp,
    domain: DomainId,
    height: Height,
    extension: &Value,
    payloads: &[PendingPayload],
    sets: &NeutralEventSets<'_>,
) -> Result<(CommitCandidate, Vec<(CoordinationEventId, PayloadOutcome)>), CoordinationError> {
    let mut seen = HashSet::new();
    let values: Vec<_> = payloads
        .iter()
        .filter(|payload| {
            !sets.applied.contains(&payload.event_id)
                && !sets.rejected.contains_key(&payload.event_id)
                && seen.insert(payload.event_id)
        })
        .map(|payload| (payload.event_id, payload.payload.clone()))
        .collect();
    app.begin_commit(domain, height, extension, &values, sets)
}

#[derive(Clone, Default)]
pub(super) struct ProposalPartAssembly {
    pub(super) next_sequence: u64,
    pub(super) queued_parts: BTreeMap<u64, ConsensusProposalPart>,
    pub(super) proposal_bytes: Vec<u8>,
    pub(super) ordered_parts: Vec<ConsensusProposalPart>,
    pub(super) started: bool,
}

#[derive(Serialize, Deserialize)]
pub(super) struct NeutralRecovery {
    pub(super) domain: Option<DomainId>,
    #[serde(default)]
    pub(super) legacy: bool,
    #[serde(default)]
    pub(super) genesis: Option<StoredGenesis>,
    pub(super) genesis_validators: Option<Vec<(PublicKey, u64)>>,
    pub(super) committed: Box<RawValue>,
    pub(super) restream_nonce: u64,
}

pub(super) struct IdleValueReply {
    pub(super) height: Height,
    pub(super) round: Round,
    pub(super) reply: Reply<LocallyProposedValue<CoordinationContext>>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct ProposalRecovery {
    pub(super) application_bytes: Vec<u8>,
    pub(super) metadata: Option<ProposalMetadata>,
    pub(super) parts: Vec<ConsensusProposalPart>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct ProposalMetadata {
    pub(super) height: Height,
    pub(super) round: i64,
    pub(super) valid_round: i64,
    pub(super) proposer: PublicKey,
}

#[derive(Serialize, Deserialize)]
pub(super) struct PersistedCertificate {
    pub(super) peer: [u8; 32],
    pub(super) network_response: Vec<u8>,
}

#[cfg(test)]
pub(super) fn test_genesis(
    domain: DomainId,
    roster: Vec<(PublicKey, u64)>,
) -> super::types::SignedBody<super::types::GenesisDescriptor> {
    use super::signing::ChainSigner;
    use super::types::{
        AUTHORITY_RULES_VERSION, ChainKind, GenesisDescriptor, RegisteredTransaction, SignedBody, UserId,
    };

    let signer = ChainSigner::new(iroh::SecretKey::from_bytes(&[42; 32]));
    let owner_root = PublicKey::from(signer.public_key());
    let body = GenesisDescriptor {
        domain,
        kind: ChainKind::Personal,
        owner_user: UserId([1; 32]),
        owner_root,
        creator_machine: roster.first().map_or(owner_root, |entry| entry.0),
        initial_roster: roster,
        rules_version: AUTHORITY_RULES_VERSION,
    };
    let mut preimage = GenesisDescriptor::PURPOSE.as_bytes().to_vec();
    preimage.extend_from_slice(domain.as_bytes());
    serde_json::to_writer(&mut preimage, &body).unwrap();
    SignedBody {
        body,
        signer: owner_root,
        sig: signer.sign(&preimage).0,
    }
}
