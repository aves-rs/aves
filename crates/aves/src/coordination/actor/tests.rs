use arc_malachitebft_app_channel::AppMsg;
use arc_malachitebft_app_channel::app::types::PeerId;
use arc_malachitebft_app_channel::app::types::core::{CommitCertificate, Round, Validity, VoteExtensions};
use arc_malachitebft_codec::{Codec, HasEncodedLen};
use arc_malachitebft_core_consensus::SignedConsensusMsg;
use arc_malachitebft_core_types::{
    ExtendedCommitCertificate, ExtendedCommitSignature, NilOrVal, PolkaCertificate, PolkaSignature, SignedMessage,
    ValidatorSet as _, Value as _,
};
use arc_malachitebft_engine::{
    host::ProposedValue,
    network::Status as NetworkStatus,
    util::streaming::{StreamContent, StreamId, StreamMessage},
};
use arc_malachitebft_signing::Signer;
use arc_malachitebft_sync::{RawDecidedValue, Request, Response, Status as SyncStatus, ValueRequest, ValueResponse};
use bytes::Bytes;
use iroh::{Endpoint, address_lookup::MemoryLookup, endpoint::presets, protocol::Router};
use serde::Serialize;

use crate::auth::{ApprovedIssuer, AuthAdmissionRegistry};
use crate::machine::{MachinePeerServices, PeerConnectivity};

use super::super::application::{ApplicationTransaction, CoordinationApp, CoordinationAppRejection};
use super::super::messages::{CoordinationRequestPayload, CoordinationResponse};
use super::super::network::NetworkAttachment;
use super::super::serialization::{ChainPayloadError, CoordinationJsonCodec};
use super::super::signing::{ChainSignature, ChainSigner, CoordinationSigner};
use super::super::transaction::test_genesis;
use super::super::types::{
    ConsensusProposal, ConsensusProposalPart, ConsensusValue, ConsensusVote, ConsensusVoteKind, CoordinationContext,
    CoordinationError, DomainId, Height, PublicKey, RegisteredTransaction, SignedBody,
};
use super::Actor;

const DOMAIN: DomainId = DomainId::from_bytes([7; 32]);

/// A neutral application whose payload replaces a single JSON value.
#[derive(Default)]
pub(super) struct FixtureApp {
    pub(super) admitted: std::sync::Mutex<std::collections::HashSet<PublicKey>>,
}

impl super::super::application::CoordinationApp for FixtureApp {
    fn participant_keys(&self) -> super::super::application::ParticipantKeys {
        let admitted = self.admitted.lock().unwrap();
        super::super::application::ParticipantKeys {
            members: admitted.iter().copied().collect(),
            ..Default::default()
        }
    }

    fn admits_peer(&self, key: PublicKey) -> bool {
        self.admitted.lock().unwrap().contains(&key)
    }

    fn genesis_state(&self) -> serde_json::Value {
        serde_json::json!({ "value": 0 })
    }

    fn validate_payload(
        &self,
        body: &serde_json::Value,
    ) -> Result<(), super::super::application::CoordinationAppRejection> {
        body.as_i64()
            .map(|_| ())
            .ok_or(super::super::application::CoordinationAppRejection::InvalidPayload)
    }

    fn apply(
        &self,
        state: &mut serde_json::Value,
        body: &serde_json::Value,
        _height: Height,
    ) -> Result<(), super::super::application::CoordinationAppRejection> {
        self.validate_payload(body)?;
        if body.as_i64() == Some(-1) {
            return Err(CoordinationAppRejection::ConflictingAction);
        }
        state["value"] = body.clone();
        Ok(())
    }

    fn query(&self, state: &serde_json::Value, key: &str) -> Option<serde_json::Value> {
        state.get(key).cloned()
    }
}

/// Exercises the original four-method interface without overriding any hooks.
pub(super) struct SlotApp;

impl CoordinationApp for SlotApp {
    fn genesis_state(&self) -> serde_json::Value {
        serde_json::json!({ "value": 0 })
    }

    fn validate_payload(&self, body: &serde_json::Value) -> Result<(), CoordinationAppRejection> {
        body.as_i64()
            .map(|_| ())
            .ok_or(CoordinationAppRejection::InvalidPayload)
    }

    fn apply(
        &self,
        state: &mut serde_json::Value,
        body: &serde_json::Value,
        _height: Height,
    ) -> Result<(), CoordinationAppRejection> {
        self.validate_payload(body)?;
        state["value"] = body.clone();
        Ok(())
    }

    fn query(&self, state: &serde_json::Value, key: &str) -> Option<serde_json::Value> {
        state.get(key).cloned()
    }
}

#[derive(Default)]
struct FailingSaveApp {
    discards: std::sync::atomic::AtomicUsize,
}

impl CoordinationApp for FailingSaveApp {
    fn genesis_state(&self) -> serde_json::Value {
        SlotApp.genesis_state()
    }
    fn validate_payload(&self, body: &serde_json::Value) -> Result<(), CoordinationAppRejection> {
        SlotApp.validate_payload(body)
    }
    fn apply(
        &self,
        state: &mut serde_json::Value,
        body: &serde_json::Value,
        height: Height,
    ) -> Result<(), CoordinationAppRejection> {
        SlotApp.apply(state, body, height)
    }
    fn query(&self, state: &serde_json::Value, key: &str) -> Option<serde_json::Value> {
        SlotApp.query(state, key)
    }
    fn recovery_json(
        &self,
        extension: &serde_json::Value,
        book: &super::super::application::NeutralBookkeeping,
        candidate: Option<&super::super::application::CommitCandidate>,
    ) -> Result<String, CoordinationError> {
        if candidate.is_some() {
            Err(CoordinationError::Encoding)
        } else {
            SlotApp.recovery_json(extension, book, None)
        }
    }
    fn discard_commit(&self, _candidate: super::super::application::CommitCandidate) {
        self.discards
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

#[tokio::test]
async fn failed_candidate_save_discards_without_changing_durable_or_live_state() {
    let dir = tempfile::tempdir().unwrap();
    let app = std::sync::Arc::new(FailingSaveApp::default());
    let factory_app = app.clone();
    let (_, requests) = tokio::sync::mpsc::channel(4);
    let (broadcasts, _) = tokio::sync::mpsc::channel(4);
    let mut actor = Actor::new(
        requests,
        dir.path().to_path_buf(),
        None,
        None,
        broadcasts,
        std::sync::Arc::new(move || factory_app.clone()),
    )
    .await;
    let owner = signer(22);
    let key = PublicKey::from(owner.public_key());
    actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis: test_genesis(DOMAIN, vec![(key, 1)]),
        })
        .await
        .unwrap();
    actor
        .hosts
        .get_mut(&DOMAIN)
        .unwrap()
        .abci
        .submit(application_payload(23, &owner, DOMAIN))
        .await
        .unwrap();
    let (network, _receiver) = tokio::sync::mpsc::channel(4);
    let (reply, proposed) = tokio::sync::oneshot::channel();
    actor
        .hosts
        .get_mut(&DOMAIN)
        .unwrap()
        .abci
        .handle_app_msg(
            AppMsg::GetValue {
                height: Height(1),
                round: Round::new(0),
                timeout: std::time::Duration::ZERO,
                reply,
            },
            &network,
        )
        .await
        .unwrap();
    let value = proposed.await.unwrap().value;
    let before = actor.store.load(DOMAIN).await.unwrap().unwrap();
    let certificate = certificate(22, DOMAIN, &value).await;
    let (reply, _decided) = tokio::sync::oneshot::channel();
    assert!(
        actor
            .hosts
            .get_mut(&DOMAIN)
            .unwrap()
            .abci
            .handle_app_msg(
                AppMsg::Decided {
                    certificate,
                    extensions: VoteExtensions::default(),
                    reply
                },
                &network
            )
            .await
            .is_err()
    );
    assert_eq!(app.discards.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(actor.store.load(DOMAIN).await.unwrap().unwrap(), before);
    let abci = &actor.hosts[&DOMAIN].abci;
    assert_eq!(abci.state.committed.height, Height(0));
    assert_eq!(
        app.query(&abci.state.committed.application, "value"),
        Some(serde_json::json!(0))
    );
}

#[test]
fn default_hooks_accept_signed_application_payloads_and_reject_unknown_kinds() {
    use super::super::application::{NeutralEventSets, PayloadOutcome};

    let app = SlotApp;
    let record = signed(
        ApplicationTransaction {
            body: serde_json::json!(42),
        },
        &signer(35),
        DOMAIN,
    );
    let payload = serde_json::json!({ "Application": record });
    let event_id = app.payload_event_id(&payload).unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&app.payload_body_json(&payload).unwrap()).unwrap(),
        payload["Application"]
    );
    assert!(app.verify_payload(DOMAIN, &payload).is_ok());
    assert!(app.validate_admission(&payload).is_ok());
    let applied = std::collections::HashSet::new();
    let rejected = std::collections::BTreeMap::new();
    let sets = NeutralEventSets {
        applied: &applied,
        rejected: &rejected,
    };
    let (candidate, outcomes) = app
        .begin_commit(DOMAIN, Height(1), &app.genesis_state(), &[(event_id, payload)], &sets)
        .unwrap();
    assert_eq!(outcomes, vec![(event_id, PayloadOutcome::Applied)]);
    assert_eq!(app.query(candidate.extension(), "value"), Some(serde_json::json!(42)));
    assert!(
        app.payload_event_id(&serde_json::json!({"Unknown": {}}))
            .is_err()
    );
}

#[test]
fn fixture_admission_reflects_revoked_peers() {
    let app = FixtureApp::default();
    let key = PublicKey::from(signer(36).public_key());
    app.admitted.lock().unwrap().insert(key);
    assert!(app.admits_peer(key));
    assert!(app.participant_keys().members.contains(&key));
    app.admitted.lock().unwrap().remove(&key);
    assert!(!app.admits_peer(key));
    assert!(!app.participant_keys().members.contains(&key));
}

#[tokio::test]
async fn effective_roster_is_domain_and_height_scoped_and_reports_halt() {
    let directory = tempfile::tempdir().unwrap();
    let mut actor = new_actor(directory.path()).await;
    let key = PublicKey::from(signer(42).public_key());
    actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis: test_genesis(DOMAIN, vec![(key, 3)]),
        })
        .await
        .unwrap();
    let state = &mut actor.hosts.get_mut(&DOMAIN).unwrap().abci.state.committed;
    state.height = Height(1);
    state.roster_history.insert(2, Vec::new());
    state.roster_owners.insert(2, Vec::new());
    let response = actor
        .handle_message(CoordinationRequestPayload::GetEffectiveRoster {
            domain: DOMAIN,
            height: Some(1),
        })
        .await
        .unwrap();
    match response {
        CoordinationResponse::EffectiveRoster {
            height,
            validators,
            halted,
        } => {
            assert_eq!(height, 1);
            assert_eq!(validators.len(), 1);
            assert_eq!(validators[0].machine_key, key);
            assert_eq!(validators[0].voting_power, 3);
            assert_eq!(halted, Some(super::super::types::ChainHalted::NoEligibleValidators));
        }
        _ => panic!("unexpected roster response"),
    }
    assert!(
        matches!(actor.handle_message(CoordinationRequestPayload::GetEffectiveRoster { domain: DOMAIN, height: None }).await.unwrap(), CoordinationResponse::EffectiveRoster { height: 2, validators, halted: Some(_) } if validators.is_empty())
    );
    let unknown = DomainId::from_bytes([2; 32]);
    assert!(
        matches!(actor.handle_message(CoordinationRequestPayload::GetEffectiveRoster { domain: unknown, height: None }).await, Err(CoordinationError::ChainNotHosted { domain }) if domain == unknown)
    );
}

#[tokio::test]
async fn offline_admission_is_durable_deduplicated_and_checks_domain() {
    let directory = tempfile::tempdir().unwrap();
    let owner = signer(42);
    let key = PublicKey::from(owner.public_key());
    let mut actor = new_actor(directory.path()).await;
    actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis: test_genesis(DOMAIN, vec![(key, 3)]),
        })
        .await
        .unwrap();
    let payload = application_payload(43, &owner, DOMAIN);
    let abci = &mut actor.hosts.get_mut(&DOMAIN).unwrap().abci;
    let id = abci.submit(payload.clone()).await.unwrap();
    assert_eq!(id, abci.submit(payload).await.unwrap());
    assert!(
        abci.submit(application_payload(43, &owner, DomainId::from_bytes([99; 32])))
            .await
            .is_err()
    );
    assert_eq!(abci.state.pending.len(), 1);
    drop(actor);
    let restored = new_actor(directory.path()).await;
    assert_eq!(restored.hosts[&DOMAIN].abci.state.pending.len(), 1);
    assert_eq!(restored.hosts[&DOMAIN].abci.state.pending[0].0, id);
}

#[test]
fn default_value_validation_keeps_invalid_payloads_as_typed_rejections() {
    use super::super::application::{NeutralEventSets, PayloadOutcome, RejectionReason};

    let app = SlotApp;
    let payload = serde_json::json!({"Application": signed(
        ApplicationTransaction { body: serde_json::json!("invalid") },
        &signer(35),
        DOMAIN,
    )});
    let event_id = app.payload_event_id(&payload).unwrap();
    let applied = std::collections::HashSet::new();
    let rejected = std::collections::BTreeMap::new();
    let sets = NeutralEventSets {
        applied: &applied,
        rejected: &rejected,
    };
    let payloads = [(event_id, payload)];
    assert!(
        app.validate_value(DOMAIN, Height(1), &app.genesis_state(), &payloads, &sets)
            .is_ok()
    );
    let (candidate, outcomes) = app
        .begin_commit(DOMAIN, Height(1), &app.genesis_state(), &payloads, &sets)
        .unwrap();
    assert_eq!(candidate.extension(), &app.genesis_state());
    assert_eq!(
        outcomes,
        vec![(event_id, PayloadOutcome::Rejected(RejectionReason::InvalidPayload))]
    );
}

fn signer(seed: u8) -> ChainSigner {
    ChainSigner::new(iroh::SecretKey::from_bytes(&[seed; 32]))
}

async fn certificate(seed: u8, domain: DomainId, value: &ConsensusValue) -> CommitCertificate<CoordinationContext> {
    let key = iroh::SecretKey::from_bytes(&[seed; 32]);
    let address = PublicKey(*key.public().as_bytes());
    let value_id = value.id();
    let vote = ConsensusVote {
        height: Height(1),
        round: 0,
        value: NilOrVal::Val(value_id.clone()),
        kind: ConsensusVoteKind::Precommit,
        address,
        extension: None,
    };
    let signed_vote = Signer::sign_vote(&CoordinationSigner::new(key, domain), vote)
        .await
        .expect("sign precommit");
    CommitCertificate::new(Height(1), Round::new(0), value_id, vec![signed_vote])
}

fn signed<T: Serialize + RegisteredTransaction>(body: T, signer: &ChainSigner, domain: DomainId) -> SignedBody<T> {
    let mut preimage = Vec::new();
    preimage.extend_from_slice(T::PURPOSE.as_bytes());
    preimage.extend_from_slice(domain.as_bytes());
    serde_json::to_writer(&mut preimage, &body).expect("encode signed body");
    SignedBody {
        body,
        signer: PublicKey::from(signer.public_key()),
        sig: signer.sign(&preimage).0,
    }
}

fn application_payload(value: i64, signer: &ChainSigner, domain: DomainId) -> serde_json::Value {
    serde_json::json!({ "Application": signed(ApplicationTransaction { body: serde_json::json!(value) }, signer, domain) })
}

fn codec_value() -> ConsensusValue {
    ConsensusValue(serde_json::to_string(&[application_payload(36, &signer(35), DOMAIN)]).expect("encode transaction"))
}

pub(super) async fn new_actor(config_dir: &std::path::Path) -> Actor {
    let (_sender, receiver) = tokio::sync::mpsc::channel(4);
    let (broadcasts, _broadcast_rx) = tokio::sync::mpsc::channel(4);
    Actor::new(
        receiver,
        config_dir.to_path_buf(),
        None,
        None,
        broadcasts,
        std::sync::Arc::new(|| std::sync::Arc::new(FixtureApp::default())),
    )
    .await
}

async fn new_slot_actor(config_dir: &std::path::Path) -> Actor {
    let (_sender, receiver) = tokio::sync::mpsc::channel(4);
    let (broadcasts, _broadcast_rx) = tokio::sync::mpsc::channel(4);
    Actor::new(
        receiver,
        config_dir.to_path_buf(),
        None,
        None,
        broadcasts,
        std::sync::Arc::new(|| std::sync::Arc::new(SlotApp)),
    )
    .await
}

#[tokio::test]
async fn join_rejects_unsupported_rules_without_disturbing_other_hosts() {
    let directory = tempfile::tempdir().unwrap();
    let mut actor = new_actor(directory.path()).await;
    let address = PublicKey::from(signer(70).public_key());
    let genesis = test_genesis(DOMAIN, vec![(address, 1)]);
    actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis,
        })
        .await
        .unwrap();
    let other = DomainId::from_bytes([8; 32]);
    let mut descriptor = test_genesis(other, vec![(address, 1)]);
    descriptor.body.rules_version += 1;
    assert!(matches!(
        actor
            .handle_message(CoordinationRequestPayload::JoinChain {
                descriptor,
                expected_snapshot_hash: None,
                participants: vec![]
            })
            .await,
        Err(CoordinationError::UnsupportedRulesVersion { .. })
    ));
    assert!(actor.hosts.contains_key(&DOMAIN));
    assert!(!actor.hosts.contains_key(&other));
}

#[tokio::test]
async fn join_rejects_a_conflicting_descriptor() {
    let directory = tempfile::tempdir().unwrap();
    let mut actor = new_actor(directory.path()).await;
    let address = PublicKey::from(signer(70).public_key());
    let genesis = test_genesis(DOMAIN, vec![(address, 1)]);
    actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis: genesis.clone(),
        })
        .await
        .unwrap();
    let mut body = genesis.body;
    body.initial_roster[0].1 = 2;
    let descriptor = signed(body, &signer(42), DOMAIN);
    assert!(
        matches!(actor.handle_message(CoordinationRequestPayload::JoinChain { descriptor, expected_snapshot_hash: None, participants: vec![] }).await,
        Err(CoordinationError::GenesisConflict { domain }) if domain == DOMAIN)
    );
    assert!(actor.hosts.contains_key(&DOMAIN));
}

#[tokio::test]
async fn join_persists_joined_descriptor_without_minting() {
    let directory = tempfile::tempdir().unwrap();
    let mut actor = new_actor(directory.path()).await;
    let address = PublicKey::from(signer(70).public_key());
    let descriptor = test_genesis(DOMAIN, vec![(address, 1)]);
    actor
        .handle_message(CoordinationRequestPayload::JoinChain {
            descriptor,
            expected_snapshot_hash: None,
            participants: vec![address],
        })
        .await
        .unwrap();
    let host = actor.hosts.get(&DOMAIN).unwrap();
    assert!(host.abci.state.genesis.as_ref().unwrap().joined);
    assert!(host.abci.state.committed_values.is_empty());
    assert_eq!(host.abci.state.committed.height, Height(0));
    drop(actor);
    let restored = new_actor(directory.path()).await;
    assert!(
        restored
            .hosts
            .get(&DOMAIN)
            .unwrap()
            .abci
            .state
            .genesis
            .as_ref()
            .unwrap()
            .joined
    );
}

#[tokio::test]
async fn unknown_domain_is_not_hosted() {
    let directory = tempfile::tempdir().unwrap();
    let mut actor = new_actor(directory.path()).await;
    let result = actor
        .handle_message(CoordinationRequestPayload::GetChain { domain: DOMAIN })
        .await;
    assert!(matches!(result, Err(CoordinationError::ChainNotHosted { domain }) if domain == DOMAIN));
}

#[tokio::test]
async fn retired_domain_cannot_be_recreated() {
    let directory = tempfile::tempdir().unwrap();
    let mut actor = new_actor(directory.path()).await;
    let address = PublicKey::from(signer(70).public_key());
    let genesis = test_genesis(DOMAIN, vec![(address, 1)]);
    actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis: genesis.clone(),
        })
        .await
        .unwrap();
    let host = actor.hosts.remove(&DOMAIN).unwrap();
    let previous =
        super::CoordinationApplication::recovery_state(&host.abci.state, host.abci.app.as_ref(), None).unwrap();
    let successor = DomainId::from_bytes([9; 32]);
    let mut successor_state = host.abci.state.clone();
    successor_state.domain = Some(successor);
    let successor_recovery =
        super::CoordinationApplication::recovery_state(&successor_state, host.abci.app.as_ref(), None).unwrap();
    actor
        .store
        .save_successor(DOMAIN, &previous, successor, &successor_recovery)
        .await
        .unwrap();

    let result = actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis,
        })
        .await;
    assert!(matches!(result, Err(CoordinationError::DomainRetired { domain }) if domain == DOMAIN));
    assert!(!actor.hosts.contains_key(&DOMAIN));
    assert!(actor.store.load(DOMAIN).await.unwrap().is_none());
    assert_eq!(actor.store.load_retired(DOMAIN).await.unwrap(), Some(previous));
}

#[tokio::test]
async fn closing_one_host_leaves_another_unchanged() {
    use super::{HostEvent, HostEventKind};

    let directory = tempfile::tempdir().unwrap();
    let mut actor = new_actor(directory.path()).await;
    let other = DomainId::from_bytes([8; 32]);
    let address = PublicKey::from(signer(70).public_key());
    for domain in [DOMAIN, other] {
        let genesis = test_genesis(domain, vec![(address, 1)]);
        actor
            .handle_message(CoordinationRequestPayload::Genesis { domain, genesis })
            .await
            .unwrap();
    }
    actor.hosts.get_mut(&other).unwrap().server_requested = true;
    actor.hosts.get_mut(&other).unwrap().pending_start = true;
    let transaction = application_payload(70, &signer(70), other);
    let pending_id = actor
        .hosts
        .get_mut(&other)
        .unwrap()
        .abci
        .submit(transaction)
        .await
        .unwrap();
    let other_generation = actor.hosts[&other].generation;
    let generation = actor.hosts[&DOMAIN].generation;
    actor
        .handle_host_event(Some(HostEvent {
            domain: DOMAIN,
            generation,
            kind: HostEventKind::Closed,
        }))
        .await;
    assert_eq!(actor.hosts[&other].generation, other_generation);
    assert!(actor.hosts[&other].server_requested);
    assert!(actor.hosts[&other].pending_start);
    assert_eq!(actor.hosts[&other].abci.state.pending.len(), 1);
    assert_eq!(actor.hosts[&other].abci.state.pending[0].0, pending_id);
}

fn peer_id(signer: &ChainSigner) -> PeerId {
    let mut bytes = vec![0x00, 0x24, 0x08, 0x01, 0x12, 0x20];
    bytes.extend_from_slice(&signer.public_key().0);
    PeerId::from_bytes(&bytes).expect("valid inline Ed25519 peer id")
}

struct NativeFixture {
    services: MachinePeerServices,
    router: Router,
    _root: tempfile::TempDir,
}

#[tokio::test]
async fn start_without_peer_services_keeps_retry_requested() {
    let directory = tempfile::tempdir().unwrap();
    let mut actor = new_actor(directory.path()).await;
    let address = PublicKey::from(signer(70).public_key());
    actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis: test_genesis(DOMAIN, vec![(address, 1)]),
        })
        .await
        .unwrap();

    let result = actor
        .handle_message(CoordinationRequestPayload::StartServer { domain: DOMAIN })
        .await;
    assert!(matches!(result, Err(CoordinationError::PeerServicesPending)));
    assert!(actor.hosts[&DOMAIN].server_requested);
    assert!(actor.hosts[&DOMAIN].running.is_none());
}

#[tokio::test]
async fn stale_host_event_is_ignored() {
    use super::{HostEvent, HostEventKind};

    let directory = tempfile::tempdir().unwrap();
    let mut actor = new_actor(directory.path()).await;
    let address = PublicKey::from(signer(70).public_key());
    actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis: test_genesis(DOMAIN, vec![(address, 1)]),
        })
        .await
        .unwrap();
    actor.hosts.get_mut(&DOMAIN).unwrap().server_requested = true;
    actor.hosts.get_mut(&DOMAIN).unwrap().generation = 1;
    actor
        .handle_host_event(Some(HostEvent {
            domain: DOMAIN,
            generation: 0,
            kind: HostEventKind::Closed,
        }))
        .await;
    assert_eq!(actor.hosts[&DOMAIN].generation, 1);
    assert!(!actor.hosts[&DOMAIN].pending_start);
    assert!(actor.mux.is_empty());
}

#[tokio::test]
async fn idle_proposal_does_not_block_history_callbacks() {
    use arc_malachitebft_engine::host::HostMsg;
    let directory = tempfile::tempdir().unwrap();
    let mut actor = new_actor(directory.path()).await;
    let owner = signer(70);
    let address = PublicKey::from(owner.public_key());
    actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis: test_genesis(DOMAIN, vec![(address, 1)]),
        })
        .await
        .unwrap();
    let mut host = actor.hosts.remove(&DOMAIN).unwrap();
    let (network, _receiver) = tokio::sync::mpsc::channel(4);
    let (reply, mut proposed) = tokio::sync::oneshot::channel();
    actor
        .dispatch_consensus_message(
            &mut host,
            HostMsg::GetValue {
                height: Height(1),
                round: Round::new(0),
                timeout: std::time::Duration::from_secs(60),
                reply_to: reply.into(),
            },
            &network,
        )
        .await
        .unwrap();
    assert!(matches!(
        proposed.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    let (reply, history) = tokio::sync::oneshot::channel();
    actor
        .dispatch_consensus_message(
            &mut host,
            HostMsg::GetHistoryMinHeight { reply_to: reply.into() },
            &network,
        )
        .await
        .unwrap();
    assert_eq!(history.await.unwrap(), Height(1));
    let (reply, values) = tokio::sync::oneshot::channel();
    actor
        .dispatch_consensus_message(
            &mut host,
            HostMsg::GetDecidedValues {
                range: Height(1)..=Height(1),
                reply_to: reply.into(),
            },
            &network,
        )
        .await
        .unwrap();
    assert!(values.await.unwrap().is_empty());
    actor.hosts.insert(DOMAIN, host);
    actor
        .hosts
        .get_mut(&DOMAIN)
        .unwrap()
        .abci
        .submit(application_payload(70, &owner, DOMAIN))
        .await
        .unwrap();
    let value = tokio::time::timeout(std::time::Duration::from_secs(1), proposed)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(value.height, Height(1));
    assert!(!value.value.0.is_empty());
}

impl NativeFixture {
    async fn new(seed: u8, lookup: &MemoryLookup) -> Self {
        Self::with_limit(seed, lookup, 64 * 1024 * 1024).await
    }

    async fn with_limit(seed: u8, lookup: &MemoryLookup, limit: usize) -> Self {
        let root = tempfile::tempdir().unwrap();
        let endpoint = Endpoint::builder(presets::Minimal)
            .secret_key(iroh::SecretKey::from_bytes(&[seed; 32]))
            .address_lookup(lookup.clone())
            .bind_addr((std::net::Ipv4Addr::LOCALHOST, 0))
            .unwrap()
            .bind()
            .await
            .unwrap();
        lookup.add_endpoint_info(endpoint.addr());
        let gossip = iroh_gossip::Gossip::builder()
            .max_message_size(limit)
            .spawn(endpoint.clone());
        let blobs = iroh_blobs::store::fs::FsStore::load(root.path().join("blobs"))
            .await
            .unwrap();
        let services = MachinePeerServices::new_with_gossip(
            blobs,
            endpoint.clone(),
            Some(gossip.clone()),
            PeerConnectivity::new(true),
        );
        let router = Router::builder(endpoint)
            .accept(iroh_gossip::ALPN, gossip)
            .spawn();
        Self {
            services,
            router,
            _root: root,
        }
    }

    fn admission(seed: u8, peers: &[u8]) -> AuthAdmissionRegistry {
        let registry = AuthAdmissionRegistry::new(ApprovedIssuer {
            issuer: iroh::SecretKey::from_bytes(&[seed; 32]).public().into(),
            relationships: [(
                crate::auth::RelationshipKey("test".to_owned()),
                crate::auth::PeerGrants::full(),
            )]
            .into_iter()
            .collect(),
        });
        for peer in peers {
            registry
                .upsert_remote(ApprovedIssuer {
                    issuer: iroh::SecretKey::from_bytes(&[*peer; 32]).public().into(),
                    relationships: [(
                        crate::auth::RelationshipKey("test".to_owned()),
                        crate::auth::PeerGrants::full(),
                    )]
                    .into_iter()
                    .collect(),
                })
                .unwrap();
        }
        registry
    }
}

async fn native_actor(
    path: &std::path::Path,
    native: &NativeFixture,
    admission: AuthAdmissionRegistry,
    app: std::sync::Arc<FixtureApp>,
) -> Actor {
    let (_, requests) = tokio::sync::mpsc::channel(4);
    let (broadcasts, _) = tokio::sync::mpsc::channel(4);
    Actor::new(
        requests,
        path.to_path_buf(),
        Some(std::sync::Arc::new(native.services.clone())),
        Some(admission),
        broadcasts,
        std::sync::Arc::new(move || app.clone()),
    )
    .await
}

async fn pump_neighbors(left: &mut Actor, right: &mut Actor) {
    use futures_util::StreamExt;
    let (is_left, event) = tokio::select! {
        event = left.mux.next() => (true, event),
        event = right.mux.next() => (false, event),
    };
    if is_left {
        left.handle_host_event(event).await;
    } else {
        right.handle_host_event(event).await;
    }
}

#[tokio::test]
async fn oversized_transaction_is_rejected_before_persistence() {
    let lookup = MemoryLookup::new();
    let native = NativeFixture::with_limit(71, &lookup, 512).await;
    let dir = tempfile::tempdir().unwrap();
    let app = std::sync::Arc::new(FixtureApp::default());
    let mut actor = native_actor(dir.path(), &native, NativeFixture::admission(71, &[72]), app.clone()).await;
    let owner = signer(71);
    let key = PublicKey::from(owner.public_key());
    actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis: test_genesis(DOMAIN, vec![(key, 1)]),
        })
        .await
        .unwrap();
    let payload = serde_json::json!({"Application": signed(ApplicationTransaction { body: serde_json::json!("x".repeat(1024)) }, &owner, DOMAIN)});
    let encoded = app.payload_json(&payload).unwrap();
    assert!(super::super::network::encode_transaction(&encoded, 512).is_err());
    let mut host = actor.hosts.remove(&DOMAIN).unwrap();
    assert!(actor.submit(&mut host, payload).await.is_err());
    assert!(host.abci.state.pending.is_empty());
    actor.hosts.insert(DOMAIN, host);
    drop(actor);
    let restored = native_actor(dir.path(), &native, NativeFixture::admission(71, &[72]), app).await;
    assert!(restored.hosts[&DOMAIN].abci.state.pending.is_empty());
    drop(restored);
    native.router.shutdown().await.unwrap();
}

#[tokio::test]
async fn admitted_neighbors_share_replay_and_reject_invalid_and_revoked() {
    let lookup = MemoryLookup::new();
    let native_a = NativeFixture::new(51, &lookup).await;
    let native_b = NativeFixture::new(52, &lookup).await;
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let app_a = std::sync::Arc::new(FixtureApp::default());
    let app_b = std::sync::Arc::new(FixtureApp::default());
    let signer_a = signer(51);
    let signer_b = signer(52);
    let key_a = PublicKey::from(signer_a.public_key());
    let key_b = PublicKey::from(signer_b.public_key());
    for app in [&app_a, &app_b] {
        app.admitted.lock().unwrap().extend([key_a, key_b]);
    }
    let mut a = native_actor(dir_a.path(), &native_a, NativeFixture::admission(51, &[52]), app_a).await;
    let admission_b = NativeFixture::admission(52, &[51]);
    let mut b = native_actor(dir_b.path(), &native_b, admission_b.clone(), app_b.clone()).await;
    let third = PublicKey::from(signer(53).public_key());
    for actor in [&mut a, &mut b] {
        actor
            .handle_message(CoordinationRequestPayload::Genesis {
                domain: DOMAIN,
                genesis: test_genesis(DOMAIN, vec![(key_a, 1), (key_b, 1), (third, 5)]),
            })
            .await
            .unwrap();
    }
    let mut host = b.hosts.remove(&DOMAIN).unwrap();
    b.submit(&mut host, application_payload(61, &signer_b, DOMAIN))
        .await
        .unwrap();
    b.hosts.insert(DOMAIN, host);
    drop(b);
    let mut b = native_actor(dir_b.path(), &native_b, admission_b, app_b.clone()).await;
    for actor in [&mut a, &mut b] {
        actor
            .handle_message(CoordinationRequestPayload::StartServer { domain: DOMAIN })
            .await
            .unwrap();
    }
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        while a.hosts[&DOMAIN].abci.state.pending.len() != 1 {
            pump_neighbors(&mut a, &mut b).await;
        }
    })
    .await
    .expect("offline admission must replay to the neighbor");
    let mut host = b.hosts.remove(&DOMAIN).unwrap();
    b.submit(&mut host, application_payload(62, &signer_b, DOMAIN))
        .await
        .unwrap();
    b.hosts.insert(DOMAIN, host);
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        while a.hosts[&DOMAIN].abci.state.pending.len() != 2 {
            pump_neighbors(&mut a, &mut b).await;
        }
    })
    .await
    .expect("new admission must reach the neighbor");
    let invalid = application_payload(63, &signer_b, DomainId::from_bytes([8; 32]));
    let tx = b.hosts[&DOMAIN]
        .running
        .as_ref()
        .unwrap()
        .transport
        .transactions
        .clone();
    tx.send(
        super::super::network::encode_transaction(&serde_json::to_string(&invalid).unwrap(), 64 * 1024 * 1024).unwrap(),
    )
    .await
    .unwrap();
    let _ = tokio::time::timeout(std::time::Duration::from_millis(500), async {
        loop {
            pump_neighbors(&mut a, &mut b).await;
        }
    })
    .await;
    assert_eq!(a.hosts[&DOMAIN].abci.state.pending.len(), 2);
    app_b.admitted.lock().unwrap().remove(&key_a);
    let revoked = application_payload(65, &signer_a, DOMAIN);
    a.hosts[&DOMAIN]
        .running
        .as_ref()
        .unwrap()
        .transport
        .transactions
        .send(
            super::super::network::encode_transaction(&serde_json::to_string(&revoked).unwrap(), 64 * 1024 * 1024)
                .unwrap(),
        )
        .await
        .unwrap();
    let _ = tokio::time::timeout(std::time::Duration::from_millis(500), async {
        loop {
            pump_neighbors(&mut a, &mut b).await;
        }
    })
    .await;
    assert_eq!(b.hosts[&DOMAIN].abci.state.pending.len(), 2);
    for actor in [&mut a, &mut b] {
        actor
            .handle_message(CoordinationRequestPayload::StopServer { domain: DOMAIN })
            .await
            .unwrap();
    }
    native_a.router.shutdown().await.unwrap();
    native_b.router.shutdown().await.unwrap();
}

#[tokio::test]
async fn transport_loss_preserves_reconnect_intent() {
    let directory = tempfile::tempdir().unwrap();
    let mut actor = new_actor(directory.path()).await;
    let address = PublicKey::from(signer(70).public_key());
    actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis: test_genesis(DOMAIN, vec![(address, 1)]),
        })
        .await
        .unwrap();
    let mut host = actor.hosts.remove(&DOMAIN).unwrap();
    host.server_requested = true;

    actor.handle_application_event(&mut host, None).await;

    assert!(host.server_requested);
    assert!(host.running.is_none());
}

#[tokio::test]
async fn explicit_stop_cancels_pending_reconnect_and_recovery() {
    let directory = tempfile::tempdir().unwrap();
    let mut actor = new_actor(directory.path()).await;
    let address = PublicKey::from(signer(70).public_key());
    actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis: test_genesis(DOMAIN, vec![(address, 1)]),
        })
        .await
        .unwrap();
    actor.hosts.get_mut(&DOMAIN).unwrap().server_requested = true;
    actor.hosts.get_mut(&DOMAIN).unwrap().restart_after_recovery = true;

    let response = actor
        .handle_message(CoordinationRequestPayload::StopServer { domain: DOMAIN })
        .await
        .unwrap();

    assert!(matches!(response, CoordinationResponse::ServerStopped));
    let mut host = actor.hosts.remove(&DOMAIN).unwrap();
    assert!(!host.server_requested);
    assert!(!host.restart_after_recovery);
    actor.reconnect(&mut host).await;
    assert!(host.running.is_none());
}

struct NetworkCollector;

#[async_trait::async_trait]
impl ractor::Actor for NetworkCollector {
    type Msg = arc_malachitebft_engine::network::NetworkEvent<CoordinationContext>;
    type State = tokio::sync::mpsc::Sender<Self::Msg>;
    type Arguments = Self::State;

    async fn pre_start(
        &self,
        _: ractor::ActorRef<Self::Msg>,
        sender: Self::Arguments,
    ) -> Result<Self::State, ractor::ActorProcessingErr> {
        Ok(sender)
    }
    async fn handle(
        &self,
        _: ractor::ActorRef<Self::Msg>,
        message: Self::Msg,
        sender: &mut Self::State,
    ) -> Result<(), ractor::ActorProcessingErr> {
        sender.send(message).await.map_err(Into::into)
    }
}

#[tokio::test]
async fn native_network_replays_bound_listening_address_to_each_subscriber_after_reattachment() {
    use arc_malachitebft_engine::network::{Msg, NetworkEvent};
    use ractor::Actor as _;

    let native = NativeFixture::new(92, &MemoryLookup::new()).await;
    let sockets = native.services.native.read().await.endpoint.bound_sockets();
    assert!(
        sockets
            .iter()
            .any(|socket| socket.ip() == std::net::Ipv4Addr::LOCALHOST)
    );
    let expected = sockets
        .iter()
        .filter_map(|socket| {
            if let std::net::SocketAddr::V6(address) = socket
                && address.scope_id() != 0
            {
                return None;
            }
            assert_ne!(socket.port(), 0);
            let family = if socket.is_ipv4() { "ip4" } else { "ip6" };
            Some(format!("/{family}/{}/udp/{}/quic-v1", socket.ip(), socket.port()))
        })
        .collect::<std::collections::BTreeSet<_>>();

    for _ in 0..2 {
        let network = NetworkAttachment::start(&native.services, NativeFixture::admission(92, &[]), DOMAIN, &[])
            .await
            .unwrap();
        for _ in 0..2 {
            let (events, mut receiver) = tokio::sync::mpsc::channel(expected.len());
            let (observer, task) = NetworkCollector::spawn(None, NetworkCollector, events)
                .await
                .unwrap();
            network
                .actor
                .cast(Msg::Subscribe(Box::new(observer.clone())))
                .unwrap();
            let mut remaining = expected.clone();
            for _ in 0..expected.len() {
                let event = tokio::time::timeout(std::time::Duration::from_secs(5), receiver.recv())
                    .await
                    .expect("subscriber must receive native listening address")
                    .expect("subscriber must remain open");
                let NetworkEvent::Listening(address) = event else {
                    panic!("unexpected network event: {event:?}");
                };
                assert!(
                    remaining.remove(&address.to_string()),
                    "unexpected or duplicate listening address"
                );
            }
            assert!(remaining.is_empty());
            observer.stop(None);
            task.await.unwrap();
        }
        network.stop().await.unwrap();
    }
    native.router.shutdown().await.unwrap();
}

#[tokio::test]
async fn native_network_carries_targeted_sync_requests_and_responses() {
    use arc_malachitebft_engine::network::{Msg, NetworkEvent};
    use ractor::Actor as _;
    let lookup = MemoryLookup::new();
    let left = NativeFixture::new(73, &lookup).await;
    let right = NativeFixture::new(74, &lookup).await;
    let left_network = NetworkAttachment::start(
        &left.services,
        NativeFixture::admission(73, &[74]),
        DOMAIN,
        &[PublicKey(*iroh::SecretKey::from_bytes(&[74; 32]).public().as_bytes())],
    )
    .await
    .unwrap();
    let right_network = NetworkAttachment::start(
        &right.services,
        NativeFixture::admission(74, &[73]),
        DOMAIN,
        &[PublicKey(*iroh::SecretKey::from_bytes(&[73; 32]).public().as_bytes())],
    )
    .await
    .unwrap();
    let (left_events, mut left_receiver) = tokio::sync::mpsc::channel(32);
    let (right_events, mut right_receiver) = tokio::sync::mpsc::channel(32);
    let (left_observer, left_task) = NetworkCollector::spawn(None, NetworkCollector, left_events)
        .await
        .unwrap();
    let (right_observer, right_task) = NetworkCollector::spawn(None, NetworkCollector, right_events)
        .await
        .unwrap();
    left_network
        .actor
        .cast(Msg::Subscribe(Box::new(left_observer.clone())))
        .unwrap();
    right_network
        .actor
        .cast(Msg::Subscribe(Box::new(right_observer.clone())))
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !matches!(left_receiver.recv().await, Some(NetworkEvent::PeerSubscribed(..))) {}
        while !matches!(right_receiver.recv().await, Some(NetworkEvent::PeerSubscribed(..))) {}
    })
    .await
    .expect("shared gossip neighbors must reach both engine subscribers");
    let request = Request::ValueRequest(ValueRequest::new(Height(1)..=Height(1)));
    let (reply, assigned) = tokio::sync::oneshot::channel();
    left_network
        .actor
        .cast(Msg::OutgoingRequest(
            peer_id(&signer(74)),
            request.clone(),
            reply.into(),
        ))
        .unwrap();
    let outbound_id = assigned.await.unwrap();
    let inbound_id = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if let Some(NetworkEvent::SyncRequest(id, peer, received)) = right_receiver.recv().await {
                assert_eq!(peer, peer_id(&signer(73)));
                assert_eq!(received, request);
                break id;
            }
        }
    })
    .await
    .expect("request must arrive over the shared router");
    let response = Response::ValueResponse(ValueResponse::new(Height(1), vec![]));
    right_network
        .actor
        .cast(Msg::OutgoingResponse(inbound_id, response.clone()))
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if let Some(NetworkEvent::SyncResponse(id, peer, received)) = left_receiver.recv().await {
                assert_eq!(id, outbound_id);
                assert_eq!(peer, peer_id(&signer(74)));
                assert_eq!(received, Some(response.clone()));
                break;
            }
        }
    })
    .await
    .expect("response must match the original outbound request");
    left_network.stop().await.unwrap();
    right_network.stop().await.unwrap();
    left_observer.stop(None);
    right_observer.stop(None);
    left_task.await.unwrap();
    right_task.await.unwrap();
    left.router.shutdown().await.unwrap();
    right.router.shutdown().await.unwrap();
}

fn proposal_parts(proposal: &ConsensusProposal, stream_id: StreamId) -> [StreamMessage<ConsensusProposalPart>; 3] {
    let proposal_bytes = serde_json::to_vec(proposal).expect("encode proposal");
    [
        StreamMessage::new(stream_id.clone(), 0, StreamContent::Data(ConsensusProposalPart::First)),
        StreamMessage::new(
            stream_id.clone(),
            1,
            StreamContent::Data(ConsensusProposalPart::Data(proposal_bytes)),
        ),
        StreamMessage::new(stream_id, 2, StreamContent::Data(ConsensusProposalPart::Last)),
    ]
}

async fn receive_proposal_parts(
    actor: &mut Actor,
    domain: DomainId,
    proposal: &ConsensusProposal,
    stream_id: StreamId,
    peer: PeerId,
) -> Option<arc_malachitebft_app_channel::app::types::ProposedValue<super::super::types::CoordinationContext>> {
    let parts = proposal_parts(proposal, stream_id);
    let (network, _receiver) = tokio::sync::mpsc::channel(4);
    let mut proposed = None;
    for (index, part) in parts.into_iter().enumerate() {
        let (reply, response) = tokio::sync::oneshot::channel();
        actor
            .hosts
            .get_mut(&domain)
            .unwrap()
            .abci
            .handle_app_msg(
                AppMsg::ReceivedProposalPart {
                    from: peer,
                    published_by: Some(peer),
                    part,
                    reply,
                },
                &network,
            )
            .await
            .expect("handle proposal part");
        let result = response.await.expect("proposal callback reply");
        if index < 2 {
            assert!(result.is_none(), "proposal is incomplete until its Last part");
        } else {
            proposed = result;
        }
    }
    proposed
}

fn codec_round_trip<T>(value: &T) -> T
where
    CoordinationJsonCodec: Codec<T, Error = ChainPayloadError>,
{
    let codec = CoordinationJsonCodec::new();
    let encoded = codec.encode(value).expect("encode JSON");
    codec.decode(encoded).expect("decode JSON")
}

#[tokio::test]
async fn codec_round_trips_signed_consensus_and_rejects_vote_extensions() {
    let secret = iroh::SecretKey::from_bytes(&[30; 32]);
    let address = PublicKey(*secret.public().as_bytes());
    let signer = CoordinationSigner::new(secret, DOMAIN);
    let value = codec_value();
    let vote = ConsensusVote {
        height: Height(9),
        round: 3,
        value: NilOrVal::Val(value.id()),
        kind: ConsensusVoteKind::Prevote,
        address,
        extension: None,
    };
    let signed_vote = Signer::sign_vote(&signer, vote).await.expect("sign vote");
    let message = SignedConsensusMsg::Vote(signed_vote.clone());
    match codec_round_trip(&message) {
        SignedConsensusMsg::Vote(decoded) => {
            assert_eq!(decoded.message, signed_vote.message);
            assert!(decoded.message.extension.is_none());
            assert_eq!(decoded.signature, signed_vote.signature);
            assert_eq!(decoded.message.address, address);
            assert_eq!(decoded.message.round, 3);
        }
        other => panic!("unexpected consensus message: {other:?}"),
    }
    let proposal = ConsensusProposal {
        height: Height(9),
        round: 3,
        value: value.clone(),
        pol_round: 1,
        proposer: address,
    };
    let signed_proposal = Signer::sign_proposal(&signer, proposal)
        .await
        .expect("sign proposal");
    match codec_round_trip(&SignedConsensusMsg::Proposal(signed_proposal.clone())) {
        SignedConsensusMsg::Proposal(decoded) => {
            assert_eq!(decoded.message, signed_proposal.message);
            assert_eq!(decoded.message.value, value);
            assert_eq!(decoded.message.proposer, address);
            assert_eq!(decoded.message.pol_round, 1);
            assert_eq!(decoded.signature, signed_proposal.signature);
        }
        other => panic!("unexpected consensus message: {other:?}"),
    }
    let codec = CoordinationJsonCodec::new();
    let mut extended = signed_vote.clone();
    extended.message.extension = Some(SignedMessage::new(vec![1, 2, 3], ChainSignature([8; 64])));
    assert!(matches!(
        codec.encode(&SignedConsensusMsg::Vote(extended)),
        Err(ChainPayloadError::VoteExtensionUnsupported)
    ));
    let encoded = codec.encode(&message).expect("encode vote");
    let mut json: serde_json::Value = serde_json::from_slice(&encoded).expect("vote JSON");
    json["Vote"]["message"]["extension"] = serde_json::json!({"message": [1, 2, 3]});
    let bytes = Bytes::from(serde_json::to_vec(&json).expect("encode extended vote"));
    assert!(matches!(
        <CoordinationJsonCodec as Codec<SignedConsensusMsg<CoordinationContext>>>::decode(&codec, bytes),
        Err(ChainPayloadError::VoteExtensionUnsupported)
    ));
}

#[test]
fn codec_round_trips_proposed_value_and_polka_certificate() {
    let key = PublicKey::from(signer(31).public_key());
    let value = codec_value();
    let proposed = ProposedValue::<CoordinationContext> {
        height: Height(12),
        round: Round::new(4).into(),
        valid_round: Round::new(2).into(),
        proposer: key,
        value: value.clone(),
        validity: Validity::Valid,
    };
    let decoded = codec_round_trip(&proposed);
    assert_eq!(decoded.height, Height(12));
    assert_eq!(decoded.round, proposed.round);
    assert_eq!(decoded.valid_round, proposed.valid_round);
    assert_eq!(decoded.proposer, key);
    assert_eq!(decoded.value, value);
    assert_eq!(decoded.validity, Validity::Valid);
    let polka = PolkaCertificate::<CoordinationContext> {
        height: Height(12),
        round: Round::new(2),
        value_id: value.id(),
        polka_signatures: vec![PolkaSignature::new(key, ChainSignature([31; 64]))],
    };
    let decoded = codec_round_trip(&polka);
    assert_eq!(decoded.height, polka.height);
    assert_eq!(decoded.round, polka.round);
    assert_eq!(decoded.value_id, polka.value_id);
    assert_eq!(decoded.polka_signatures, polka.polka_signatures);
}

#[test]
fn codec_round_trips_sync_status_request_and_response_with_extensions() {
    let owner = signer(32);
    let key = PublicKey::from(owner.public_key());
    let peer = peer_id(&owner);
    let sync_status = SyncStatus::<CoordinationContext> {
        peer_id: peer,
        tip_height: Height(18),
        history_min_height: Height(4),
    };
    assert_eq!(codec_round_trip(&sync_status), sync_status);
    let network_status = NetworkStatus::<CoordinationContext> {
        tip_height: Height(18),
        history_min_height: Height(4),
    };
    let recovered = codec_round_trip(&network_status);
    assert_eq!(recovered.tip_height, Height(18));
    assert_eq!(recovered.history_min_height, Height(4));
    let request = Request::<CoordinationContext>::ValueRequest(ValueRequest::new(Height(4)..=Height(7)));
    assert_eq!(codec_round_trip(&request), request);

    let value = codec_value();
    let payload = Bytes::from(serde_json::to_vec(&value).expect("encode application value"));
    let extension = SignedMessage::new(vec![4, 5, 6], ChainSignature([33; 64]));
    let certificate = ExtendedCommitCertificate::<CoordinationContext> {
        height: Height(4),
        round: Round::new(2),
        value_id: value.id(),
        commit_signatures: vec![ExtendedCommitSignature::new(
            key,
            ChainSignature([34; 64]),
            Some(extension.clone()),
        )],
    };
    let response = Response::<CoordinationContext>::ValueResponse(ValueResponse::new(
        Height(4),
        vec![RawDecidedValue::new(payload.clone(), certificate.clone())],
    ));
    let codec = CoordinationJsonCodec::new();
    let encoded = codec.encode(&response).expect("encode sync response");
    assert_eq!(codec.encoded_len(&response).expect("encoded length"), encoded.len());
    let decoded: Response<CoordinationContext> = codec.decode(encoded).expect("decode sync response");
    let Response::ValueResponse(decoded) = decoded;
    assert_eq!(decoded.start_height, Height(4));
    assert_eq!(decoded.values.len(), 1);
    assert_eq!(decoded.values[0].value_bytes, payload);
    let recovered = &decoded.values[0].certificate;
    assert_eq!(recovered.height, certificate.height);
    assert_eq!(recovered.round, certificate.round);
    assert_eq!(recovered.value_id, certificate.value_id);
    assert_eq!(recovered.commit_signatures.len(), 1);
    assert_eq!(recovered.commit_signatures[0].address, key);
    assert_eq!(recovered.commit_signatures[0].signature, ChainSignature([34; 64]));
    let recovered_extension = recovered.commit_signatures[0]
        .extension
        .as_ref()
        .expect("preserved extension");
    assert_eq!(recovered_extension.message, extension.message);
    assert_eq!(recovered_extension.signature, extension.signature);
}

#[test]
fn codec_rejects_malformed_truncated_and_trailing_json() {
    fn reject<T>()
    where
        CoordinationJsonCodec: Codec<T, Error = ChainPayloadError>,
    {
        let codec = CoordinationJsonCodec::new();
        for input in ["{", "not-json", "{} {}"] {
            assert!(
                <CoordinationJsonCodec as Codec<T>>::decode(&codec, Bytes::copy_from_slice(input.as_bytes())).is_err()
            );
        }
    }
    reject::<SignedConsensusMsg<CoordinationContext>>();
    reject::<ProposedValue<CoordinationContext>>();
    reject::<PolkaCertificate<CoordinationContext>>();
    reject::<SyncStatus<CoordinationContext>>();
    reject::<Request<CoordinationContext>>();
    reject::<Response<CoordinationContext>>();
}

#[tokio::test]
async fn genesis_rejects_invalid_and_duplicate_requests() {
    let dir = tempfile::tempdir().expect("temporary configuration directory");
    let mut actor = new_actor(dir.path()).await;
    let first = PublicKey::from(signer(20).public_key());
    let second = PublicKey::from(signer(21).public_key());
    for validators in [vec![], vec![(first, 1), (first, 2)]] {
        assert!(matches!(
            actor
                .handle_message(CoordinationRequestPayload::Genesis {
                    domain: DOMAIN,
                    genesis: test_genesis(DOMAIN, validators)
                })
                .await,
            Err(CoordinationError::InvalidValidatorSet)
        ));
    }
    assert!(matches!(
        actor
            .handle_message(CoordinationRequestPayload::Genesis {
                domain: DOMAIN,
                genesis: test_genesis(DOMAIN, vec![(first, 0)]),
            })
            .await,
        Err(CoordinationError::ZeroVotingPower)
    ));
    assert!(matches!(
        actor
            .handle_message(CoordinationRequestPayload::GetChain { domain: DOMAIN })
            .await,
        Err(CoordinationError::ChainNotHosted { domain }) if domain == DOMAIN
    ));
    let chain = match actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis: test_genesis(DOMAIN, vec![(first, 2), (second, 5)]),
        })
        .await
        .expect("create genesis")
    {
        CoordinationResponse::Chain { record } => record,
        other => panic!("unexpected genesis response: {other:?}"),
    };
    assert_eq!(chain.height, Height(0));
    let (network, _receiver) = tokio::sync::mpsc::channel(4);
    let (reply, ready) = tokio::sync::oneshot::channel();
    actor
        .hosts
        .get_mut(&DOMAIN)
        .unwrap()
        .abci
        .handle_app_msg(AppMsg::ConsensusReady { reply }, &network)
        .await
        .expect("read roster");
    let (height, params) = ready.await.expect("ready response");
    assert_eq!(height, Height(1));
    assert_eq!(
        params
            .validator_set
            .get_by_address(&first)
            .expect("first validator")
            .voting_power,
        2
    );
    assert_eq!(
        params
            .validator_set
            .get_by_address(&second)
            .expect("second validator")
            .voting_power,
        5
    );
    assert!(matches!(
        actor
            .handle_message(CoordinationRequestPayload::Genesis {
                domain: DOMAIN,
                genesis: test_genesis(DOMAIN, vec![(second, 1)]),
            })
            .await,
        Err(CoordinationError::GenesisConflict { .. })
    ));
    assert!(
        matches!(actor.handle_message(CoordinationRequestPayload::GetChain { domain: DOMAIN }).await,
        Ok(CoordinationResponse::Chain { record }) if record == chain)
    );
}

#[tokio::test]
async fn unsupported_genesis_is_not_persisted() {
    let dir = tempfile::tempdir().unwrap();
    let mut actor = new_actor(dir.path()).await;
    let key = PublicKey::from(signer(20).public_key());
    let mut genesis = test_genesis(DOMAIN, vec![(key, 1)]);
    genesis.body.rules_version += 1;
    assert!(matches!(
        actor
            .handle_message(CoordinationRequestPayload::Genesis {
                domain: DOMAIN,
                genesis
            })
            .await,
        Err(CoordinationError::UnsupportedRulesVersion { found: 2 })
    ));
    drop(actor);
    let store = super::super::persistence::CoordinationStore::open(dir.path())
        .await
        .unwrap();
    assert!(store.list_domains().await.unwrap().is_empty());
}

#[tokio::test]
async fn genesis_admission_and_decision_survive_reconstruction() {
    let dir = tempfile::tempdir().unwrap();
    let mut actor = new_slot_actor(dir.path()).await;
    let owner = signer(22);
    let key = PublicKey::from(owner.public_key());
    actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis: test_genesis(DOMAIN, vec![(key, 3)]),
        })
        .await
        .unwrap();
    let payload = application_payload(23, &owner, DOMAIN);
    let id = actor
        .hosts
        .get_mut(&DOMAIN)
        .unwrap()
        .abci
        .submit(payload.clone())
        .await
        .unwrap();
    drop(actor);
    let mut actor = new_slot_actor(dir.path()).await;
    assert_eq!(actor.hosts[&DOMAIN].abci.state.pending[0].0, id);
    assert_eq!(actor.hosts[&DOMAIN].abci.state.pending[0].1.payload, payload);
    assert_eq!(
        actor.hosts[&DOMAIN].abci.state.committed.application,
        serde_json::json!({"value": 0})
    );
    let (network, _receiver) = tokio::sync::mpsc::channel(4);
    let (reply, proposed) = tokio::sync::oneshot::channel();
    actor
        .hosts
        .get_mut(&DOMAIN)
        .unwrap()
        .abci
        .handle_app_msg(
            AppMsg::GetValue {
                height: Height(1),
                round: Round::new(0),
                timeout: std::time::Duration::ZERO,
                reply,
            },
            &network,
        )
        .await
        .unwrap();
    let value = proposed.await.unwrap().value;
    let cert = certificate(22, DOMAIN, &value).await;
    let (reply, decided) = tokio::sync::oneshot::channel();
    actor
        .hosts
        .get_mut(&DOMAIN)
        .unwrap()
        .abci
        .handle_app_msg(
            AppMsg::Decided {
                certificate: cert.clone(),
                extensions: VoteExtensions::default(),
                reply,
            },
            &network,
        )
        .await
        .unwrap();
    decided.await.unwrap();
    assert_eq!(actor.hosts[&DOMAIN].abci.state.committed.height, Height(1));
    drop(actor);
    let actor = new_slot_actor(dir.path()).await;
    let abci = &actor.hosts[&DOMAIN].abci;
    assert_eq!(abci.state.committed.height, Height(1));
    assert!(abci.state.pending.is_empty());
    assert_eq!(
        abci.app.query(&abci.state.committed.application, "value"),
        Some(serde_json::json!(23))
    );
    assert_eq!(abci.state.committed_values[&1].certificate.value_id, cert.value_id);
    assert_eq!(
        abci.state.committed_values[&1].value_bytes.as_ref(),
        serde_json::to_vec(&value).unwrap().as_slice()
    );
}

#[tokio::test]
async fn chain_operations_fail_closed_until_the_host_activates_its_domain() {
    let dir = tempfile::tempdir().unwrap();
    let mut actor = new_actor(dir.path()).await;
    assert!(
        matches!(actor.handle_message(CoordinationRequestPayload::GetChain { domain: DOMAIN }).await, Err(CoordinationError::ChainNotHosted { domain }) if domain == DOMAIN)
    );
    let key = PublicKey::from(signer(1).public_key());
    actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis: test_genesis(DOMAIN, vec![(key, 1)]),
        })
        .await
        .unwrap();
    assert!(
        matches!(actor.handle_message(CoordinationRequestPayload::GetChain { domain: DOMAIN }).await, Ok(CoordinationResponse::Chain { record }) if record.domain == DOMAIN && record.height == Height(0))
    );
}

#[tokio::test]
async fn admission_returns_only_pending_before_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut actor = new_actor(dir.path()).await;
    let owner = signer(3);
    let key = PublicKey::from(owner.public_key());
    actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis: test_genesis(DOMAIN, vec![(key, 1)]),
        })
        .await
        .unwrap();
    let abci = &mut actor.hosts.get_mut(&DOMAIN).unwrap().abci;
    let id = abci
        .submit(application_payload(4, &owner, DOMAIN))
        .await
        .unwrap();
    assert_eq!(abci.state.pending[0].0, id);
    assert_eq!(
        abci.app.query(&abci.state.committed.application, "value"),
        Some(serde_json::json!(0))
    );
}

#[tokio::test]
async fn invalid_signatures_are_rejected_before_admission() {
    let dir = tempfile::tempdir().unwrap();
    let mut actor = new_actor(dir.path()).await;
    let owner = signer(5);
    let key = PublicKey::from(owner.public_key());
    actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis: test_genesis(DOMAIN, vec![(key, 1)]),
        })
        .await
        .unwrap();
    let payload = application_payload(7, &owner, DomainId::from_bytes([6; 32]));
    let abci = &mut actor.hosts.get_mut(&DOMAIN).unwrap().abci;
    assert!(matches!(
        abci.submit(payload).await,
        Err(CoordinationError::SignatureInvalid)
    ));
    assert!(abci.state.pending.is_empty());
}

#[test]
fn duplicate_events_are_applied_once_by_the_neutral_app() {
    use super::super::application::{NeutralEventSets, PayloadOutcome};
    let app = SlotApp;
    let payload = application_payload(7, &signer(41), DOMAIN);
    let id = app.payload_event_id(&payload).unwrap();
    let applied = std::collections::HashSet::new();
    let rejected = std::collections::BTreeMap::new();
    let sets = NeutralEventSets {
        applied: &applied,
        rejected: &rejected,
    };
    let (candidate, outcomes) = app
        .begin_commit(
            DOMAIN,
            Height(1),
            &app.genesis_state(),
            &[(id, payload.clone()), (id, payload)],
            &sets,
        )
        .unwrap();
    assert_eq!(outcomes, vec![(id, PayloadOutcome::Applied)]);
    assert_eq!(app.query(candidate.extension(), "value"), Some(serde_json::json!(7)));
}

#[tokio::test]
async fn duplicate_admission_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let mut actor = new_actor(dir.path()).await;
    let owner = signer(8);
    let key = PublicKey::from(owner.public_key());
    actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis: test_genesis(DOMAIN, vec![(key, 1)]),
        })
        .await
        .unwrap();
    let payload = application_payload(9, &owner, DOMAIN);
    let abci = &mut actor.hosts.get_mut(&DOMAIN).unwrap().abci;
    let first = abci.submit(payload.clone()).await.unwrap();
    assert_eq!(first, abci.submit(payload).await.unwrap());
    assert_eq!(abci.state.pending.len(), 1);
    assert!(matches!(
        actor
            .handle_message(CoordinationRequestPayload::StopServer { domain: DOMAIN })
            .await,
        Ok(CoordinationResponse::ServerStopped)
    ));
    assert!(actor.hosts[&DOMAIN].running.is_none());
}

#[tokio::test]
async fn starting_without_a_chain_is_rejected() {
    let dir = tempfile::tempdir().expect("temporary configuration directory");
    let mut actor = new_actor(dir.path()).await;
    assert!(
        matches!(actor.handle_message(CoordinationRequestPayload::StartServer { domain: DOMAIN }).await,
        Err(CoordinationError::ChainNotHosted { domain }) if domain == DOMAIN)
    );
}

#[tokio::test]
async fn app_channel_callbacks_propose_decide_and_finalize_signed_records() {
    let dir = tempfile::tempdir().unwrap();
    let mut actor = new_actor(dir.path()).await;
    let owner = signer(10);
    let key = PublicKey::from(owner.public_key());
    actor
        .handle_message(CoordinationRequestPayload::Genesis {
            domain: DOMAIN,
            genesis: test_genesis(DOMAIN, vec![(key, 1)]),
        })
        .await
        .unwrap();
    actor
        .hosts
        .get_mut(&DOMAIN)
        .unwrap()
        .abci
        .submit(application_payload(11, &owner, DOMAIN))
        .await
        .unwrap();
    let (network, _receiver) = tokio::sync::mpsc::channel(4);
    let (reply, proposed) = tokio::sync::oneshot::channel();
    actor
        .hosts
        .get_mut(&DOMAIN)
        .unwrap()
        .abci
        .handle_app_msg(
            AppMsg::GetValue {
                height: Height(1),
                round: Round::new(0),
                timeout: std::time::Duration::ZERO,
                reply,
            },
            &network,
        )
        .await
        .unwrap();
    let value = proposed.await.unwrap().value;
    let proposal = ConsensusProposal {
        height: Height(1),
        round: 0,
        value: value.clone(),
        pol_round: -1,
        proposer: key,
    };
    let accepted = receive_proposal_parts(
        &mut actor,
        DOMAIN,
        &proposal,
        StreamId::new(vec![1, 2, 3].into()),
        peer_id(&owner),
    )
    .await
    .unwrap();
    assert_eq!(accepted.validity, Validity::Valid);
    assert_eq!(accepted.value, value);
    let invalid = ConsensusProposal {
        height: Height(1),
        round: 0,
        value: ConsensusValue(serde_json::json!([{ "Unknown": {} }]).to_string()),
        pol_round: -1,
        proposer: key,
    };
    let verdict = receive_proposal_parts(
        &mut actor,
        DOMAIN,
        &invalid,
        StreamId::new(vec![4, 5, 6].into()),
        peer_id(&owner),
    )
    .await
    .unwrap();
    assert_eq!(verdict.validity, Validity::Invalid);
    let certificate = certificate(10, DOMAIN, &value).await;
    let (reply, decided) = tokio::sync::oneshot::channel();
    actor
        .hosts
        .get_mut(&DOMAIN)
        .unwrap()
        .abci
        .handle_app_msg(
            AppMsg::Decided {
                certificate,
                extensions: VoteExtensions::default(),
                reply,
            },
            &network,
        )
        .await
        .unwrap();
    decided.await.unwrap();
    assert_eq!(actor.hosts[&DOMAIN].abci.state.committed.height, Height(1));
    assert_eq!(
        actor.hosts[&DOMAIN].abci.state.committed.application,
        serde_json::json!({"value": 11})
    );
}

#[tokio::test]
async fn submission_status_is_domain_scoped_and_survives_restart() {
    use super::super::messages::{SubmissionRejectionReason, SubmissionStatus};
    let dir = tempfile::tempdir().unwrap();
    let mut actor = new_actor(dir.path()).await;
    let other = DomainId::from_bytes([8; 32]);
    let owner = signer(22);
    let key = PublicKey::from(owner.public_key());
    for domain in [DOMAIN, other] {
        actor
            .handle_message(CoordinationRequestPayload::Genesis {
                domain,
                genesis: test_genesis(domain, vec![(key, 1)]),
            })
            .await
            .unwrap();
    }
    let abci = &mut actor.hosts.get_mut(&DOMAIN).unwrap().abci;
    let accepted = abci
        .submit(application_payload(40, &owner, DOMAIN))
        .await
        .unwrap();
    let rejected = abci
        .submit(application_payload(-1, &owner, DOMAIN))
        .await
        .unwrap();
    assert_eq!(abci.submission_status(accepted).unwrap(), SubmissionStatus::Pending);
    assert_eq!(
        actor.hosts[&other]
            .abci
            .submission_status(accepted)
            .unwrap(),
        SubmissionStatus::Absent
    );
    let (network, _receiver) = tokio::sync::mpsc::channel(4);
    let (reply, proposed) = tokio::sync::oneshot::channel();
    actor
        .hosts
        .get_mut(&DOMAIN)
        .unwrap()
        .abci
        .handle_app_msg(
            AppMsg::GetValue {
                height: Height(1),
                round: Round::new(0),
                timeout: std::time::Duration::ZERO,
                reply,
            },
            &network,
        )
        .await
        .unwrap();
    let value = proposed.await.unwrap().value;
    let certificate = certificate(22, DOMAIN, &value).await;
    let (reply, decided) = tokio::sync::oneshot::channel();
    actor
        .hosts
        .get_mut(&DOMAIN)
        .unwrap()
        .abci
        .handle_app_msg(
            AppMsg::Decided {
                certificate,
                extensions: VoteExtensions::default(),
                reply,
            },
            &network,
        )
        .await
        .unwrap();
    decided.await.unwrap();
    drop(actor);
    let actor = new_actor(dir.path()).await;
    let abci = &actor.hosts[&DOMAIN].abci;
    assert_eq!(
        abci.submission_status(accepted).unwrap(),
        SubmissionStatus::Committed { height: Height(1) }
    );
    assert_eq!(
        abci.submission_status(rejected).unwrap(),
        SubmissionStatus::Rejected {
            reason: SubmissionRejectionReason::ConflictingAction,
            height: Height(1)
        }
    );
    assert_eq!(
        actor.hosts[&other]
            .abci
            .submission_status(accepted)
            .unwrap(),
        SubmissionStatus::Absent
    );
}
