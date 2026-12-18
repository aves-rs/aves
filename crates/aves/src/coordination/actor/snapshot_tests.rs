use arc_malachitebft_core_types::{
    CommitCertificate, ExtendedCommitCertificate, NilOrVal, Round, Value as _, VoteExtensions,
};
use arc_malachitebft_signing::Signer;

use super::super::application::{ApplicationTransaction, CoordinationAppRejection};
use super::super::signing::{ChainSigner, CoordinationSigner};
use super::super::transaction::test_genesis;
use super::super::types::{ConsensusVote, ConsensusVoteKind, RegisteredTransaction, SignedBody};
use super::*;

struct FixtureApp;

impl CoordinationApp for FixtureApp {
    fn genesis_state(&self) -> serde_json::Value {
        serde_json::json!({"value": 0})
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
        _: Height,
    ) -> Result<(), CoordinationAppRejection> {
        self.validate_payload(body)?;
        state["value"] = body.clone();
        Ok(())
    }
    fn query(&self, state: &serde_json::Value, key: &str) -> Option<serde_json::Value> {
        state.get(key).cloned()
    }
}

async fn application(path: &std::path::Path) -> CoordinationApplication {
    let store = CoordinationStore::open(path).await.unwrap();
    let domains = store.list_domains().await.unwrap();
    let recovery = match domains.first() {
        Some(domain) => store.load(*domain).await.unwrap(),
        None => None,
    };
    let mut application =
        CoordinationApplication::with_store(std::sync::Arc::new(store), std::sync::Arc::new(FixtureApp), None);
    if let Some(recovery) = recovery {
        application.state = CoordinationApplication::restore_startup(recovery, application.app.as_ref()).unwrap();
    }
    application
}

#[tokio::test]
async fn genesis_snapshot_adopts_restarts_and_is_idempotent() {
    let source_dir = tempfile::tempdir().unwrap();
    let target_dir = tempfile::tempdir().unwrap();
    let mut source = application(source_dir.path()).await;
    let key = iroh::SecretKey::from_bytes(&[42; 32]);
    let roster = vec![(PublicKey(*key.public().as_bytes()), 7)];
    let chain = source
        .create_genesis(test_genesis(DomainId::from_bytes([1; 32]), roster.clone()))
        .await
        .unwrap();
    let snapshot = source.export_snapshot(None).unwrap();
    assert_eq!(snapshot.domain, chain.domain);
    assert_eq!(snapshot.height, Height(0));
    assert!(snapshot.decided.is_empty());
    let mut changed = snapshot.clone();
    changed.domain = DomainId::from_bytes([3; 32]);
    assert_ne!(CoordinationApplication::snapshot_hash(&changed).unwrap(), snapshot.hash);
    changed = snapshot.clone();
    changed.height = Height(1);
    assert_ne!(CoordinationApplication::snapshot_hash(&changed).unwrap(), snapshot.hash);
    changed = snapshot.clone();
    changed.application_json.push(' ');
    assert_ne!(CoordinationApplication::snapshot_hash(&changed).unwrap(), snapshot.hash);
    let mut target = application(target_dir.path()).await;
    assert_eq!(
        target
            .adopt_snapshot(snapshot.clone(), snapshot.hash)
            .await
            .unwrap(),
        chain
    );
    assert_eq!(
        target
            .adopt_snapshot(snapshot.clone(), snapshot.hash)
            .await
            .unwrap(),
        chain
    );
    drop(target);
    let restored = application(target_dir.path()).await;
    assert_eq!(restored.export_snapshot(None).unwrap(), snapshot);
    assert_eq!(restored.state.genesis_validators, Some(roster));
}

#[tokio::test]
async fn corrupt_or_wrong_anchor_does_not_initialize_host() {
    let source_dir = tempfile::tempdir().unwrap();
    let target_dir = tempfile::tempdir().unwrap();
    let mut source = application(source_dir.path()).await;
    let key = iroh::SecretKey::from_bytes(&[43; 32]);
    source
        .create_genesis(test_genesis(
            DomainId::from_bytes([1; 32]),
            vec![(PublicKey(*key.public().as_bytes()), 1)],
        ))
        .await
        .unwrap();
    let snapshot = source.export_snapshot(None).unwrap();
    let mut target = application(target_dir.path()).await;
    assert!(
        target
            .adopt_snapshot(snapshot.clone(), RecordHash([1; 32]))
            .await
            .is_err()
    );
    let mut corrupt = snapshot.clone();
    corrupt.height = Height(1);
    assert!(target.adopt_snapshot(corrupt, snapshot.hash).await.is_err());
    assert!(target.state.domain.is_none());
    target
        .adopt_snapshot(snapshot.clone(), snapshot.hash)
        .await
        .unwrap();
    let other_dir = tempfile::tempdir().unwrap();
    let mut other = application(other_dir.path()).await;
    other
        .create_genesis(test_genesis(
            DomainId::from_bytes([2; 32]),
            vec![(PublicKey(*key.public().as_bytes()), 1)],
        ))
        .await
        .unwrap();
    let different = other.export_snapshot(None).unwrap();
    assert!(matches!(
        target
            .adopt_snapshot(different.clone(), different.hash)
            .await,
        Err(CoordinationError::SnapshotHostNotEmpty)
    ));
    assert_eq!(target.export_snapshot(None).unwrap(), snapshot);
}

#[tokio::test]
async fn decided_snapshot_preserves_history_across_restart() {
    let source_dir = tempfile::tempdir().unwrap();
    let target_dir = tempfile::tempdir().unwrap();
    let mut source = application(source_dir.path()).await;
    let key = iroh::SecretKey::from_bytes(&[44; 32]);
    let address = PublicKey(*key.public().as_bytes());
    let chain = source
        .create_genesis(test_genesis(DomainId::from_bytes([1; 32]), vec![(address, 3)]))
        .await
        .unwrap();
    let value = ConsensusValue("[]".to_owned());
    let vote = ConsensusVote {
        height: Height(1),
        round: 0,
        value: NilOrVal::Val(value.id()),
        kind: ConsensusVoteKind::Precommit,
        address,
        extension: None,
    };
    let signed = CoordinationSigner::new(key, chain.domain)
        .sign_vote(vote)
        .await
        .unwrap();
    let certificate = CommitCertificate::new(Height(1), Round::new(0), value.id(), vec![signed]);
    let extended =
        ExtendedCommitCertificate::from_commit_certificate_and_extensions(certificate, VoteExtensions::default());
    let raw = RawDecidedValue::new(serde_json::to_vec(&value).unwrap().into(), extended);
    source.state.committed.height = Height(1);
    source.state.committed_values.insert(1, raw);
    let snapshot = source.export_snapshot(None).unwrap();
    let mut changed = snapshot.clone();
    changed.decided[0].height = Height(2);
    assert_ne!(CoordinationApplication::snapshot_hash(&changed).unwrap(), snapshot.hash);
    changed = snapshot.clone();
    changed.decided[0].value_bytes.push(0);
    assert_ne!(CoordinationApplication::snapshot_hash(&changed).unwrap(), snapshot.hash);
    source
        .state
        .committed
        .roster_history
        .insert(1, vec![(PublicKey([77; 32]), 3)]);
    let wrong_roster = source.export_snapshot(None).unwrap();
    let wrong_dir = tempfile::tempdir().unwrap();
    let mut wrong_target = application(wrong_dir.path()).await;
    assert!(
        wrong_target
            .adopt_snapshot(wrong_roster.clone(), wrong_roster.hash)
            .await
            .is_err()
    );
    assert!(wrong_target.state.domain.is_none());
    let mut target = application(target_dir.path()).await;
    target
        .adopt_snapshot(snapshot.clone(), snapshot.hash)
        .await
        .unwrap();
    drop(target);
    let restored = application(target_dir.path()).await;
    assert_eq!(restored.export_snapshot(None).unwrap(), snapshot);
    let mut missing = snapshot.clone();
    missing.decided.clear();
    missing.hash = CoordinationApplication::snapshot_hash(&missing).unwrap();
    let empty_dir = tempfile::tempdir().unwrap();
    let mut empty = application(empty_dir.path()).await;
    assert!(
        empty
            .adopt_snapshot(missing.clone(), missing.hash)
            .await
            .is_err()
    );
    assert!(empty.state.domain.is_none());
}

#[tokio::test]
async fn join_pin_normalization_and_snapshot_admission() {
    let source_dir = tempfile::tempdir().unwrap();
    let target_dir = tempfile::tempdir().unwrap();
    let mut source = application(source_dir.path()).await;
    let key = iroh::SecretKey::from_bytes(&[47; 32]);
    let address = PublicKey(*key.public().as_bytes());
    let domain = DomainId::from_bytes([1; 32]);
    let descriptor = test_genesis(domain, vec![(address, 1)]);
    source.create_genesis(descriptor.clone()).await.unwrap();
    let snapshot = source.export_snapshot(None).unwrap();
    let mut target = application(target_dir.path()).await;
    target
        .join_chain(descriptor.clone(), Some(snapshot.hash), vec![address])
        .await
        .unwrap();
    target.state.restream_nonce = 42;
    let low = CoordinationEventId::from_bytes([1; 32]);
    let high = CoordinationEventId::from_bytes([2; 32]);
    target.state.committed.applied_events.extend([high, low]);
    let normalized: serde_json::Value =
        serde_json::from_str(&target.export_snapshot(None).unwrap().application_json).unwrap();
    assert_eq!(normalized["restream_nonce"], 0);
    assert!(normalized["genesis"].get("joined").is_none());
    assert!(
        normalized["genesis"]
            .get("expected_snapshot_hash")
            .is_none()
    );
    assert!(normalized["genesis"].get("participants").is_none());
    assert_eq!(
        normalized["committed"]["applied_events"],
        serde_json::json!([low, high])
    );
    target.state.committed.applied_events.clear();
    target.state.restream_nonce = 0;
    assert!(
        target
            .adopt_snapshot(snapshot.clone(), RecordHash([3; 32]))
            .await
            .is_err()
    );
    let different_dir = tempfile::tempdir().unwrap();
    let mut other = application(different_dir.path()).await;
    other
        .create_genesis(test_genesis(domain, vec![(address, 2)]))
        .await
        .unwrap();
    let different_snapshot = other.export_snapshot(None).unwrap();
    assert!(
        target
            .adopt_snapshot(different_snapshot.clone(), different_snapshot.hash)
            .await
            .is_err()
    );
    let unpinned_dir = tempfile::tempdir().unwrap();
    let mut unpinned = application(unpinned_dir.path()).await;
    unpinned.join_chain(descriptor, None, vec![]).await.unwrap();
    assert!(
        unpinned
            .adopt_snapshot(different_snapshot.clone(), different_snapshot.hash)
            .await
            .is_err()
    );
    target
        .adopt_snapshot(snapshot.clone(), snapshot.hash)
        .await
        .unwrap();
    let genesis = target.state.genesis.as_ref().unwrap();
    assert!(genesis.joined);
    assert_eq!(genesis.expected_snapshot_hash, None);
    assert_eq!(genesis.participants, vec![address]);
}

#[tokio::test]
async fn snapshot_rejects_unsupported_rules_and_invalid_genesis() {
    use super::super::serialization::canonical_json;
    use super::super::types::{GenesisDescriptor, GenesisFingerprint};
    use sha2::{Digest, Sha256};

    let source_dir = tempfile::tempdir().unwrap();
    let mut source = application(source_dir.path()).await;
    let key = iroh::SecretKey::from_bytes(&[48; 32]);
    let address = PublicKey(*key.public().as_bytes());
    source
        .create_genesis(test_genesis(DomainId::from_bytes([1; 32]), vec![(address, 1)]))
        .await
        .unwrap();
    let valid = source.export_snapshot(None).unwrap();
    let genesis = source.state.genesis.as_mut().unwrap();
    genesis.descriptor.body.rules_version = 999;
    let signer = ChainSigner::new(iroh::SecretKey::from_bytes(&[42; 32]));
    let mut preimage = GenesisDescriptor::PURPOSE.as_bytes().to_vec();
    preimage.extend_from_slice(genesis.descriptor.body.domain.as_bytes());
    serde_json::to_writer(&mut preimage, &genesis.descriptor.body).unwrap();
    genesis.descriptor.sig = signer.sign(&preimage).0;
    genesis.fingerprint = GenesisFingerprint(Sha256::digest(canonical_json(&genesis.descriptor).unwrap()).into());
    let mut snapshot = source.export_snapshot(None).unwrap();
    let target_dir = tempfile::tempdir().unwrap();
    let mut target = application(target_dir.path()).await;
    assert!(matches!(
        target.adopt_snapshot(snapshot.clone(), snapshot.hash).await,
        Err(CoordinationError::UnsupportedRulesVersion { found: 999 })
    ));
    let mut json: serde_json::Value = serde_json::from_str(&valid.application_json).unwrap();
    json["genesis_validators"] = serde_json::json!([]);
    snapshot = valid;
    snapshot.application_json = serde_json::to_string(&json).unwrap();
    snapshot.hash = CoordinationApplication::snapshot_hash(&snapshot).unwrap();
    assert!(
        target
            .adopt_snapshot(snapshot.clone(), snapshot.hash)
            .await
            .is_err()
    );
    assert!(target.state.domain.is_none());
}

#[tokio::test]
async fn snapshot_identity_ignores_valid_certificate_variation() {
    let source_dir = tempfile::tempdir().unwrap();
    let target_dir = tempfile::tempdir().unwrap();
    let mut source = application(source_dir.path()).await;
    let keys: Vec<_> = (50..54)
        .map(|seed| iroh::SecretKey::from_bytes(&[seed; 32]))
        .collect();
    let roster = keys
        .iter()
        .map(|key| (PublicKey(*key.public().as_bytes()), 1))
        .collect();
    let domain = source
        .create_genesis(test_genesis(DomainId::from_bytes([1; 32]), roster))
        .await
        .unwrap()
        .domain;
    let value = ConsensusValue("[]".to_owned());
    let mut votes = Vec::new();
    for key in &keys {
        let address = PublicKey(*key.public().as_bytes());
        let vote = ConsensusVote {
            height: Height(1),
            round: 0,
            value: NilOrVal::Val(value.id()),
            kind: ConsensusVoteKind::Precommit,
            address,
            extension: None,
        };
        votes.push(
            CoordinationSigner::new(key.clone(), domain)
                .sign_vote(vote)
                .await
                .unwrap(),
        );
    }
    let raw = |votes| {
        let certificate = CommitCertificate::new(Height(1), Round::new(0), value.id(), votes);
        let extended =
            ExtendedCommitCertificate::from_commit_certificate_and_extensions(certificate, VoteExtensions::default());
        RawDecidedValue::new(serde_json::to_vec(&value).unwrap().into(), extended)
    };
    source.state.committed.height = Height(1);
    source
        .state
        .committed_values
        .insert(1, raw(votes[..3].to_vec()));
    let first = source.export_snapshot(None).unwrap();
    source.state.committed_values.insert(1, raw(votes));
    let second = source.export_snapshot(None).unwrap();
    assert_ne!(first.decided[0].certificate_json, second.decided[0].certificate_json);
    assert_eq!(first.hash, second.hash);

    let second_dir = tempfile::tempdir().unwrap();
    let mut second_target = application(second_dir.path()).await;
    second_target
        .adopt_snapshot(second.clone(), first.hash)
        .await
        .unwrap();
    let mut target = application(target_dir.path()).await;
    target
        .adopt_snapshot(first.clone(), first.hash)
        .await
        .unwrap();
    let signer = ChainSigner::new(keys[0].clone());
    let address = PublicKey::from(signer.public_key());
    let body = ApplicationTransaction {
        body: serde_json::json!(55),
    };
    let mut preimage = ApplicationTransaction::PURPOSE.as_bytes().to_vec();
    preimage.extend_from_slice(domain.as_bytes());
    serde_json::to_writer(&mut preimage, &body).unwrap();
    target
        .submit(serde_json::json!({"Application": SignedBody {
            body,
            signer: address,
            sig: signer.sign(&preimage).0,
        }}))
        .await
        .unwrap();
    let before = target.export_snapshot(None).unwrap();
    let pending = target.state.pending.len();
    target
        .adopt_snapshot(second.clone(), first.hash)
        .await
        .unwrap();
    assert_eq!(target.state.pending.len(), pending);
    assert_eq!(target.export_snapshot(None).unwrap(), before);

    let mut forged = second.clone();
    forged.decided[0].certificate_json = "{}".to_owned();
    assert!(target.adopt_snapshot(forged, first.hash).await.is_err());
    let mut altered = second.clone();
    altered.decided[0].value_bytes.push(0);
    assert!(target.adopt_snapshot(altered, first.hash).await.is_err());
    let mut altered = second;
    altered.application_json.push(' ');
    assert!(target.adopt_snapshot(altered, first.hash).await.is_err());
    assert_eq!(target.state.pending.len(), pending);
    assert_eq!(target.export_snapshot(None).unwrap(), before);
}

#[tokio::test]
async fn retired_export_preserves_active_and_retained_transient_rows() {
    let directory = tempfile::tempdir().unwrap();
    let mut app = application(directory.path()).await;
    let key = iroh::SecretKey::from_bytes(&[45; 32]);
    let signer = ChainSigner::new(key);
    let address = PublicKey::from(signer.public_key());
    let predecessor = app
        .create_genesis(test_genesis(DomainId::from_bytes([1; 32]), vec![(address, 1)]))
        .await
        .unwrap()
        .domain;
    let body = ApplicationTransaction {
        body: serde_json::json!(2),
    };
    let mut preimage = ApplicationTransaction::PURPOSE.as_bytes().to_vec();
    preimage.extend_from_slice(predecessor.as_bytes());
    serde_json::to_writer(&mut preimage, &body).unwrap();
    app.submit(serde_json::json!({"Application": SignedBody {
        body,
        signer: address,
        sig: signer.sign(&preimage).0,
    }}))
    .await
    .unwrap();
    let value = ConsensusValue("[]".to_owned());
    let value_id = serde_json::to_vec(&value.id()).unwrap();
    app.state.proposals.insert(
        (1, value_id),
        ProposalRecovery {
            application_bytes: serde_json::to_vec(&value).unwrap(),
            metadata: None,
            parts: Vec::new(),
        },
    );
    let expected = app.export_snapshot(None).unwrap();
    let previous = CoordinationApplication::recovery_state(&app.state, app.app.as_ref(), None).unwrap();
    assert_eq!(previous.pending.len(), 1);
    assert_eq!(previous.proposals.len(), 1);
    let successor = DomainId::from_bytes([46; 32]);
    let mut next = ApplicationState::default();
    next.domain = Some(successor);
    next.genesis_validators = Some(vec![(address, 1)]);
    next.committed.application = app.app.genesis_state();
    let next_recovery = CoordinationApplication::recovery_state(&next, app.app.as_ref(), None).unwrap();
    app.store
        .save_successor(predecessor, &previous, successor, &next_recovery)
        .await
        .unwrap();
    app.state = next;
    let active_before = app.export_snapshot(None).unwrap();
    let retired = app.export_chain_snapshot(Some(predecessor)).await.unwrap();
    assert_eq!(retired, expected);
    assert_eq!(app.export_snapshot(None).unwrap(), active_before);
    assert_eq!(app.store.load_retired(predecessor).await.unwrap().unwrap(), previous);
    let json: NeutralRecovery = serde_json::from_str(&retired.application_json).unwrap();
    assert_eq!(json.restream_nonce, 0);
    assert!(retired.decided.is_empty());
    assert!(
        app.export_chain_snapshot(Some(DomainId::from_bytes([99; 32])))
            .await
            .is_err()
    );
}
