use std::sync::Arc;

use super::super::application::{ApplicationTransaction, CoordinationApp, CoordinationAppRejection};
use super::super::signing::ChainSigner;
use super::super::transaction::test_genesis;
use super::super::types::RegisteredTransaction;
use super::*;

struct FixtureApp;

impl CoordinationApp for FixtureApp {
    fn genesis_state(&self) -> serde_json::Value {
        serde_json::json!({})
    }

    fn validate_payload(&self, _body: &serde_json::Value) -> Result<(), CoordinationAppRejection> {
        Ok(())
    }

    fn apply(
        &self,
        state: &mut serde_json::Value,
        body: &serde_json::Value,
        _height: Height,
    ) -> Result<(), CoordinationAppRejection> {
        *state = body.clone();
        Ok(())
    }

    fn query(&self, state: &serde_json::Value, key: &str) -> Option<serde_json::Value> {
        state.get(key).cloned()
    }
}

async fn open(path: &std::path::Path) -> CoordinationApplication {
    let store = Arc::new(CoordinationStore::open(path).await.unwrap());
    let app: Arc<dyn CoordinationApp> = Arc::new(FixtureApp);
    let domains = store.list_domains().await.unwrap();
    let mut host = CoordinationApplication::with_store(store.clone(), app.clone(), None);
    if let Some(domain) = domains.first() {
        let recovery = store.load(*domain).await.unwrap().unwrap();
        host.state = CoordinationApplication::restore_startup(recovery, app.as_ref()).unwrap();
    }
    host
}

#[tokio::test]
async fn explicitly_legacy_state_is_readable_but_cannot_accept_work() {
    let directory = tempfile::tempdir().unwrap();
    let signer = ChainSigner::new(iroh::SecretKey::from_bytes(&[13; 32]));
    let key: PublicKey = signer.public_key().into();
    let domain = DomainId::from_bytes([1; 32]);
    let mut app = open(directory.path()).await;
    app.create_genesis(test_genesis(domain, vec![(key, 1)]))
        .await
        .unwrap();
    app.state.genesis = None;
    app.state.legacy = true;
    app.save_state(&app.state).await.unwrap();
    drop(app);

    let mut app = open(directory.path()).await;
    assert_eq!(app.state.domain, Some(domain));
    assert_eq!(app.state.committed.height, Height(0));
    assert!(
        matches!(app.active_chain_consensus_params(), Err(CoordinationError::LegacyChainReadOnly { domain: d }) if d == domain)
    );
    let body = ApplicationTransaction {
        body: serde_json::json!(1),
    };
    let mut preimage = ApplicationTransaction::PURPOSE.as_bytes().to_vec();
    preimage.extend_from_slice(domain.as_bytes());
    serde_json::to_writer(&mut preimage, &body).unwrap();
    let record = SignedBody {
        body,
        signer: key,
        sig: signer.sign(&preimage).0,
    };
    assert!(matches!(app.submit(serde_json::json!({ "Application": record })).await,
        Err(CoordinationError::LegacyChainReadOnly { domain: d }) if d == domain));
    assert!(matches!(app.create_genesis(test_genesis(domain, vec![(key, 1)])).await,
        Err(CoordinationError::LegacyChainReadOnly { domain: d }) if d == domain));
}
