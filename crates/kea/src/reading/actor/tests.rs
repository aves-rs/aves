use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use aves::auth::Jwt;
use aves::bus::BusRpcContext;
use tempfile::{TempDir, tempdir};
use tokio::sync::{Semaphore, mpsc, oneshot};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::super::delivery_store::{Claim, DeliveryUpdate, NewDelivery};
use super::super::messages::{ReadingBroadcast, ReadingRequest, ReadingRequestPayload, ReadingResponse};
use super::super::plugins::{
    CompletionState, DevicePlugin, PairedAccount, PluginError, PluginRegistry, ReturnError, UploadError,
};
use super::super::services::{
    OriginError, OriginGate, OriginPermit, ReadingAppInput, ReadingCredentials, ReturnedDocumentSink, SinkError,
};
use super::super::staging::Staging;
use super::super::store::ReadingStore;
use super::super::types::{
    AccountState, Delivery, DeliveryFailure, DeliveryKind, DeliveryState, DeviceItem, DeviceItemKind, DeviceKey,
    Origin, ReadingAccount, ReadingAccountId, ReadingError, RemoteDocumentId, ReturnedDocument,
};
use super::Actor;

#[derive(Default)]
struct Plugin {
    uploads: Mutex<usize>,
    checks: Mutex<usize>,
    observed_settings: Mutex<Vec<(Option<String>, Option<String>)>>,
    returns: Mutex<usize>,
    lists: Mutex<usize>,
    list_result: Mutex<Option<Result<Vec<DeviceItem>, PluginError>>>,
    upload_result: Mutex<Option<Result<RemoteDocumentId, UploadError>>>,
    check_result: Mutex<Option<CompletionState>>,
    return_result: Mutex<Option<Result<Vec<u8>, ReturnError>>>,
}

#[async_trait]
impl DevicePlugin for Plugin {
    fn device(&self) -> DeviceKey {
        DeviceKey("mock".into())
    }
    async fn pair(&self, code: &str) -> Result<PairedAccount, PluginError> {
        Ok(PairedAccount {
            token: Zeroizing::new(code.into()),
            identity: code.into(),
        })
    }
    fn identity(&self, token: &str) -> Result<String, PluginError> {
        Ok(token.into())
    }
    async fn upload(&self, _: &str, _: &str, _: Vec<u8>) -> Result<RemoteDocumentId, UploadError> {
        *self.uploads.lock().unwrap() += 1;
        self.upload_result
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| Ok(RemoteDocumentId("remote".into())))
    }
    async fn list(&self, _: &str) -> Result<Vec<DeviceItem>, PluginError> {
        *self.lists.lock().unwrap() += 1;
        self.list_result
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| Ok(Vec::new()))
    }
    async fn completion(
        &self,
        _: &str,
        _: &RemoteDocumentId,
        folder: Option<&str>,
        tag: Option<&str>,
    ) -> Result<CompletionState, PluginError> {
        *self.checks.lock().unwrap() += 1;
        self.observed_settings
            .lock()
            .unwrap()
            .push((folder.map(str::to_owned), tag.map(str::to_owned)));
        Ok(self
            .check_result
            .lock()
            .unwrap()
            .unwrap_or(CompletionState::Pending))
    }
    async fn return_document(&self, _: &str, _: &RemoteDocumentId) -> Result<Vec<u8>, ReturnError> {
        *self.returns.lock().unwrap() += 1;
        self.return_result
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| Ok(b"%PDF returned".to_vec()))
    }
}

#[tokio::test]
async fn list_from_connected_account_returns_items() {
    let fixture = Fixture::new().await;
    let item = DeviceItem {
        id: RemoteDocumentId("one".into()),
        name: "One".into(),
        parent: None,
        kind: DeviceItemKind::Document,
    };
    *fixture.plugin.list_result.lock().unwrap() = Some(Ok(vec![item.clone()]));
    let (reply, receiver) = oneshot::channel();
    fixture
        .actor
        .list_from_device(fixture.account.id, reply)
        .await;
    assert!(matches!(receiver.await.unwrap(), Ok(ReadingResponse::DeviceItemsListed { items }) if items == vec![item]));
}

#[tokio::test]
async fn list_from_disconnected_account_does_not_call_plugin() {
    let fixture = Fixture::new().await;
    fixture
        .actor
        .store
        .set_account_state(fixture.account.id, AccountState::Disconnected)
        .await
        .unwrap();
    let (reply, receiver) = oneshot::channel();
    fixture
        .actor
        .list_from_device(fixture.account.id, reply)
        .await;
    assert!(matches!(
        receiver.await.unwrap(),
        Err(ReadingError::AccountDisconnected)
    ));
    assert_eq!(*fixture.plugin.lists.lock().unwrap(), 0);
}

#[tokio::test]
async fn list_plugin_failure_is_device_unavailable() {
    let fixture = Fixture::new().await;
    *fixture.plugin.list_result.lock().unwrap() = Some(Err(PluginError));
    let (reply, receiver) = oneshot::channel();
    fixture
        .actor
        .list_from_device(fixture.account.id, reply)
        .await;
    assert!(matches!(receiver.await.unwrap(), Err(ReadingError::DeviceUnavailable)));
}

#[derive(Default)]
struct Credentials {
    values: Mutex<HashMap<ReadingAccountId, Zeroizing<String>>>,
    fail_read: Mutex<bool>,
}

#[async_trait]
impl ReadingCredentials for Credentials {
    async fn read(&self, id: ReadingAccountId) -> Result<Option<Zeroizing<String>>, ReadingError> {
        if *self.fail_read.lock().unwrap() {
            return Err(ReadingError::Credentials);
        }
        Ok(self.values.lock().unwrap().get(&id).cloned())
    }
    async fn write(&self, id: ReadingAccountId, token: Zeroizing<String>) -> Result<(), ReadingError> {
        self.values.lock().unwrap().insert(id, token);
        Ok(())
    }
    async fn delete(&self, id: ReadingAccountId) -> Result<(), ReadingError> {
        self.values.lock().unwrap().remove(&id);
        Ok(())
    }
}

#[derive(Default)]
struct Sink {
    documents: Mutex<Vec<ReturnedDocument>>,
    calls: Mutex<usize>,
    fail: Mutex<bool>,
}

#[async_trait]
impl ReturnedDocumentSink for Sink {
    async fn accept(&self, _: &BusRpcContext, document: &ReturnedDocument) -> Result<String, SinkError> {
        *self.calls.lock().unwrap() += 1;
        if *self.fail.lock().unwrap() {
            return Err(SinkError);
        }
        self.documents.lock().unwrap().push(document.clone());
        Ok("document".into())
    }
}

struct Gate {
    gone: Mutex<bool>,
    fail_discard: Mutex<bool>,
    admissions: Mutex<usize>,
    discards: Mutex<usize>,
    block_next: Mutex<bool>,
    entered: Semaphore,
    release: Semaphore,
}

impl Default for Gate {
    fn default() -> Self {
        Self {
            gone: Mutex::new(false),
            fail_discard: Mutex::new(false),
            admissions: Mutex::new(0),
            discards: Mutex::new(0),
            block_next: Mutex::new(false),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        }
    }
}

#[async_trait]
impl OriginGate for Gate {
    async fn admit(&self, _: &Origin) -> Result<OriginPermit, OriginError> {
        *self.admissions.lock().unwrap() += 1;
        let block = std::mem::take(&mut *self.block_next.lock().unwrap());
        if block {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
        if *self.gone.lock().unwrap() {
            Err(OriginError::Gone)
        } else {
            Ok(Box::new(()))
        }
    }
    async fn discard(&self, _: &Origin) -> Result<(), SinkError> {
        *self.discards.lock().unwrap() += 1;
        if *self.fail_discard.lock().unwrap() {
            Err(SinkError)
        } else {
            Ok(())
        }
    }
}

struct Fixture {
    _directory: TempDir,
    actor: Actor,
    credentials: Arc<Credentials>,
    sink: Arc<Sink>,
    gate: Arc<Gate>,
    plugin: Arc<Plugin>,
    account: ReadingAccount,
    _broadcasts: mpsc::Receiver<ReadingBroadcast>,
}

impl Fixture {
    async fn new() -> Self {
        let directory = tempdir().unwrap();
        let store = ReadingStore::open(directory.path()).await.unwrap();
        let account = ReadingAccount {
            id: ReadingAccountId(Uuid::new_v4()),
            device: DeviceKey("mock".into()),
            identity: "account".into(),
            folder: Some("done".into()),
            tag: None,
            state: AccountState::Connected,
        };
        store.insert_account(&account).await.unwrap();
        let credentials = Arc::new(Credentials::default());
        credentials
            .write(account.id, Zeroizing::new("account".into()))
            .await
            .unwrap();
        let sink = Arc::new(Sink::default());
        let gate = Arc::new(Gate::default());
        let plugin = Arc::new(Plugin::default());
        let (_requests, receiver) = mpsc::channel(16);
        let (bus, _bus_rx) = mpsc::channel(16);
        let (broadcasts, broadcast_rx) = mpsc::channel(128);
        let actor = Actor::new(
            receiver,
            store,
            Staging::new(directory.path()),
            PluginRegistry::new(vec![plugin.clone()]),
            ReadingAppInput::new(credentials.clone(), sink.clone(), gate.clone()),
            BusRpcContext::authenticated(bus, Jwt::from_opaque("test".into())),
            broadcasts,
        );
        Self {
            _directory: directory,
            actor,
            credentials,
            sink,
            gate,
            plugin,
            account,
            _broadcasts: broadcast_rx,
        }
    }

    async fn delivery(&self) -> Delivery {
        let new = NewDelivery {
            origin: Origin("work".into()),
            account_id: self.account.id,
            kind: DeliveryKind::Writer,
            source_path: "source.pdf".into(),
            reference: None,
        };
        match self.actor.store.claim(new).await.unwrap() {
            Claim::Claimed(delivery) => delivery,
            _ => panic!("claim"),
        }
    }

    async fn outcome(&mut self) {
        let outcome = self.actor.outcome_rx.recv().await.unwrap();
        self.actor.outcome(outcome).await;
    }

    fn pdf(&self) -> PathBuf {
        let path = self._directory.path().join("source.pdf");
        std::fs::write(&path, b"%PDF test").unwrap();
        path
    }

    async fn returning(&mut self) -> Delivery {
        let delivery = self.delivery().await;
        self.actor
            .store
            .transition(
                delivery.id,
                &[DeliveryState::Uploading],
                DeliveryState::Returning,
                DeliveryUpdate {
                    remote_id: Some(RemoteDocumentId("remote".into())),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        self.actor
            .store
            .delivery(delivery.id)
            .await
            .unwrap()
            .unwrap()
    }
}

#[tokio::test]
async fn credential_read_failure_does_not_disconnect_account() {
    let fixture = Fixture::new().await;
    *fixture.credentials.fail_read.lock().unwrap() = true;
    assert!(matches!(
        fixture.actor.verified_token(fixture.account.id).await,
        Err(ReadingError::Credentials)
    ));
    assert_eq!(
        fixture
            .actor
            .store
            .account(fixture.account.id)
            .await
            .unwrap()
            .unwrap()
            .state,
        AccountState::Connected
    );
}

#[tokio::test]
async fn forget_account_accepts_a_gone_origin() {
    let fixture = Fixture::new().await;
    fixture.delivery().await;
    *fixture.gate.gone.lock().unwrap() = true;
    assert!(fixture.actor.forget(fixture.account.id).await.is_ok());
    assert!(
        fixture
            .actor
            .store
            .account(fixture.account.id)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn recovery_turns_interrupted_upload_into_unknown() {
    let mut fixture = Fixture::new().await;
    let delivery = fixture.delivery().await;
    fixture.actor.recover().await;
    assert_eq!(
        fixture
            .actor
            .store
            .delivery(delivery.id)
            .await
            .unwrap()
            .unwrap()
            .state,
        DeliveryState::UploadUnknown
    );
}

#[tokio::test]
async fn late_upload_cannot_revive_cancelled_delivery() {
    let mut fixture = Fixture::new().await;
    let delivery = fixture.delivery().await;
    fixture.actor.cancel(delivery.id).await.unwrap();
    fixture
        .actor
        .finish_upload(delivery.id, Ok(RemoteDocumentId("late".into())))
        .await;
    assert_eq!(
        fixture
            .actor
            .store
            .delivery(delivery.id)
            .await
            .unwrap()
            .unwrap()
            .state,
        DeliveryState::Cancelled
    );
}

#[tokio::test]
async fn identity_mismatch_does_not_fetch_return() {
    let mut fixture = Fixture::new().await;
    let delivery = fixture.returning().await;
    fixture
        .credentials
        .write(fixture.account.id, Zeroizing::new("other account".into()))
        .await
        .unwrap();
    fixture.actor.start_return(delivery).await;
    assert_eq!(*fixture.plugin.returns.lock().unwrap(), 0);
    assert!(fixture.sink.documents.lock().unwrap().is_empty());
    assert_eq!(
        fixture
            .actor
            .store
            .account(fixture.account.id)
            .await
            .unwrap()
            .unwrap()
            .state,
        AccountState::NeedsReconnect
    );
}

#[tokio::test]
async fn connecting_known_identity_reuses_account() {
    let mut fixture = Fixture::new().await;
    let (sender, receiver) = oneshot::channel();
    fixture
        .actor
        .connect(fixture.account.device.clone(), "account".into(), sender);
    fixture.outcome().await;
    assert!(
        matches!(receiver.await.unwrap().unwrap(), ReadingResponse::ReadingAccountConnected { account } if account.id == fixture.account.id)
    );
    assert_eq!(fixture.actor.store.accounts().await.unwrap().len(), 1);
}

#[tokio::test]
async fn reconnect_rejects_different_identity() {
    let mut fixture = Fixture::new().await;
    let (sender, receiver) = oneshot::channel();
    fixture
        .actor
        .reconnect(fixture.account.id, "other".into(), sender);
    fixture.outcome().await;
    assert!(matches!(receiver.await.unwrap(), Err(ReadingError::IdentityMismatch)));
}

#[tokio::test]
async fn disconnect_preserves_account_settings_and_delivery() {
    let fixture = Fixture::new().await;
    let delivery = fixture.delivery().await;
    fixture.actor.disconnect(fixture.account.id).await.unwrap();
    let account = fixture
        .actor
        .store
        .account(fixture.account.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(account.state, AccountState::Disconnected);
    assert_eq!(account.folder, fixture.account.folder);
    assert!(
        fixture
            .actor
            .store
            .delivery(delivery.id)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn forget_removes_account_and_cancels_active_delivery() {
    let fixture = Fixture::new().await;
    let delivery = fixture.delivery().await;
    fixture.actor.forget(fixture.account.id).await.unwrap();
    assert!(
        fixture
            .actor
            .store
            .account(fixture.account.id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        fixture
            .actor
            .store
            .delivery(delivery.id)
            .await
            .unwrap()
            .unwrap()
            .state,
        DeliveryState::Cancelled
    );
}

#[tokio::test]
async fn held_writer_send_is_refused() {
    let mut fixture = Fixture::new().await;
    fixture.delivery().await;
    let path = fixture.pdf();
    assert!(matches!(
        fixture
            .actor
            .send(Origin("work".into()), fixture.account.id, path)
            .await,
        Err(ReadingError::SlotHeld)
    ));
}

#[tokio::test]
async fn held_handoff_records_failed_row() {
    let mut fixture = Fixture::new().await;
    fixture.delivery().await;
    let path = fixture.pdf();
    let response = fixture
        .actor
        .hand_off(Origin("work".into()), fixture.account.id, path, "ref".into())
        .await
        .unwrap();
    assert!(
        matches!(response, ReadingResponse::DocumentHandedOff { delivery } if delivery.state == DeliveryState::Failed && delivery.failure == Some(DeliveryFailure::SlotHeld))
    );
}

#[tokio::test]
async fn handoff_reference_is_idempotent() {
    let mut fixture = Fixture::new().await;
    let path = fixture.pdf();
    let first = fixture
        .actor
        .hand_off(Origin("work".into()), fixture.account.id, path.clone(), "ref".into())
        .await
        .unwrap();
    let second = fixture
        .actor
        .hand_off(Origin("work".into()), fixture.account.id, path, "ref".into())
        .await
        .unwrap();
    assert!(
        matches!((first, second), (ReadingResponse::DocumentHandedOff { delivery: a }, ReadingResponse::DocumentHandedOff { delivery: b }) if a.id == b.id)
    );
}

#[tokio::test]
async fn unsendable_handoff_records_failure() {
    let mut fixture = Fixture::new().await;
    let response = fixture
        .actor
        .hand_off(
            Origin("work".into()),
            fixture.account.id,
            fixture._directory.path().join("missing"),
            "ref".into(),
        )
        .await
        .unwrap();
    assert!(
        matches!(response, ReadingResponse::DocumentHandedOff { delivery } if delivery.state == DeliveryState::Failed && delivery.failure == Some(DeliveryFailure::NotSendable))
    );
}

#[tokio::test]
async fn upload_success_tracks_remote_identity() {
    let mut fixture = Fixture::new().await;
    let path = fixture.pdf();
    let ReadingResponse::DocumentSent { delivery } = fixture
        .actor
        .send(Origin("work".into()), fixture.account.id, path)
        .await
        .unwrap()
    else {
        panic!("send")
    };
    fixture.outcome().await;
    let row = fixture
        .actor
        .store
        .delivery(delivery.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, DeliveryState::AwaitingReturn);
    assert_eq!(row.remote_id, Some(RemoteDocumentId("remote".into())));
}

#[tokio::test]
async fn upload_not_started_records_failure() {
    let mut fixture = Fixture::new().await;
    *fixture.plugin.upload_result.lock().unwrap() = Some(Err(UploadError::NotStarted));
    let path = fixture.pdf();
    let ReadingResponse::DocumentSent { delivery } = fixture
        .actor
        .send(Origin("work".into()), fixture.account.id, path)
        .await
        .unwrap()
    else {
        panic!("send")
    };
    fixture.outcome().await;
    assert_eq!(
        fixture
            .actor
            .store
            .delivery(delivery.id)
            .await
            .unwrap()
            .unwrap()
            .state,
        DeliveryState::UploadFailed
    );
}

#[tokio::test]
async fn ambiguous_upload_records_unknown() {
    let mut fixture = Fixture::new().await;
    *fixture.plugin.upload_result.lock().unwrap() = Some(Err(UploadError::Unknown));
    let path = fixture.pdf();
    let ReadingResponse::DocumentSent { delivery } = fixture
        .actor
        .send(Origin("work".into()), fixture.account.id, path)
        .await
        .unwrap()
    else {
        panic!("send")
    };
    fixture.outcome().await;
    assert_eq!(
        fixture
            .actor
            .store
            .delivery(delivery.id)
            .await
            .unwrap()
            .unwrap()
            .state,
        DeliveryState::UploadUnknown
    );
}

#[tokio::test]
async fn identity_mismatch_prevents_upload() {
    let mut fixture = Fixture::new().await;
    fixture
        .credentials
        .write(fixture.account.id, Zeroizing::new("other".into()))
        .await
        .unwrap();
    let path = fixture.pdf();
    fixture
        .actor
        .send(Origin("work".into()), fixture.account.id, path)
        .await
        .unwrap();
    assert_eq!(*fixture.plugin.uploads.lock().unwrap(), 0);
    assert_eq!(
        fixture
            .actor
            .store
            .account(fixture.account.id)
            .await
            .unwrap()
            .unwrap()
            .state,
        AccountState::NeedsReconnect
    );
}

#[tokio::test]
async fn gone_origin_rejects_send() {
    let mut fixture = Fixture::new().await;
    *fixture.gate.gone.lock().unwrap() = true;
    let path = fixture.pdf();
    assert!(matches!(
        fixture
            .actor
            .send(Origin("work".into()), fixture.account.id, path)
            .await,
        Err(ReadingError::InvalidState)
    ));
    assert!(
        fixture
            .actor
            .store
            .deliveries_for_origin(&Origin("work".into()))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn gone_origin_rejects_handoff() {
    let mut fixture = Fixture::new().await;
    *fixture.gate.gone.lock().unwrap() = true;
    let path = fixture.pdf();
    assert!(matches!(
        fixture
            .actor
            .hand_off(Origin("work".into()), fixture.account.id, path, "ref".into())
            .await,
        Err(ReadingError::InvalidState)
    ));
    assert!(
        fixture
            .actor
            .store
            .deliveries_for_origin(&Origin("work".into()))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn slots_are_scoped_by_origin_and_account() {
    let fixture = Fixture::new().await;
    fixture.delivery().await;
    let mut other = fixture.account.clone();
    other.id = ReadingAccountId(Uuid::new_v4());
    other.identity = "second".into();
    fixture.actor.store.insert_account(&other).await.unwrap();
    for (origin, account_id) in [("other", fixture.account.id), ("work", other.id)] {
        let row = NewDelivery {
            origin: Origin(origin.into()),
            account_id,
            kind: DeliveryKind::Writer,
            source_path: "source.pdf".into(),
            reference: None,
        };
        assert!(matches!(
            fixture.actor.store.claim(row).await.unwrap(),
            Claim::Claimed(_)
        ));
    }
}

#[tokio::test]
async fn identity_mismatch_prevents_check() {
    let mut fixture = Fixture::new().await;
    let delivery = fixture.delivery().await;
    fixture
        .actor
        .finish_upload(delivery.id, Ok(RemoteDocumentId("remote".into())))
        .await;
    fixture
        .credentials
        .write(fixture.account.id, Zeroizing::new("other".into()))
        .await
        .unwrap();
    fixture.actor.start_check_pass().await;
    assert_eq!(*fixture.plugin.checks.lock().unwrap(), 0);
    assert_eq!(
        fixture
            .actor
            .store
            .account(fixture.account.id)
            .await
            .unwrap()
            .unwrap()
            .state,
        AccountState::NeedsReconnect
    );
}

#[tokio::test]
async fn folder_and_tag_completion_returns_once() {
    let mut fixture = Fixture::new().await;
    fixture
        .actor
        .save_settings(fixture.account.id, Some("done".into()), Some("done".into()))
        .await
        .unwrap();
    let delivery = fixture.delivery().await;
    fixture
        .actor
        .finish_upload(delivery.id, Ok(RemoteDocumentId("remote".into())))
        .await;
    *fixture.plugin.check_result.lock().unwrap() = Some(CompletionState::Complete);
    fixture.actor.start_check_pass().await;
    fixture.outcome().await;
    fixture
        .actor
        .finish_check(delivery.id, Ok(CompletionState::Complete))
        .await;
    fixture.outcome().await;
    fixture.outcome().await;
    assert_eq!(fixture.sink.documents.lock().unwrap().len(), 1);
    assert_eq!(*fixture.plugin.returns.lock().unwrap(), 1);
    assert_eq!(
        fixture.plugin.observed_settings.lock().unwrap().as_slice(),
        &[(Some("done".into()), Some("done".into()))]
    );
}

#[tokio::test]
async fn successful_return_emits_one_document_returned_event() {
    let mut fixture = Fixture::new().await;
    let delivery = fixture.returning().await;
    fixture.actor.start_return(delivery).await;
    fixture.outcome().await;
    fixture.outcome().await;
    let mut returned = 0;
    while let Ok(event) = fixture._broadcasts.try_recv() {
        if matches!(event, ReadingBroadcast::DocumentReturned { .. }) {
            returned += 1;
        }
    }
    assert_eq!(returned, 1);
}

#[tokio::test]
async fn download_failure_can_be_retried() {
    let mut fixture = Fixture::new().await;
    let delivery = fixture.returning().await;
    *fixture.plugin.return_result.lock().unwrap() = Some(Err(ReturnError::Unavailable));
    fixture.actor.start_return(delivery.clone()).await;
    fixture.outcome().await;
    assert_eq!(
        fixture
            .actor
            .store
            .delivery(delivery.id)
            .await
            .unwrap()
            .unwrap()
            .failure,
        Some(DeliveryFailure::Download)
    );
    fixture.actor.retry(delivery.id).await.unwrap();
    fixture.outcome().await;
    fixture.outcome().await;
    assert_eq!(
        fixture
            .actor
            .store
            .delivery(delivery.id)
            .await
            .unwrap()
            .unwrap()
            .state,
        DeliveryState::Returned
    );
    assert_eq!(*fixture.plugin.returns.lock().unwrap(), 2);
}

#[tokio::test]
async fn sink_failure_can_be_retried_without_downloading_again() {
    let mut fixture = Fixture::new().await;
    let delivery = fixture.returning().await;
    *fixture.sink.fail.lock().unwrap() = true;
    fixture.actor.start_return(delivery.clone()).await;
    fixture.outcome().await;
    fixture.outcome().await;
    assert_eq!(
        fixture
            .actor
            .store
            .delivery(delivery.id)
            .await
            .unwrap()
            .unwrap()
            .failure,
        Some(DeliveryFailure::Sink)
    );
    *fixture.sink.fail.lock().unwrap() = false;
    fixture.actor.retry(delivery.id).await.unwrap();
    fixture.outcome().await;
    assert_eq!(
        fixture
            .actor
            .store
            .delivery(delivery.id)
            .await
            .unwrap()
            .unwrap()
            .state,
        DeliveryState::Returned
    );
    assert_eq!(*fixture.plugin.returns.lock().unwrap(), 1);
}

#[tokio::test]
async fn unreproduced_marks_fail_without_publication() {
    let mut fixture = Fixture::new().await;
    let delivery = fixture.returning().await;
    *fixture.plugin.return_result.lock().unwrap() = Some(Err(ReturnError::MarksNotReproduced));
    fixture.actor.start_return(delivery.clone()).await;
    fixture.outcome().await;
    let row = fixture
        .actor
        .store
        .delivery(delivery.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, DeliveryState::Failed);
    assert_eq!(row.failure, Some(DeliveryFailure::MarksNotReproduced));
    assert_eq!(*fixture.sink.calls.lock().unwrap(), 0);
}

#[tokio::test]
async fn reconstructed_actor_reuses_staged_bytes() {
    let mut fixture = Fixture::new().await;
    let delivery = fixture.returning().await;
    fixture
        .actor
        .staging
        .put(delivery.id, b"%PDF staged")
        .await
        .unwrap();
    let (_sender, receiver) = mpsc::channel(16);
    let (bus, _bus_rx) = mpsc::channel(16);
    let (broadcasts, _broadcast_rx) = mpsc::channel(128);
    let mut actor = Actor::new(
        receiver,
        fixture.actor.store.clone(),
        Staging::new(fixture._directory.path()),
        PluginRegistry::new(vec![fixture.plugin.clone()]),
        ReadingAppInput::new(fixture.credentials.clone(), fixture.sink.clone(), fixture.gate.clone()),
        BusRpcContext::authenticated(bus, Jwt::from_opaque("test".into())),
        broadcasts,
    );
    actor.start_return(delivery).await;
    let outcome = actor.outcome_rx.recv().await.unwrap();
    actor.outcome(outcome).await;
    assert_eq!(*fixture.plugin.returns.lock().unwrap(), 0);
    assert_eq!(fixture.sink.documents.lock().unwrap()[0].pdf, b"%PDF staged");
}

#[tokio::test]
async fn cancel_before_return_publication_discards_late_result() {
    let mut fixture = Fixture::new().await;
    let delivery = fixture.returning().await;
    fixture
        .actor
        .staging
        .put(delivery.id, b"%PDF staged")
        .await
        .unwrap();
    *fixture.gate.block_next.lock().unwrap() = true;
    fixture.actor.start_return(delivery.clone()).await;
    fixture.gate.entered.acquire().await.unwrap().forget();
    fixture.actor.cancel(delivery.id).await.unwrap();
    fixture.gate.release.add_permits(1);
    fixture.outcome().await;
    assert!(fixture.sink.documents.lock().unwrap().is_empty());
    assert_eq!(
        fixture
            .actor
            .store
            .delivery(delivery.id)
            .await
            .unwrap()
            .unwrap()
            .state,
        DeliveryState::Cancelled
    );
}

#[tokio::test]
async fn identity_mismatch_prevents_retry_network_call() {
    let mut fixture = Fixture::new().await;
    let delivery = fixture.returning().await;
    fixture
        .credentials
        .write(fixture.account.id, Zeroizing::new("other".into()))
        .await
        .unwrap();
    fixture.actor.retry(delivery.id).await.unwrap();
    assert_eq!(*fixture.plugin.returns.lock().unwrap(), 0);
    assert_eq!(
        fixture
            .actor
            .store
            .account(fixture.account.id)
            .await
            .unwrap()
            .unwrap()
            .state,
        AccountState::NeedsReconnect
    );
}

#[tokio::test]
async fn forgetting_origin_removes_its_deliveries() {
    let mut fixture = Fixture::new().await;
    let delivery = fixture.delivery().await;
    fixture
        .actor
        .forget_origin(delivery.origin.clone())
        .await
        .unwrap();
    assert!(
        fixture
            .actor
            .store
            .delivery(delivery.id)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn failed_discard_is_reconciled_during_recovery() {
    let mut fixture = Fixture::new().await;
    let delivery = fixture.delivery().await;
    *fixture.gate.gone.lock().unwrap() = true;
    *fixture.gate.fail_discard.lock().unwrap() = true;
    assert!(matches!(
        fixture.actor.forget_origin(delivery.origin.clone()).await,
        Err(ReadingError::Storage)
    ));
    assert!(
        fixture
            .actor
            .store
            .delivery(delivery.id)
            .await
            .unwrap()
            .is_some()
    );
    *fixture.gate.fail_discard.lock().unwrap() = false;
    fixture.actor.recover().await;
    assert!(
        fixture
            .actor
            .store
            .delivery(delivery.id)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn queued_request_waits_for_recovery_before_reply() {
    let mut fixture = Fixture::new().await;
    let delivery = fixture.delivery().await;
    let (sender, receiver) = mpsc::channel(16);
    fixture.actor.receiver = receiver;
    let (reply_to, mut reply) = oneshot::channel();
    sender
        .send(ReadingRequest {
            payload: ReadingRequestPayload::ListDeliveries {
                origin: delivery.origin,
            },
            reply_to,
        })
        .await
        .unwrap();
    let task = tokio::spawn(super::run_actor(fixture.actor));
    tokio::task::yield_now().await;
    assert!(matches!(reply.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
    let (reply_to, started) = oneshot::channel();
    sender
        .send(ReadingRequest {
            payload: ReadingRequestPayload::StartRuntime,
            reply_to,
        })
        .await
        .unwrap();
    started.await.unwrap().unwrap();
    assert!(
        matches!(reply.await.unwrap().unwrap(), ReadingResponse::DeliveriesListed { deliveries } if deliveries.len() == 1 && deliveries[0].state == DeliveryState::UploadUnknown)
    );
    drop(sender);
    task.await.unwrap();
}
