use std::io::Read;
use std::path::{Path, PathBuf};

use super::actor::{Actor, Outcome};
use super::delivery_store::{Claim, DeliveryUpdate, NewDelivery};
use super::messages::{ReadingBroadcast, ReadingResponse};
use super::plugins::UploadError;
use super::services::OriginError;
use super::types::{
    AccountState, Delivery, DeliveryFailure, DeliveryId, DeliveryKind, DeliveryState, Origin, ReadingAccountId,
    ReadingError, RemoteDocumentId,
};

type Response = Result<ReadingResponse, ReadingError>;
const MAX_PDF_BYTES: u64 = 128 * 1024 * 1024;

async fn read_pdf(path: &Path) -> Result<Vec<u8>, ReadingError> {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        let metadata = std::fs::metadata(&path).map_err(|_| ReadingError::SourceUnreadable)?;
        if !metadata.is_file() || metadata.len() > MAX_PDF_BYTES {
            return Err(ReadingError::SourceUnreadable);
        }
        let file = std::fs::File::open(path).map_err(|_| ReadingError::SourceUnreadable)?;
        let metadata = file
            .metadata()
            .map_err(|_| ReadingError::SourceUnreadable)?;
        if !metadata.is_file() || metadata.len() > MAX_PDF_BYTES {
            return Err(ReadingError::SourceUnreadable);
        }
        let mut bytes = Vec::new();
        file.take(MAX_PDF_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| ReadingError::SourceUnreadable)?;
        if bytes.len() as u64 > MAX_PDF_BYTES {
            return Err(ReadingError::SourceUnreadable);
        }
        if !bytes.starts_with(b"%PDF") {
            return Err(ReadingError::NotPdf);
        }
        Ok(bytes)
    })
    .await
    .map_err(|_| ReadingError::SourceUnreadable)?
}

impl Actor {
    async fn sendable(&self, account_id: ReadingAccountId, path: &Path) -> Result<Vec<u8>, ReadingError> {
        let account = self
            .store
            .account(account_id)
            .await?
            .ok_or(ReadingError::UnknownAccount)?;
        if account.state == AccountState::Disconnected {
            return Err(ReadingError::AccountDisconnected);
        }
        if account.state != AccountState::Connected || (account.folder.is_none() && account.tag.is_none()) {
            return Err(ReadingError::AccountNotReady);
        }
        if self.registry.get(&account.device).is_none() {
            return Err(ReadingError::UnknownDevice);
        }
        read_pdf(path).await
    }

    async fn changed(&self, origin: &Origin) {
        let _ = self
            .broadcasts
            .send(ReadingBroadcast::DeliveriesChanged { origin: origin.clone() })
            .await;
    }

    async fn start_upload(&mut self, delivery: &Delivery, bytes: Vec<u8>) {
        let token = match self.verified_token(delivery.account_id).await {
            Ok(token) => token,
            Err(_) => {
                self.finish_upload(delivery.id, Err(UploadError::NotStarted))
                    .await;
                return;
            }
        };
        let account = match self.store.account(delivery.account_id).await {
            Ok(Some(account)) => account,
            _ => {
                self.finish_upload(delivery.id, Err(UploadError::NotStarted))
                    .await;
                return;
            }
        };
        let Some(plugin) = self.registry.get(&account.device) else {
            self.finish_upload(delivery.id, Err(UploadError::NotStarted))
                .await;
            return;
        };
        let name = delivery
            .source_path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        let id = delivery.id;
        let store = self.store.clone();
        let network = self.network.clone();
        let outcomes = self.outcomes.clone();
        tokio::spawn(async move {
            let result = match network.acquire_owned().await {
                Ok(_permit) => match (store.account(account.id).await, store.delivery(id).await) {
                    (Ok(Some(current)), Ok(Some(row)))
                        if current.state == AccountState::Connected
                            && current.identity == account.identity
                            && current.device == account.device
                            && row.state == DeliveryState::Uploading =>
                    {
                        plugin.upload(token.as_str(), &name, bytes).await
                    }
                    _ => Err(UploadError::NotStarted),
                },
                Err(_) => Err(UploadError::NotStarted),
            };
            let _ = outcomes.send(Outcome::Uploaded { id, result }).await;
        });
    }

    pub(super) async fn send(&mut self, origin: Origin, account_id: ReadingAccountId, path: PathBuf) -> Response {
        let permit = self
            .origins
            .admit(&origin)
            .await
            .map_err(|_| ReadingError::InvalidState)?;
        let bytes = self.sendable(account_id, &path).await?;
        let new = NewDelivery {
            origin: origin.clone(),
            account_id,
            kind: DeliveryKind::Writer,
            source_path: path,
            reference: None,
        };
        let delivery = match self.store.claim(new).await? {
            Claim::Claimed(delivery) => delivery,
            _ => return Err(ReadingError::SlotHeld),
        };
        self.changed(&origin).await;
        drop(permit);
        self.start_upload(&delivery, bytes).await;
        let delivery = self
            .store
            .delivery(delivery.id)
            .await?
            .ok_or(ReadingError::UnknownDelivery)?;
        Ok(ReadingResponse::DocumentSent { delivery })
    }

    pub(super) async fn hand_off(
        &mut self,
        origin: Origin,
        account_id: ReadingAccountId,
        path: PathBuf,
        reference: String,
    ) -> Response {
        let permit = self
            .origins
            .admit(&origin)
            .await
            .map_err(|_| ReadingError::InvalidState)?;
        if let Some(delivery) = self.store.delivery_by_reference(&reference).await? {
            return Ok(ReadingResponse::DocumentHandedOff { delivery });
        }
        let bytes = self.sendable(account_id, &path).await;
        let new = NewDelivery {
            origin: origin.clone(),
            account_id,
            kind: DeliveryKind::Handoff,
            source_path: path,
            reference: Some(reference),
        };
        let bytes = match bytes {
            Ok(bytes) => bytes,
            Err(ReadingError::Storage) => return Err(ReadingError::Storage),
            Err(_) => {
                let failure = if self
                    .store
                    .active_deliveries(Some(account_id))
                    .await?
                    .iter()
                    .any(|row| row.origin == origin)
                {
                    DeliveryFailure::SlotHeld
                } else {
                    DeliveryFailure::NotSendable
                };
                let delivery = self.store.record_failed_handoff(new, failure).await?;
                self.changed(&origin).await;
                return Ok(ReadingResponse::DocumentHandedOff { delivery });
            }
        };
        let (delivery, upload, changed) = match self.store.claim(new).await? {
            Claim::Claimed(delivery) => (delivery, true, true),
            Claim::Existing(delivery) => (delivery, false, false),
            Claim::Held(Some(delivery)) => (delivery, false, true),
            Claim::Held(None) => return Err(ReadingError::Storage),
        };
        if changed {
            self.changed(&origin).await;
        }
        drop(permit);
        if upload {
            self.start_upload(&delivery, bytes).await;
        }
        let delivery = self
            .store
            .delivery(delivery.id)
            .await?
            .ok_or(ReadingError::UnknownDelivery)?;
        Ok(ReadingResponse::DocumentHandedOff { delivery })
    }

    pub(super) async fn list_deliveries(&self, origin: Origin) -> Response {
        Ok(ReadingResponse::DeliveriesListed {
            deliveries: self.store.deliveries_for_origin(&origin).await?,
        })
    }

    pub(super) async fn read_delivery(&self, reference: String) -> Response {
        Ok(ReadingResponse::DeliveryRead {
            delivery: self.store.delivery_by_reference(&reference).await?,
        })
    }

    pub(super) async fn cancel(&mut self, id: DeliveryId) -> Response {
        let delivery = self
            .store
            .delivery(id)
            .await?
            .ok_or(ReadingError::UnknownDelivery)?;
        let _permit = match self.origins.admit(&delivery.origin).await {
            Ok(permit) => Some(permit),
            Err(OriginError::Gone) => None,
            Err(OriginError::Unavailable) => return Err(ReadingError::InvalidState),
        };
        let current = self
            .store
            .delivery(id)
            .await?
            .ok_or(ReadingError::UnknownDelivery)?;
        if !current.state.is_active() && current.state != DeliveryState::Failed {
            return Err(ReadingError::InvalidState);
        }
        if self
            .store
            .transition(
                id,
                &[current.state],
                DeliveryState::Cancelled,
                DeliveryUpdate::default(),
            )
            .await?
        {
            self.changed(&current.origin).await;
        }
        self.staging.remove(id).await?;
        let delivery = self
            .store
            .delivery(id)
            .await?
            .ok_or(ReadingError::UnknownDelivery)?;
        Ok(ReadingResponse::DeliveryCancelled { delivery })
    }

    pub(super) async fn retry(&mut self, id: DeliveryId) -> Response {
        let delivery = self
            .store
            .delivery(id)
            .await?
            .ok_or(ReadingError::UnknownDelivery)?;
        let permit = self
            .origins
            .admit(&delivery.origin)
            .await
            .map_err(|_| ReadingError::InvalidState)?;
        let delivery = self
            .store
            .delivery(id)
            .await?
            .ok_or(ReadingError::UnknownDelivery)?;
        match (delivery.state, delivery.failure) {
            (DeliveryState::Returning, _) => {
                drop(permit);
                self.start_return(delivery.clone()).await;
            }
            (DeliveryState::Failed, Some(DeliveryFailure::MarksNotReproduced)) => {
                if self
                    .store
                    .active_deliveries(Some(delivery.account_id))
                    .await?
                    .iter()
                    .any(|row| row.origin == delivery.origin)
                {
                    return Err(ReadingError::SlotHeld);
                }
                if !self
                    .store
                    .transition(
                        id,
                        &[DeliveryState::Failed],
                        DeliveryState::Returning,
                        DeliveryUpdate::default(),
                    )
                    .await?
                {
                    return Err(ReadingError::InvalidState);
                }
                self.changed(&delivery.origin).await;
                let current = self
                    .store
                    .delivery(id)
                    .await?
                    .ok_or(ReadingError::UnknownDelivery)?;
                drop(permit);
                self.start_return(current).await;
            }
            (DeliveryState::Failed, Some(DeliveryFailure::SlotHeld | DeliveryFailure::NotSendable)) => {
                let bytes = match self
                    .sendable(delivery.account_id, &delivery.source_path)
                    .await
                {
                    Ok(bytes) => bytes,
                    Err(ReadingError::Storage) => return Err(ReadingError::Storage),
                    Err(_) => {
                        if self
                            .store
                            .transition(
                                id,
                                &[DeliveryState::Failed],
                                DeliveryState::Failed,
                                DeliveryUpdate {
                                    failure: Some(DeliveryFailure::NotSendable),
                                    ..Default::default()
                                },
                            )
                            .await?
                        {
                            self.changed(&delivery.origin).await;
                        }
                        let delivery = self
                            .store
                            .delivery(id)
                            .await?
                            .ok_or(ReadingError::UnknownDelivery)?;
                        return Ok(ReadingResponse::DeliveryRetried { delivery });
                    }
                };
                if !self.store.reclaim(id).await? {
                    self.changed(&delivery.origin).await;
                    return Err(ReadingError::SlotHeld);
                }
                self.changed(&delivery.origin).await;
                drop(permit);
                self.start_upload(&delivery, bytes).await;
            }
            (DeliveryState::UploadFailed | DeliveryState::UploadUnknown, _) => {
                let bytes = self
                    .sendable(delivery.account_id, &delivery.source_path)
                    .await?;
                if !self
                    .store
                    .transition(
                        id,
                        &[delivery.state],
                        DeliveryState::Uploading,
                        DeliveryUpdate::default(),
                    )
                    .await?
                {
                    return Err(ReadingError::InvalidState);
                }
                self.changed(&delivery.origin).await;
                drop(permit);
                self.start_upload(&delivery, bytes).await;
            }
            _ => return Err(ReadingError::InvalidState),
        }
        let delivery = self
            .store
            .delivery(id)
            .await?
            .ok_or(ReadingError::UnknownDelivery)?;
        Ok(ReadingResponse::DeliveryRetried { delivery })
    }

    pub(super) async fn forget_origin(&mut self, origin: Origin) -> Response {
        let result = self.clean_origin(&origin).await;
        self.changed(&origin).await;
        result?;
        Ok(ReadingResponse::OriginForgotten)
    }

    pub(super) async fn finish_upload(&mut self, id: DeliveryId, result: Result<RemoteDocumentId, UploadError>) {
        let Ok(Some(delivery)) = self.store.delivery(id).await else {
            return;
        };
        let (state, update) = match result {
            Ok(remote_id) => (
                DeliveryState::AwaitingReturn,
                DeliveryUpdate {
                    remote_id: Some(remote_id),
                    ..Default::default()
                },
            ),
            Err(UploadError::NotStarted) => (
                DeliveryState::UploadFailed,
                DeliveryUpdate {
                    failure: Some(DeliveryFailure::Upload),
                    ..Default::default()
                },
            ),
            Err(UploadError::Unknown) => (
                DeliveryState::UploadUnknown,
                DeliveryUpdate {
                    failure: Some(DeliveryFailure::UploadUnknown),
                    ..Default::default()
                },
            ),
        };
        if matches!(
            self.store
                .transition(id, &[DeliveryState::Uploading], state, update)
                .await,
            Ok(true)
        ) {
            self.changed(&delivery.origin).await;
        }
    }
}
