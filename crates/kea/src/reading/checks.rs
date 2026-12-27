use super::actor::{Actor, Outcome};
use super::delivery_store::DeliveryUpdate;
use super::messages::ReadingBroadcast;
use super::plugins::{CompletionState, PluginError, ReturnError};
use super::services::{OriginError, SinkError};
use super::types::{
    AccountState, Delivery, DeliveryFailure, DeliveryId, DeliveryState, Origin, ReadingError, ReturnedDocument,
};

impl Actor {
    pub(super) async fn recover(&mut self) {
        if let Ok(deliveries) = self.store.active_deliveries(None).await {
            for delivery in deliveries {
                if delivery.state == DeliveryState::Uploading {
                    let update = DeliveryUpdate {
                        failure: Some(DeliveryFailure::UploadUnknown),
                        ..Default::default()
                    };
                    let _ = self
                        .store
                        .transition(
                            delivery.id,
                            &[DeliveryState::Uploading],
                            DeliveryState::UploadUnknown,
                            update,
                        )
                        .await;
                }
            }
        }
        if let Ok(origins) = self.store.origins().await {
            for origin in origins {
                if matches!(self.origins.admit(&origin).await, Err(OriginError::Gone)) {
                    let _ = self.clean_origin(&origin).await;
                }
            }
        }
    }

    pub(super) async fn clean_origin(&self, origin: &Origin) -> Result<(), ReadingError> {
        let deliveries = self.store.deliveries_for_origin(origin).await?;
        for delivery in &deliveries {
            if delivery.state.is_active() {
                self.store
                    .transition(
                        delivery.id,
                        &[delivery.state],
                        DeliveryState::Cancelled,
                        DeliveryUpdate::default(),
                    )
                    .await?;
            }
        }
        self.origins
            .discard(origin)
            .await
            .map_err(|_| ReadingError::Storage)?;
        for delivery in deliveries {
            self.staging.remove(delivery.id).await?;
        }
        self.store.forget_origin(origin).await
    }

    pub(super) async fn start_check_pass(&mut self) {
        let Ok(deliveries) = self.store.active_deliveries(None).await else {
            return;
        };
        for delivery in deliveries {
            let Ok(Some(account)) = self.store.account(delivery.account_id).await else {
                continue;
            };
            if account.state != AccountState::Connected {
                continue;
            }
            if delivery.state == DeliveryState::Returning {
                self.start_return(delivery).await;
                continue;
            }
            if delivery.state != DeliveryState::AwaitingReturn || self.checks_in_flight.contains(&delivery.id) {
                continue;
            }
            let Some(plugin) = self.registry.get(&account.device) else {
                continue;
            };
            let Ok(token) = self.verified_token(account.id).await else {
                continue;
            };
            let id = delivery.id;
            self.checks_in_flight.insert(id);
            let store = self.store.clone();
            let network = self.network.clone();
            let outcomes = self.outcomes.clone();
            tokio::spawn(async move {
                let result = match network.acquire_owned().await {
                    Ok(_permit) => match (store.account(account.id).await, store.delivery(id).await) {
                        (Ok(Some(account)), Ok(Some(delivery)))
                            if account.state == AccountState::Connected
                                && delivery.state == DeliveryState::AwaitingReturn =>
                        {
                            match delivery.remote_id {
                                Some(remote) => {
                                    plugin
                                        .completion(
                                            token.as_str(),
                                            &remote,
                                            account.folder.as_deref(),
                                            account.tag.as_deref(),
                                        )
                                        .await
                                }
                                None => Err(PluginError),
                            }
                        }
                        _ => Err(PluginError),
                    },
                    Err(_) => Err(PluginError),
                };
                let _ = outcomes.send(Outcome::Checked { id, result }).await;
            });
        }
    }

    pub(super) async fn finish_check(&mut self, id: DeliveryId, result: Result<CompletionState, PluginError>) {
        self.checks_in_flight.remove(&id);
        if !matches!(result, Ok(CompletionState::Complete)) {
            return;
        }
        if !matches!(
            self.store
                .transition(
                    id,
                    &[DeliveryState::AwaitingReturn],
                    DeliveryState::Returning,
                    DeliveryUpdate::default()
                )
                .await,
            Ok(true)
        ) {
            return;
        }
        if let Ok(Some(delivery)) = self.store.delivery(id).await {
            let _ = self
                .broadcasts
                .send(ReadingBroadcast::DeliveriesChanged {
                    origin: delivery.origin.clone(),
                })
                .await;
            self.start_return(delivery).await;
        }
    }

    pub(super) async fn start_return(&mut self, delivery: Delivery) {
        let id = delivery.id;
        if delivery.state != DeliveryState::Returning || !self.returns_in_flight.insert(id) {
            return;
        }
        match self.staging.get(id).await {
            Ok(Some(bytes)) => {
                self.publish_return(delivery, bytes);
                return;
            }
            Err(_) => {
                self.finish_return_fetch(id, Err(ReturnError::Unavailable))
                    .await;
                return;
            }
            Ok(None) => {}
        }
        let Ok(Some(account)) = self.store.account(delivery.account_id).await else {
            self.returns_in_flight.remove(&id);
            return;
        };
        let Some(plugin) = self.registry.get(&account.device) else {
            self.returns_in_flight.remove(&id);
            return;
        };
        let Ok(token) = self.verified_token(account.id).await else {
            self.returns_in_flight.remove(&id);
            return;
        };
        let store = self.store.clone();
        let network = self.network.clone();
        let outcomes = self.outcomes.clone();
        tokio::spawn(async move {
            let result = match network.acquire_owned().await {
                Ok(_permit) => match (store.account(account.id).await, store.delivery(id).await) {
                    (Ok(Some(account)), Ok(Some(delivery)))
                        if account.state == AccountState::Connected && delivery.state == DeliveryState::Returning =>
                    {
                        match delivery.remote_id {
                            Some(remote) => plugin.return_document(token.as_str(), &remote).await,
                            None => Err(ReturnError::Unavailable),
                        }
                    }
                    _ => Err(ReturnError::Unavailable),
                },
                Err(_) => Err(ReturnError::Unavailable),
            };
            let _ = outcomes.send(Outcome::ReturnFetched { id, result }).await;
        });
    }

    pub(super) async fn finish_return_fetch(&mut self, id: DeliveryId, result: Result<Vec<u8>, ReturnError>) {
        let Ok(Some(delivery)) = self.store.delivery(id).await else {
            self.returns_in_flight.remove(&id);
            return;
        };
        if delivery.state != DeliveryState::Returning {
            self.returns_in_flight.remove(&id);
            return;
        }
        let bytes = match result {
            Ok(bytes) => bytes,
            Err(error) => {
                let (state, failure) = match error {
                    ReturnError::MarksNotReproduced => (DeliveryState::Failed, DeliveryFailure::MarksNotReproduced),
                    ReturnError::Unavailable => (DeliveryState::Returning, DeliveryFailure::Download),
                };
                let update = DeliveryUpdate {
                    failure: Some(failure),
                    ..Default::default()
                };
                if matches!(
                    self.store
                        .transition(id, &[DeliveryState::Returning], state, update)
                        .await,
                    Ok(true)
                ) {
                    let _ = self
                        .broadcasts
                        .send(ReadingBroadcast::DeliveriesChanged {
                            origin: delivery.origin,
                        })
                        .await;
                }
                self.returns_in_flight.remove(&id);
                return;
            }
        };
        if self.staging.put(id, &bytes).await.is_err() {
            let update = DeliveryUpdate {
                failure: Some(DeliveryFailure::Download),
                ..Default::default()
            };
            let _ = self
                .store
                .transition(id, &[DeliveryState::Returning], DeliveryState::Returning, update)
                .await;
            self.returns_in_flight.remove(&id);
            return;
        }
        self.publish_return(delivery, bytes);
    }

    fn publish_return(&self, delivery: Delivery, bytes: Vec<u8>) {
        let id = delivery.id;
        let store = self.store.clone();
        let staging = self.staging.clone();
        let origins = self.origins.clone();
        let sink = self.sink.clone();
        let context = self.context.clone();
        let outcomes = self.outcomes.clone();
        tokio::spawn(async move {
            let result = async {
                let permit = match origins.admit(&delivery.origin).await {
                    Ok(permit) => permit,
                    Err(OriginError::Gone) => {
                        staging.remove(id).await.map_err(|_| SinkError)?;
                        return Ok(None);
                    }
                    Err(OriginError::Unavailable) => return Err(SinkError),
                };
                let current = store.delivery(id).await.map_err(|_| SinkError)?;
                let Some(current) = current.filter(|row| row.state == DeliveryState::Returning) else {
                    staging.remove(id).await.map_err(|_| SinkError)?;
                    return Ok(None);
                };
                let remote_id = current.remote_id.ok_or(SinkError)?;
                let name = current
                    .source_path
                    .file_name()
                    .map(|name| name.to_string_lossy().into_owned())
                    .unwrap_or_default();
                let document = ReturnedDocument {
                    delivery_id: id,
                    origin: current.origin,
                    remote_id,
                    name,
                    pdf: bytes,
                };
                let document_id = sink.accept(&context, &document).await?;
                let update = DeliveryUpdate {
                    document_id: Some(document_id.clone()),
                    ..Default::default()
                };
                let won = store
                    .transition(id, &[DeliveryState::Returning], DeliveryState::Returned, update)
                    .await
                    .map_err(|_| SinkError)?;
                drop(permit);
                if won {
                    let _ = staging.remove(id).await;
                    Ok(Some(document_id))
                } else {
                    Ok(None)
                }
            }
            .await;
            let _ = outcomes.send(Outcome::ReturnStored { id, result }).await;
        });
    }

    pub(super) async fn finish_return_store(&mut self, id: DeliveryId, result: Result<Option<String>, SinkError>) {
        self.returns_in_flight.remove(&id);
        let Ok(Some(delivery)) = self.store.delivery(id).await else {
            return;
        };
        match result {
            Ok(Some(document_id)) => {
                let _ = self
                    .broadcasts
                    .send(ReadingBroadcast::DocumentReturned {
                        delivery_id: id,
                        origin: delivery.origin.clone(),
                        document_id,
                    })
                    .await;
                let _ = self
                    .broadcasts
                    .send(ReadingBroadcast::DeliveriesChanged {
                        origin: delivery.origin,
                    })
                    .await;
            }
            Ok(None) => {
                if matches!(self.origins.admit(&delivery.origin).await, Err(OriginError::Gone)) {
                    let _ = self.clean_origin(&delivery.origin).await;
                }
            }
            Err(_) => {
                let update = DeliveryUpdate {
                    failure: Some(DeliveryFailure::Sink),
                    ..Default::default()
                };
                if matches!(
                    self.store
                        .transition(id, &[DeliveryState::Returning], DeliveryState::Returning, update)
                        .await,
                    Ok(true)
                ) {
                    let _ = self
                        .broadcasts
                        .send(ReadingBroadcast::DeliveriesChanged {
                            origin: delivery.origin,
                        })
                        .await;
                }
            }
        }
    }
}
