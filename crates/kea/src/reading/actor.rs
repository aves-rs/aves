use aves::bus::BusRpcContext;
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::time::{Instant, MissedTickBehavior, interval_at};

use super::messages::{ReadingBroadcast, ReadingRequest, ReadingRequestPayload, ReadingResponse};
use super::plugins::{CompletionState, PairedAccount, PluginError, PluginRegistry, ReturnError, UploadError};
use super::services::{OriginGate, ReadingAppInput, ReadingCredentials, ReturnedDocumentSink, SinkError};
use super::staging::Staging;
use super::store::ReadingStore;
use super::types::{DeliveryId, DeviceKey, ReadingAccountId, ReadingError, RemoteDocumentId};

pub(super) type Reply = oneshot::Sender<Result<ReadingResponse, ReadingError>>;

pub(super) enum Outcome {
    Paired {
        target: Option<ReadingAccountId>,
        device: DeviceKey,
        result: Result<PairedAccount, PluginError>,
        reply: Reply,
    },
    Uploaded {
        id: DeliveryId,
        result: Result<RemoteDocumentId, UploadError>,
    },
    Checked {
        id: DeliveryId,
        result: Result<CompletionState, PluginError>,
    },
    ReturnFetched {
        id: DeliveryId,
        result: Result<Vec<u8>, ReturnError>,
    },
    ReturnStored {
        id: DeliveryId,
        result: Result<Option<String>, SinkError>,
    },
}

pub(super) struct Actor {
    pub(super) store: ReadingStore,
    pub(super) staging: Staging,
    pub(super) registry: PluginRegistry,
    pub(super) credentials: Arc<dyn ReadingCredentials>,
    pub(super) sink: Arc<dyn ReturnedDocumentSink>,
    pub(super) origins: Arc<dyn OriginGate>,
    pub(super) context: BusRpcContext,
    pub(super) broadcasts: mpsc::Sender<ReadingBroadcast>,
    pub(super) outcomes: mpsc::Sender<Outcome>,
    pub(super) network: Arc<Semaphore>,
    pub(super) checks_in_flight: HashSet<DeliveryId>,
    pub(super) returns_in_flight: HashSet<DeliveryId>,
    receiver: mpsc::Receiver<ReadingRequest>,
    outcome_rx: mpsc::Receiver<Outcome>,
}

impl Actor {
    pub(super) fn new(
        receiver: mpsc::Receiver<ReadingRequest>,
        store: ReadingStore,
        staging: Staging,
        registry: PluginRegistry,
        input: ReadingAppInput,
        context: BusRpcContext,
        broadcasts: mpsc::Sender<ReadingBroadcast>,
    ) -> Self {
        let (outcomes, outcome_rx) = mpsc::channel(64);
        Self {
            store,
            staging,
            registry,
            credentials: input.credentials,
            sink: input.sink,
            origins: input.origins,
            context,
            broadcasts,
            outcomes,
            network: Arc::new(Semaphore::new(4)),
            checks_in_flight: HashSet::new(),
            returns_in_flight: HashSet::new(),
            receiver,
            outcome_rx,
        }
    }

    async fn handle(&mut self, request: ReadingRequest) -> bool {
        use ReadingRequestPayload::*;
        let ReadingRequest { payload, reply_to } = request;
        let result = match payload {
            ListReadingDevices {} => self.list_devices().await,
            ListReadingAccounts {} => self.list_accounts().await,
            ListFromDevice { account_id } => {
                self.list_from_device(account_id, reply_to).await;
                return true;
            }
            ConnectReadingAccount { device, code } => {
                self.connect(device, code, reply_to);
                return true;
            }
            ReconnectReadingAccount { account_id, code } => {
                self.reconnect(account_id, code, reply_to);
                return true;
            }
            SaveReadingAccountSettings {
                account_id,
                folder,
                tag,
            } => self.save_settings(account_id, folder, tag).await,
            DisconnectReadingAccount { account_id } => self.disconnect(account_id).await,
            ForgetReadingAccount { account_id } => self.forget(account_id).await,
            SendToDevice {
                origin,
                account_id,
                path,
            } => self.send(origin, account_id, path).await,
            HandOffDocument {
                origin,
                account_id,
                path,
                reference,
            } => self.hand_off(origin, account_id, path, reference).await,
            ListDeliveries { origin } => self.list_deliveries(origin).await,
            ReadDeliveryByReference { reference } => self.read_delivery(reference).await,
            CancelDelivery { delivery_id } => self.cancel(delivery_id).await,
            RetryDelivery { delivery_id } => self.retry(delivery_id).await,
            ForgetReadingOrigin { origin } => self.forget_origin(origin).await,
            StartRuntime => {
                self.recover().await;
                self.start_check_pass().await;
                Ok(ReadingResponse::RuntimeStarted)
            }
            StopRuntime => {
                let _ = reply_to.send(Ok(ReadingResponse::RuntimeStopped));
                return false;
            }
        };
        let _ = reply_to.send(result);
        true
    }

    async fn outcome(&mut self, outcome: Outcome) {
        match outcome {
            Outcome::Paired {
                target,
                device,
                result,
                reply,
            } => self.finish_pairing(target, device, result, reply).await,
            Outcome::Uploaded { id, result } => self.finish_upload(id, result).await,
            Outcome::Checked { id, result } => self.finish_check(id, result).await,
            Outcome::ReturnFetched { id, result } => self.finish_return_fetch(id, result).await,
            Outcome::ReturnStored { id, result } => self.finish_return_store(id, result).await,
        }
    }
}

pub(super) async fn run_actor(mut actor: Actor) {
    let period = Duration::from_secs(60);
    let mut timer = interval_at(Instant::now() + period, period);
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut started = false;
    let mut pending = VecDeque::new();
    loop {
        tokio::select! {
            request = actor.receiver.recv() => match request {
                Some(request) => {
                    let starting = matches!(request.payload, ReadingRequestPayload::StartRuntime);
                    let stopping = matches!(request.payload, ReadingRequestPayload::StopRuntime);
                    if !started && !starting && !stopping {
                        if pending.len() < 64 {
                            pending.push_back(request);
                        } else {
                            let _ = request.reply_to.send(Err(ReadingError::InvalidState));
                        }
                        continue;
                    }
                    if !actor.handle(request).await { break; }
                    if starting && !started {
                        started = true;
                        while let Some(request) = pending.pop_front() {
                            if !actor.handle(request).await { return; }
                        }
                    }
                }
                None => break,
            },
            Some(outcome) = actor.outcome_rx.recv() => actor.outcome(outcome).await,
            _ = timer.tick(), if started => actor.start_check_pass().await,
        }
    }
}

#[cfg(test)]
mod tests;
