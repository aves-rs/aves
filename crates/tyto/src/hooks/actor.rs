use std::collections::HashMap;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use zeroize::Zeroizing;

use aves::utils::uuid::SpectaUuid;

use super::database::HooksStore;
use super::error::HooksError;
use super::intake::{HookIntake, HookOffer, HookOfferOutcome};
use super::listener::serve_hooks_listener;
use super::management::{HooksSourceRegistry, ListenerState};
use super::messages::{HooksRequest, HooksRequestPayload, HooksResponse};
use super::types::{EditHookSource, HookEndpoint, NewHookSource};

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
const REBIND_TIMEOUT: Duration = Duration::from_secs(1);
const REBIND_INTERVAL: Duration = Duration::from_millis(20);

struct Listener {
    generation: u64,
    address: SocketAddr,
    configured: HookEndpoint,
    shutdown: oneshot::Sender<()>,
}

pub(super) struct Actor {
    receiver: mpsc::Receiver<HooksRequest>,
    registry: HooksSourceRegistry,
    loaded: bool,
    running: bool,
    endpoint: Option<HookEndpoint>,
    listener: Option<Listener>,
    closing: HashMap<u64, SocketAddr>,
    generation: u64,
    stopped_generation: u64,
    intake: HookIntake,
    offer_tx: mpsc::Sender<HookOffer>,
    offer_rx: mpsc::Receiver<HookOffer>,
    exit_tx: mpsc::UnboundedSender<(u64, Result<(), HooksError>)>,
    exit_rx: mpsc::UnboundedReceiver<(u64, Result<(), HooksError>)>,
}

impl Actor {
    pub(super) async fn new(receiver: mpsc::Receiver<HooksRequest>, config_dir: PathBuf) -> Result<Self, HooksError> {
        let store = HooksStore::open(&config_dir).await.map_err(|error| {
            tracing::warn!(%error, "hooks store open failed");
            HooksError::Store
        })?;
        let mut registry = HooksSourceRegistry::new(store);
        let loaded = match registry.load().await {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(%error, "hooks source load failed");
                false
            }
        };
        let endpoint = if loaded {
            match registry.get_endpoint().await {
                Ok(endpoint) => endpoint,
                Err(error) => {
                    tracing::warn!(%error, "hooks endpoint load failed");
                    None
                }
            }
        } else {
            None
        };
        let (offer_tx, offer_rx) = mpsc::channel(64);
        let (exit_tx, exit_rx) = mpsc::unbounded_channel();
        Ok(Self {
            receiver,
            registry,
            loaded,
            running: false,
            endpoint,
            listener: None,
            closing: HashMap::new(),
            generation: 0,
            stopped_generation: 0,
            intake: HookIntake::new(),
            offer_tx,
            offer_rx,
            exit_tx,
            exit_rx,
        })
    }

    fn listener_state(&self) -> ListenerState {
        ListenerState {
            server_running: self.running,
            endpoint_configured: self.endpoint.is_some(),
            listener_bound: self.listener.is_some(),
        }
    }

    fn publish_sources(&mut self) {
        let sources = self.registry.published_sources(self.listener_state());
        self.intake.replace_sources(sources);
    }

    async fn bind(&mut self, endpoint: &HookEndpoint) -> Result<(TcpListener, SocketAddr, u64), HooksError> {
        let address: SocketAddr = endpoint
            .address
            .parse()
            .map_err(|error: std::net::AddrParseError| HooksError::InvalidEndpoint {
                reason: error.to_string(),
            })?;
        let deadline = tokio::time::Instant::now() + REBIND_TIMEOUT;
        let listener = loop {
            match TcpListener::bind(address).await {
                Ok(listener) => break listener,
                Err(error) => {
                    let closing_on_port = self
                        .closing
                        .values()
                        .any(|closing| closing.port() == address.port());
                    let now = tokio::time::Instant::now();
                    if error.kind() != ErrorKind::AddrInUse || !closing_on_port || now >= deadline {
                        return Err(HooksError::InvalidEndpoint {
                            reason: error.to_string(),
                        });
                    }
                    tokio::time::sleep(REBIND_INTERVAL.min(deadline - now)).await;
                }
            }
        };
        let actual = listener
            .local_addr()
            .map_err(|error| HooksError::InvalidEndpoint {
                reason: error.to_string(),
            })?;
        self.generation = self
            .generation
            .checked_add(1)
            .expect("hooks listener generation exhausted");
        Ok((listener, actual, self.generation))
    }

    fn install_listener(&mut self, socket: TcpListener, address: SocketAddr, generation: u64, endpoint: HookEndpoint) {
        let handle = serve_hooks_listener(socket, generation, self.intake.subscribe(), self.offer_tx.clone());
        let (shutdown, mut shutdown_rx) = oneshot::channel();
        let exits = self.exit_tx.clone();
        tokio::spawn(async move {
            let mut task = handle.task;
            let result = tokio::select! {
                result = &mut task => result,
                _ = &mut shutdown_rx => {
                    let _ = handle.shutdown.send(());
                    match tokio::time::timeout(SHUTDOWN_TIMEOUT, &mut task).await {
                        Ok(result) => result,
                        Err(_) => {
                            task.abort();
                            task.await
                        }
                    }
                }
            };
            let result = match result {
                Ok(Ok(())) => Ok(()),
                Ok(Err(error)) => Err(HooksError::InvalidEndpoint {
                    reason: error.to_string(),
                }),
                Err(error) => Err(HooksError::InvalidEndpoint {
                    reason: error.to_string(),
                }),
            };
            let _ = exits.send((generation, result));
        });
        self.listener = Some(Listener {
            generation,
            address,
            configured: endpoint,
            shutdown,
        });
        self.publish_sources();
        self.intake.bound(generation);
    }

    fn close_listener(&mut self) {
        if let Some(listener) = self.listener.take() {
            self.closing.insert(listener.generation, listener.address);
            self.intake.listener_exited(listener.generation);
            self.publish_sources();
            let _ = listener.shutdown.send(());
        } else {
            self.publish_sources();
        }
    }

    async fn start_server(&mut self) -> Result<HooksResponse, HooksError> {
        if !self.running {
            while let Ok(offer) = self.offer_rx.try_recv() {
                let _ = offer.reply_to.send(HookOfferOutcome::IntakeClosed);
            }
        }
        self.running = true;
        if !self.loaded {
            self.registry.load().await?;
            self.loaded = true;
        }
        if self.listener.is_some() {
            return Ok(HooksResponse::Success);
        }
        self.endpoint = self.registry.get_endpoint().await?;
        if let Some(endpoint) = self.endpoint.clone() {
            match self.bind(&endpoint).await {
                Ok((socket, address, generation)) => self.install_listener(socket, address, generation, endpoint),
                Err(error) => {
                    tracing::warn!(%error, "hooks listener bind failed at start");
                    self.publish_sources();
                    return Err(error);
                }
            }
        } else {
            self.publish_sources();
        }
        Ok(HooksResponse::Success)
    }

    async fn stop_server(&mut self) -> Result<HooksResponse, HooksError> {
        self.running = false;
        self.stopped_generation = self.generation;
        self.intake.stop();
        self.close_listener();
        while let Ok(offer) = self.offer_rx.try_recv() {
            let _ = offer.reply_to.send(HookOfferOutcome::IntakeClosed);
        }
        self.registry.maintain().await;
        Ok(HooksResponse::Success)
    }

    async fn set_endpoint(&mut self, endpoint: HookEndpoint) -> Result<HooksResponse, HooksError> {
        self.registry.list_sources()?;
        let parsed: SocketAddr = endpoint
            .address
            .parse()
            .map_err(|error: std::net::AddrParseError| HooksError::InvalidEndpoint {
                reason: error.to_string(),
            })?;
        let same = self
            .listener
            .as_ref()
            .is_some_and(|listener| listener.configured == endpoint || listener.address == parsed);
        let staged = if self.running && !same {
            Some(self.bind(&endpoint).await?)
        } else {
            None
        };
        self.registry.set_endpoint(&endpoint).await?;
        self.endpoint = Some(endpoint.clone());
        if let Some((socket, address, generation)) = staged {
            self.close_listener();
            self.install_listener(socket, address, generation, endpoint);
        } else {
            self.publish_sources();
        }
        Ok(HooksResponse::Success)
    }

    async fn clear_endpoint(&mut self) -> Result<HooksResponse, HooksError> {
        self.registry.clear_endpoint().await?;
        self.endpoint = None;
        self.close_listener();
        Ok(HooksResponse::Success)
    }

    fn listener_exited(&mut self, generation: u64, result: Result<(), HooksError>) {
        self.closing.remove(&generation);
        if self
            .listener
            .as_ref()
            .is_some_and(|listener| listener.generation == generation)
        {
            self.listener.take();
            self.intake.listener_exited(generation);
            self.publish_sources();
            let error = result.err().unwrap_or_else(|| HooksError::InvalidEndpoint {
                reason: "listener exited unexpectedly".into(),
            });
            tracing::warn!(%error, generation, "hooks listener exited");
        } else {
            tracing::debug!(generation, "superseded hooks listener exited");
        }
    }

    async fn create_source(&mut self, input: NewHookSource) -> Result<HooksResponse, HooksError> {
        let source = self.registry.create_source(input).await?;
        self.publish_sources();
        Ok(HooksResponse::Source { source })
    }

    async fn edit_source(&mut self, id: SpectaUuid, input: EditHookSource) -> Result<HooksResponse, HooksError> {
        let source = self.registry.edit_source(id, input).await?;
        self.publish_sources();
        Ok(HooksResponse::Source { source })
    }

    async fn set_source_enabled(&mut self, id: SpectaUuid, enabled: bool) -> Result<HooksResponse, HooksError> {
        self.registry.set_source_enabled(id, enabled).await?;
        self.publish_sources();
        Ok(HooksResponse::Success)
    }

    async fn delete_source(&mut self, id: SpectaUuid) -> Result<HooksResponse, HooksError> {
        self.registry.delete_source(id).await?;
        self.publish_sources();
        Ok(HooksResponse::Success)
    }

    async fn supply_secret(
        &mut self,
        secret_ref: String,
        secret: Zeroizing<String>,
    ) -> Result<HooksResponse, HooksError> {
        self.registry.supply_secret(secret_ref, secret).await?;
        self.publish_sources();
        Ok(HooksResponse::Success)
    }

    async fn remove_secret(&mut self, secret_ref: String) -> Result<HooksResponse, HooksError> {
        self.registry.remove_secret(&secret_ref).await?;
        self.publish_sources();
        Ok(HooksResponse::Success)
    }

    async fn handle_message(&mut self, request: HooksRequest) {
        let result = match request.payload {
            HooksRequestPayload::StartServer => self.start_server().await,
            HooksRequestPayload::StopServer => self.stop_server().await,
            HooksRequestPayload::ListSources => self
                .registry
                .list_sources()
                .map(|sources| HooksResponse::Sources { sources }),
            HooksRequestPayload::CreateSource { input } => self.create_source(input).await,
            HooksRequestPayload::EditSource { id, input } => self.edit_source(id, input).await,
            HooksRequestPayload::EnableSource { id } => self.set_source_enabled(id, true).await,
            HooksRequestPayload::DisableSource { id } => self.set_source_enabled(id, false).await,
            HooksRequestPayload::DeleteSource { id } => self.delete_source(id).await,
            HooksRequestPayload::ReadEndpoint => self
                .registry
                .get_endpoint()
                .await
                .map(|endpoint| HooksResponse::Endpoint { endpoint }),
            HooksRequestPayload::SetEndpoint { endpoint } => self.set_endpoint(endpoint).await,
            HooksRequestPayload::ClearEndpoint => self.clear_endpoint().await,
            HooksRequestPayload::SupplySecret { secret_ref, secret } => self.supply_secret(secret_ref, secret).await,
            HooksRequestPayload::RemoveSecret { secret_ref } => self.remove_secret(secret_ref).await,
            HooksRequestPayload::DiscoverSources => Ok(HooksResponse::Discovery {
                discovery: self.registry.discovery(self.listener_state()),
            }),
            HooksRequestPayload::LookupSource { id } => self
                .registry
                .lookup(id, self.listener_state())
                .map(|lookup| HooksResponse::Lookup { lookup }),
            HooksRequestPayload::TakeReceipts { count } => Ok(HooksResponse::Receipts {
                receipts: self.intake.take(count as usize),
            }),
        };
        let _ = request.reply_to.send(result);
    }
}

pub(super) async fn run_actor(mut actor: Actor) {
    loop {
        tokio::select! {
            request = actor.receiver.recv() => {
                let Some(request) = request else { break; };
                actor.handle_message(request).await;
            }
            Some(offer) = actor.offer_rx.recv() => {
                if offer.generation <= actor.stopped_generation {
                    let _ = offer.reply_to.send(HookOfferOutcome::IntakeClosed);
                } else {
                    actor.intake.accept(offer);
                }
            }
            Some((generation, result)) = actor.exit_rx.recv() => actor.listener_exited(generation, result),
        }
    }
    let _ = actor.stop_server().await;
}

#[cfg(test)]
mod tests;
