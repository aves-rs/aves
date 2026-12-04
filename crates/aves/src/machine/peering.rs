use std::{
    collections::{HashMap, HashSet},
    fmt,
    future::Future,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc, Mutex as StdMutex, OnceLock, Weak,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use iroh::{
    Endpoint, EndpointAddr, RelayMode, SecretKey,
    endpoint::{
        AfterHandshakeOutcome, Connection, EndpointHooks, PortmapperConfig, RecvStream, SendStream,
        WeakConnectionHandle, presets,
    },
    protocol::{AcceptError, ProtocolHandler, Router},
};
use iroh_blobs::{
    BlobsProtocol,
    api::Store,
    store::{
        GcConfig,
        fs::{FsStore, options::Options},
    },
};
use iroh_docs::{
    NamespaceId,
    api::{Doc, DocsApi},
    protocol::Docs,
};
use iroh_gossip::net::Gossip;
use thiserror::Error;
use tokio::sync::{Mutex, RwLock, mpsc, watch};

use crate::auth::{
    AUTH_ALPN, AuthAdmissionRegistry, AuthCapability, AuthFirstContactHandler, AuthSudoService, MachineIssuerId,
    NativeProtocol, PairingCoordinator, PairingOwner, messages::IssuePeerJwtInput,
};
use crate::bus::{
    BusControlError, IrohProtocolHandler, RemoteOperationError, RemoteOperationReply, RemoteOperationRequest, call,
};

/// Native handles rebuilt together when peer connectivity changes.
pub struct MachineNativeServices {
    pub docs_api: DocsApi,
    pub endpoint: Endpoint,
    pub gossip: Option<Gossip>,
    pub open_documents: Mutex<HashMap<NamespaceId, Doc>>,
    pub sync_peers: Mutex<HashMap<NamespaceId, EndpointAddr>>,
}

/// Peer transport handles published by the Machine domain.
pub trait MachinePeerService: Send + Sync {
    /// Returns a consistent snapshot of the current endpoint and gossip handle.
    fn transport(&self) -> Pin<Box<dyn Future<Output = (Endpoint, Option<Gossip>)> + Send + '_>>;

    /// Subscribes to native transport replacement notifications.
    fn subscribe_native_changes(&self) -> watch::Receiver<()>;
}

/// Shared native storage and peer transport services owned by the runtime.
///
/// Native handles may be replaced when connectivity changes. Obtain fresh handles
/// for new work; their lifecycle remains owned by the runtime.
#[derive(Clone)]
pub struct MachinePeerServices {
    pub blobs: FsStore,
    pub native: Arc<RwLock<MachineNativeServices>>,
    pub connectivity: PeerConnectivity,
    native_changes: watch::Sender<()>,
}

/// Failures while using a peer pipe.
#[derive(Debug, Error)]
pub enum PeerPipeError {
    /// Machine revoked or replaced this pipe.
    #[error("peer pipe was cancelled")]
    Cancelled,
    /// The underlying stream failed.
    #[error("peer pipe stream failed: {0}")]
    Stream(#[source] Box<dyn std::error::Error + Send + Sync>),
}

/// A revocable sending half of a peer pipe.
pub struct PeerPipeSend {
    stream: SendStream,
    cancel: watch::Sender<bool>,
}

impl PeerPipeSend {
    /// Writes a complete buffer unless the pipe is revoked or replaced.
    pub async fn write_all(&mut self, bytes: &[u8]) -> Result<(), PeerPipeError> {
        let mut cancelled = self.cancel.subscribe();
        if *cancelled.borrow() {
            return Err(PeerPipeError::Cancelled);
        }
        tokio::select! {
            biased;
            _ = cancelled.wait_for(|value| *value) => Err(PeerPipeError::Cancelled),
            result = self.stream.write_all(bytes) => result.map_err(|error| {
                self.cancel.send_replace(true);
                PeerPipeError::Stream(Box::new(error))
            }),
        }
    }
}

impl Drop for PeerPipeSend {
    fn drop(&mut self) {
        self.cancel.send_replace(true);
        let _ = self.stream.reset(0u32.into());
    }
}

/// A revocable receiving half of a peer pipe.
pub struct PeerPipeRecv {
    stream: RecvStream,
    cancel: watch::Sender<bool>,
}

impl PeerPipeRecv {
    /// Reads a complete buffer unless the pipe is revoked or replaced.
    pub async fn read_exact(&mut self, bytes: &mut [u8]) -> Result<(), PeerPipeError> {
        let mut cancelled = self.cancel.subscribe();
        if *cancelled.borrow() {
            return Err(PeerPipeError::Cancelled);
        }
        tokio::select! {
            biased;
            _ = cancelled.wait_for(|value| *value) => Err(PeerPipeError::Cancelled),
            result = self.stream.read_exact(bytes) => result.map_err(|error| {
                self.cancel.send_replace(true);
                PeerPipeError::Stream(Box::new(error))
            }),
        }
    }
}

impl Drop for PeerPipeRecv {
    fn drop(&mut self) {
        self.cancel.send_replace(true);
        let _ = self.stream.stop(0u32.into());
    }
}

/// One established, peer-scoped pipe delivered to the registered consumer.
pub struct PeerPipe {
    /// Authenticated remote machine.
    pub peer: MachineIssuerId,
    /// Outbound half.
    pub send: PeerPipeSend,
    /// Inbound half.
    pub recv: PeerPipeRecv,
}

impl MachinePeerServices {
    /// Dials one admitted peer on the gossip transport. The endpoint hook delivers
    /// the resulting pipe to the existing consumer; the caller owns retry policy.
    pub async fn redial(&self, peer: &MachineIssuerId) -> Result<(), PeerPipeError> {
        let controller = self
            .connectivity
            .0
            .controller
            .get()
            .and_then(Weak::upgrade)
            .ok_or(PeerPipeError::Cancelled)?;
        if !self.connectivity.is_enabled()
            || !controller
                .registry
                .allows_protocol(peer, NativeProtocol::Gossip)
        {
            return Err(PeerPipeError::Cancelled);
        }
        let (endpoint, gossip) = self.transport().await;
        let gossip = gossip.ok_or(PeerPipeError::Cancelled)?;
        let connection = endpoint
            .connect(peer.public_key(), iroh_gossip::net::GOSSIP_ALPN)
            .await
            .map_err(|error| PeerPipeError::Stream(Box::new(error)))?;
        let watcher = track_connection(&controller.registry, &connection, NativeProtocol::Gossip)
            .ok_or(PeerPipeError::Cancelled)?;
        if let Err(error) = gossip.handle_connection(connection.clone()).await {
            connection.close(1u32.into(), b"gossip unavailable");
            watcher.abort();
            return Err(PeerPipeError::Stream(Box::new(error)));
        }
        Ok(())
    }

    /// Registers the consumer of peer pipes, replacing the previous consumer.
    pub fn register_pipe_consumer(&self, consumer: impl Fn(PeerPipe) + Send + Sync + 'static) {
        let connections = &self.connectivity.0.gossip_connections;
        *connections
            .consumer
            .lock()
            .expect("pipe consumer lock poisoned") = Some(Arc::new(consumer));
        connections
            .consumer_generation
            .fetch_add(1, Ordering::Release);
        connections.changes.send_replace(());
    }

    /// Waits until the requested machine has a validated pipe.
    pub async fn wait_pipe_ready(&self, peer: MachineIssuerId) -> Result<(), PeerPipeError> {
        let mut ready = self.connectivity.0.gossip_connections.ready.subscribe();
        ready
            .wait_for(|peers| peers.contains(&peer))
            .await
            .map(|_| ())
            .map_err(|_| PeerPipeError::Cancelled)
    }

    /// Subscribes to the current set of machines with validated pipes.
    pub fn subscribe_pipe_ready(&self) -> watch::Receiver<Vec<MachineIssuerId>> {
        self.connectivity.0.gossip_connections.ready.subscribe()
    }

    /// Returns the current endpoint; connectivity changes can replace it.
    #[cfg(test)]
    pub async fn endpoint(&self) -> Endpoint {
        self.native.read().await.endpoint.clone()
    }

    pub fn notify_native_changed(&self) {
        self.native_changes.send_replace(());
    }

    #[cfg(test)]
    pub fn new(blobs: FsStore, docs_api: DocsApi, endpoint: Endpoint, connectivity: PeerConnectivity) -> Self {
        Self::new_with_gossip(blobs, docs_api, endpoint, None, connectivity)
    }

    pub fn new_with_gossip(
        blobs: FsStore,
        docs_api: DocsApi,
        endpoint: Endpoint,
        gossip: Option<Gossip>,
        connectivity: PeerConnectivity,
    ) -> Self {
        Self {
            blobs,
            native: Arc::new(RwLock::new(MachineNativeServices {
                docs_api,
                endpoint,
                gossip,
                open_documents: Mutex::new(HashMap::new()),
                sync_peers: Mutex::new(HashMap::new()),
            })),
            connectivity,
            native_changes: watch::channel(()).0,
        }
    }

    pub async fn start_server(&self) -> Result<(), BusControlError> {
        self.connectivity.set_server_running(true).await
    }

    pub async fn stop_server(&self) -> Result<(), BusControlError> {
        self.connectivity.set_server_running(false).await
    }
}

impl MachinePeerService for MachinePeerServices {
    fn transport(&self) -> Pin<Box<dyn Future<Output = (Endpoint, Option<Gossip>)> + Send + '_>> {
        Box::pin(async move {
            let native = self.native.read().await;
            (native.endpoint.clone(), native.gossip.clone())
        })
    }

    fn subscribe_native_changes(&self) -> watch::Receiver<()> {
        self.native_changes.subscribe()
    }
}

/// Process-wide gate for native Iroh peer connectivity.
#[derive(Clone)]
pub struct PeerConnectivity(Arc<ConnectivityState>);

struct ConnectivityState {
    enabled: AtomicBool,
    controller: OnceLock<Weak<ConnectivityController>>,
    gossip_connections: Arc<GossipConnections>,
}

type PipeConsumer = Arc<dyn Fn(PeerPipe) + Send + Sync>;

/// Observes Gossip handshakes without extending the lifetime of their connections.
struct GossipConnections {
    peers: StdMutex<HashMap<iroh::PublicKey, HashMap<usize, WeakConnectionHandle>>>,
    handshake_sequence: AtomicUsize,
    changes: watch::Sender<()>,
    ready: watch::Sender<Vec<MachineIssuerId>>,
    consumer: StdMutex<Option<PipeConsumer>>,
    consumer_generation: AtomicU64,
}

impl fmt::Debug for GossipConnections {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GossipConnections")
            .finish_non_exhaustive()
    }
}

impl Default for GossipConnections {
    fn default() -> Self {
        Self {
            peers: StdMutex::new(HashMap::new()),
            handshake_sequence: AtomicUsize::new(0),
            changes: watch::channel(()).0,
            ready: watch::channel(Vec::new()).0,
            consumer: StdMutex::new(None),
            consumer_generation: AtomicU64::new(0),
        }
    }
}

#[derive(Debug, Clone)]
struct GossipConnectionHook(Arc<GossipConnections>);

impl EndpointHooks for GossipConnectionHook {
    async fn after_handshake(&self, connection: &Connection) -> AfterHandshakeOutcome {
        if connection.alpn() != iroh_gossip::net::GOSSIP_ALPN {
            return AfterHandshakeOutcome::Accept;
        }
        let peer = connection.remote_id();
        let id = self.0.handshake_sequence.fetch_add(1, Ordering::Relaxed);
        let weak = connection.weak_handle();
        let closed = weak.closed();
        self.0
            .peers
            .lock()
            .expect("gossip connection lock poisoned")
            .entry(peer)
            .or_default()
            .insert(id, weak);
        self.0.changes.send_replace(());
        let connections = self.0.clone();
        tokio::spawn(async move {
            closed.await;
            let mut peers = connections
                .peers
                .lock()
                .expect("gossip connection lock poisoned");
            if let Some(entries) = peers.get_mut(&peer) {
                entries.remove(&id);
                if entries.is_empty() {
                    peers.remove(&peer);
                }
            }
            drop(peers);
            connections.changes.send_replace(());
        });
        AfterHandshakeOutcome::Accept
    }
}

const PIPE_BOOTSTRAP: &[u8] = b"aves-peer-pipe\x01";

enum PipeEvent {
    OpenFailed(iroh::PublicKey, usize, u64),
    Candidate(iroh::PublicKey, usize, u64, SendStream, RecvStream),
    Ended(iroh::PublicKey, u64),
}

#[derive(Default)]
struct PeerPipeState {
    generation: u64,
    accepts: HashMap<usize, tokio::task::JoinHandle<()>>,
    opening: Option<(usize, tokio::task::JoinHandle<()>)>,
    failed: HashSet<usize>,
    active: Option<(usize, u64, watch::Sender<bool>)>,
}

impl PeerPipeState {
    fn stop(&mut self) {
        for (_, task) in self.accepts.drain() {
            task.abort();
        }
        if let Some((_, task)) = self.opening.take() {
            task.abort();
        }
        if let Some((_, _, cancel)) = self.active.take() {
            cancel.send_replace(true);
        }
    }
}

impl Drop for PeerPipeState {
    fn drop(&mut self) {
        self.stop();
    }
}

struct PipeReadyGuard(watch::Sender<Vec<MachineIssuerId>>);

impl Drop for PipeReadyGuard {
    fn drop(&mut self) {
        self.0.send_replace(Vec::new());
    }
}

/// Reconciles admission and observed Gossip connections without polling.
async fn run_peer_pipes(connections: Arc<GossipConnections>, registry: AuthAdmissionRegistry, local: iroh::PublicKey) {
    let _ready_guard = PipeReadyGuard(connections.ready.clone());
    let mut changes = connections.changes.subscribe();
    let mut generation = registry.subscribe_generation();
    let (events, mut received) = mpsc::channel(64);
    let mut peers: HashMap<iroh::PublicKey, PeerPipeState> = HashMap::new();
    let mut serial = 0u64;
    let mut consumer_generation = connections.consumer_generation.load(Ordering::Acquire);
    loop {
        let current_consumer = connections.consumer_generation.load(Ordering::Acquire);
        if current_consumer != consumer_generation {
            peers.clear();
            consumer_generation = current_consumer;
        }
        let observed = connections
            .peers
            .lock()
            .expect("gossip connection lock poisoned")
            .clone();
        let has_consumer = connections
            .consumer
            .lock()
            .expect("pipe consumer lock poisoned")
            .is_some();
        peers.retain(|peer, state| {
            let admitted = observed.contains_key(peer)
                && registry.allows_protocol(&MachineIssuerId::from(*peer), NativeProtocol::Gossip)
                && has_consumer;
            if !admitted {
                state.stop();
            }
            admitted
        });
        for (peer, entries) in &observed {
            if !has_consumer || !registry.allows_protocol(&MachineIssuerId::from(*peer), NativeProtocol::Gossip) {
                continue;
            }
            let state = peers.entry(*peer).or_insert_with(|| {
                serial = serial.wrapping_add(1);
                let mut state = PeerPipeState::default();
                state.generation = serial;
                state
            });
            state.accepts.retain(|id, task| {
                if entries.contains_key(id) {
                    true
                } else {
                    task.abort();
                    false
                }
            });
            state.failed.retain(|id| entries.contains_key(id));
            if state
                .opening
                .as_ref()
                .is_some_and(|(id, _)| !entries.contains_key(id))
                && let Some((_, task)) = state.opening.take()
            {
                task.abort();
            }
            if state
                .active
                .as_ref()
                .is_some_and(|(id, _, _)| !entries.contains_key(id))
                && let Some((_, _, cancel)) = state.active.take()
            {
                cancel.send_replace(true);
            }
            if local.as_bytes() > peer.as_bytes() {
                if state.opening.is_none()
                    && let Some((id, weak)) = entries
                        .iter()
                        .filter(|(id, _)| !state.failed.contains(*id))
                        .max_by_key(|(id, _)| **id)
                    && state
                        .active
                        .as_ref()
                        .is_none_or(|(active, _, _)| id > active)
                {
                    let id = *id;
                    state.opening = Some((
                        id,
                        tokio::spawn(open_peer_pipe(
                            *peer,
                            id,
                            state.generation,
                            weak.clone(),
                            events.clone(),
                        )),
                    ));
                }
            } else if local != *peer {
                for (id, weak) in entries {
                    let generation = state.generation;
                    state.accepts.entry(*id).or_insert_with(|| {
                        tokio::spawn(accept_peer_pipes(*peer, *id, generation, weak.clone(), events.clone()))
                    });
                }
            }
        }
        connections.ready.send_replace(
            peers
                .iter()
                .filter_map(|(peer, state)| state.active.as_ref().map(|_| MachineIssuerId::from(*peer)))
                .collect(),
        );

        tokio::select! {
            changed = changes.changed() => if changed.is_err() { break; },
            changed = generation.changed() => if changed.is_err() { break; },
            event = received.recv() => match event {
                Some(PipeEvent::OpenFailed(peer, id, generation)) => {
                    if let Some(state) = peers.get_mut(&peer)
                        && state.generation == generation && state.opening.as_ref().is_some_and(|(opening, _)| *opening == id) {
                        state.opening.take();
                        state.failed.insert(id);
                    }
                }
                Some(PipeEvent::Candidate(peer, id, generation, mut send, mut recv)) => {
                    let admitted = registry.allows_protocol(&MachineIssuerId::from(peer), NativeProtocol::Gossip);
                    let live = connections.peers.lock().expect("gossip connection lock poisoned")
                        .get(&peer).is_some_and(|entries| entries.contains_key(&id));
                    let consumer = connections.consumer.lock().expect("pipe consumer lock poisoned").clone();
                    if let Some(state) = peers.get_mut(&peer) {
                        if state.generation == generation && state.opening.as_ref().is_some_and(|(opening, _)| *opening == id) {
                            state.opening.take();
                        }
                        if state.generation == generation && admitted && live
                            && let Some(consumer) = consumer {
                            if let Some((_, _, previous)) = state.active.take() {
                                previous.send_replace(true);
                            }
                            serial = serial.wrapping_add(1);
                            let (cancel, mut cancelled) = watch::channel(false);
                            state.active = Some((id, serial, cancel.clone()));
                            let notify = events.clone();
                            let token = serial;
                            tokio::spawn(async move {
                                let _ = cancelled.wait_for(|value| *value).await;
                                let _ = notify.send(PipeEvent::Ended(peer, token)).await;
                            });
                            consumer(PeerPipe {
                                peer: MachineIssuerId::from(peer),
                                send: PeerPipeSend { stream: send, cancel: cancel.clone() },
                                recv: PeerPipeRecv { stream: recv, cancel },
                            });
                            continue;
                        }
                    }
                    let _ = send.reset(0u32.into());
                    let _ = recv.stop(0u32.into());
                }
                Some(PipeEvent::Ended(peer, token)) => {
                    if let Some(state) = peers.get_mut(&peer)
                        && state.active.as_ref().is_some_and(|(_, current, _)| *current == token) {
                        state.active.take();
                    }
                }
                None => break,
            },
        }
    }
    for state in peers.values_mut() {
        state.stop();
    }
    connections.ready.send_replace(Vec::new());
}

async fn open_peer_pipe(
    peer: iroh::PublicKey,
    id: usize,
    generation: u64,
    weak: WeakConnectionHandle,
    events: mpsc::Sender<PipeEvent>,
) {
    let result = async {
        let connection = weak.upgrade()?;
        let (mut send, recv) = connection.open_bi().await.ok()?;
        if send.write_all(PIPE_BOOTSTRAP).await.is_err() {
            return None;
        }
        Some((send, recv))
    }
    .await;
    let event = match result {
        Some((send, recv)) => PipeEvent::Candidate(peer, id, generation, send, recv),
        None => PipeEvent::OpenFailed(peer, id, generation),
    };
    let _ = events.send(event).await;
}

async fn accept_peer_pipes(
    peer: iroh::PublicKey,
    id: usize,
    generation: u64,
    weak: WeakConnectionHandle,
    events: mpsc::Sender<PipeEvent>,
) {
    loop {
        let Some(connection) = weak.upgrade() else {
            break;
        };
        let Ok((mut send, mut recv)) = connection.accept_bi().await else {
            break;
        };
        drop(connection);
        let mut bootstrap = [0u8; PIPE_BOOTSTRAP.len()];
        let valid = tokio::time::timeout(Duration::from_secs(5), recv.read_exact(&mut bootstrap)).await;
        if !matches!(valid, Ok(Ok(()))) || bootstrap.as_slice() != PIPE_BOOTSTRAP {
            let _ = send.reset(0u32.into());
            let _ = recv.stop(0u32.into());
            continue;
        }
        if events
            .send(PipeEvent::Candidate(peer, id, generation, send, recv))
            .await
            .is_err()
        {
            break;
        }
    }
}

impl fmt::Debug for PeerConnectivity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PeerConnectivity")
            .field("enabled", &self.is_enabled())
            .finish()
    }
}

impl PeerConnectivity {
    /// Creates a connectivity gate with the requested initial state.
    pub fn new(enabled: bool) -> Self {
        Self(Arc::new(ConnectivityState {
            enabled: AtomicBool::new(enabled),
            controller: OnceLock::new(),
            gossip_connections: Arc::new(GossipConnections::default()),
        }))
    }

    /// Applies a live transport transition before acknowledging the new state.
    pub async fn set_enabled(&self, enabled: bool) -> Result<(), BusControlError> {
        self.transition(ConnectivityChange::Preference(enabled))
            .await
    }

    async fn set_server_running(&self, running: bool) -> Result<(), BusControlError> {
        self.transition(ConnectivityChange::Server(running)).await
    }

    async fn transition(&self, change: ConnectivityChange) -> Result<(), BusControlError> {
        let controller = self
            .0
            .controller
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(|| BusControlError::Serve {
                protocol: "iroh",
                source: Box::new(IrohSubstrateError::Stopped),
            })?;
        tokio::spawn(async move { controller.transition(change).await })
            .await
            .map_err(|source| BusControlError::Join {
                protocol: "iroh",
                source,
            })?
            .map_err(|source| BusControlError::Serve {
                protocol: "iroh",
                source: Box::new(source),
            })
    }

    /// Returns whether native peer networking is currently enabled.
    pub fn is_enabled(&self) -> bool {
        self.0.enabled.load(Ordering::Acquire)
    }
}

#[derive(Clone)]
struct GatedGossip {
    gossip: Gossip,
    connectivity: PeerConnectivity,
    registry: AuthAdmissionRegistry,
}

impl fmt::Debug for GatedGossip {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("GatedGossip").finish()
    }
}

impl ProtocolHandler for GatedGossip {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        if !self.connectivity.is_enabled() {
            connection.close(0u32.into(), b"peer connectivity disabled");
            return Ok(());
        }
        let Some(watcher) = track_connection(&self.registry, &connection, NativeProtocol::Gossip) else {
            return Ok(());
        };
        let result = self.gossip.accept(connection.clone()).await;
        if result.is_err() {
            connection.close(1u32.into(), b"protocol handler failed");
            watcher.abort();
        }
        result
    }

    async fn shutdown(&self) {
        let _ = self.gossip.shutdown().await;
    }
}

/// The single native iroh substrate owned by Machine.
pub struct IrohSubstrate {
    endpoint: Endpoint,
    gossip: Gossip,
    blob_protocol: BlobsProtocol,
    docs_protocol: Docs,
    connectivity: PeerConnectivity,
    root: PathBuf,
    secret_key: SecretKey,
    services: MachinePeerServices,
}

pub struct RunningIrohSubstrate {
    controller: Arc<ConnectivityController>,
}

struct ConnectivityController {
    root: PathBuf,
    secret_key: SecretKey,
    services: MachinePeerServices,
    bus: Option<IrohProtocolHandler>,
    auth: AuthFirstContactHandler,
    pairing: PairingOwner,
    registry: AuthAdmissionRegistry,
    pipe_task: tokio::task::JoinHandle<()>,
    lifecycle: tokio::sync::Mutex<ConnectivityLifecycle>,
}

struct ConnectivityLifecycle {
    router: Option<Router>,
    stopped: bool,
    server_running: bool,
    preference: bool,
}

enum ConnectivityChange {
    Preference(bool),
    Server(bool),
}

#[derive(Clone, Debug)]
struct PersistentBlobs {
    blobs: BlobsProtocol,
    registry: AuthAdmissionRegistry,
}

impl ProtocolHandler for PersistentBlobs {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        let Some(watcher) = track_connection(&self.registry, &connection, NativeProtocol::Blobs) else {
            return Ok(());
        };
        let result = self.blobs.accept(connection.clone()).await;
        watcher.abort();
        if result.is_err() {
            connection.close(1u32.into(), b"protocol handler failed");
        }
        result
    }
}

fn track_connection(
    registry: &AuthAdmissionRegistry,
    connection: &Connection,
    protocol: NativeProtocol,
) -> Option<tokio::task::JoinHandle<()>> {
    let mut generation = registry.subscribe_generation();
    let peer = MachineIssuerId::from(connection.remote_id());
    let registration = registry.register_connection(peer.clone(), protocol, connection.clone());
    if !registry.allows_protocol(&peer, protocol) {
        connection.close(1u32.into(), b"peer protocol grant revoked");
        return None;
    }
    let registry = registry.clone();
    let connection = connection.clone();
    Some(tokio::spawn(async move {
        let _registration = registration;
        loop {
            tokio::select! {
                _ = connection.closed() => break,
                changed = generation.changed() => {
                    if changed.is_err() || !registry.allows_protocol(&peer, protocol) {
                        connection.close(1u32.into(), b"peer protocol grant revoked");
                        break;
                    }
                }
            }
        }
    }))
}

impl IrohSubstrate {
    pub async fn prepare(
        root: &Path,
        secret_key: &SecretKey,
        connectivity: PeerConnectivity,
    ) -> Result<Self, IrohSubstrateError> {
        let blob_root = root.join("flow-workspace-blobs");
        let mut options = Options::new(&blob_root);
        options.gc = Some(GcConfig {
            interval: Duration::from_secs(3600),
            add_protected: None,
        });
        let blobs = FsStore::load_with_opts(blob_root.join("blobs.db"), options)
            .await
            .map_err(|source| IrohSubstrateError::Blob {
                source: Box::new(source),
            })?;
        std::fs::create_dir_all(root.join("flow-workspace-docs")).map_err(|source| IrohSubstrateError::DocsIo {
            source: Box::new(source),
        })?;

        let endpoint = bind_endpoint(
            secret_key,
            connectivity.is_enabled(),
            connectivity.0.gossip_connections.clone(),
        )
        .await?;
        // Sync responses contain up to 10 MiB of raw bytes, expanded by JSON encoding.
        let gossip = Gossip::builder()
            .max_message_size(64 * 1024 * 1024)
            .spawn(endpoint.clone());
        let blob_store: Store = blobs.clone().into();
        let docs = Docs::persistent(root.join("flow-workspace-docs"))
            .spawn(endpoint.clone(), blob_store.clone(), gossip.clone())
            .await
            .map_err(|error| IrohSubstrateError::Docs { error })?;
        let docs_api = docs.api().clone();
        let blob_protocol = BlobsProtocol::new(&blob_store, None);
        let services = MachinePeerServices::new_with_gossip(
            blobs.clone(),
            docs_api.clone(),
            endpoint.clone(),
            Some(gossip.clone()),
            connectivity.clone(),
        );

        Ok(Self {
            endpoint,
            gossip,
            blob_protocol,
            docs_protocol: docs,
            connectivity,
            root: root.to_path_buf(),
            secret_key: secret_key.clone(),
            services,
        })
    }

    pub fn peer_services(&self) -> MachinePeerServices {
        self.services.clone()
    }

    pub fn start(
        self,
        bus: Option<IrohProtocolHandler>,
        auth: AuthFirstContactHandler,
        pairing: PairingOwner,
        registry: AuthAdmissionRegistry,
    ) -> RunningIrohSubstrate {
        let Self {
            endpoint,
            blob_protocol,
            docs_protocol,
            gossip,
            connectivity,
            root,
            secret_key,
            services,
            ..
        } = self;
        let router = start_router(RouterConfig {
            endpoint,
            bus: bus.clone(),
            auth: auth.clone(),
            blobs: blob_protocol,
            docs: docs_protocol,
            gossip,
            connectivity: connectivity.clone(),
            registry: registry.clone(),
        });
        let pipe_task = tokio::spawn(run_peer_pipes(
            connectivity.0.gossip_connections.clone(),
            registry.clone(),
            secret_key.public(),
        ));
        let controller = Arc::new(ConnectivityController {
            root,
            secret_key,
            services,
            bus,
            auth,
            pairing,
            registry,
            pipe_task,
            lifecycle: tokio::sync::Mutex::new(ConnectivityLifecycle {
                router: Some(router),
                stopped: false,
                server_running: true,
                preference: connectivity.is_enabled(),
            }),
        });
        let _ = connectivity.0.controller.set(Arc::downgrade(&controller));
        RunningIrohSubstrate { controller }
    }
}

impl RunningIrohSubstrate {
    pub async fn endpoint(&self) -> Endpoint {
        self.controller
            .services
            .native
            .read()
            .await
            .endpoint
            .clone()
    }

    pub async fn remote_endpoint(&self) -> Result<Endpoint, RemoteOperationError> {
        let endpoint = self.endpoint().await;
        if !self.controller.services.connectivity.is_enabled() {
            return Err(RemoteOperationError::ConnectivityDisabled);
        }
        Ok(endpoint)
    }

    pub async fn shutdown_router(&self) -> Result<(), IrohSubstrateError> {
        let mut lifecycle = self.controller.lifecycle.lock().await;
        lifecycle.stopped = true;
        self.controller.pipe_task.abort();
        self.controller
            .services
            .connectivity
            .0
            .gossip_connections
            .ready
            .send_replace(Vec::new());
        self.controller
            .services
            .connectivity
            .0
            .enabled
            .store(false, Ordering::Release);
        if let Some(router) = &lifecycle.router {
            shutdown_router(router).await?;
        }
        lifecycle.router = None;
        self.controller
            .services
            .blobs
            .shutdown()
            .await
            .map_err(|source| IrohSubstrateError::Blob {
                source: Box::new(source),
            })
    }

    pub async fn close_endpoint(&self) {
        self.endpoint().await.close().await;
    }
}

impl Drop for ConnectivityController {
    fn drop(&mut self) {
        self.pipe_task.abort();
    }
}

impl ConnectivityController {
    async fn transition(&self, change: ConnectivityChange) -> Result<(), IrohSubstrateError> {
        let mut lifecycle = self.lifecycle.lock().await;
        if lifecycle.stopped {
            return Err(IrohSubstrateError::Stopped);
        }
        match change {
            ConnectivityChange::Preference(enabled) => lifecycle.preference = enabled,
            ConnectivityChange::Server(running) => lifecycle.server_running = running,
        }
        let enabled = lifecycle.server_running && lifecycle.preference;
        let old_endpoint = self.services.native.read().await.endpoint.clone();
        if self.services.connectivity.is_enabled() == enabled && !old_endpoint.is_closed() {
            return Ok(());
        }
        self.services
            .connectivity
            .0
            .enabled
            .store(false, Ordering::Release);
        let mut native = self.services.native.write().await;
        self.pairing
            .lock()
            .expect("Auth pairing coordinator lock poisoned")
            .detach_endpoint();
        old_endpoint.close().await;
        if let Some(router) = &lifecycle.router {
            shutdown_router(router).await?;
        }
        lifecycle.router = None;
        native.open_documents.lock().await.clear();
        let sync_peers = native.sync_peers.lock().await.clone();

        match self.reopen(enabled, sync_peers.clone()).await {
            Ok((replacement, router)) => {
                if enabled {
                    self.pairing
                        .lock()
                        .expect("Auth pairing coordinator lock poisoned")
                        .attach_endpoint(replacement.endpoint.clone(), replacement.endpoint.addr());
                }
                *native = replacement;
                lifecycle.router = Some(router);
                self.services.notify_native_changed();
                self.services
                    .connectivity
                    .0
                    .enabled
                    .store(enabled, Ordering::Release);
                tracing::info!(enabled, "Iroh peer connectivity changed");
                Ok(())
            }
            Err(error) => {
                // A failed enable must leave local storage usable without opening networking.
                if enabled {
                    match self.reopen(false, sync_peers).await {
                        Ok((replacement, router)) => {
                            *native = replacement;
                            lifecycle.router = Some(router);
                            self.services.notify_native_changed();
                        }
                        Err(recovery) => tracing::error!(%recovery, "Failed to restore local Iroh services"),
                    }
                }
                Err(error)
            }
        }
    }

    async fn reopen(
        &self,
        enabled: bool,
        sync_peers: HashMap<NamespaceId, EndpointAddr>,
    ) -> Result<(MachineNativeServices, Router), IrohSubstrateError> {
        let endpoint = bind_endpoint(
            &self.secret_key,
            enabled,
            self.services.connectivity.0.gossip_connections.clone(),
        )
        .await?;
        // Keep the rebuilt transport compatible with coordination sync responses.
        let gossip = Gossip::builder()
            .max_message_size(64 * 1024 * 1024)
            .spawn(endpoint.clone());
        let blob_store: Store = self.services.blobs.clone().into();
        let docs = match Docs::persistent(self.root.join("flow-workspace-docs"))
            .spawn(endpoint.clone(), blob_store.clone(), gossip.clone())
            .await
        {
            Ok(docs) => docs,
            Err(error) => {
                let _ = gossip.shutdown().await;
                endpoint.close().await;
                return Err(IrohSubstrateError::Docs { error });
            }
        };
        let native = MachineNativeServices {
            docs_api: docs.api().clone(),
            endpoint: endpoint.clone(),
            gossip: Some(gossip.clone()),
            open_documents: tokio::sync::Mutex::new(HashMap::new()),
            sync_peers: tokio::sync::Mutex::new(sync_peers.clone()),
        };
        let router = start_router(RouterConfig {
            endpoint,
            bus: self.bus.clone(),
            auth: self.auth.clone(),
            blobs: BlobsProtocol::new(&blob_store, None),
            docs,
            gossip,
            connectivity: self.services.connectivity.clone(),
            registry: self.registry.clone(),
        });
        if enabled {
            let result = async {
                for (namespace, source) in sync_peers {
                    if let Some(document) = native.docs_api.open(namespace).await? {
                        document.start_sync(vec![source]).await?;
                        native
                            .open_documents
                            .lock()
                            .await
                            .insert(namespace, document);
                    }
                }
                Ok::<(), wasmtime::anyhow::Error>(())
            }
            .await;
            if let Err(error) = result {
                native.endpoint.close().await;
                shutdown_router(&router).await?;
                return Err(IrohSubstrateError::Docs { error });
            }
        }
        Ok((native, router))
    }
}

struct RouterConfig {
    endpoint: Endpoint,
    bus: Option<IrohProtocolHandler>,
    auth: AuthFirstContactHandler,
    blobs: BlobsProtocol,
    docs: Docs,
    gossip: Gossip,
    connectivity: PeerConnectivity,
    registry: AuthAdmissionRegistry,
}

fn start_router(config: RouterConfig) -> Router {
    let RouterConfig {
        endpoint,
        bus,
        auth,
        blobs,
        docs,
        gossip,
        connectivity,
        registry,
    } = config;
    let mut router = Router::builder(endpoint);
    if let Some(bus) = bus {
        router = router.accept(crate::bus::BUS_ALPN, bus);
    }
    router
        .accept(AUTH_ALPN, auth)
        .accept(
            iroh_blobs::protocol::ALPN,
            PersistentBlobs {
                blobs,
                registry: registry.clone(),
            },
        )
        .accept(
            iroh_gossip::net::GOSSIP_ALPN,
            GatedGossip {
                gossip,
                connectivity,
                registry,
            },
        )
        .accept(iroh_docs::net::ALPN, docs)
        .spawn()
}

async fn bind_endpoint(
    secret_key: &SecretKey,
    connectivity_enabled: bool,
    gossip_connections: Arc<GossipConnections>,
) -> Result<Endpoint, IrohSubstrateError> {
    let endpoint_builder = if connectivity_enabled {
        Endpoint::builder(presets::N0)
    } else {
        Endpoint::builder(presets::Minimal)
            .relay_mode(RelayMode::Disabled)
            .portmapper_config(PortmapperConfig::Disabled)
            .clear_ip_transports()
            .clear_relay_transports()
            .bind_addr((std::net::Ipv4Addr::LOCALHOST, 0))?
    };
    endpoint_builder
        .hooks(GossipConnectionHook(gossip_connections))
        .secret_key(secret_key.clone())
        .bind()
        .await
        .map_err(IrohSubstrateError::Endpoint)
}

/// Calls a generated Bus operation on an authenticated remote peer.
pub async fn call_remote_operation_with(
    endpoint: &Endpoint,
    pairing_owner: &PairingOwner,
    auth_service: &Arc<dyn AuthSudoService>,
    target: MachineIssuerId,
    qualified_operation: String,
    input: serde_json::Value,
) -> Result<serde_json::Value, RemoteOperationError> {
    let (peer_endpoint, audience) = PairingCoordinator::refresh_audience(pairing_owner, &target)
        .await
        .map_err(|error| RemoteOperationError::Auth(Box::new(error)))?;

    let output = auth_service
        .issue_peer_jwt(IssuePeerJwtInput {
            target,
            audience,
            sub: "remote-operation".to_owned(),
            cap: vec![AuthCapability::AllBus],
        })
        .await
        .map_err(|error| RemoteOperationError::Auth(Box::new(error)))?;

    let request = RemoteOperationRequest {
        qualified_operation,
        input,
        jwt: output.token,
    };

    match call::<_, RemoteOperationReply<serde_json::Value>>(endpoint, peer_endpoint, &request).await? {
        RemoteOperationReply::Success(output) => Ok(output),
        RemoteOperationReply::DomainError(error) => Err(RemoteOperationError::Domain(error)),
        RemoteOperationReply::Rejected(error) => Err(RemoteOperationError::Rejected(error)),
    }
}

async fn shutdown_router(router: &Router) -> Result<(), IrohSubstrateError> {
    tokio::time::timeout(Duration::from_secs(30), router.shutdown())
        .await
        .map_err(|_| IrohSubstrateError::ShutdownTimeout)?
        .map_err(|source| IrohSubstrateError::RouterShutdown {
            source: Box::new(source),
        })
}

#[derive(Debug, Error)]
pub enum IrohSubstrateError {
    #[error("failed to open blob store: {source}")]
    Blob {
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    #[error("failed to open docs store: {error}")]
    Docs { error: wasmtime::anyhow::Error },
    #[error("failed to create docs store directory: {source}")]
    DocsIo {
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    #[error("failed to bind iroh endpoint: {0}")]
    Endpoint(#[source] iroh::endpoint::BindError),
    #[error("invalid local-only iroh bind address: {0}")]
    LocalBindAddress(#[from] iroh::endpoint::InvalidSocketAddr),
    #[error("failed to shut down iroh router: {source}")]
    RouterShutdown {
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    #[error("timed out shutting down iroh substrate")]
    ShutdownTimeout,
    #[error("Iroh runtime is shutting down")]
    Stopped,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn disabled_peer_connectivity_binds_without_relays() {
        let endpoint = bind_endpoint(&SecretKey::generate(), false, Arc::new(GossipConnections::default()))
            .await
            .unwrap();
        assert_eq!(endpoint.addr().relay_urls().count(), 0);
        assert!(
            endpoint
                .addr()
                .ip_addrs()
                .all(|address| address.ip().is_loopback())
        );
        endpoint.close().await;
    }
}
