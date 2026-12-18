use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use base64::Engine;
use chrono::{DateTime, Duration, Utc};
use iroh::protocol::{AcceptError, ProtocolHandler};
use iroh::{
    Endpoint, EndpointAddr, PublicKey,
    endpoint::{ConnectError, Connection, RecvStream, SendStream},
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};
use specta::{Type, Types, datatype::DataType};
use tokio::task::JoinSet;
use zeroize::Zeroize;

use super::peer::{PeerConfig, PeerEndpoint, PeerRecord, PeerTrustState};
use super::types::{
    ApprovedIssuer, AuthAdmissionRegistry, AvesAuthError, MachineIssuerId, PeerGrants, RelationshipKey,
};

pub(crate) const AUTH_ALPN: &[u8] = b"aves_app/auth";

const FIRST_CONTACT_PAYLOAD_LIMIT: usize = 4096;
const INVITATION_SECRET_BYTES: usize = 32;

/// One reusable connection to a peer; the lock makes concurrent callers share one dial.
pub(crate) type ConnectionSlot = Arc<tokio::sync::Mutex<Option<Connection>>>;

fn has_hints(endpoint: &EndpointAddr) -> bool {
    endpoint.relay_urls().next().is_some() || endpoint.ip_addrs().next().is_some()
}

fn rejected(cause: String) -> AvesAuthError {
    AvesAuthError::PairingRejected { cause }
}

/// Dials a known peer with its remembered addresses. Stale addresses fall back to
/// the endpoint's address lookup, so a remembered address can never make a peer unreachable.
pub(crate) async fn connect_known(
    endpoint: &Endpoint,
    target: EndpointAddr,
    alpn: &[u8],
) -> Result<Connection, ConnectError> {
    let peer = target.id;
    let hinted = has_hints(&target);
    match endpoint.connect(target, alpn).await {
        Err(error) if hinted => {
            tracing::debug!(%error, "Remembered peer addresses failed; dialing by key");
            endpoint.connect(peer, alpn).await
        }
        result => result,
    }
}

/// A short-lived invitation used by the local pairing UI.
#[derive(Clone, Eq, PartialEq)]
pub struct PairingInvitation {
    machine_id: MachineIssuerId,
    secret: [u8; INVITATION_SECRET_BYTES],
}

impl PairingInvitation {
    /// Correlates local events with this invitation without exposing its secret.
    pub fn fingerprint(&self) -> [u8; 32] {
        Sha256::digest(self.secret).into()
    }

    pub(crate) fn secret(&self) -> &[u8; INVITATION_SECRET_BYTES] {
        &self.secret
    }
}

impl Type for PairingInvitation {
    fn definition(types: &mut Types) -> DataType {
        String::definition(types)
    }
}

impl schemars::JsonSchema for PairingInvitation {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "PairingInvitation".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::PairingInvitation").into()
    }

    fn inline_schema() -> bool {
        true
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        <String as schemars::JsonSchema>::json_schema(generator)
    }
}

impl fmt::Debug for PairingInvitation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PairingInvitation")
            .field("machine_id", &self.machine_id)
            .field("secret", &"[redacted]")
            .finish()
    }
}

impl Drop for PairingInvitation {
    fn drop(&mut self) {
        self.secret.zeroize();
    }
}

impl fmt::Display for PairingInvitation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let secret = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(self.secret);
        write!(formatter, "pair::{}::{}", self.machine_id, secret)
    }
}

impl std::str::FromStr for PairingInvitation {
    type Err = AvesAuthError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let rest = value
            .strip_prefix("pair::")
            .ok_or(AvesAuthError::MalformedInvitation)?;
        let mut fields = rest.split("::");
        let machine_id = fields
            .next()
            .ok_or(AvesAuthError::MalformedInvitation)?
            .parse()
            .map_err(|_| AvesAuthError::MalformedInvitation)?;
        let encoded = fields.next().ok_or(AvesAuthError::MalformedInvitation)?;
        if fields.next().is_some() {
            return Err(AvesAuthError::MalformedInvitation);
        }
        let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(encoded)
            .map_err(|_| AvesAuthError::MalformedInvitation)?;
        let secret = bytes
            .try_into()
            .map_err(|_| AvesAuthError::MalformedInvitation)?;
        Ok(Self { machine_id, secret })
    }
}

impl Serialize for PairingInvitation {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for PairingInvitation {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct FirstContactMetadata {
    machine_id: MachineIssuerId,
    secret: Option<[u8; INVITATION_SECRET_BYTES]>,
    endpoint: EndpointAddr,
    audience: uuid::Uuid,
    refresh: bool,
    #[serde(default)]
    wait_for_confirmation: bool,
}

/// The authenticated identity and endpoint observed during first contact.
#[derive(Clone, Debug)]
struct PendingPeer {
    endpoint: PeerEndpoint,
    _audience: uuid::Uuid,
    _observed_at: DateTime<Utc>,
}

/// Owns pairing policy, durable peer state, and live Auth admission changes.
pub struct PairingCoordinator {
    peers: Vec<PeerRecord>,
    pending: Vec<(PublicKey, PendingPeer)>,
    config_path: Option<PathBuf>,
    admission_registry: AuthAdmissionRegistry,
    local_issuer: MachineIssuerId,
    audience: uuid::Uuid,
    endpoint: Option<Endpoint>,
    endpoint_addr: Option<EndpointAddr>,
    refresh_connections: HashMap<PublicKey, ConnectionSlot>,
    invitations: Vec<InvitationRecord>,
    confirmation_grants: PeerGrants,
}

#[derive(Clone)]
struct InvitationRecord {
    secret_hash: [u8; 32],
    expires_at: DateTime<Utc>,
    consumed: bool,
}

impl PairingCoordinator {
    #[cfg(test)]
    pub fn load(
        path: &Path,
        admission_registry: AuthAdmissionRegistry,
        local_issuer: MachineIssuerId,
        audience: uuid::Uuid,
    ) -> Result<Self, AvesAuthError> {
        Self::load_with_grants(path, admission_registry, local_issuer, audience, PeerGrants::default())
    }

    pub(super) fn load_with_grants(
        path: &Path,
        admission_registry: AuthAdmissionRegistry,
        local_issuer: MachineIssuerId,
        audience: uuid::Uuid,
        confirmation_grants: PeerGrants,
    ) -> Result<Self, AvesAuthError> {
        let mut config = PeerConfig::load(path)?;
        for record in &config.peers {
            if record.endpoint.public_key() != record.peer {
                return Err(AvesAuthError::PairingRejected {
                    cause: "stored peer endpoint identity does not match its key".to_owned(),
                });
            }
        }
        let mut migrated = false;
        for record in &mut config.peers {
            if record.relationships.is_none() {
                let mut relationships = std::collections::BTreeMap::new();
                if record.state == PeerTrustState::Confirmed {
                    relationships.insert(RelationshipKey("legacy".to_owned()), PeerGrants::full());
                }
                record.relationships = Some(relationships);
                migrated = true;
            }
        }
        if migrated {
            config.persist(path)?;
        }
        let mut seen = std::collections::HashSet::new();
        admission_registry.replace_remotes(
            config
                .peers
                .iter()
                .filter(|record| seen.insert(record.peer) && record.state == PeerTrustState::Confirmed)
                .map(|record| ApprovedIssuer {
                    issuer: record.peer.into(),
                    relationships: record.relationships.clone().unwrap_or_default(),
                })
                .collect(),
        )?;
        Ok(Self {
            peers: config.peers,
            pending: Vec::new(),
            config_path: Some(path.to_owned()),
            admission_registry,
            local_issuer,
            audience,
            endpoint: None,
            endpoint_addr: None,
            refresh_connections: HashMap::new(),
            invitations: Vec::new(),
            confirmation_grants,
        })
    }

    pub fn new_invitation(&mut self, ttl_seconds: u64) -> Result<PairingInvitation, AvesAuthError> {
        if !(1..=3600).contains(&ttl_seconds) {
            return Err(AvesAuthError::MalformedInvitation);
        }
        let mut secret = [0u8; INVITATION_SECRET_BYTES];
        rand::fill(&mut secret);
        let invitation = PairingInvitation {
            machine_id: self.local_issuer.clone(),
            secret,
        };
        self.invitations.push(InvitationRecord {
            secret_hash: Sha256::digest(secret).into(),
            expires_at: Utc::now() + Duration::seconds(ttl_seconds as i64),
            consumed: false,
        });
        Ok(invitation)
    }

    fn consume_invitation(&mut self, secret: &[u8; 32]) -> Result<(), AvesAuthError> {
        let hash: [u8; 32] = Sha256::digest(secret).into();
        let record = self
            .invitations
            .iter_mut()
            .find(|record| record.secret_hash == hash)
            .ok_or(AvesAuthError::UnknownInvitationSecret)?;
        if record.consumed {
            return Err(AvesAuthError::ConsumedInvitationSecret);
        }
        if record.expires_at <= Utc::now() {
            return Err(AvesAuthError::ExpiredInvitationSecret);
        }
        record.consumed = true;
        Ok(())
    }

    async fn outbound_exchange(
        connection: Connection,
        local: &FirstContactMetadata,
        open_bi_error: fn(String) -> AvesAuthError,
    ) -> Result<FirstContactMetadata, AvesAuthError> {
        let (mut send, mut receive) = connection
            .open_bi()
            .await
            .map_err(|error| open_bi_error(format!("{error}")))?;
        let payload = serde_json::to_vec(local).map_err(|error| AvesAuthError::PairingRejected {
            cause: format!("{error}"),
        })?;
        send.write_all(&payload)
            .await
            .map_err(|error| AvesAuthError::PairingRejected {
                cause: format!("{error}"),
            })?;
        send.finish()
            .map_err(|error| AvesAuthError::PairingRejected {
                cause: format!("{error}"),
            })?;
        let response = receive
            .read_to_end(FIRST_CONTACT_PAYLOAD_LIMIT)
            .await
            .map_err(|error| AvesAuthError::PairingRejected {
                cause: format!("{error}"),
            })?;
        serde_json::from_slice(&response).map_err(|error| AvesAuthError::PairingRejected {
            cause: format!("{error}"),
        })
    }

    fn receive_first_contact(
        &mut self,
        remote_id: PublicKey,
        metadata: FirstContactMetadata,
    ) -> Result<FirstContactMetadata, AvesAuthError> {
        if metadata.machine_id.public_key() != remote_id || metadata.endpoint.id != remote_id {
            return Err(AvesAuthError::PairingRejected {
                cause: "first-contact endpoint identity does not match the authenticated connection".to_owned(),
            });
        }
        if metadata.refresh {
            if !self
                .peers
                .iter()
                .any(|record| record.peer == remote_id && record.state == PeerTrustState::Confirmed)
            {
                return Err(AvesAuthError::PeerNotTrusted);
            }
            self.remember_endpoint(remote_id, metadata.endpoint);
        } else {
            let secret = metadata
                .secret
                .as_ref()
                .ok_or(AvesAuthError::UnknownInvitationSecret)?;
            self.consume_invitation(secret)?;
            self.observe(remote_id, metadata.endpoint, metadata.audience)?;
        }
        Ok(FirstContactMetadata {
            machine_id: self.local_issuer.clone(),
            secret: None,
            endpoint: self.local_endpoint()?,
            audience: self.local_audience(),
            refresh: true,
            wait_for_confirmation: !metadata.refresh && metadata.wait_for_confirmation,
        })
    }

    pub fn confirm(&mut self, peer: MachineIssuerId) -> Result<(), AvesAuthError> {
        if peer == self.local_issuer {
            return Err(AvesAuthError::LocalIssuerImmutable);
        }
        let public_key = peer.public_key();
        let pending_index = self
            .pending
            .iter()
            .position(|(key, _)| *key == public_key)
            .ok_or(AvesAuthError::FingerprintNotConfirmed)?;
        let pending = self.pending[pending_index].1.clone();

        let record = PeerRecord {
            peer: public_key,
            endpoint: pending.endpoint,
            state: PeerTrustState::Confirmed,
            updated_at: Utc::now(),
            relationships: Some(
                [(
                    RelationshipKey("bootstrap".to_owned()),
                    self.confirmation_grants.clone(),
                )]
                .into_iter()
                .collect(),
            ),
        };
        let mut peers = self.peers.clone();
        if let Some(existing) = peers
            .iter_mut()
            .find(|existing| existing.peer == public_key)
        {
            *existing = record;
        } else {
            peers.push(record);
        }
        self.persist(&peers)?;
        let relationships = peers
            .iter()
            .find(|record| record.peer == public_key)
            .and_then(|record| record.relationships.clone())
            .unwrap_or_default();
        self.admission_registry.upsert_remote(ApprovedIssuer {
            issuer: peer,
            relationships,
        })?;
        self.peers = peers;
        self.pending.remove(pending_index);
        Ok(())
    }

    pub fn attach_endpoint(&mut self, endpoint: Endpoint, endpoint_addr: EndpointAddr) {
        self.endpoint = Some(endpoint);
        self.endpoint_addr = Some(endpoint_addr);
        self.refresh_connections.clear();
    }

    pub fn detach_endpoint(&mut self) {
        self.endpoint = None;
        self.endpoint_addr = None;
        self.refresh_connections.clear();
    }

    /// The latest address a confirmed peer reported for itself.
    pub fn confirmed_endpoint(&self, peer: &MachineIssuerId) -> Option<EndpointAddr> {
        self.peers
            .iter()
            .find(|record| record.peer == peer.public_key() && record.state == PeerTrustState::Confirmed)
            .map(|record| record.endpoint.endpoint().clone())
    }

    /// Keeps a confirmed peer's address current from an authenticated exchange.
    /// An address without hints never replaces a usable one.
    fn remember_endpoint(&mut self, peer: PublicKey, endpoint: EndpointAddr) {
        if endpoint.id != peer || !has_hints(&endpoint) {
            return;
        }
        let mut peers = self.peers.clone();
        let Some(record) = peers
            .iter_mut()
            .find(|record| record.peer == peer && record.state == PeerTrustState::Confirmed)
        else {
            return;
        };
        if *record.endpoint.endpoint() == endpoint {
            return;
        }
        record.endpoint = PeerEndpoint::new(endpoint);
        if self.config_path.is_some()
            && let Err(error) = self.persist(&peers)
        {
            tracing::warn!(%error, "Failed to persist a peer's refreshed address");
        }
        self.peers = peers;
    }

    pub(super) fn is_confirmed(&self, peer: &MachineIssuerId) -> bool {
        self.peers
            .iter()
            .find(|record| record.peer == peer.public_key())
            .is_some_and(|record| record.state == PeerTrustState::Confirmed)
    }

    fn observe(
        &mut self,
        remote_id: PublicKey,
        endpoint: EndpointAddr,
        audience: uuid::Uuid,
    ) -> Result<(), AvesAuthError> {
        if endpoint.id != remote_id {
            return Err(AvesAuthError::PairingRejected {
                cause: "first-contact endpoint identity does not match the authenticated connection".to_owned(),
            });
        }
        let pending = PendingPeer {
            endpoint: PeerEndpoint::new(endpoint),
            _audience: audience,
            _observed_at: Utc::now(),
        };
        if let Some((_, existing)) = self.pending.iter_mut().find(|(key, _)| *key == remote_id) {
            *existing = pending;
        } else {
            self.pending.push((remote_id, pending));
        }
        Ok(())
    }

    #[cfg(not(test))]
    fn first_contact_metadata(
        &self,
        invitation: &PairingInvitation,
        wait_for_confirmation: bool,
    ) -> Result<(Endpoint, FirstContactMetadata), AvesAuthError> {
        Ok((
            self.endpoint
                .clone()
                .ok_or_else(|| AvesAuthError::PairingRejected {
                    cause: "Auth Iroh endpoint is not attached".to_owned(),
                })?,
            FirstContactMetadata {
                machine_id: self.local_issuer.clone(),
                secret: Some(*invitation.secret()),
                endpoint: self.local_endpoint()?,
                audience: self.local_audience(),
                refresh: false,
                wait_for_confirmation,
            },
        ))
    }

    #[cfg(not(test))]
    fn record_outbound_observation(
        &mut self,
        remote_id: PublicKey,
        metadata: FirstContactMetadata,
    ) -> Result<(), AvesAuthError> {
        if metadata.machine_id.public_key() != remote_id || metadata.endpoint.id != remote_id {
            return Err(AvesAuthError::PairingRejected {
                cause: "first-contact response endpoint identity does not match the authenticated connection"
                    .to_owned(),
            });
        }
        self.observe(remote_id, metadata.endpoint, metadata.audience)
    }

    #[cfg(not(test))]
    pub async fn outbound_first_contact(
        owner: &PairingOwner,
        invitation: &PairingInvitation,
        wait_for_confirmation: bool,
    ) -> Result<MachineIssuerId, AvesAuthError> {
        let (endpoint, local) = owner
            .lock()
            .expect("Auth pairing coordinator lock poisoned")
            .first_contact_metadata(invitation, wait_for_confirmation)?;
        let connection = endpoint
            .connect(invitation.machine_id.public_key(), AUTH_ALPN)
            .await
            .map_err(|error| AvesAuthError::PairingRejected {
                cause: format!("{error}"),
            })?;
        let remote_id = connection.remote_id();
        if remote_id != invitation.machine_id.public_key() {
            return Err(AvesAuthError::PairingRejected {
                cause: "pairing invitation target does not match authenticated remote identity".to_owned(),
            });
        }
        let remote = tokio::time::timeout(
            std::time::Duration::from_secs(130),
            Self::outbound_exchange(connection, &local, AvesAuthError::Internal),
        )
        .await
        .map_err(|_| AvesAuthError::PairingRejected {
            cause: "desktop confirmation timed out; scan a fresh invitation".to_owned(),
        })??;
        if wait_for_confirmation && !remote.wait_for_confirmation {
            return Err(AvesAuthError::PairingRejected {
                cause: "the desktop does not support waiting for confirmation".to_owned(),
            });
        }
        owner
            .lock()
            .expect("Auth pairing coordinator lock poisoned")
            .record_outbound_observation(remote_id, remote)
            .map(|()| MachineIssuerId::from(remote_id))
    }

    pub fn peers(&self) -> Vec<PeerRecord> {
        self.peers.clone()
    }

    /// Persists one relationship before publishing its effective permissions.
    pub fn set_relationship(
        &mut self,
        peer: MachineIssuerId,
        key: RelationshipKey,
        grants: Option<PeerGrants>,
    ) -> Result<(), AvesAuthError> {
        let mut peers = self.peers.clone();
        let record = peers
            .iter_mut()
            .find(|record| record.peer == peer.public_key())
            .filter(|record| record.state == PeerTrustState::Confirmed)
            .ok_or(AvesAuthError::PeerNotTrusted)?;
        let relationships = record.relationships.get_or_insert_default();
        if let Some(grants) = grants {
            relationships.insert(key, grants);
        } else {
            relationships.remove(&key);
        }
        record.updated_at = Utc::now();
        let relationships = relationships.clone();
        self.persist(&peers)?;
        self.admission_registry.upsert_remote(ApprovedIssuer {
            issuer: peer,
            relationships,
        })?;
        self.peers = peers;
        Ok(())
    }

    /// Reads persisted relationships and their effective union.
    pub fn read_grants(
        &self,
        peer: &MachineIssuerId,
    ) -> Result<(PeerGrants, std::collections::BTreeMap<RelationshipKey, PeerGrants>), AvesAuthError> {
        let record = self
            .peers
            .iter()
            .find(|record| record.peer == peer.public_key())
            .filter(|record| record.state == PeerTrustState::Confirmed)
            .ok_or(AvesAuthError::PeerNotTrusted)?;
        let effective = self
            .admission_registry
            .effective_grants(peer)
            .ok_or(AvesAuthError::PeerNotTrusted)?;
        Ok((effective, record.relationships.clone().unwrap_or_default()))
    }

    pub fn pending_candidates(&self) -> Vec<MachineIssuerId> {
        let mut candidates: Vec<_> = self
            .pending
            .iter()
            .map(|(key, _)| MachineIssuerId::from(*key))
            .collect();
        candidates.sort_by_key(ToString::to_string);
        candidates.dedup();
        candidates
    }

    /// Returns the peer's shared refresh connection, dialing when none is usable.
    /// `stale` names a connection that just failed and must not be handed out again.
    async fn refresh_connection(
        slot: &ConnectionSlot,
        endpoint: &Endpoint,
        peer_endpoint: &EndpointAddr,
        stale: Option<usize>,
    ) -> Result<(Connection, bool), AvesAuthError> {
        let mut cached = slot.lock().await;
        if let Some(connection) = cached
            .as_ref()
            .filter(|connection| connection.close_reason().is_none() && Some(connection.stable_id()) != stale)
        {
            return Ok((connection.clone(), true));
        }
        let connection = connect_known(endpoint, peer_endpoint.clone(), AUTH_ALPN)
            .await
            .map_err(|error| rejected(format!("{error}")))?;
        if connection.remote_id() != peer_endpoint.id {
            return Err(rejected("confirmed peer identity changed".to_owned()));
        }
        *cached = Some(connection.clone());
        Ok((connection, false))
    }

    /// Refreshes the audience on the peer's reused Auth connection and records the
    /// address the peer reports for itself. The exchange changes nothing on the peer,
    /// so a failure on a reused connection is retried once on a fresh one.
    pub async fn refresh_audience(
        owner: &PairingOwner,
        target: &MachineIssuerId,
    ) -> Result<(EndpointAddr, uuid::Uuid), AvesAuthError> {
        let (endpoint, peer_endpoint, local, slot) = {
            let mut coordinator = owner
                .lock()
                .expect("Auth pairing coordinator lock poisoned");
            let peer_endpoint = coordinator
                .confirmed_endpoint(target)
                .ok_or(AvesAuthError::PeerNotTrusted)?;
            (
                coordinator
                    .endpoint
                    .clone()
                    .ok_or_else(|| rejected("Auth Iroh endpoint is not attached".to_owned()))?,
                peer_endpoint,
                FirstContactMetadata {
                    machine_id: coordinator.local_issuer.clone(),
                    secret: None,
                    endpoint: coordinator.local_endpoint()?,
                    audience: coordinator.local_audience(),
                    refresh: true,
                    wait_for_confirmation: false,
                },
                coordinator
                    .refresh_connections
                    .entry(target.public_key())
                    .or_default()
                    .clone(),
            )
        };
        let (connection, reused) = Self::refresh_connection(&slot, &endpoint, &peer_endpoint, None).await?;
        let stale = connection.stable_id();
        let response = match Self::outbound_exchange(connection, &local, rejected).await {
            Err(_) if reused => {
                let (connection, _) = Self::refresh_connection(&slot, &endpoint, &peer_endpoint, Some(stale)).await?;
                Self::outbound_exchange(connection, &local, rejected).await?
            }
            result => result?,
        };
        let mut coordinator = owner
            .lock()
            .expect("Auth pairing coordinator lock poisoned");
        if response.machine_id == *target {
            coordinator.remember_endpoint(target.public_key(), response.endpoint);
        }
        Ok((
            coordinator
                .confirmed_endpoint(target)
                .unwrap_or(peer_endpoint),
            response.audience,
        ))
    }

    fn persist(&self, peers: &[PeerRecord]) -> Result<(), AvesAuthError> {
        let path = self
            .config_path
            .as_deref()
            .ok_or_else(|| AvesAuthError::PairingRejected {
                cause: "pairing persistence is unavailable".to_owned(),
            })?;
        PeerConfig { peers: peers.to_vec() }
            .persist(path)
            .map_err(AvesAuthError::from)
    }

    pub fn revoke(&mut self, peer: MachineIssuerId) -> Result<(), AvesAuthError> {
        if peer == self.local_issuer {
            return Err(AvesAuthError::LocalIssuerImmutable);
        }
        let mut peers = self.peers.clone();
        if let Some(record) = peers
            .iter_mut()
            .find(|record| record.peer == peer.public_key())
        {
            record.state = PeerTrustState::Revoked;
            record.updated_at = Utc::now();
        }
        self.persist(&peers)?;
        self.admission_registry.remove_remote(&peer)?;
        self.peers = peers;
        self.refresh_connections.remove(&peer.public_key());
        Ok(())
    }

    /// The endpoint's address as it is now, so peers always receive current hints;
    /// the address captured at attach time predates relay and address discovery.
    fn local_endpoint(&self) -> Result<EndpointAddr, AvesAuthError> {
        self.endpoint
            .as_ref()
            .map(Endpoint::addr)
            .or_else(|| self.endpoint_addr.clone())
            .ok_or_else(|| rejected("Auth Iroh endpoint is not attached".to_owned()))
    }

    fn local_audience(&self) -> uuid::Uuid {
        self.audience
    }

    #[cfg(test)]
    pub(crate) fn ephemeral(
        admission_registry: AuthAdmissionRegistry,
        local_issuer: MachineIssuerId,
        audience: uuid::Uuid,
    ) -> Self {
        Self {
            peers: Vec::new(),
            pending: Vec::new(),
            config_path: None,
            admission_registry,
            local_issuer,
            audience,
            endpoint: None,
            endpoint_addr: None,
            refresh_connections: HashMap::new(),
            invitations: Vec::new(),
            confirmation_grants: PeerGrants::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn seed_confirmed_peer_for_test(&mut self, peer: &MachineIssuerId) {
        self.peers.push(PeerRecord {
            peer: peer.public_key(),
            endpoint: PeerEndpoint::new(EndpointAddr::new(peer.public_key())),
            state: PeerTrustState::Confirmed,
            updated_at: Utc::now(),
            relationships: Some(
                [(RelationshipKey("legacy".to_owned()), PeerGrants::full())]
                    .into_iter()
                    .collect(),
            ),
        });
    }
}

/// Shared coordinator handle used by Auth and the native Iroh protocol handler.
pub type PairingOwner = Arc<Mutex<PairingCoordinator>>;

/// Auth's minimal native-Iroh first-contact protocol.
#[derive(Clone)]
pub struct AuthFirstContactHandler {
    pairing: PairingOwner,
    broadcast: Option<Arc<dyn Fn(super::AuthBroadcast) + Send + Sync>>,
}

impl AuthFirstContactHandler {
    pub fn new(pairing: PairingOwner) -> Self {
        Self {
            pairing,
            broadcast: None,
        }
    }

    pub(super) fn with_broadcasts(mut self, broadcast: impl Fn(super::AuthBroadcast) + Send + Sync + 'static) -> Self {
        self.broadcast = Some(Arc::new(broadcast));
        self
    }
}

impl fmt::Debug for AuthFirstContactHandler {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("AuthFirstContactHandler").finish()
    }
}

impl ProtocolHandler for AuthFirstContactHandler {
    /// Serves every exchange a peer opens on one connection, so a confirmed peer
    /// refreshes its audience without dialing again. A failed exchange closes the connection.
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        let mut exchanges = JoinSet::new();
        let mut served = false;
        loop {
            tokio::select! {
                accepted = connection.accept_bi() => match accepted {
                    Ok((send, receive)) => {
                        served = true;
                        let handler = self.clone();
                        let connection = connection.clone();
                        exchanges.spawn(async move { handler.exchange(&connection, send, receive).await });
                    }
                    Err(error) if !served => return Err(error.into()),
                    Err(_) => break,
                },
                Some(result) = exchanges.join_next() => result.map_err(AcceptError::from_err)??,
            }
        }
        while let Some(result) = exchanges.join_next().await {
            result.map_err(AcceptError::from_err)??;
        }
        Ok(())
    }
}

impl AuthFirstContactHandler {
    async fn exchange(
        &self,
        connection: &Connection,
        mut send: SendStream,
        mut receive: RecvStream,
    ) -> Result<(), AcceptError> {
        let remote_id = connection.remote_id();
        let payload = receive
            .read_to_end(FIRST_CONTACT_PAYLOAD_LIMIT)
            .await
            .map_err(AcceptError::from_err)?;
        let metadata: FirstContactMetadata = serde_json::from_slice(&payload).map_err(AcceptError::from_err)?;
        let invitation = if metadata.refresh {
            None
        } else {
            metadata
                .secret
                .as_ref()
                .map(|secret| Sha256::digest(secret).into())
        };
        let (response, registry) = {
            let mut pairing = self
                .pairing
                .lock()
                .expect("Auth pairing coordinator lock poisoned");
            let response = pairing
                .receive_first_contact(remote_id, metadata)
                .map_err(AcceptError::from_err)?;
            (response, pairing.admission_registry.clone())
        };
        // Notify even if the reply fails: Auth already consumed the code and recorded the candidate.
        if let (Some(invitation), Some(broadcast)) = (invitation, &self.broadcast) {
            broadcast(super::AuthBroadcast::PairingCandidateAdded {
                invitation,
                peer: remote_id.into(),
            });
        }
        if response.wait_for_confirmation {
            let peer = MachineIssuerId::from(remote_id);
            let wait = async {
                let mut changes = registry.subscribe_generation();
                while registry.effective_grants(&peer) != Some(PeerGrants::full()) {
                    changes.changed().await?;
                }
                Ok::<(), tokio::sync::watch::error::RecvError>(())
            };
            tokio::select! {
                result = tokio::time::timeout(std::time::Duration::from_secs(120), wait) => {
                    result.map_err(AcceptError::from_err)?.map_err(AcceptError::from_err)?;
                }
                _ = connection.closed() => return Ok(()),
            }
        }
        let response = serde_json::to_vec(&response).map_err(AcceptError::from_err)?;
        send.write_all(&response)
            .await
            .map_err(AcceptError::from_err)?;
        send.finish().map_err(AcceptError::from_err)?;
        // Finishing only queues the reply. Keep the connection alive until delivery.
        tokio::time::timeout(std::time::Duration::from_secs(5), send.stopped())
            .await
            .map_err(AcceptError::from_err)?
            .map_err(AcceptError::from_err)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn machine_id() -> MachineIssuerId {
        iroh::SecretKey::generate().public().into()
    }

    #[test]
    fn invitation_round_trips_as_a_string() {
        let invitation = PairingInvitation {
            machine_id: machine_id(),
            secret: [7; INVITATION_SECRET_BYTES],
        };
        let encoded = invitation.to_string();
        assert!(encoded.starts_with("pair::"));
        assert_eq!(encoded.parse::<PairingInvitation>().unwrap(), invitation);
        assert_eq!(serde_json::to_string(&invitation).unwrap(), format!("\"{encoded}\""));
        assert!(
            !format!("{invitation:?}")
                .contains(&base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([7; INVITATION_SECRET_BYTES]))
        );
    }

    #[test]
    fn malformed_invitation_formats_are_rejected() {
        for value in [
            "",
            "pair::",
            "pair::bad::secret",
            "pair::bad::Zm9v",
            "pair::bad::not-padding=",
        ] {
            assert_eq!(
                value.parse::<PairingInvitation>(),
                Err(AvesAuthError::MalformedInvitation)
            );
        }
    }

    #[test]
    fn invitation_secret_is_consumed_once() {
        let local = machine_id();
        let registry = AuthAdmissionRegistry::new(ApprovedIssuer {
            issuer: local.clone(),
            relationships: [(
                crate::auth::RelationshipKey("test".to_owned()),
                crate::auth::PeerGrants::full(),
            )]
            .into_iter()
            .collect(),
        });
        let mut coordinator = PairingCoordinator::ephemeral(registry, local, uuid::Uuid::new_v4());
        let invitation = coordinator.new_invitation(60).unwrap();
        coordinator.consume_invitation(invitation.secret()).unwrap();
        assert_eq!(
            coordinator.consume_invitation(invitation.secret()),
            Err(AvesAuthError::ConsumedInvitationSecret)
        );
    }

    #[test]
    fn expired_invitation_secret_is_rejected() {
        let local = machine_id();
        let registry = AuthAdmissionRegistry::new(ApprovedIssuer {
            issuer: local.clone(),
            relationships: [(
                crate::auth::RelationshipKey("test".to_owned()),
                crate::auth::PeerGrants::full(),
            )]
            .into_iter()
            .collect(),
        });
        let mut coordinator = PairingCoordinator::ephemeral(registry, local, uuid::Uuid::new_v4());
        let invitation = coordinator.new_invitation(60).unwrap();
        coordinator.invitations[0].expires_at = Utc::now() - Duration::seconds(1);
        assert_eq!(
            coordinator.consume_invitation(invitation.secret()),
            Err(AvesAuthError::ExpiredInvitationSecret)
        );
    }

    #[test]
    fn authenticated_identity_mismatch_is_rejected_before_invitation_consumption() {
        let local = machine_id();
        let remote = machine_id();
        let registry = AuthAdmissionRegistry::new(ApprovedIssuer {
            issuer: local.clone(),
            relationships: [(
                crate::auth::RelationshipKey("test".to_owned()),
                crate::auth::PeerGrants::full(),
            )]
            .into_iter()
            .collect(),
        });
        let mut coordinator = PairingCoordinator::ephemeral(registry, local, uuid::Uuid::new_v4());
        let invitation = coordinator.new_invitation(60).unwrap();
        let error = coordinator
            .receive_first_contact(
                remote.public_key(),
                FirstContactMetadata {
                    machine_id: machine_id(),
                    secret: Some(*invitation.secret()),
                    endpoint: EndpointAddr::new(remote.public_key()),
                    audience: uuid::Uuid::new_v4(),
                    refresh: false,
                    wait_for_confirmation: false,
                },
            )
            .expect_err("an authenticated identity mismatch must be rejected");
        assert!(matches!(error, AvesAuthError::PairingRejected { .. }));
        coordinator
            .consume_invitation(invitation.secret())
            .expect("mismatch must not consume the invitation");
    }

    #[test]
    fn pending_candidates_are_sorted_and_deduplicated() {
        let local = machine_id();
        let first = machine_id();
        let second = machine_id();
        let registry = AuthAdmissionRegistry::new(ApprovedIssuer {
            issuer: local.clone(),
            relationships: [(
                crate::auth::RelationshipKey("test".to_owned()),
                crate::auth::PeerGrants::full(),
            )]
            .into_iter()
            .collect(),
        });
        let mut coordinator = PairingCoordinator::ephemeral(registry, local, uuid::Uuid::new_v4());
        for peer in [&second, &first, &second] {
            coordinator.pending.push((
                peer.public_key(),
                PendingPeer {
                    endpoint: PeerEndpoint::new(EndpointAddr::new(peer.public_key())),
                    _audience: uuid::Uuid::new_v4(),
                    _observed_at: Utc::now(),
                },
            ));
        }
        let candidates = coordinator.pending_candidates();
        assert_eq!(candidates, {
            let mut expected = vec![first, second];
            expected.sort_by_key(ToString::to_string);
            expected
        });
    }

    #[test]
    fn confirm_rejects_an_unobserved_fingerprint() {
        let local = machine_id();
        let registry = AuthAdmissionRegistry::new(ApprovedIssuer {
            issuer: local.clone(),
            relationships: [(
                crate::auth::RelationshipKey("test".to_owned()),
                crate::auth::PeerGrants::full(),
            )]
            .into_iter()
            .collect(),
        });
        let mut coordinator = PairingCoordinator::ephemeral(registry, local, uuid::Uuid::new_v4());
        assert_eq!(
            coordinator.confirm(machine_id()),
            Err(AvesAuthError::FingerprintNotConfirmed)
        );
    }

    #[test]
    fn migration_restores_legacy_grants_and_leaves_revoked_empty() {
        let path = std::env::temp_dir()
            .join(uuid::Uuid::new_v4().to_string())
            .join("peers.json");
        let local = machine_id();
        let confirmed = machine_id();
        let revoked = machine_id();
        let record = |peer: &MachineIssuerId, state| PeerRecord {
            peer: peer.public_key(),
            endpoint: PeerEndpoint::new(EndpointAddr::new(peer.public_key())),
            state,
            updated_at: Utc::now(),
            relationships: None,
        };
        PeerConfig {
            peers: vec![
                record(&confirmed, PeerTrustState::Confirmed),
                record(&revoked, PeerTrustState::Revoked),
            ],
        }
        .persist(&path)
        .unwrap();
        let registry = AuthAdmissionRegistry::new(ApprovedIssuer {
            issuer: local.clone(),
            relationships: Default::default(),
        });
        let coordinator = PairingCoordinator::load(&path, registry.clone(), local, uuid::Uuid::new_v4()).unwrap();
        assert_eq!(registry.effective_grants(&confirmed), Some(PeerGrants::full()));
        assert_eq!(registry.effective_grants(&revoked), None);
        assert!(
            coordinator.peers()[1]
                .relationships
                .as_ref()
                .unwrap()
                .is_empty()
        );
        assert!(
            PeerConfig::load(&path)
                .unwrap()
                .peers
                .iter()
                .all(|record| record.relationships.is_some())
        );
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    #[test]
    fn confirmation_bootstraps_and_failed_persist_does_not_publish() {
        let path = std::env::temp_dir()
            .join(uuid::Uuid::new_v4().to_string())
            .join("peers.json");
        let local = machine_id();
        let remote = machine_id();
        let registry = AuthAdmissionRegistry::new(ApprovedIssuer {
            issuer: local.clone(),
            relationships: Default::default(),
        });
        let mut coordinator = PairingCoordinator::load(&path, registry.clone(), local, uuid::Uuid::new_v4()).unwrap();
        coordinator
            .observe(
                remote.public_key(),
                EndpointAddr::new(remote.public_key()),
                uuid::Uuid::new_v4(),
            )
            .unwrap();
        coordinator.confirm(remote.clone()).unwrap();
        assert_eq!(registry.effective_grants(&remote), Some(PeerGrants::default()));
        coordinator
            .set_relationship(
                remote.clone(),
                RelationshipKey("extra".to_owned()),
                Some(PeerGrants::full()),
            )
            .unwrap();
        assert_eq!(registry.effective_grants(&remote), Some(PeerGrants::full()));
        coordinator
            .set_relationship(remote.clone(), RelationshipKey("extra".to_owned()), None)
            .unwrap();
        assert_eq!(registry.effective_grants(&remote), Some(PeerGrants::default()));
        let reloaded = AuthAdmissionRegistry::new(ApprovedIssuer {
            issuer: coordinator.local_issuer.clone(),
            relationships: Default::default(),
        });
        PairingCoordinator::load(
            &path,
            reloaded.clone(),
            coordinator.local_issuer.clone(),
            uuid::Uuid::new_v4(),
        )
        .unwrap();
        assert_eq!(reloaded.effective_grants(&remote), Some(PeerGrants::default()));
        let generation = *registry.subscribe_generation().borrow();
        coordinator.config_path = None;
        assert!(
            coordinator
                .set_relationship(
                    remote.clone(),
                    RelationshipKey("extra".to_owned()),
                    Some(PeerGrants::full())
                )
                .is_err()
        );
        assert_eq!(registry.effective_grants(&remote), Some(PeerGrants::default()));
        assert_eq!(*registry.subscribe_generation().borrow(), generation);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }
}
