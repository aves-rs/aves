use std::collections::HashMap;

use aves::utils::uuid::SpectaUuid;
use uuid::Uuid;

use super::database::MessagingConnection;
use super::routine::{RoutineFilterSnapshot, RoutineRefusal, RoutineRegistration, admit_routine_registration};
use super::types::{ConnectionTransport, MessagingCredentials};

pub(super) struct LiveConnectionState<'a> {
    pub(super) connection: Option<&'a MessagingConnection>,
    pub(super) credentials: &'a HashMap<SpectaUuid, MessagingCredentials>,
}

pub(super) fn admit_against_live_state(
    registration: &RoutineRegistration,
    state: LiveConnectionState<'_>,
) -> Result<RoutineFilterSnapshot, RoutineRefusal> {
    let refusal = |provider, reason: &str| RoutineRefusal::Connection {
        provider,
        reason: reason.to_owned(),
    };
    let connection = state
        .connection
        .ok_or_else(|| refusal(None, "connection is missing"))?;
    if Uuid::parse_str(&connection.id).ok().map(SpectaUuid) != Some(registration.config.connection_id) {
        return Err(refusal(None, "connection is missing"));
    }
    let transport: ConnectionTransport = serde_json::from_str(&connection.transport_settings)
        .map_err(|_| refusal(None, "connection transport is invalid"))?;
    let provider = Some(transport.provider());
    if matches!(&transport, ConnectionTransport::Email(config) if config.imap_server.is_none()) {
        return Err(refusal(provider, "IMAP server is required for inbound email listening"));
    }
    if !connection.enabled {
        return Err(refusal(provider, "connection is disabled"));
    }
    let credential_id = Uuid::parse_str(&connection.credential_id)
        .map(SpectaUuid)
        .map_err(|_| refusal(provider, "connection credential identifier is invalid"))?;
    if !state.credentials.contains_key(&credential_id) {
        return Err(refusal(provider, "connection credential is missing"));
    }
    admit_routine_registration(transport.provider(), &registration.config)
}
