//! Application-owned routine intent and immutable filter identities.

use std::collections::HashMap;

use aves::utils::uuid::SpectaUuid;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use specta::Type;
use uuid::Uuid;

use super::channels::{ProviderFormError, validate_routine_forms};
use super::messages::ListenerType;
use super::types::{MessagingError, NormalizedMessage, SubscriptionTriggerConfig};

/// A routine identity and its application-supplied subscription configuration.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
pub struct RoutineRegistration {
    pub routine_id: String,
    pub config: SubscriptionTriggerConfig,
}

/// Filter content, independent of its pinned identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
pub struct RoutineFilterSnapshot {
    pub connection_id: SpectaUuid,
    pub provider: ListenerType,
    pub subscribed_channels: Option<Vec<String>>,
    pub allowed_senders: Vec<String>,
}

/// A provider-specific admission failure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
pub enum RoutineRefusal {
    Connection {
        provider: Option<ListenerType>,
        reason: String,
    },
    SenderAllowlist {
        provider: ListenerType,
        reason: String,
    },
    ChannelSelection {
        provider: ListenerType,
        reason: String,
    },
}

/// Inert data projected from a matching provider message.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
pub struct RoutineReceipt {
    pub routine_id: String,
    pub snapshot_id: SpectaUuid,
    pub connection_id: SpectaUuid,
    pub channel: Option<String>,
    /// Native matching sender; for email this is the parsed From header, not an authenticated identity.
    pub sender: String,
    pub provider_message_id: Option<String>,
    pub body: String,
}

/// Current live admission results, separate from desired registrations.
#[derive(Debug, Clone, Default, Serialize, Deserialize, Type, JsonSchema)]
pub struct RoutineRegistrationReport {
    pub admitted: Vec<RoutineAdmittedRegistration>,
    pub refused: Vec<RoutineRefusedRegistration>,
}

/// An admitted registration and its pinned filter.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
pub struct RoutineAdmittedRegistration {
    pub routine_id: String,
    pub snapshot_id: SpectaUuid,
    pub snapshot: RoutineFilterSnapshot,
}

/// A registration refused during live admission.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
pub struct RoutineRefusedRegistration {
    pub routine_id: String,
    pub reason: RoutineRefusal,
}

/// Checks only filter forms; connection availability belongs to live-state admission.
pub(super) fn admit_routine_registration(
    provider: ListenerType,
    config: &SubscriptionTriggerConfig,
) -> Result<RoutineFilterSnapshot, RoutineRefusal> {
    if config.allowed_senders.is_empty() {
        return Err(RoutineRefusal::SenderAllowlist {
            provider,
            reason: "sender allowlist must not be empty".into(),
        });
    }
    if config
        .subscribed_channels
        .as_ref()
        .is_some_and(Vec::is_empty)
    {
        return Err(RoutineRefusal::ChannelSelection {
            provider,
            reason: "channel selection must not be empty".into(),
        });
    }
    validate_routine_forms(provider, config.subscribed_channels.as_deref(), &config.allowed_senders).map_err(
        |error| match error {
            ProviderFormError::Sender { reason } => RoutineRefusal::SenderAllowlist { provider, reason },
            ProviderFormError::Channel { reason } => RoutineRefusal::ChannelSelection { provider, reason },
        },
    )?;
    Ok(RoutineFilterSnapshot {
        connection_id: config.connection_id,
        provider,
        subscribed_channels: config.subscribed_channels.clone(),
        allowed_senders: config.allowed_senders.clone(),
    })
}

/// In-memory desired registrations. Only successful mutations mint identities.
#[derive(Debug, Default)]
pub(super) struct RoutineDesiredSet {
    entries: HashMap<String, (RoutineRegistration, RoutineFilterSnapshot, SpectaUuid)>,
}

impl RoutineDesiredSet {
    pub(super) fn add(
        &mut self,
        registration: RoutineRegistration,
        admission: Result<RoutineFilterSnapshot, RoutineRefusal>,
    ) -> Result<SpectaUuid, MessagingError> {
        if self.entries.contains_key(&registration.routine_id) {
            return Err(MessagingError::RoutineAlreadyExists {
                routine_id: registration.routine_id,
            });
        }
        let snapshot = admission.map_err(|reason| MessagingError::RoutineRejected { reason })?;
        let id = SpectaUuid(Uuid::new_v4());
        self.entries
            .insert(registration.routine_id.clone(), (registration, snapshot, id));
        Ok(id)
    }

    pub(super) fn update(
        &mut self,
        registration: RoutineRegistration,
        admission: Result<RoutineFilterSnapshot, RoutineRefusal>,
    ) -> Result<SpectaUuid, MessagingError> {
        let (_, current, id) =
            self.entries
                .get(&registration.routine_id)
                .ok_or_else(|| MessagingError::RoutineNotFound {
                    routine_id: registration.routine_id.clone(),
                })?;
        if current.connection_id == registration.config.connection_id
            && current.subscribed_channels == registration.config.subscribed_channels
            && current.allowed_senders == registration.config.allowed_senders
            && admission
                .as_ref()
                .map_or(true, |snapshot| snapshot.provider == current.provider)
        {
            let id = *id;
            let routine_id = registration.routine_id.clone();
            self.entries.get_mut(&routine_id).expect("entry exists").0 = registration;
            return Ok(id);
        }
        let snapshot = admission.map_err(|reason| MessagingError::RoutineRejected { reason })?;
        let id = SpectaUuid(Uuid::new_v4());
        self.entries
            .insert(registration.routine_id.clone(), (registration, snapshot, id));
        Ok(id)
    }

    pub(super) fn remove(&mut self, routine_id: &str) -> Result<(), MessagingError> {
        self.entries
            .remove(routine_id)
            .map(|_| ())
            .ok_or_else(|| MessagingError::RoutineNotFound {
                routine_id: routine_id.to_owned(),
            })
    }

    /// Iterate desired registrations and their existing pinned snapshots without minting identities.
    pub(super) fn iter(&self) -> impl Iterator<Item = (&RoutineRegistration, &RoutineFilterSnapshot, SpectaUuid)> {
        self.entries
            .values()
            .map(|(registration, snapshot, id)| (registration, snapshot, *id))
    }
}

/// Project an already-filtered message; a missing matching sender prevents delivery.
pub(super) fn project_routine_receipt(
    provider: ListenerType,
    routine_id: &str,
    snapshot_id: SpectaUuid,
    snapshot: &RoutineFilterSnapshot,
    message: &NormalizedMessage,
) -> Option<RoutineReceipt> {
    let metadata = &message.metadata;
    let text = |key: &str| {
        metadata
            .get(key)
            .and_then(|value| value.as_str())
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
    };
    let (channel, sender, provider_message_id) = match provider {
        ListenerType::Email => (text("channel_id"), text("from_address"), text("message_id")),
        ListenerType::Slack => (text("channel_id"), text("user_id"), text("ts")),
        ListenerType::Telegram => {
            let sender_id =
                text("sender_user_id").filter(|id| snapshot.allowed_senders.iter().any(|allowed| allowed == id));
            let username = text("sender_username").filter(|username| {
                snapshot.allowed_senders.iter().any(|allowed| {
                    allowed
                        .trim_start_matches('@')
                        .eq_ignore_ascii_case(username)
                })
            });
            (
                text("chat_id"),
                sender_id.or(username),
                metadata
                    .get("message_id")
                    .and_then(|value| value.as_i64())
                    .map(|id| id.to_string()),
            )
        }
    };
    Some(RoutineReceipt {
        routine_id: routine_id.to_owned(),
        snapshot_id,
        connection_id: snapshot.connection_id,
        channel,
        sender: sender?,
        provider_message_id,
        body: message.body.clone(),
    })
}
