use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::mpsc;
use uuid::Uuid;
use zeroize::Zeroizing;

use aves::auth::Jwt;
use aves::bus::BusRpcContext;
use aves::flow::{
    FireSourceTriggerInput, FlowError, FlowId, FlowTriggerRecord, FlowTriggerSourceService, ListSourceTriggersInput,
    NodeRegistrationSupply, SourceTriggersListedOutput, StartedOutput,
};
use aves::runtime::ServiceReader;
use aves::utils::uuid::SpectaUuid;

use super::super::channels::{InboundEvent, MessagingPlugin, MessagingSubscription, MessagingTask};
use super::super::database::MessagingConnection;
use super::super::domain::{SUBSCRIPTION_TRIGGER_ADAPTER_KIND, is_connection_trigger};
use super::super::messages::{ListenerType, MessagingRequest, MessagingRequestPayload, MessagingResponse};
use super::super::routine::{RoutineReceipt, RoutineRefusal, RoutineRegistration};
use super::super::types::{
    ConnectionTransport, EmailConfig, MessagingConfig, MessagingCredentials, MessagingError, MessagingInteraction,
    MessagingSendReceipt, MessagingSenderConfig, MessagingSubscriptionError, NormalizedMessage, PersistencePolicy,
    SubscriptionTriggerConfig, TelegramConfig, TelegramSenderConfig,
};

use super::Actor;

mod domain_tests {
    use crate::messaging::domain::*;
    use aves::flow::{FlowId, FlowTriggerRecord};
    use serde_json::{Value, json};
    use uuid::Uuid;

    fn trigger(kind: &str, config: Value) -> FlowTriggerRecord {
        FlowTriggerRecord {
            trigger_id: Uuid::new_v4(),
            flow_id: FlowId(Uuid::new_v4()),
            revision: 1,
            adapter_kind: kind.to_owned(),
            adapter_config: config,
            state: json!({}),
            enabled: true,
            next_fire_at: None,
            last_fired_at: None,
        }
    }

    #[test]
    fn routine_validation_is_distinct_and_preserves_legacy_validation() {
        let registry = messaging_trigger_registry();
        let connection = Uuid::new_v4();
        assert_ne!(ROUTINE_TRIGGER_ADAPTER_KIND, SUBSCRIPTION_TRIGGER_ADAPTER_KIND);
        assert_ne!(ROUTINE_TRIGGER_ADAPTER_KIND, "feeds");
        assert!(
            registry
                .validate_configuration(&trigger("messaging", json!({"connection_id": connection})))
                .is_ok()
        );
        assert!(
            registry
                .validate_configuration(&trigger(
                    ROUTINE_TRIGGER_ADAPTER_KIND,
                    json!({"connection_id": connection, "allowed_senders": ["sender"]})
                ))
                .is_ok()
        );
        for config in [
            json!({"connection_id": connection}),
            json!({"connection_id": Uuid::nil(), "allowed_senders": ["sender"]}),
            json!({"connection_id": connection, "allowed_senders": ["sender"], "subscribed_channels": []}),
        ] {
            assert!(
                registry
                    .validate_configuration(&trigger(ROUTINE_TRIGGER_ADAPTER_KIND, config))
                    .is_err()
            );
        }
    }
}

mod routine_tests {
    use crate::messaging::messages::ListenerType;
    use crate::messaging::routine::*;
    use crate::messaging::types::{MessagingError, NormalizedMessage, PersistencePolicy, SubscriptionTriggerConfig};
    use aves::utils::uuid::SpectaUuid;
    use serde_json::json;
    use uuid::Uuid;

    fn registration(sender: &str) -> RoutineRegistration {
        RoutineRegistration {
            routine_id: "routine".into(),
            config: SubscriptionTriggerConfig {
                connection_id: SpectaUuid(Uuid::nil()),
                subscribed_channels: None,
                allowed_senders: vec![sender.into()],
                persistence: PersistencePolicy::None,
            },
        }
    }

    fn admit(registration: &RoutineRegistration) -> Result<RoutineFilterSnapshot, RoutineRefusal> {
        admit_routine_registration(ListenerType::Slack, &registration.config)
    }

    fn refusal() -> RoutineRefusal {
        RoutineRefusal::Connection {
            provider: None,
            reason: "unavailable".into(),
        }
    }

    #[test]
    fn desired_mutations_are_atomic_and_pin_only_changed_filters() {
        let mut set = RoutineDesiredSet::default();
        let first = registration("user");
        assert!(matches!(
            set.add(first.clone(), Err(refusal())),
            Err(MessagingError::RoutineRejected { .. })
        ));
        assert_eq!(set.iter().count(), 0);
        assert!(matches!(
            set.update(first.clone(), Err(refusal())),
            Err(MessagingError::RoutineNotFound { .. })
        ));
        assert!(matches!(
            set.remove("missing"),
            Err(MessagingError::RoutineNotFound { .. })
        ));
        let id = set.add(first.clone(), admit(&first)).unwrap();
        assert!(matches!(
            set.add(first.clone(), Err(refusal())),
            Err(MessagingError::RoutineAlreadyExists { .. })
        ));
        assert_eq!(set.update(first.clone(), Err(refusal())).unwrap(), id);
        let changed = registration("other");
        assert!(matches!(
            set.update(changed.clone(), Err(refusal())),
            Err(MessagingError::RoutineRejected { .. })
        ));
        let (stored, snapshot, stored_id) = set.iter().next().unwrap();
        assert_eq!(stored.config.allowed_senders, first.config.allowed_senders);
        assert_eq!(snapshot.allowed_senders, first.config.allowed_senders);
        assert_eq!(stored_id, id);
        let new_id = set.update(changed.clone(), admit(&changed)).unwrap();
        assert_ne!(new_id, id);
        assert_eq!(set.iter().next().unwrap().2, new_id);
        set.remove("routine").unwrap();
        assert_eq!(set.iter().count(), 0);
    }

    #[test]
    fn projects_provider_identity_and_preserves_absence() {
        let id = SpectaUuid(Uuid::new_v4());
        let reg = registration("@Alice");
        let snapshot = admit_routine_registration(ListenerType::Telegram, &reg.config).unwrap();
        let message = |metadata| NormalizedMessage {
            metadata,
            body: "inert".into(),
        };
        let email = project_routine_receipt(
            ListenerType::Email,
            "routine",
            id,
            &snapshot,
            &message(json!({"channel_id":"INBOX", "from_address":"a@example.com"})),
        )
        .unwrap();
        assert_eq!(email.sender, "a@example.com");
        assert_eq!(email.channel.as_deref(), Some("INBOX"));
        assert_eq!(email.provider_message_id, None);
        let slack = project_routine_receipt(
            ListenerType::Slack,
            "routine",
            id,
            &snapshot,
            &message(json!({"channel_id":"C1", "user_id":"U1", "ts":"123"})),
        )
        .unwrap();
        assert_eq!(slack.sender, "U1");
        assert_eq!(slack.provider_message_id.as_deref(), Some("123"));
        let telegram_message =
            message(json!({"chat_id":"-1", "sender_user_id":"42", "sender_username":"alice", "message_id":7}));
        let telegram =
            project_routine_receipt(ListenerType::Telegram, "routine", id, &snapshot, &telegram_message).unwrap();
        assert_eq!(telegram.sender, "alice");
        assert_eq!(telegram.provider_message_id.as_deref(), Some("7"));
        let mut id_snapshot = snapshot.clone();
        id_snapshot.allowed_senders.push("42".into());
        assert_eq!(
            project_routine_receipt(ListenerType::Telegram, "routine", id, &id_snapshot, &telegram_message)
                .unwrap()
                .sender,
            "42"
        );
        id_snapshot.allowed_senders = vec!["someone_else".into()];
        assert!(
            project_routine_receipt(ListenerType::Telegram, "routine", id, &id_snapshot, &telegram_message).is_none()
        );
    }
}

struct Sources(Mutex<Vec<FlowTriggerRecord>>);

struct RecordingSources {
    rows: Vec<FlowTriggerRecord>,
    fires: Mutex<Vec<Uuid>>,
}

#[async_trait::async_trait]
impl FlowTriggerSourceService for RecordingSources {
    async fn list_source_triggers(
        &self,
        input: ListSourceTriggersInput,
    ) -> Result<SourceTriggersListedOutput, FlowError> {
        assert_eq!(input.adapter_kind, SUBSCRIPTION_TRIGGER_ADAPTER_KIND);
        Ok(SourceTriggersListedOutput {
            triggers: self.rows.clone(),
        })
    }

    async fn fire_source_trigger(&self, input: FireSourceTriggerInput) -> Result<StartedOutput, FlowError> {
        self.fires.lock().unwrap().push(input.trigger_id);
        Err(FlowError::TriggerNotFound)
    }
}

fn loggable_subscription_error(error: &MessagingError) -> String {
    match error {
        MessagingError::ChannelConnectionFailed { listener_type, .. } => {
            format!("channel connection failed for {listener_type}")
        }
        _ => "messaging runtime error".to_owned(),
    }
}

#[async_trait::async_trait]
impl FlowTriggerSourceService for Sources {
    async fn list_source_triggers(
        &self,
        input: ListSourceTriggersInput,
    ) -> Result<SourceTriggersListedOutput, FlowError> {
        assert_eq!(input.adapter_kind, SUBSCRIPTION_TRIGGER_ADAPTER_KIND);
        Ok(SourceTriggersListedOutput {
            triggers: self.0.lock().unwrap().clone(),
        })
    }

    async fn fire_source_trigger(&self, _input: FireSourceTriggerInput) -> Result<StartedOutput, FlowError> {
        Err(FlowError::TriggerNotFound)
    }
}

pub(super) struct PendingChannel {
    connect_attempts: usize,
}

pub(super) fn pending_channel() -> Box<dyn MessagingPlugin> {
    Box::new(PendingChannel { connect_attempts: 0 })
}

#[async_trait::async_trait]
impl MessagingPlugin for PendingChannel {
    async fn connect(
        &mut self,
        settings: &MessagingConfig,
        credentials: &MessagingCredentials,
    ) -> Result<(), MessagingError> {
        self.connect_attempts += 1;
        if matches!(credentials, MessagingCredentials::Telegram { token } if token.as_str().starts_with("fail-") && self.connect_attempts <= token.trim_start_matches("fail-").parse::<usize>().unwrap_or(1))
        {
            return Err(MessagingError::ChannelConnectionFailed {
                listener_type: ListenerType::Telegram,
                message: "temporary connection failure".to_owned(),
            });
        }
        if settings.telegram.is_some() && matches!(credentials, MessagingCredentials::Telegram { .. }) {
            Ok(())
        } else {
            Err(MessagingError::ChannelConnectionFailed {
                listener_type: ListenerType::Telegram,
                message: "Telegram settings or credentials are missing".to_owned(),
            })
        }
    }

    async fn verify_remote(
        &mut self,
        settings: &MessagingConfig,
        credentials: &MessagingCredentials,
    ) -> Result<(), MessagingError> {
        self.connect_attempts += 1;
        if matches!(credentials, MessagingCredentials::Telegram { token } if token.as_str() == "block-probe") {
            std::future::pending().await
        }
        if matches!(credentials, MessagingCredentials::Telegram { token } if token.as_str().starts_with("fail-") && self.connect_attempts <= token.trim_start_matches("fail-").parse::<usize>().unwrap_or(1))
        {
            return Err(MessagingError::ChannelConnectionFailed {
                listener_type: ListenerType::Telegram,
                message: "temporary connection failure".to_owned(),
            });
        }
        if settings.telegram.is_some() && matches!(credentials, MessagingCredentials::Telegram { .. }) {
            Ok(())
        } else {
            Err(MessagingError::ChannelConnectionFailed {
                listener_type: ListenerType::Telegram,
                message: "Telegram settings or credentials are missing".to_owned(),
            })
        }
    }

    async fn send(
        &mut self,
        _sender: &MessagingSenderConfig,
        _message: &NormalizedMessage,
    ) -> Result<MessagingSendReceipt, MessagingError> {
        if _message.body == "block-send" {
            std::future::pending().await
        }
        Ok(MessagingSendReceipt::ProviderMessageId {
            message_id: "test".to_owned(),
        })
    }

    fn send_metadata_schema(&self) -> schemars::Schema {
        schemars::schema_for!(NormalizedMessage)
    }

    async fn listen(
        &mut self,
        _tx: mpsc::Sender<InboundEvent>,
        _interaction_tx: mpsc::Sender<MessagingInteraction>,
    ) -> Result<MessagingTask, MessagingSubscriptionError> {
        Ok(tokio::spawn(std::future::pending()))
    }

    async fn send_interactive(
        &mut self,
        _sender: &MessagingSenderConfig,
        _request_id: SpectaUuid,
        _request_text: &str,
    ) -> Result<String, MessagingError> {
        Err(MessagingError::InteractiveUnsupported {
            provider: ListenerType::Telegram,
        })
    }

    async fn edit_interactive(
        &mut self,
        _sender: &MessagingSenderConfig,
        _provider_message_id: &str,
        _request_text: &str,
        _outcome_label: &str,
    ) -> Result<(), MessagingError> {
        Err(MessagingError::InteractiveUnsupported {
            provider: ListenerType::Telegram,
        })
    }

    async fn run_filters(
        &mut self,
        subscription: MessagingSubscription,
        mut rx: mpsc::Receiver<NormalizedMessage>,
        tx: mpsc::Sender<NormalizedMessage>,
    ) -> Result<MessagingTask, MessagingSubscriptionError> {
        if subscription
            .subscribed_channels
            .as_ref()
            .is_some_and(|channels| {
                channels
                    .iter()
                    .any(|channel| channel.parse::<i64>().is_err())
            })
        {
            return Err(MessagingSubscriptionError::Configuration {
                listener_type: ListenerType::Telegram,
                message: "invalid Telegram chat id".to_owned(),
            });
        }
        Ok(tokio::spawn(async move {
            while let Some(message) = rx.recv().await {
                let channel = message
                    .metadata
                    .get("chat_id")
                    .and_then(|value| value.as_str());
                let sender = message
                    .metadata
                    .get("sender_user_id")
                    .and_then(|value| value.as_str());
                let channel_matches = subscription
                    .subscribed_channels
                    .as_ref()
                    .is_none_or(|channels| {
                        channel.is_some_and(|channel| channels.iter().any(|allowed| allowed == channel))
                    });
                let username = message
                    .metadata
                    .get("sender_username")
                    .and_then(|value| value.as_str());
                let sender_matches = subscription.allowed_senders.is_empty()
                    || subscription.allowed_senders.iter().any(|allowed| {
                        sender == Some(allowed.as_str())
                            || username.is_some_and(|username| {
                                allowed
                                    .trim_start_matches('@')
                                    .eq_ignore_ascii_case(username)
                            })
                    });
                if channel_matches && sender_matches && tx.send(message).await.is_err() {
                    break;
                }
            }
            Ok(())
        }))
    }
}

fn trigger() -> FlowTriggerRecord {
    let connection_id = Uuid::new_v4();
    FlowTriggerRecord {
        trigger_id: Uuid::new_v4(),
        flow_id: FlowId(Uuid::new_v4()),
        revision: 1,
        adapter_kind: SUBSCRIPTION_TRIGGER_ADAPTER_KIND.to_owned(),
        adapter_config: serde_json::json!({
            "connection_id": connection_id,
        }),
        state: serde_json::json!({}),
        enabled: true,
        next_fire_at: None,
        last_fired_at: None,
    }
}

#[test]
fn connection_trigger_selection_matches_kind_and_connection() {
    let legacy = trigger();
    let mut other_kind = trigger();
    other_kind.adapter_kind = "other".to_owned();
    other_kind.adapter_config["connection_id"] = legacy.adapter_config["connection_id"].clone();
    let other_connection = trigger();
    let connection_id = legacy.adapter_config["connection_id"].as_str().unwrap();
    let selected: Vec<_> = [&legacy, &other_kind, &other_connection]
        .into_iter()
        .filter(|row| is_connection_trigger(row, connection_id))
        .map(|row| row.trigger_id)
        .collect();
    assert_eq!(selected, vec![legacy.trigger_id]);
}

async fn actor_for(sources: Arc<Sources>) -> Actor {
    let (_, receiver) = mpsc::channel(16);
    let (broadcasts, _) = mpsc::channel(16);
    let (bus_tx, _) = mpsc::channel(16);
    let knowledge_context = BusRpcContext::authenticated(bus_tx, Jwt::from_opaque("test".to_owned()));
    let config_dir = tempfile::tempdir().unwrap().keep();
    let mut actor = Actor::new(
        receiver,
        broadcasts,
        config_dir.clone(),
        NodeRegistrationSupply::default(),
        ServiceReader::from_published_test_service(sources.clone()),
        knowledge_context,
    )
    .await
    .unwrap();
    let mut seeded = HashSet::new();
    for trigger in sources.0.lock().unwrap().iter() {
        let config: SubscriptionTriggerConfig = serde_json::from_value(trigger.adapter_config.clone()).unwrap();
        if seeded.insert(config.connection_id) {
            actor
                .store()
                .await
                .unwrap()
                .create_connection(&MessagingConnection {
                    id: config.connection_id.to_string(),
                    display_name: "test Telegram".to_owned(),
                    provider_type: "Telegram".to_owned(),
                    credential_id: config.connection_id.to_string(),
                    transport_settings: serde_json::to_string(
                        &ConnectionTransport::Telegram(TelegramConfig::default()),
                    )
                    .unwrap(),
                    enabled: true,
                    retention_seconds: 3600,
                })
                .await
                .unwrap();
        }
        actor.credentials.insert(
            config.connection_id,
            MessagingCredentials::Telegram {
                token: Zeroizing::new("test-token".to_owned()),
            },
        );
    }
    actor
}

async fn request(actor: &mut Actor, payload: MessagingRequestPayload) -> Result<MessagingResponse, MessagingError> {
    let (reply_to, reply) = tokio::sync::oneshot::channel();
    actor
        .handle_message(MessagingRequest { payload, reply_to })
        .await;
    reply.await.unwrap()
}

fn routine(id: &str, connection_id: SpectaUuid, sender: &str) -> RoutineRegistration {
    RoutineRegistration {
        routine_id: id.to_owned(),
        config: SubscriptionTriggerConfig {
            connection_id,
            subscribed_channels: Some(vec!["123".to_owned()]),
            allowed_senders: vec![sender.to_owned()],
            persistence: PersistencePolicy::None,
        },
    }
}

async fn receipts(actor: &mut Actor, count: usize) -> Vec<RoutineReceipt> {
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut all = Vec::new();
        while all.len() < count {
            let MessagingResponse::RoutineReceiptsTaken { receipts } =
                request(actor, MessagingRequestPayload::TakeRoutineReceipts { count: 100 })
                    .await
                    .unwrap()
            else {
                panic!("expected receipts")
            };
            all.extend(receipts);
            tokio::task::yield_now().await;
        }
        all
    })
    .await
    .expect("routine receipts did not arrive")
}

async fn wait_for_queued_receipt(actor: &Actor) {
    let sender = &actor.routines.intake.sender;
    let capacity = sender.max_capacity();
    tokio::time::timeout(Duration::from_secs(30), async {
        while sender.capacity() == capacity {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("routine receipt was not queued");
}

async fn deliver(actor: &mut Actor, connection_id: SpectaUuid, message: NormalizedMessage) {
    let incarnation = actor.inflows[&connection_id].incarnation;
    actor
        .handle_inbound_delivery(super::ActorInbound {
            connection_id,
            incarnation,
            event: InboundEvent {
                raw_payload: Vec::new(),
                normalized: Some(message),
            },
        })
        .await;
}

fn routine_message(sender: &str) -> NormalizedMessage {
    NormalizedMessage {
        body: "message".to_owned(),
        metadata: serde_json::json!({"chat_id": "123", "sender_user_id": sender, "message_id": 7}),
    }
}

#[tokio::test]
async fn changing_credential_identity_replaces_inflow_and_fences_old_messages() {
    let row = trigger();
    let mut actor = actor_for(Arc::new(Sources(Mutex::new(vec![row.clone()])))).await;
    let config: SubscriptionTriggerConfig = serde_json::from_value(row.adapter_config).unwrap();
    let id = config.connection_id;
    let other = SpectaUuid(Uuid::new_v4());
    for credential_id in [id, other] {
        request(
            &mut actor,
            MessagingRequestPayload::SupplyCredential {
                credential_id,
                credentials: MessagingCredentials::Telegram {
                    token: Zeroizing::new("fixture".into()),
                },
            },
        )
        .await
        .unwrap();
    }
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    let MessagingResponse::RoutineRegistrationAdded { snapshot_id } = request(
        &mut actor,
        MessagingRequestPayload::AddRoutineRegistration {
            registration: routine("one", id, "42"),
        },
    )
    .await
    .unwrap() else {
        panic!("expected registration")
    };
    let old = actor.inflows[&id].incarnation;
    let mut connection = actor
        .store()
        .await
        .unwrap()
        .get_connection(&id.to_string())
        .await
        .unwrap()
        .unwrap();
    connection.credential_id = other.to_string();
    actor
        .store()
        .await
        .unwrap()
        .update_connection(&connection)
        .await
        .unwrap();
    actor.reconcile().await.unwrap();
    assert_ne!(actor.inflows[&id].incarnation, old);
    assert_eq!(actor.routines.live["one"].snapshot_id, snapshot_id);
    actor
        .handle_inbound_delivery(super::ActorInbound {
            connection_id: id,
            incarnation: old,
            event: InboundEvent {
                raw_payload: Vec::new(),
                normalized: Some(routine_message("42")),
            },
        })
        .await;
    let mut current = routine_message("42");
    current.body = "current".into();
    deliver(&mut actor, id, current).await;
    let got = receipts(&mut actor, 1).await;
    assert_eq!(got[0].snapshot_id, snapshot_id);
    assert_eq!(got[0].body, "current");
    assert!(actor.routines.intake.take(100).is_empty());
}

#[tokio::test]
async fn provider_change_refuses_pinned_filter_until_explicit_update() {
    let row = trigger();
    let mut actor = actor_for(Arc::new(Sources(Mutex::new(vec![row.clone()])))).await;
    let config: SubscriptionTriggerConfig = serde_json::from_value(row.adapter_config).unwrap();
    let id = config.connection_id;
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    let registration = routine("one", id, "42");
    let MessagingResponse::RoutineRegistrationAdded { snapshot_id } = request(
        &mut actor,
        MessagingRequestPayload::AddRoutineRegistration {
            registration: registration.clone(),
        },
    )
    .await
    .unwrap() else {
        panic!("expected registration")
    };
    let MessagingResponse::RoutineRegistrationUpdated { snapshot_id: same } = request(
        &mut actor,
        MessagingRequestPayload::UpdateRoutineRegistration {
            registration: registration.clone(),
        },
    )
    .await
    .unwrap() else {
        panic!("expected update")
    };
    assert_eq!(same, snapshot_id);
    let mut connection = actor
        .store()
        .await
        .unwrap()
        .get_connection(&id.to_string())
        .await
        .unwrap()
        .unwrap();
    connection.provider_type = ListenerType::Slack.to_string();
    connection.transport_settings = serde_json::to_string(&ConnectionTransport::Slack(Default::default())).unwrap();
    actor
        .store()
        .await
        .unwrap()
        .update_connection(&connection)
        .await
        .unwrap();
    actor.reconcile().await.unwrap();
    let MessagingResponse::RoutineRegistrationsRefreshed { report } =
        request(&mut actor, MessagingRequestPayload::RefreshRoutineRegistrations)
            .await
            .unwrap()
    else {
        panic!("expected report")
    };
    assert!(report.admitted.is_empty());
    assert!(matches!(
        &report.refused[0].reason,
        RoutineRefusal::Connection {
            provider: Some(ListenerType::Slack),
            ..
        }
    ));
    assert!(actor.routines.live.is_empty());
    let MessagingResponse::RoutineRegistrationUpdated { snapshot_id: new } = request(
        &mut actor,
        MessagingRequestPayload::UpdateRoutineRegistration { registration },
    )
    .await
    .unwrap() else {
        panic!("expected update")
    };
    assert_ne!(new, snapshot_id);
    assert_eq!(actor.routines.live["one"].snapshot.provider, ListenerType::Slack);
}

#[tokio::test]
async fn email_routine_requires_inbound_imap_configuration() {
    let row = trigger();
    let mut actor = actor_for(Arc::new(Sources(Mutex::new(vec![row.clone()])))).await;
    let config: SubscriptionTriggerConfig = serde_json::from_value(row.adapter_config).unwrap();
    let id = config.connection_id;
    let mut connection = actor
        .store()
        .await
        .unwrap()
        .get_connection(&id.to_string())
        .await
        .unwrap()
        .unwrap();
    connection.provider_type = ListenerType::Email.to_string();
    let mut email = EmailConfig {
        smtp_server: Some("fixture".into()),
        ..Default::default()
    };
    connection.transport_settings = serde_json::to_string(&ConnectionTransport::Email(email.clone())).unwrap();
    actor
        .store()
        .await
        .unwrap()
        .update_connection(&connection)
        .await
        .unwrap();
    actor.credentials.insert(
        id,
        MessagingCredentials::Email {
            username: Zeroizing::new("fixture".into()),
            password: Zeroizing::new("fixture".into()),
        },
    );
    let mut registration = routine("email", id, "a@example.com");
    registration.config.subscribed_channels = None;
    assert!(matches!(
        request(
            &mut actor,
            MessagingRequestPayload::AddRoutineRegistration {
                registration: registration.clone()
            }
        )
        .await,
        Err(MessagingError::RoutineRejected {
            reason: RoutineRefusal::Connection {
                provider: Some(ListenerType::Email),
                ..
            }
        })
    ));
    email.imap_server = Some("fixture".into());
    connection.transport_settings = serde_json::to_string(&ConnectionTransport::Email(email)).unwrap();
    actor
        .store()
        .await
        .unwrap()
        .update_connection(&connection)
        .await
        .unwrap();
    assert!(matches!(
        request(
            &mut actor,
            MessagingRequestPayload::AddRoutineRegistration { registration }
        )
        .await,
        Ok(MessagingResponse::RoutineRegistrationAdded { .. })
    ));
}

#[tokio::test]
async fn routine_lifecycle_pins_identity_and_reapplies_after_credential_and_stop() {
    let row = trigger();
    let sources = Arc::new(Sources(Mutex::new(vec![row.clone()])));
    let mut actor = actor_for(sources).await;
    let config: SubscriptionTriggerConfig = serde_json::from_value(row.adapter_config).unwrap();
    let id = config.connection_id;
    let registration = routine("one", id, "42");
    let MessagingResponse::RoutineRegistrationAdded { snapshot_id } = request(
        &mut actor,
        MessagingRequestPayload::AddRoutineRegistration {
            registration: registration.clone(),
        },
    )
    .await
    .unwrap() else {
        panic!("expected added registration")
    };
    assert!(actor.routines.live.is_empty());
    let MessagingResponse::RoutineRegistrationsRefreshed { report } =
        request(&mut actor, MessagingRequestPayload::RefreshRoutineRegistrations)
            .await
            .unwrap()
    else {
        panic!("expected report")
    };
    assert!(report.admitted.is_empty());
    assert_eq!(report.refused.len(), 1);
    assert!(matches!(
        &report.refused[0].reason,
        RoutineRefusal::Connection { provider: None, .. }
    ));
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    let task = actor.routines.live["one"].filter_task.id();
    for _ in 0..2 {
        let MessagingResponse::RoutineRegistrationsRefreshed { report } =
            request(&mut actor, MessagingRequestPayload::RefreshRoutineRegistrations)
                .await
                .unwrap()
        else {
            panic!("expected report")
        };
        assert_eq!(report.admitted.len(), 1);
        assert_eq!(report.admitted[0].snapshot_id, snapshot_id);
        assert_eq!(actor.routines.live["one"].filter_task.id(), task);
    }
    assert!(matches!(
        request(
            &mut actor,
            MessagingRequestPayload::AddRoutineRegistration {
                registration: registration.clone()
            }
        )
        .await,
        Err(MessagingError::RoutineAlreadyExists { .. })
    ));
    assert!(matches!(
        request(
            &mut actor,
            MessagingRequestPayload::UpdateRoutineRegistration {
                registration: routine("missing", id, "42")
            }
        )
        .await,
        Err(MessagingError::RoutineNotFound { .. })
    ));
    assert!(matches!(
        request(
            &mut actor,
            MessagingRequestPayload::RemoveRoutineRegistration {
                routine_id: "missing".into()
            }
        )
        .await,
        Err(MessagingError::RoutineNotFound { .. })
    ));
    let mut invalid = registration.clone();
    invalid.config.allowed_senders.clear();
    assert!(matches!(
        request(
            &mut actor,
            MessagingRequestPayload::UpdateRoutineRegistration {
                registration: invalid.clone()
            }
        )
        .await,
        Err(MessagingError::RoutineRejected {
            reason: RoutineRefusal::SenderAllowlist { .. }
        })
    ));
    invalid.routine_id = "bad".into();
    assert!(matches!(
        request(
            &mut actor,
            MessagingRequestPayload::AddRoutineRegistration { registration: invalid }
        )
        .await,
        Err(MessagingError::RoutineRejected { .. })
    ));
    assert_eq!(actor.routines.desired.iter().count(), 1);
    assert_eq!(actor.routines.live["one"].snapshot_id, snapshot_id);
    deliver(&mut actor, id, routine_message("42")).await;
    assert_eq!(receipts(&mut actor, 1).await[0].snapshot_id, snapshot_id);
    let MessagingResponse::RoutineRegistrationUpdated { snapshot_id: same } = request(
        &mut actor,
        MessagingRequestPayload::UpdateRoutineRegistration {
            registration: registration.clone(),
        },
    )
    .await
    .unwrap() else {
        panic!("expected updated registration")
    };
    assert_eq!(same, snapshot_id);
    request(
        &mut actor,
        MessagingRequestPayload::RemoveCredential { credential_id: id },
    )
    .await
    .unwrap();
    assert!(actor.routines.live.is_empty());
    assert_eq!(actor.routines.desired.iter().count(), 1);
    let MessagingResponse::RoutineRegistrationUpdated { snapshot_id: same } = request(
        &mut actor,
        MessagingRequestPayload::UpdateRoutineRegistration {
            registration: registration.clone(),
        },
    )
    .await
    .unwrap() else {
        panic!("expected unchanged update")
    };
    assert_eq!(same, snapshot_id);
    request(
        &mut actor,
        MessagingRequestPayload::SupplyCredential {
            credential_id: id,
            credentials: MessagingCredentials::Telegram {
                token: Zeroizing::new("test-token".to_owned()),
            },
        },
    )
    .await
    .unwrap();
    assert_eq!(actor.routines.live["one"].snapshot_id, snapshot_id);
    request(&mut actor, MessagingRequestPayload::TriggersChanged)
        .await
        .unwrap();
    assert_eq!(actor.routines.live["one"].snapshot_id, snapshot_id);
    deliver(&mut actor, id, routine_message("42")).await;
    wait_for_queued_receipt(&actor).await;
    request(&mut actor, MessagingRequestPayload::StopServer)
        .await
        .unwrap();
    assert!(actor.routines.live.is_empty());
    assert_eq!(actor.routines.desired.iter().count(), 1);
    assert!(actor.routines.intake.take(100).is_empty());
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    assert_eq!(actor.routines.live["one"].snapshot_id, snapshot_id);
    deliver(&mut actor, id, routine_message("42")).await;
    let restarted = receipts(&mut actor, 1).await;
    assert_eq!(restarted.len(), 1);
    assert_eq!(restarted[0].snapshot_id, snapshot_id);
    assert!(actor.routines.intake.take(100).is_empty());
    let changed = routine("one", id, "43");
    let MessagingResponse::RoutineRegistrationUpdated { snapshot_id: new_id } = request(
        &mut actor,
        MessagingRequestPayload::UpdateRoutineRegistration { registration: changed },
    )
    .await
    .unwrap() else {
        panic!("expected updated registration")
    };
    assert_ne!(new_id, snapshot_id);
    assert_eq!(actor.routines.live["one"].snapshot_id, new_id);
    request(
        &mut actor,
        MessagingRequestPayload::RemoveRoutineRegistration {
            routine_id: "one".into(),
        },
    )
    .await
    .unwrap();
    assert!(actor.routines.live.is_empty());
    assert_eq!(actor.routines.desired.iter().count(), 0);
}

#[tokio::test]
async fn shared_inflow_delivers_independent_routine_receipts_and_fences_old_incarnation() {
    let row = trigger();
    let sources = Arc::new(Sources(Mutex::new(vec![row.clone()])));
    let mut actor = actor_for(sources).await;
    let config: SubscriptionTriggerConfig = serde_json::from_value(row.adapter_config).unwrap();
    let id = config.connection_id;
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    let (legacy_tx, mut legacy_rx) = mpsc::channel(16);
    actor.inflows[&id]
        .subscribers
        .lock()
        .await
        .insert(Uuid::new_v4(), legacy_tx);
    deliver(&mut actor, id, routine_message("42")).await;
    tokio::time::timeout(Duration::from_secs(5), legacy_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(actor.routines.intake.take(100).is_empty());

    for name in ["one", "two"] {
        request(
            &mut actor,
            MessagingRequestPayload::AddRoutineRegistration {
                registration: routine(name, id, "42"),
            },
        )
        .await
        .unwrap();
    }
    deliver(&mut actor, id, routine_message("42")).await;
    let received = receipts(&mut actor, 2).await;
    assert_eq!(received.len(), 2);
    assert_eq!(
        received
            .iter()
            .map(|receipt| receipt.routine_id.as_str())
            .collect::<HashSet<_>>(),
        HashSet::from(["one", "two"])
    );
    for receipt in received {
        assert_eq!(
            receipt.snapshot_id,
            actor.routines.live[&receipt.routine_id].snapshot_id
        );
    }
    tokio::time::timeout(Duration::from_secs(5), legacy_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let old_incarnation = actor.inflows[&id].incarnation;
    request(
        &mut actor,
        MessagingRequestPayload::SupplyCredential {
            credential_id: id,
            credentials: MessagingCredentials::Telegram {
                token: Zeroizing::new("test-token".to_owned()),
            },
        },
    )
    .await
    .unwrap();
    assert_ne!(actor.inflows[&id].incarnation, old_incarnation);
    let (legacy_tx, mut legacy_rx) = mpsc::channel(16);
    actor.inflows[&id]
        .subscribers
        .lock()
        .await
        .insert(Uuid::new_v4(), legacy_tx);
    let mut stale = routine_message("42");
    stale.body = "stale".into();
    actor
        .handle_inbound_delivery(super::ActorInbound {
            connection_id: id,
            incarnation: old_incarnation,
            event: InboundEvent {
                raw_payload: Vec::new(),
                normalized: Some(stale),
            },
        })
        .await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), legacy_rx.recv())
            .await
            .unwrap()
            .unwrap()
            .body,
        "stale"
    );
    deliver(&mut actor, id, routine_message("42")).await;
    let received = receipts(&mut actor, 2).await;
    assert_eq!(received.len(), 2);
    assert!(received.iter().all(|receipt| receipt.body == "message"));
}

#[tokio::test]
async fn legacy_and_routines_do_not_multiply_flow_fires_or_broadcasts() {
    let row = trigger();
    let sources = Arc::new(Sources(Mutex::new(vec![row.clone()])));
    let mut actor = actor_for(sources).await;
    let recording = Arc::new(RecordingSources {
        rows: vec![row.clone()],
        fires: Mutex::new(Vec::new()),
    });
    actor.flows = ServiceReader::from_published_test_service(recording.clone());
    let (broadcast_tx, mut broadcasts) = mpsc::channel(16);
    actor.broadcast_tx = broadcast_tx;
    let config: SubscriptionTriggerConfig = serde_json::from_value(row.adapter_config).unwrap();
    let id = config.connection_id;
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    for expected in 1..=2 {
        if expected == 2 {
            for name in ["one", "two"] {
                request(
                    &mut actor,
                    MessagingRequestPayload::AddRoutineRegistration {
                        registration: routine(name, id, "42"),
                    },
                )
                .await
                .unwrap();
            }
        }
        deliver(&mut actor, id, routine_message("42")).await;
        let event = tokio::time::timeout(Duration::from_secs(5), broadcasts.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(event, MessagingResponse::ChannelMessage { ref body, .. } if body == "message"));
        if expected == 2 {
            let got = receipts(&mut actor, 2).await;
            assert_eq!(got.len(), 2);
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while recording.fires.lock().unwrap().len() < expected {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            recording.fires.lock().unwrap().as_slice(),
            vec![row.trigger_id; expected]
        );
        assert!(broadcasts.try_recv().is_err());
        assert!(actor.routines.intake.take(100).is_empty());
    }
}

#[tokio::test]
async fn denied_messages_are_filtered_while_positive_registration_receives_them() {
    let row = trigger();
    let mut actor = actor_for(Arc::new(Sources(Mutex::new(vec![row.clone()])))).await;
    let config: SubscriptionTriggerConfig = serde_json::from_value(row.adapter_config).unwrap();
    let id = config.connection_id;
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    request(
        &mut actor,
        MessagingRequestPayload::AddRoutineRegistration {
            registration: routine("restricted", id, "42"),
        },
    )
    .await
    .unwrap();
    let mut witness = routine("witness", id, "42");
    witness.config.subscribed_channels = None;
    witness.config.allowed_senders.push("43".into());
    request(
        &mut actor,
        MessagingRequestPayload::AddRoutineRegistration { registration: witness },
    )
    .await
    .unwrap();
    let mut empty = routine("empty", id, "42");
    empty.config.allowed_senders.clear();
    assert!(matches!(
        request(
            &mut actor,
            MessagingRequestPayload::AddRoutineRegistration { registration: empty }
        )
        .await,
        Err(MessagingError::RoutineRejected {
            reason: RoutineRefusal::SenderAllowlist { .. }
        })
    ));
    assert!(!actor.routines.live.contains_key("empty"));
    for metadata in [
        serde_json::json!({"chat_id":"999", "sender_user_id":"42"}),
        serde_json::json!({"chat_id":"123", "sender_user_id":"43"}),
    ] {
        deliver(
            &mut actor,
            id,
            NormalizedMessage {
                body: "denied".into(),
                metadata,
            },
        )
        .await;
        deliver(&mut actor, id, routine_message("42")).await;
        let got = receipts(&mut actor, 3).await;
        assert_eq!(got.len(), 3);
        assert_eq!(
            got.iter()
                .filter(|receipt| receipt.body == "denied" && receipt.routine_id == "witness")
                .count(),
            1
        );
        assert_eq!(
            got.iter()
                .filter(|receipt| receipt.body == "message")
                .count(),
            2
        );
    }
    // The legacy subscriber provides a positive signal for a message with no sender.
    let (tx, mut rx) = mpsc::channel(4);
    actor.inflows[&id]
        .subscribers
        .lock()
        .await
        .insert(Uuid::new_v4(), tx);
    deliver(
        &mut actor,
        id,
        NormalizedMessage {
            body: "absent".into(),
            metadata: serde_json::json!({"chat_id":"123"}),
        },
    )
    .await;
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    deliver(&mut actor, id, routine_message("42")).await;
    let got = receipts(&mut actor, 2).await;
    assert_eq!(got.len(), 2);
    assert!(got.iter().all(|receipt| receipt.body == "message"));
}

#[tokio::test]
async fn queued_old_receipt_keeps_its_filter_identity_after_update() {
    let row = trigger();
    let mut actor = actor_for(Arc::new(Sources(Mutex::new(vec![row.clone()])))).await;
    let config: SubscriptionTriggerConfig = serde_json::from_value(row.adapter_config).unwrap();
    let id = config.connection_id;
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    let MessagingResponse::RoutineRegistrationAdded { snapshot_id: old } = request(
        &mut actor,
        MessagingRequestPayload::AddRoutineRegistration {
            registration: routine("one", id, "42"),
        },
    )
    .await
    .unwrap() else {
        panic!("expected registration")
    };
    deliver(&mut actor, id, routine_message("42")).await;
    wait_for_queued_receipt(&actor).await;
    let MessagingResponse::RoutineRegistrationUpdated { snapshot_id: new } = request(
        &mut actor,
        MessagingRequestPayload::UpdateRoutineRegistration {
            registration: routine("one", id, "43"),
        },
    )
    .await
    .unwrap() else {
        panic!("expected update")
    };
    assert_ne!(old, new);
    deliver(&mut actor, id, routine_message("43")).await;
    let got = receipts(&mut actor, 2).await;
    assert_eq!(got.len(), 2);
    assert_eq!(got[0].snapshot_id, old);
    assert_eq!(got[1].snapshot_id, new);
}

#[tokio::test]
async fn routine_admission_reports_provider_specific_forms_and_connection_failures() {
    let row = trigger();
    let mut actor = actor_for(Arc::new(Sources(Mutex::new(vec![row.clone()])))).await;
    let config: SubscriptionTriggerConfig = serde_json::from_value(row.adapter_config).unwrap();
    let id = config.connection_id;
    for (provider, transport, sender, bad_sender, bad_channel) in [
        (
            ListenerType::Email,
            ConnectionTransport::Email(EmailConfig {
                imap_server: Some("fixture".into()),
                ..Default::default()
            }),
            "a@example.com",
            "bad-address",
            " ",
        ),
        (
            ListenerType::Slack,
            ConnectionTransport::Slack(Default::default()),
            "U123",
            " ",
            " ",
        ),
        (
            ListenerType::Telegram,
            ConnectionTransport::Telegram(TelegramConfig::default()),
            "42",
            "@",
            "chat",
        ),
    ] {
        let mut connection = actor
            .store()
            .await
            .unwrap()
            .get_connection(&id.to_string())
            .await
            .unwrap()
            .unwrap();
        connection.provider_type = provider.to_string();
        connection.transport_settings = serde_json::to_string(&transport).unwrap();
        actor
            .store()
            .await
            .unwrap()
            .update_connection(&connection)
            .await
            .unwrap();
        let credentials = match provider {
            ListenerType::Email => MessagingCredentials::Email {
                username: Zeroizing::new("fixture".into()),
                password: Zeroizing::new("fixture".into()),
            },
            ListenerType::Slack => MessagingCredentials::Slack {
                app_token: Zeroizing::new("fixture".into()),
                bot_token: Zeroizing::new("fixture".into()),
            },
            ListenerType::Telegram => MessagingCredentials::Telegram {
                token: Zeroizing::new("fixture".into()),
            },
        };
        actor.credentials.insert(id, credentials);
        let mut registration = routine("bad", id, sender);
        registration.config.subscribed_channels = None;
        registration.config.allowed_senders = vec![bad_sender.into()];
        assert!(
            matches!(request(&mut actor, MessagingRequestPayload::AddRoutineRegistration { registration: registration.clone() }).await,
            Err(MessagingError::RoutineRejected { reason: RoutineRefusal::SenderAllowlist { provider: actual, .. } }) if actual == provider)
        );
        registration.config.allowed_senders = vec![sender.into()];
        registration.config.subscribed_channels = Some(vec![bad_channel.into()]);
        assert!(
            matches!(request(&mut actor, MessagingRequestPayload::AddRoutineRegistration { registration: registration.clone() }).await,
            Err(MessagingError::RoutineRejected { reason: RoutineRefusal::ChannelSelection { provider: actual, .. } }) if actual == provider)
        );
        registration.config.subscribed_channels = None;
        registration.config.allowed_senders.clear();
        assert!(
            matches!(request(&mut actor, MessagingRequestPayload::AddRoutineRegistration { registration }).await,
            Err(MessagingError::RoutineRejected { reason: RoutineRefusal::SenderAllowlist { provider: actual, .. } }) if actual == provider)
        );
    }
    let missing = routine("missing", SpectaUuid(Uuid::new_v4()), "42");
    assert!(matches!(
        request(
            &mut actor,
            MessagingRequestPayload::AddRoutineRegistration { registration: missing }
        )
        .await,
        Err(MessagingError::RoutineRejected {
            reason: RoutineRefusal::Connection { provider: None, .. }
        })
    ));
    actor
        .store()
        .await
        .unwrap()
        .set_enabled(&id.to_string(), false)
        .await
        .unwrap();
    assert!(matches!(
        request(
            &mut actor,
            MessagingRequestPayload::AddRoutineRegistration {
                registration: routine("disabled", id, "42")
            }
        )
        .await,
        Err(MessagingError::RoutineRejected {
            reason: RoutineRefusal::Connection {
                provider: Some(ListenerType::Telegram),
                ..
            }
        })
    ));
    actor
        .store()
        .await
        .unwrap()
        .set_enabled(&id.to_string(), true)
        .await
        .unwrap();
    actor.credentials.remove(&id);
    assert!(matches!(
        request(
            &mut actor,
            MessagingRequestPayload::AddRoutineRegistration {
                registration: routine("credential", id, "42")
            }
        )
        .await,
        Err(MessagingError::RoutineRejected {
            reason: RoutineRefusal::Connection {
                provider: Some(ListenerType::Telegram),
                ..
            }
        })
    ));
    assert_eq!(actor.routines.desired.iter().count(), 0);
    assert!(actor.routines.live.is_empty());
}

#[tokio::test]
async fn full_routine_input_does_not_block_legacy_or_other_routines() {
    let row = trigger();
    let mut actor = actor_for(Arc::new(Sources(Mutex::new(vec![row.clone()])))).await;
    let recording = Arc::new(RecordingSources {
        rows: vec![row.clone()],
        fires: Mutex::new(Vec::new()),
    });
    actor.flows = ServiceReader::from_published_test_service(recording.clone());
    let (broadcast_tx, mut broadcasts) = mpsc::channel(4);
    actor.broadcast_tx = broadcast_tx;
    let config: SubscriptionTriggerConfig = serde_json::from_value(row.adapter_config).unwrap();
    let id = config.connection_id;
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    for name in ["full", "witness"] {
        request(
            &mut actor,
            MessagingRequestPayload::AddRoutineRegistration {
                registration: routine(name, id, "42"),
            },
        )
        .await
        .unwrap();
    }
    let (input, _held) = mpsc::channel(super::super::channels::CHANNEL_MESSAGE_BUFFER_SIZE);
    for _ in 0..super::super::channels::CHANNEL_MESSAGE_BUFFER_SIZE {
        input.try_send(routine_message("42")).unwrap();
    }
    let live = actor.routines.live.get_mut("full").unwrap();
    live.filter_task.abort();
    live.filter_task = tokio::spawn(std::future::pending());
    live.input = input;
    let (tx, mut rx) = mpsc::channel(4);
    actor.inflows[&id]
        .subscribers
        .lock()
        .await
        .insert(Uuid::new_v4(), tx);
    deliver(&mut actor, id, routine_message("42")).await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap()
            .body,
        "message"
    );
    let got = receipts(&mut actor, 1).await;
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].routine_id, "witness");
    let event = tokio::time::timeout(Duration::from_secs(5), broadcasts.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(event, MessagingResponse::ChannelMessage { ref body, .. } if body == "message"));
    tokio::time::timeout(Duration::from_secs(5), async {
        while recording.fires.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(recording.fires.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn serialized_receipt_size_limit_is_inclusive_without_truncation() {
    let row = trigger();
    let mut actor = actor_for(Arc::new(Sources(Mutex::new(vec![row.clone()])))).await;
    let recording = Arc::new(RecordingSources {
        rows: vec![row.clone()],
        fires: Mutex::new(Vec::new()),
    });
    actor.flows = ServiceReader::from_published_test_service(recording.clone());
    let (broadcast_tx, mut broadcasts) = mpsc::channel(8);
    actor.broadcast_tx = broadcast_tx;
    let config: SubscriptionTriggerConfig = serde_json::from_value(row.adapter_config).unwrap();
    let id = config.connection_id;
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    request(
        &mut actor,
        MessagingRequestPayload::AddRoutineRegistration {
            registration: routine("one", id, "42"),
        },
    )
    .await
    .unwrap();
    let live = &actor.routines.live["one"];
    let mut message = routine_message("42");
    message.body.clear();
    let empty = super::super::routine::project_routine_receipt(
        ListenerType::Telegram,
        "one",
        live.snapshot_id,
        &live.snapshot,
        &message,
    )
    .unwrap();
    let overhead = serde_json::to_vec(&empty).unwrap().len();
    let limit = crate::limits::RECEIPT_SIZE_LIMIT_BYTES as usize;
    message.body = "x".repeat(limit - overhead);
    let mut expected = empty;
    expected.body = message.body.clone();
    assert!(serde_json::to_vec(&expected).unwrap().len() == limit);
    deliver(&mut actor, id, message).await;
    let receipt = receipts(&mut actor, 1).await.pop().unwrap();
    assert!(serde_json::to_vec(&receipt).unwrap().len() == limit);
    assert!(serde_json::to_vec(&receipt).unwrap() == serde_json::to_vec(&expected).unwrap());
    drop(receipt);
    drop(expected);
    let first = tokio::time::timeout(Duration::from_secs(30), broadcasts.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(first, MessagingResponse::ChannelMessage { .. }));
    tokio::time::timeout(Duration::from_secs(30), async {
        while recording.fires.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let mut oversized = routine_message("42");
    oversized.body = "x".repeat(limit - overhead + 1);
    let live = &actor.routines.live["one"];
    let too_large = super::super::routine::project_routine_receipt(
        ListenerType::Telegram,
        "one",
        live.snapshot_id,
        &live.snapshot,
        &oversized,
    )
    .unwrap();
    assert!(serde_json::to_vec(&too_large).unwrap().len() == limit + 1);
    drop(too_large);
    deliver(&mut actor, id, oversized).await;
    let legacy = tokio::time::timeout(Duration::from_secs(30), broadcasts.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(legacy, MessagingResponse::ChannelMessage { ref body, .. } if body.len() == limit - overhead + 1));
    tokio::time::timeout(Duration::from_secs(30), async {
        while recording.fires.lock().unwrap().len() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(recording.fires.lock().unwrap().len() == 2);
    deliver(&mut actor, id, routine_message("42")).await;
    let got = receipts(&mut actor, 1).await;
    assert!(got.len() == 1 && got[0].body == "message");
}

#[tokio::test]
async fn connection_edit_and_flow_notification_reapply_desired_routines() {
    let row = trigger();
    let mut actor = actor_for(Arc::new(Sources(Mutex::new(vec![row.clone()])))).await;
    let config: SubscriptionTriggerConfig = serde_json::from_value(row.adapter_config).unwrap();
    let id = config.connection_id;
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    let MessagingResponse::RoutineRegistrationAdded { snapshot_id } = request(
        &mut actor,
        MessagingRequestPayload::AddRoutineRegistration {
            registration: routine("one", id, "42"),
        },
    )
    .await
    .unwrap() else {
        panic!("expected registration")
    };
    let new_credential = SpectaUuid(Uuid::new_v4());
    request(
        &mut actor,
        MessagingRequestPayload::UpdateConnection {
            id,
            input: super::super::types::EditConnection {
                id,
                display_name: "edited".into(),
                provider: ListenerType::Telegram,
                credential_id: new_credential,
                transport: ConnectionTransport::Telegram(TelegramConfig::default()),
                retention: super::super::types::RetentionDuration { seconds: 3600 },
            },
        },
    )
    .await
    .unwrap();
    assert!(actor.routines.live.is_empty());
    assert_eq!(actor.routines.desired.iter().count(), 1);
    request(
        &mut actor,
        MessagingRequestPayload::SupplyCredential {
            credential_id: new_credential,
            credentials: MessagingCredentials::Telegram {
                token: Zeroizing::new("test-token".into()),
            },
        },
    )
    .await
    .unwrap();
    assert_eq!(actor.routines.live["one"].snapshot_id, snapshot_id);
    let old_task = actor.routines.live["one"].filter_task.id();
    actor.routines.live["one"].filter_task.abort();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !actor.routines.live["one"].filter_task.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    request(&mut actor, MessagingRequestPayload::TriggersChanged)
        .await
        .unwrap();
    assert_ne!(actor.routines.live["one"].filter_task.id(), old_task);
    assert_eq!(actor.routines.live["one"].snapshot_id, snapshot_id);
    deliver(&mut actor, id, routine_message("42")).await;
    assert_eq!(receipts(&mut actor, 1).await[0].snapshot_id, snapshot_id);
}

#[tokio::test]
async fn reconciliation_rebuilds_same_uuid_credential_and_only_affected_key() {
    let first = trigger();
    let second = trigger();
    let sources = Arc::new(Sources(Mutex::new(vec![first.clone(), second.clone()])));
    let mut actor = actor_for(sources.clone()).await;
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    let first_task = actor.listeners[&first.trigger_id].task.id();
    let second_task = actor.listeners[&second.trigger_id].task.id();
    request(
        &mut actor,
        MessagingRequestPayload::SupplyCredential {
            credential_id: serde_json::from_value(first.adapter_config["connection_id"].clone()).unwrap(),
            credentials: MessagingCredentials::Telegram {
                token: Zeroizing::new("test-token".to_owned()),
            },
        },
    )
    .await
    .unwrap();
    assert_ne!(actor.listeners[&first.trigger_id].task.id(), first_task);
    assert_eq!(actor.listeners[&second.trigger_id].task.id(), second_task);
    sources
        .0
        .lock()
        .unwrap()
        .retain(|row| row.trigger_id == second.trigger_id);
    actor.reconcile().await.unwrap();
    assert_eq!(actor.listeners.len(), 1);
    assert!(actor.listeners.contains_key(&second.trigger_id));
}

#[tokio::test]
async fn stop_and_live_config_updates_preserve_flow_definitions_without_restarting_stopped_listeners() {
    let sources = Arc::new(Sources(Mutex::new(vec![trigger()])));
    let mut actor = actor_for(sources.clone()).await;
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    let original_task = actor.listeners.values().next().unwrap().task.id();
    actor.reconcile().await.unwrap();
    assert_eq!(actor.listeners.values().next().unwrap().task.id(), original_task);
    request(&mut actor, MessagingRequestPayload::StopServer)
        .await
        .unwrap();
    assert!(actor.listeners.is_empty());
    assert_eq!(sources.0.lock().unwrap().len(), 1);
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    assert_eq!(actor.listeners.len(), 1);
}

#[tokio::test]
async fn invalid_transport_json_is_skipped_without_blocking_reconcile() {
    let row = trigger();
    let healthy = trigger();
    let sources = Arc::new(Sources(Mutex::new(vec![row.clone(), healthy.clone()])));
    let mut actor = actor_for(sources.clone()).await;
    let config: SubscriptionTriggerConfig = serde_json::from_value(row.adapter_config.clone()).unwrap();
    let mut connection = actor
        .store()
        .await
        .unwrap()
        .get_connection(&config.connection_id.to_string())
        .await
        .unwrap()
        .unwrap();
    connection.transport_settings = "not-json".to_owned();
    actor
        .store()
        .await
        .unwrap()
        .update_connection(&connection)
        .await
        .unwrap();
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    assert!(!actor.listeners.contains_key(&row.trigger_id));
    assert!(actor.listeners.contains_key(&healthy.trigger_id));
}

#[tokio::test]
async fn disabled_connection_does_not_start_an_inflow_or_subscriber() {
    let row = trigger();
    let sources = Arc::new(Sources(Mutex::new(vec![row.clone()])));
    let mut actor = actor_for(sources).await;
    let config: SubscriptionTriggerConfig = serde_json::from_value(row.adapter_config.clone()).unwrap();
    actor
        .store()
        .await
        .unwrap()
        .set_enabled(&config.connection_id.to_string(), false)
        .await
        .unwrap();
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    assert!(actor.inflows.is_empty());
    assert!(actor.listeners.is_empty());
}

#[tokio::test]
async fn missing_credential_does_not_block_healthy_listener() {
    let missing = trigger();
    let healthy = trigger();
    let sources = Arc::new(Sources(Mutex::new(vec![missing.clone(), healthy.clone()])));
    let mut actor = actor_for(sources).await;
    let missing_config: SubscriptionTriggerConfig = serde_json::from_value(missing.adapter_config.clone()).unwrap();
    actor.credentials.remove(&missing_config.connection_id);
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    assert!(actor.listeners.contains_key(&healthy.trigger_id));
    assert!(!actor.listeners.contains_key(&missing.trigger_id));
}

#[tokio::test(start_paused = true)]
async fn connection_failure_is_retried_by_inflow_after_reconcile_succeeds() {
    let row = trigger();
    let sources = Arc::new(Sources(Mutex::new(vec![row.clone()])));
    let mut actor = actor_for(sources).await;
    let config: SubscriptionTriggerConfig = serde_json::from_value(row.adapter_config.clone()).unwrap();
    actor.credentials.insert(
        config.connection_id,
        MessagingCredentials::Telegram {
            token: Zeroizing::new("fail-1".to_owned()),
        },
    );
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    assert!(actor.listeners.contains_key(&row.trigger_id));
    let inflow = &actor.inflows[&actor.listeners[&row.trigger_id].configuration.connection_id];
    let mut handle_is_set = false;
    for _ in 0..20 {
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(11)).await;
        if inflow.producer.lock().unwrap().handle.is_some() {
            handle_is_set = true;
            break;
        }
    }
    assert!(handle_is_set, "inflow did not establish a handle after retries");
}

#[tokio::test]
async fn shared_inflow_retains_surviving_subscriber_after_removal() {
    let first = trigger();
    let second = trigger();
    let mut second_config = first.adapter_config.clone();
    second_config["connection_id"] = first.adapter_config["connection_id"].clone();
    let mut second = second;
    second.adapter_config = second_config;
    let sources = Arc::new(Sources(Mutex::new(vec![first.clone(), second.clone()])));
    let mut actor = actor_for(sources.clone()).await;
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    let key = actor.listeners[&first.trigger_id]
        .configuration
        .connection_id;
    sources
        .0
        .lock()
        .unwrap()
        .retain(|trigger| trigger.trigger_id == second.trigger_id);
    actor.reconcile().await.unwrap();
    assert!(actor.listeners.contains_key(&second.trigger_id));
    assert_eq!(actor.inflows[&key].subscribers.lock().await.len(), 1);
    assert!(
        actor.inflows[&key]
            .subscribers
            .lock()
            .await
            .contains_key(&second.trigger_id)
    );
    actor.inflows[&key].subscribers.lock().await[&second.trigger_id]
        .send(NormalizedMessage {
            body: "survivor".to_owned(),
            metadata: serde_json::json!({}),
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn attaches_subscriber_while_shared_inflow_is_live() {
    let first = trigger();
    let mut second = trigger();
    second.adapter_config["connection_id"] = first.adapter_config["connection_id"].clone();
    let sources = Arc::new(Sources(Mutex::new(vec![first.clone()])));
    let mut actor = actor_for(sources.clone()).await;
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    let key = actor.listeners[&first.trigger_id]
        .configuration
        .connection_id;
    for _ in 0..10 {
        if actor.inflows[&key]
            .producer
            .lock()
            .unwrap()
            .handle
            .is_some()
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        actor.inflows[&key]
            .producer
            .lock()
            .unwrap()
            .handle
            .is_some()
    );
    sources.0.lock().unwrap().push(second.clone());
    tokio::time::timeout(Duration::from_millis(100), actor.reconcile())
        .await
        .expect("reconciliation must not wait for the producer receive loop")
        .unwrap();
    let subscribers = actor.inflows[&key].subscribers.lock().await;
    assert!(subscribers.contains_key(&first.trigger_id));
    assert!(subscribers.contains_key(&second.trigger_id));
}

#[tokio::test]
async fn changed_listener_policy_rebinds_without_disturbing_shared_peer() {
    let first = trigger();
    let mut second = trigger();
    second.adapter_config["connection_id"] = first.adapter_config["connection_id"].clone();
    let sources = Arc::new(Sources(Mutex::new(vec![first.clone(), second.clone()])));
    let mut actor = actor_for(sources.clone()).await;
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    let peer_task = actor.listeners[&second.trigger_id].task.id();
    sources
        .0
        .lock()
        .unwrap()
        .iter_mut()
        .find(|row| row.trigger_id == first.trigger_id)
        .unwrap()
        .adapter_config["allowed_senders"] = serde_json::json!(["trusted"]);
    actor.reconcile().await.unwrap();
    assert_eq!(
        actor.listeners[&first.trigger_id]
            .configuration
            .allowed_senders,
        vec!["trusted".to_owned()]
    );
    assert_eq!(actor.listeners[&second.trigger_id].task.id(), peer_task);
    let key = actor.listeners[&second.trigger_id]
        .configuration
        .connection_id;
    let subscribers = actor.inflows[&key].subscribers.lock().await;
    assert!(subscribers.contains_key(&first.trigger_id));
    assert!(subscribers.contains_key(&second.trigger_id));
}

#[tokio::test]
async fn invalid_provider_subscription_does_not_block_healthy_inflow() {
    let mut invalid = trigger();
    invalid.adapter_config["subscribed_channels"] = serde_json::json!(["not-a-chat-id"]);
    let healthy = trigger();
    let sources = Arc::new(Sources(Mutex::new(vec![invalid.clone(), healthy.clone()])));
    let mut actor = actor_for(sources).await;
    request(&mut actor, MessagingRequestPayload::StartServer)
        .await
        .unwrap();
    assert!(!actor.listeners.contains_key(&invalid.trigger_id));
    assert!(actor.listeners.contains_key(&healthy.trigger_id));
    assert!(
        actor.inflows.contains_key(
            &actor.listeners[&healthy.trigger_id]
                .configuration
                .connection_id
        )
    );
}

#[tokio::test]
async fn pending_send_does_not_block_another_actor_request() {
    let row = trigger();
    let sources = Arc::new(Sources(Mutex::new(vec![row.clone()])));
    let mut actor = actor_for(sources).await;
    let config: SubscriptionTriggerConfig = serde_json::from_value(row.adapter_config.clone()).unwrap();
    let (reply_to, mut reply) = tokio::sync::oneshot::channel();
    actor
        .handle_message(MessagingRequest {
            payload: MessagingRequestPayload::Send {
                sender: MessagingSenderConfig::Telegram(TelegramSenderConfig {
                    connection_id: config.connection_id,
                    chat_id: "chat".to_owned(),
                    persistence: PersistencePolicy::None,
                }),
                message: NormalizedMessage {
                    body: "block-send".to_owned(),
                    metadata: serde_json::json!({}),
                },
            },
            reply_to,
        })
        .await;
    assert!(matches!(
        reply.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    assert!(matches!(
        request(&mut actor, MessagingRequestPayload::List)
            .await
            .unwrap(),
        MessagingResponse::Subscriptions { .. }
    ));
}

#[tokio::test]
async fn pending_connection_probe_does_not_block_another_actor_request_or_require_saved_connection() {
    let sources = Arc::new(Sources(Mutex::new(Vec::new())));
    let mut actor = actor_for(sources).await;
    let credential_id = SpectaUuid(Uuid::new_v4());
    actor.credentials.insert(
        credential_id,
        MessagingCredentials::Telegram {
            token: Zeroizing::new("block-probe".to_owned()),
        },
    );
    let (reply_to, mut reply) = tokio::sync::oneshot::channel();
    actor
        .handle_message(MessagingRequest {
            payload: MessagingRequestPayload::TestConnection {
                transport: ConnectionTransport::Telegram(TelegramConfig::default()),
                credential_id,
            },
            reply_to,
        })
        .await;
    assert!(matches!(
        reply.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    assert!(matches!(
        request(&mut actor, MessagingRequestPayload::List)
            .await
            .unwrap(),
        MessagingResponse::Subscriptions { .. }
    ));
    assert!(matches!(
        reply.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn test_connection_without_supplied_credential_fails_immediately() {
    let sources = Arc::new(Sources(Mutex::new(Vec::new())));
    let mut actor = actor_for(sources).await;
    let credential_id = SpectaUuid(Uuid::new_v4());
    let error = request(
        &mut actor,
        MessagingRequestPayload::TestConnection {
            transport: ConnectionTransport::Telegram(TelegramConfig::default()),
            credential_id,
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(
        error,
        MessagingError::ChannelConnectionFailed {
            listener_type: ListenerType::Telegram,
            ..
        }
    ));
}

#[test]
fn loggable_subscription_error_channel_connection_failed_omits_message() {
    let error = MessagingError::ChannelConnectionFailed {
        listener_type: ListenerType::Email,
        message: "secret-password".to_owned(),
    };
    assert_eq!(
        loggable_subscription_error(&error),
        "channel connection failed for Email"
    );
}

#[test]
fn configuration_serialization_and_debug_output_never_expose_injected_credentials() {
    let configuration = MessagingConfig {
        email: Some(EmailConfig {
            username: Some(Zeroizing::new("private-user".to_owned())),
            password: Some(Zeroizing::new("private-password".to_owned())),
            imap_server: Some("imap.example.com".to_owned()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let json = serde_json::to_value(&configuration).unwrap();
    assert!(json["email"].get("username").is_none());
    assert!(json["email"].get("password").is_none());
    assert_eq!(json["email"]["imap_server"], "imap.example.com");
    let debug = format!("{configuration:?}");
    assert!(!debug.contains("private-user"));
    assert!(!debug.contains("private-password"));
}

#[test]
fn configuration_rejects_secret_fields_and_trigger_configuration_round_trips_references_and_access_lists() {
    assert!(serde_json::from_value::<EmailConfig>(serde_json::json!({"password": "not-config"})).is_err());
    let configuration = SubscriptionTriggerConfig {
        connection_id: SpectaUuid(Uuid::new_v4()),
        subscribed_channels: None,
        allowed_senders: vec!["trusted@example.com".to_owned()],
        persistence: PersistencePolicy::default(),
    };
    let value = serde_json::to_value(&configuration).unwrap();
    let restored = serde_json::from_value::<SubscriptionTriggerConfig>(value.clone()).unwrap();
    assert_eq!(restored, configuration);
    let mut invalid = value;
    invalid["subscribed_channels"] = serde_json::json!([]);
    assert!(serde_json::from_value::<SubscriptionTriggerConfig>(invalid).is_err());
}
