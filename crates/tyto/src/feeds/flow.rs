use std::collections::HashMap;

use aves::flow::{
    FireCheckedSourceTriggerInput, FlowCheckedTriggerSourceService, FlowTriggerSourceService, ListSourceTriggersInput,
    TriggerRegistrationError, TriggerRegistry,
};
use aves::runtime::ServiceReader;
use aves::utils::uuid::SpectaUuid;
use serde_json::{Value, json};
use uuid::Uuid;

use super::types::FeedsTriggerConfig;

pub const FEEDS_TRIGGER_ADAPTER_KIND: &str = "feeds";

/// Adds Feeds configuration validation to the application's Flow registry.
pub fn register_feeds_triggers(registry: &mut TriggerRegistry) -> Result<(), TriggerRegistrationError> {
    registry.register_configuration::<FeedsTriggerConfig, _>(FEEDS_TRIGGER_ADAPTER_KIND, |configuration| {
        if configuration.feed_id.0.is_nil() {
            return Err(TriggerRegistrationError::InvalidConfiguration {
                reason: "a non-nil feed UUID is required",
            });
        }
        Ok(())
    })
}

#[derive(Clone)]
pub(super) struct DispatchItem {
    pub(super) item_id: String,
    pub(super) title: Option<String>,
    pub(super) url: Option<String>,
    pub(super) published_at: Option<i64>,
    pub(super) html: Option<String>,
    pub(super) markdown: Option<String>,
}

/// Inventory nominates candidates only; Flow checks their current configuration at fire time.
pub(super) async fn read_inventory(flows: &ServiceReader<dyn FlowTriggerSourceService>) -> Option<HashMap<Uuid, Uuid>> {
    let Some(service) = flows.get() else {
        tracing::warn!("Flow source service unavailable; preserving Feeds trigger inventory");
        return None;
    };
    let listed = match service
        .list_source_triggers(ListSourceTriggersInput {
            adapter_kind: FEEDS_TRIGGER_ADAPTER_KIND.to_owned(),
        })
        .await
    {
        Ok(listed) => listed,
        Err(error) => {
            tracing::warn!(%error, "Could not list Feeds triggers; preserving inventory");
            return None;
        }
    };
    let mut inventory = HashMap::new();
    for trigger in listed.triggers {
        match serde_json::from_value::<FeedsTriggerConfig>(trigger.adapter_config) {
            Ok(config) if !config.feed_id.0.is_nil() => {
                inventory.insert(trigger.trigger_id, config.feed_id.0);
            }
            Ok(_) => tracing::warn!(trigger_id = %trigger.trigger_id, "Invalid nil Feeds trigger feed id"),
            Err(error) => {
                tracing::warn!(%error, trigger_id = %trigger.trigger_id, "Invalid Feeds trigger configuration")
            }
        }
    }
    Some(inventory)
}

pub(super) fn feed_pulse(trigger_id: Uuid, feed_id: Uuid, item: &DispatchItem) -> Value {
    json!({
        "source": FEEDS_TRIGGER_ADAPTER_KIND,
        "trigger_id": trigger_id,
        "feed_id": feed_id,
        "item_id": item.item_id,
        "title": item.title,
        "url": item.url,
        "published_at": item.published_at,
        "html": item.html,
        "markdown": item.markdown,
    })
}

pub(super) async fn fire_triggers(
    flows: &ServiceReader<dyn FlowCheckedTriggerSourceService>,
    inventory: &HashMap<Uuid, Uuid>,
    feed_id: Uuid,
    item: &DispatchItem,
) {
    let Some(service) = flows.get() else {
        tracing::warn!(%feed_id, "Flow checked source service unavailable");
        return;
    };
    let expected_adapter_config = match serde_json::to_value(FeedsTriggerConfig {
        feed_id: SpectaUuid(feed_id),
    }) {
        Ok(config) => config,
        Err(error) => {
            tracing::warn!(%error, %feed_id, "Could not serialize Feeds trigger configuration");
            return;
        }
    };
    for (&trigger_id, _) in inventory
        .iter()
        .filter(|(_, candidate)| **candidate == feed_id)
    {
        let input = FireCheckedSourceTriggerInput {
            trigger_id,
            expected_adapter_kind: FEEDS_TRIGGER_ADAPTER_KIND.to_owned(),
            expected_adapter_config: expected_adapter_config.clone(),
            pulse: feed_pulse(trigger_id, feed_id, item),
        };
        if let Err(error) = service.fire_checked_source_trigger(input).await {
            tracing::warn!(%error, %trigger_id, %feed_id, "Feeds Flow trigger rejected");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aves::flow::{
        FireSourceTriggerInput, FlowError, FlowId, FlowTriggerRecord, SourceTriggersListedOutput, StartedOutput,
    };
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct Sources {
        records: Mutex<Vec<FlowTriggerRecord>>,
        calls: Mutex<Vec<FireCheckedSourceTriggerInput>>,
        fail_list: bool,
    }

    #[async_trait::async_trait]
    impl FlowTriggerSourceService for Sources {
        async fn list_source_triggers(
            &self,
            input: ListSourceTriggersInput,
        ) -> Result<SourceTriggersListedOutput, FlowError> {
            assert_eq!(input.adapter_kind, "feeds");
            if self.fail_list {
                return Err(FlowError::TriggerNotFound);
            }
            Ok(SourceTriggersListedOutput {
                triggers: self.records.lock().unwrap().clone(),
            })
        }
        async fn fire_source_trigger(&self, _: FireSourceTriggerInput) -> Result<StartedOutput, FlowError> {
            panic!("unchecked fire must not be used")
        }
    }

    #[async_trait::async_trait]
    impl FlowCheckedTriggerSourceService for Sources {
        async fn fire_checked_source_trigger(
            &self,
            input: FireCheckedSourceTriggerInput,
        ) -> Result<StartedOutput, FlowError> {
            self.calls.lock().unwrap().push(input);
            Err(FlowError::TriggerNotFound)
        }
    }

    fn record(kind: &str, config: Value) -> FlowTriggerRecord {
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

    fn item() -> DispatchItem {
        DispatchItem {
            item_id: "item".into(),
            title: Some("title".into()),
            url: None,
            published_at: Some(42),
            html: Some("<p>untrusted</p>".into()),
            markdown: None,
        }
    }

    #[test]
    fn registry_composes_and_validates() {
        let mut registry = crate::messaging_trigger_registry();
        register_feeds_triggers(&mut registry).unwrap();
        let feed_id = Uuid::new_v4();
        assert!(
            registry
                .validate_configuration(&record("feeds", json!({"feed_id": feed_id})))
                .is_ok()
        );
        assert!(
            registry
                .validate_configuration(&record("messaging", json!({"connection_id": Uuid::new_v4()})))
                .is_ok()
        );
        assert!(
            registry
                .validate_configuration(&record("feeds", json!({"feed_id": Uuid::nil()})))
                .is_err()
        );
        assert!(
            registry
                .validate_configuration(&record("feeds", json!({"feed_id": feed_id, "extra": true})))
                .is_err()
        );
        assert!(matches!(
            register_feeds_triggers(&mut registry),
            Err(TriggerRegistrationError::DuplicateAdapter)
        ));
    }

    #[test]
    fn pulse_has_only_expected_fields() {
        let trigger_id = Uuid::new_v4();
        let feed_id = Uuid::new_v4();
        assert_eq!(
            feed_pulse(trigger_id, feed_id, &item()),
            json!({
                "source": "feeds", "trigger_id": trigger_id, "feed_id": feed_id, "item_id": "item",
                "title": "title", "url": null, "published_at": 42, "html": "<p>untrusted</p>", "markdown": null
            })
        );
    }

    #[tokio::test]
    async fn inventory_skips_invalid_and_failure_preserves_previous() {
        let feed_id = Uuid::new_v4();
        let valid = record("feeds", json!({"feed_id": feed_id}));
        let invalid = record("feeds", json!({"feed_id": feed_id, "extra": true}));
        let sources = Arc::new(Sources {
            records: Mutex::new(vec![valid.clone(), invalid]),
            ..Default::default()
        });
        let reader: ServiceReader<dyn FlowTriggerSourceService> = ServiceReader::from_published_test_service(sources);
        assert_eq!(
            read_inventory(&reader).await.unwrap(),
            HashMap::from([(valid.trigger_id, feed_id)])
        );
        let failed: ServiceReader<dyn FlowTriggerSourceService> =
            ServiceReader::from_published_test_service(Arc::new(Sources {
                fail_list: true,
                ..Default::default()
            }));
        assert!(read_inventory(&failed).await.is_none());
    }

    #[tokio::test]
    async fn dispatch_checks_each_matching_candidate_once_without_retry() {
        let sources = Arc::new(Sources::default());
        let reader: ServiceReader<dyn FlowCheckedTriggerSourceService> =
            ServiceReader::from_published_test_service(sources.clone());
        let feed_id = Uuid::new_v4();
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        let other = Uuid::new_v4();
        let inventory = HashMap::from([(first, feed_id), (second, feed_id), (other, Uuid::new_v4())]);
        fire_triggers(&reader, &inventory, feed_id, &item()).await;
        let calls = sources.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        for id in [first, second] {
            let matching: Vec<_> = calls.iter().filter(|call| call.trigger_id == id).collect();
            assert_eq!(matching.len(), 1);
            assert_eq!(matching[0].expected_adapter_kind, "feeds");
            assert_eq!(matching[0].expected_adapter_config, json!({"feed_id": feed_id}));
            assert_eq!(matching[0].pulse, feed_pulse(id, feed_id, &item()));
        }
    }
}
