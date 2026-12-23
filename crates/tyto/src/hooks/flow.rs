use aves::flow::{TriggerRegistrationError, TriggerRegistry};

use super::types::HookTriggerConfig;

/// Provider-neutral Flow trigger kind for webhook sources.
pub const HOOKS_TRIGGER_ADAPTER_KIND: &str = "webhook";

/// Adds Hooks configuration validation to the application's Flow registry.
pub fn register_hooks_triggers(registry: &mut TriggerRegistry) -> Result<(), TriggerRegistrationError> {
    registry.register_configuration::<HookTriggerConfig, _>(HOOKS_TRIGGER_ADAPTER_KIND, |configuration| {
        if configuration.source_id.0.is_nil() {
            return Err(TriggerRegistrationError::InvalidConfiguration {
                reason: "a non-nil hook source UUID is required",
            });
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use aves::flow::{FlowId, FlowTriggerRecord};
    use serde_json::json;
    use uuid::Uuid;

    fn record(source_id: Uuid) -> FlowTriggerRecord {
        FlowTriggerRecord {
            trigger_id: Uuid::new_v4(),
            flow_id: FlowId(Uuid::new_v4()),
            revision: 1,
            adapter_kind: HOOKS_TRIGGER_ADAPTER_KIND.to_owned(),
            adapter_config: json!({ "source_id": source_id }),
            state: json!({}),
            enabled: true,
            next_fire_at: None,
            last_fired_at: None,
        }
    }

    #[test]
    fn registration_validates_source_and_rejects_duplicates() {
        let mut registry = TriggerRegistry::new();
        register_hooks_triggers(&mut registry).unwrap();
        assert!(
            registry
                .validate_configuration(&record(Uuid::new_v4()))
                .is_ok()
        );
        assert!(matches!(
            registry.validate_configuration(&record(Uuid::nil())),
            Err(TriggerRegistrationError::InvalidConfiguration { .. })
        ));
        assert!(matches!(
            register_hooks_triggers(&mut registry),
            Err(TriggerRegistrationError::DuplicateAdapter)
        ));
    }
}
