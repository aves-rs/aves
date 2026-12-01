//! Provider-neutral launch preparation contracts.

use std::collections::BTreeSet;

use agent_client_protocol::v1::schema::Meta;

use super::super::error::DiscussError;
use super::super::launch_types::{LaunchLimitation, SessionLaunchConfig};
use super::ConfigSettings;

pub(crate) struct LaunchContext;

#[derive(Default)]
pub(crate) struct LaunchPreparation {
    pub(crate) meta: Option<Meta>,
    pub(crate) limitations: Vec<LaunchLimitation>,
}

#[derive(Default)]
pub(crate) struct LaunchSelections {
    pub(crate) settings: ConfigSettings,
    pub(crate) limitations: Vec<LaunchLimitation>,
}

/// Reject duplicate caller-supplied plugin references.
pub(crate) fn validate_supplied_inputs(config: &SessionLaunchConfig) -> Result<(), DiscussError> {
    let mut references = BTreeSet::new();
    for reference in &config.plugin_references {
        if !references.insert(reference) {
            return Err(DiscussError::Validation {
                message: "Duplicate plugin reference".to_owned(),
            });
        }
    }
    Ok(())
}

/// Combine only disjoint or identical top-level metadata entries.
pub(crate) fn merge_metadata(first: Option<Meta>, second: Option<Meta>) -> Result<Option<Meta>, DiscussError> {
    let Some(mut first) = first else { return Ok(second) };
    if let Some(second) = second {
        for (key, value) in second {
            if let Some(existing) = first.get(&key) {
                if existing != &value {
                    return Err(DiscussError::Validation {
                        message: format!("Conflicting session metadata key: {key}"),
                    });
                }
            } else {
                first.insert(key, value);
            }
        }
    }
    Ok(Some(first))
}

#[cfg(test)]
mod tests {
    use super::super::super::launch_types::{LaunchLimitationReason, LaunchLimitationSubject};
    use super::super::{DEFAULT_PLUGIN, DiscussAgentPlugin};
    use super::*;
    use serde_json::json;

    #[test]
    fn supplied_duplicates_are_rejected() {
        assert!(
            validate_supplied_inputs(&SessionLaunchConfig {
                plugin_references: vec!["x".into(), "x".into()],
                ..Default::default()
            })
            .is_err()
        );
        assert!(validate_supplied_inputs(&SessionLaunchConfig::default()).is_ok());
    }

    #[test]
    fn metadata_merge_checks_top_level_conflicts() {
        let map = |key: &str, value| Meta::from_iter([(key.to_owned(), value)]);
        assert_eq!(
            merge_metadata(Some(map("a", json!(1))), Some(map("b", json!(2))))
                .unwrap()
                .unwrap()
                .len(),
            2
        );
        assert!(merge_metadata(Some(map("a", json!(1))), Some(map("a", json!(1)))).is_ok());
        assert!(merge_metadata(Some(map("a", json!(1))), Some(map("a", json!(2)))).is_err());
    }

    #[test]
    fn default_preparation_discloses_unsupported_plugins() {
        let context = LaunchContext;
        let config = SessionLaunchConfig {
            plugin_references: vec!["one".into(), "two".into()],
            ..Default::default()
        };
        let prepared = DEFAULT_PLUGIN
            .launch_preparation(&context, &config)
            .expect("preparation");
        assert!(prepared.meta.is_none());
        assert_eq!(prepared.limitations.len(), 2);
        for (index, limitation) in prepared.limitations.iter().enumerate() {
            assert_eq!(limitation.subject, LaunchLimitationSubject::PluginReference { index });
            assert_eq!(limitation.reason, LaunchLimitationReason::UnsupportedPluginReference);
        }
        assert!(
            DEFAULT_PLUGIN
                .launch_preparation(&context, &SessionLaunchConfig::default())
                .unwrap()
                .limitations
                .is_empty()
        );
    }
}
