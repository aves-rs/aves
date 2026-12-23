//! Provider-neutral Hooks contracts. Strings are inert data.

use aves::utils::uuid::SpectaUuid;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use specta::Type;

use super::error::HooksError;

/// Supported webhook providers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum HookProvider {
    #[serde(rename = "github")]
    GitHub,
}

/// Normalized event kinds supported by Hooks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum HookEventKind {
    PullRequestOpened,
}

/// Event selection; source admission requires at least one kind.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HookEventFilter {
    pub kinds: Vec<HookEventKind>,
}

impl HookEventFilter {
    pub fn validate(&self) -> Result<(), HooksError> {
        if self.kinds.is_empty() {
            return Err(HooksError::InvalidSourceSettings {
                reason: "event filter must not be empty".into(),
            });
        }
        Ok(())
    }
}

/// Persisted source settings; the secret reference is not the secret itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HookSource {
    pub id: SpectaUuid,
    pub display_name: String,
    pub provider: HookProvider,
    pub repository: String,
    pub event_filter: HookEventFilter,
    pub enabled: bool,
    pub secret_ref: String,
    pub version: u32,
}

/// Settings for a new source; identity and version are assigned by Hooks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NewHookSource {
    pub display_name: String,
    pub provider: HookProvider,
    pub repository: String,
    pub event_filter: HookEventFilter,
    pub enabled: bool,
    pub secret_ref: String,
}

/// Replacement source settings, excluding identity, version and enabled state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EditHookSource {
    pub display_name: String,
    pub provider: HookProvider,
    pub repository: String,
    pub event_filter: HookEventFilter,
    pub secret_ref: String,
}

/// Explicit address on which the webhook listener binds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HookEndpoint {
    pub address: String,
}

/// Minimal normalized receipt for one qualifying delivery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HookReceipt {
    pub source_id: SpectaUuid,
    pub source_version: u32,
    pub delivery_id: String,
    pub event_kind: HookEventKind,
    pub repository: String,
    pub pull_request_number: u32,
    pub pull_request_title: String,
    pub pull_request_url: String,
}

/// Discoverable source identity and current availability.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
pub struct HookSourceSummary {
    pub id: SpectaUuid,
    pub display_name: String,
    pub provider: HookProvider,
    pub repository: String,
    pub available: bool,
    pub version: u32,
}

/// An unavailable inventory is distinct from an available empty inventory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum HookDiscovery {
    Unavailable,
    Available { sources: Vec<HookSourceSummary> },
}

/// Authoritative source availability and configuration version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum HookLookup {
    UnknownSource,
    Found { available: bool, version: u32 },
}

/// Provider-neutral Flow webhook trigger binding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HookTriggerConfig {
    pub source_id: SpectaUuid,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn github_provider_has_stable_wire_name() {
        assert_eq!(serde_json::to_string(&HookProvider::GitHub).unwrap(), "\"github\"");
        assert_eq!(
            serde_json::from_str::<HookProvider>("\"github\"").unwrap(),
            HookProvider::GitHub
        );
    }

    #[test]
    fn empty_event_filter_is_rejected() {
        assert!(matches!(
            HookEventFilter { kinds: vec![] }.validate(),
            Err(HooksError::InvalidSourceSettings { .. })
        ));
    }
}
