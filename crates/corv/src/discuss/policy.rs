//! Provider-neutral policy resolution and emission contracts.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{future::Future, path::PathBuf, pin::Pin};

/// Scope at which a policy is assigned.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PolicyLevel {
    Team,
    AgentGlobal,
    AgentProject,
}

/// One frozen policy revision.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, specta::Type, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PolicyEntry {
    pub set_id: String,
    pub set_name: String,
    pub revision: i64,
    pub level: PolicyLevel,
    pub project_id: Option<String>,
    pub payload: Value,
}

/// The complete policy for a member at a project root.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectPolicyTarget {
    pub project_id: String,
    pub project_root: PathBuf,
    pub entries: Vec<PolicyEntry>,
}

/// Ordered resolved policy for one team member.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemberPolicy {
    pub agent_id: String,
    pub agent_name: String,
    pub workspace_entries: Vec<PolicyEntry>,
    pub project_targets: Vec<ProjectPolicyTarget>,
    pub report_entries: Vec<PolicyEntry>,
}

/// A member to resolve.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PolicyMemberRef {
    pub agent_id: String,
    pub agent_name: String,
}

/// Policy resolution input.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PolicyResolutionRequest {
    pub team_id: String,
    pub provider: String,
    pub members: Vec<PolicyMemberRef>,
    /// When present, resolve only this project's effective policy into `workspace_entries`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
}

/// Frozen resolved policies.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PolicySnapshot {
    pub team_id: String,
    pub provider: String,
    pub members: Vec<MemberPolicy>,
}

/// Reason policy resolution could not finish.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PolicyResolutionErrorKind {
    MissingApprovedRevision,
    ProjectRootUnresolvable,
    Other,
}

/// Resolution failure with identifying context.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{message}")]
pub struct PolicyResolutionError {
    pub kind: PolicyResolutionErrorKind,
    pub message: String,
}

/// Application-owned resolver used by Discuss.
pub trait PolicyResolutionPort: Send + Sync {
    fn resolve(
        &self,
        request: PolicyResolutionRequest,
    ) -> Pin<Box<dyn Future<Output = Result<PolicySnapshot, PolicyResolutionError>> + Send + '_>>;
}

/// Destination scope of an emitted policy.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum EmissionScope {
    Workspace,
    Project { project_id: String, root: PathBuf },
}

/// Policy materialized at one destination.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EmittedTarget {
    pub agent_id: String,
    pub provider: String,
    pub scope: EmissionScope,
    pub path: PathBuf,
    pub entries: Vec<PolicyEntry>,
}

/// Persisted policy and its emitted destinations.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PolicyEmissionState {
    pub members: Vec<MemberPolicy>,
    pub emitted: Vec<EmittedTarget>,
}

/// Emission support for one level.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, specta::Type, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LevelSupport {
    pub level: PolicyLevel,
    pub emittable: bool,
    pub reason: Option<String>,
}

/// Provider schema and supported policy levels.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, specta::Type, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ProviderPolicyCapabilities {
    pub provider: String,
    pub payload_schema: Value,
    pub levels: Vec<LevelSupport>,
}

/// Wire representation of provider policy capabilities.
pub type ProviderPolicySchema = ProviderPolicyCapabilities;
