//! Policy target preflight, materialization and withdrawal.

use std::{
    collections::BTreeMap,
    fs,
    path::{Component, Path, PathBuf},
};

use super::error::DiscussError;
use super::library::{AgentId, AgentRole, AssetLibrary, CustomAgentDefinition};
use super::plugins::{AgentPolicyEmission, ConfigSettings, DiscussAgentPlugin};
use super::policy::{EmissionScope, EmittedTarget, PolicyEmissionState, PolicyEntry, PolicyLevel, PolicySnapshot};
use super::types::CleanupWarning;

pub(super) struct PolicyEmitter;

pub(super) struct PolicyPlan {
    targets: Vec<EmittedTarget>,
    warnings: Vec<CleanupWarning>,
}

/// Removes project targets created by an unsuccessful installation write.
#[derive(Default)]
pub(super) struct CreatedProjectFiles(Vec<PathBuf>);

impl CreatedProjectFiles {
    pub(super) fn commit(&mut self) {
        self.0.clear();
    }
}

impl Drop for CreatedProjectFiles {
    fn drop(&mut self) {
        for path in &self.0 {
            if let Err(error) = fs::remove_file(path)
                && error.kind() != std::io::ErrorKind::NotFound
            {
                tracing::warn!(?error, path = %path.display(), "policy target compensation failed");
            }
        }
    }
}

/// The resolved source of one member, supplied by the installation caller.
pub(super) enum EmissionMember {
    Library {
        agent_id: AgentId,
    },
    Custom {
        agent: CustomAgentDefinition,
        role: Option<AgentRole>,
    },
}

impl PolicyEmitter {
    /// Validate all destinations before performing any filesystem writes.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn preflight(
        plugin: &dyn DiscussAgentPlugin,
        library: AssetLibrary,
        workspace: &Path,
        staging: &Path,
        members: &BTreeMap<String, (EmissionMember, Option<ConfigSettings>)>,
        snapshot: &PolicySnapshot,
        prior: &PolicyEmissionState,
        others: &[PolicyEmissionState],
    ) -> Result<PolicyPlan, DiscussError> {
        let (targets, warnings) = Self::prepare(plugin, workspace, members, snapshot, prior, others)?;
        fs::create_dir_all(staging).map_err(|error| Self::path_error(plugin, staging, &error.to_string()))?;
        let result = targets.iter().try_for_each(|target| {
            let policy = AgentPolicyEmission {
                agent_id: target.agent_id.clone(),
                entries: target.entries.clone(),
            };
            Self::install(plugin, library, staging, members, &policy)
        });
        let _ = fs::remove_dir_all(staging);
        result?;
        Ok(PolicyPlan { targets, warnings })
    }

    /// Resolve all destinations before performing any filesystem writes.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn emit(
        plugin: &dyn DiscussAgentPlugin,
        library: AssetLibrary,
        workspace: &Path,
        members: &BTreeMap<String, (EmissionMember, Option<ConfigSettings>)>,
        snapshot: &PolicySnapshot,
        prior: &PolicyEmissionState,
        others: &[PolicyEmissionState],
        created: &mut CreatedProjectFiles,
        plan: PolicyPlan,
    ) -> Result<(PolicyEmissionState, Vec<CleanupWarning>), DiscussError> {
        let PolicyPlan {
            targets: accepted,
            warnings,
        } = plan;
        for target in &accepted {
            let root = Self::target_root(workspace, target);
            let policy = AgentPolicyEmission {
                agent_id: target.agent_id.clone(),
                entries: target.entries.clone(),
            };
            if matches!(target.scope, EmissionScope::Project { .. }) && !target.path.exists() {
                created.0.push(target.path.clone());
            }
            Self::install(plugin, library, root, members, &policy)?;
        }
        for old in &prior.emitted {
            if old.provider == snapshot.provider
                && let EmissionScope::Project { root, .. } = &old.scope
                && !Self::owned_by_other(old, others)
                && !accepted.iter().any(|target| {
                    target.agent_id == old.agent_id
                        && target.provider == old.provider
                        && target.scope == old.scope
                        && target.path == old.path
                })
            {
                plugin.destroy_agent(root, &AgentId::try_from(old.agent_id.clone())?)?;
            }
        }
        Ok((
            PolicyEmissionState {
                members: snapshot.members.clone(),
                emitted: accepted,
            },
            warnings,
        ))
    }

    fn prepare(
        plugin: &dyn DiscussAgentPlugin,
        workspace: &Path,
        members: &BTreeMap<String, (EmissionMember, Option<ConfigSettings>)>,
        snapshot: &PolicySnapshot,
        prior: &PolicyEmissionState,
        others: &[PolicyEmissionState],
    ) -> Result<(Vec<EmittedTarget>, Vec<CleanupWarning>), DiscussError> {
        let capabilities = plugin.policy_capabilities();
        let mut warnings = Vec::new();
        let mut targets = Vec::new();
        for member in &snapshot.members {
            let id = AgentId::try_from(member.agent_id.clone())?;
            Self::verify_member(members, &member.agent_id, &id)?;
            for entry in &member.report_entries {
                warnings.push(Self::warning(
                    CleanupWarning::POLICY_LEVEL_UNSUPPORTED,
                    &snapshot.provider,
                    &member.agent_id,
                    entry,
                    None,
                ));
            }
            let mut filter = |entries: &[PolicyEntry]| -> Vec<PolicyEntry> {
                entries
                    .iter()
                    .filter_map(|entry| {
                        let supported = entry.level != PolicyLevel::Team
                            && capabilities
                                .levels
                                .iter()
                                .any(|level| level.level == entry.level && level.emittable);
                        if supported {
                            Some(entry.clone())
                        } else {
                            warnings.push(Self::warning(
                                CleanupWarning::POLICY_LEVEL_UNSUPPORTED,
                                &snapshot.provider,
                                &member.agent_id,
                                entry,
                                None,
                            ));
                            None
                        }
                    })
                    .collect()
            };
            let entries = filter(&member.workspace_entries);
            if let Some(path) = plugin.agent_target_path(workspace, &id) {
                let path = Self::checked_path(plugin, workspace, &path)?;
                targets.push(EmittedTarget {
                    agent_id: member.agent_id.clone(),
                    provider: snapshot.provider.clone(),
                    scope: EmissionScope::Workspace,
                    path,
                    entries,
                });
            } else if !entries.is_empty() {
                return Err(DiscussError::UnsupportedCapability {
                    capability: "agent policy target".to_owned(),
                });
            }
            for project in &member.project_targets {
                let entries = filter(&project.entries);
                if entries.is_empty() {
                    continue;
                }
                let Some(path) = plugin.agent_target_path(&project.project_root, &id) else {
                    return Err(DiscussError::UnsupportedCapability {
                        capability: "agent policy target".to_owned(),
                    });
                };
                let path = Self::checked_path(plugin, &project.project_root, &path)?;
                targets.push(EmittedTarget {
                    agent_id: member.agent_id.clone(),
                    provider: snapshot.provider.clone(),
                    scope: EmissionScope::Project {
                        project_id: project.project_id.clone(),
                        root: project.project_root.clone(),
                    },
                    path,
                    entries,
                });
            }
        }
        // Validate withdrawals too, before any writes.
        for old in &prior.emitted {
            if old.provider == snapshot.provider
                && let EmissionScope::Project { root, .. } = &old.scope
            {
                Self::verify_target(plugin, root, old)?;
            }
        }
        let mut accepted = Vec::new();
        for target in targets {
            if let EmissionScope::Project { .. } = &target.scope {
                let owned =
                    Self::owned_by_other(&target, std::slice::from_ref(prior)) || Self::owned_by_other(&target, others);
                if target.path.exists() && !owned {
                    for entry in &target.entries {
                        warnings.push(Self::warning(
                            CleanupWarning::POLICY_TARGET_CONFLICT,
                            &target.provider,
                            &target.agent_id,
                            entry,
                            Some(&target.path),
                        ));
                    }
                    continue;
                }
            }
            accepted.push(target);
        }
        Ok((accepted, warnings))
    }

    fn owned_by_other(target: &EmittedTarget, states: &[PolicyEmissionState]) -> bool {
        states.iter().any(|state| {
            state
                .emitted
                .iter()
                .any(|other| other.provider == target.provider && other.path == target.path)
        })
    }

    /// Reproduce the persisted targets without resolving policy again.
    pub(super) fn reproduce(
        plugin: &dyn DiscussAgentPlugin,
        library: AssetLibrary,
        workspace: &Path,
        members: &BTreeMap<String, (EmissionMember, Option<ConfigSettings>)>,
        state: &PolicyEmissionState,
    ) -> Result<(), DiscussError> {
        for target in &state.emitted {
            let id = AgentId::try_from(target.agent_id.clone())?;
            Self::verify_member(members, &target.agent_id, &id)?;
            Self::verify_target(plugin, Self::target_root(workspace, target), target)?;
        }
        for target in &state.emitted {
            let root = Self::target_root(workspace, target);
            let policy = AgentPolicyEmission {
                agent_id: target.agent_id.clone(),
                entries: target.entries.clone(),
            };
            Self::install(plugin, library, root, members, &policy)?;
        }
        Ok(())
    }

    fn target_root<'a>(workspace: &'a Path, target: &'a EmittedTarget) -> &'a Path {
        match &target.scope {
            EmissionScope::Workspace => workspace,
            EmissionScope::Project { root, .. } => root,
        }
    }

    fn verify_member(
        members: &BTreeMap<String, (EmissionMember, Option<ConfigSettings>)>,
        name: &str,
        id: &AgentId,
    ) -> Result<(), DiscussError> {
        if members.get(name).is_some_and(|(source, _)| match source {
            EmissionMember::Library { agent_id } => agent_id == id,
            EmissionMember::Custom { agent, .. } => &agent.id == id,
        }) {
            Ok(())
        } else {
            Err(DiscussError::WorkspaceInvalidAssetId {
                asset_id: name.to_owned(),
                violation: "policy member source missing or mismatched".to_owned(),
            })
        }
    }

    fn verify_target(plugin: &dyn DiscussAgentPlugin, root: &Path, target: &EmittedTarget) -> Result<(), DiscussError> {
        let id = AgentId::try_from(target.agent_id.clone())?;
        let path = plugin
            .agent_target_path(root, &id)
            .ok_or_else(|| DiscussError::UnsupportedCapability {
                capability: "agent policy target".to_owned(),
            })?;
        if Self::checked_path(plugin, root, &path)? != target.path {
            return Err(Self::path_error(plugin, &path, "stored target changed"));
        }
        Ok(())
    }

    fn install(
        plugin: &dyn DiscussAgentPlugin,
        library: AssetLibrary,
        root: &Path,
        members: &BTreeMap<String, (EmissionMember, Option<ConfigSettings>)>,
        policy: &AgentPolicyEmission,
    ) -> Result<(), DiscussError> {
        let (source, settings) =
            members
                .get(&policy.agent_id)
                .ok_or_else(|| DiscussError::WorkspaceInvalidAssetId {
                    asset_id: policy.agent_id.clone(),
                    violation: "policy member source missing".to_owned(),
                })?;
        match source {
            EmissionMember::Library { agent_id } => {
                plugin.install_team_member_with_policy(library, root, agent_id, settings.as_ref(), Some(policy))
            }
            EmissionMember::Custom { agent, role } => {
                plugin.install_custom_agent_with_policy(root, agent, *role, settings.as_ref(), Some(policy))
            }
        }
    }

    /// Withdraw only recorded project files for the outgoing provider.
    pub(super) fn withdraw_provider(
        plugin: &dyn DiscussAgentPlugin,
        prior: &PolicyEmissionState,
        provider: &str,
        others: &[PolicyEmissionState],
    ) -> Vec<CleanupWarning> {
        let mut warnings = Vec::new();
        for target in &prior.emitted {
            if target.provider != provider {
                continue;
            }
            if Self::owned_by_other(target, others) {
                continue;
            }
            let EmissionScope::Project { project_id, root } = &target.scope else {
                continue;
            };
            let result = (|| {
                Self::verify_target(plugin, root, target)?;
                let id = AgentId::try_from(target.agent_id.clone())?;
                plugin.destroy_agent(root, &id)
            })();
            if let Err(error) = result {
                warnings.push(CleanupWarning {
                    kind: "PolicyWithdrawalFailed".to_owned(),
                    provider_name: provider.to_owned(),
                    agent_id: Some(target.agent_id.clone()),
                    path: Some(target.path.to_string_lossy().into_owned()),
                    message: error.to_string(),
                    level: None,
                    set_name: None,
                    project: Some(project_id.clone()),
                });
            }
        }
        warnings
    }

    fn checked_path(plugin: &dyn DiscussAgentPlugin, root: &Path, path: &Path) -> Result<PathBuf, DiscussError> {
        let root = fs::canonicalize(root).map_err(|error| Self::path_error(plugin, root, &error.to_string()))?;
        if !root.is_dir() {
            return Err(Self::path_error(plugin, &root, "authorized root is not a directory"));
        }
        let path = if path.is_absolute() {
            path.to_path_buf()
        } else {
            root.join(path)
        };
        if path
            .components()
            .any(|part| matches!(part, Component::ParentDir))
        {
            return Err(Self::path_error(plugin, &path, "parent traversal in target"));
        }
        let mut existing = path.as_path();
        let mut suffix = Vec::new();
        while !existing.exists() {
            if fs::symlink_metadata(existing).is_ok() {
                return Err(Self::path_error(plugin, existing, "dangling target symlink"));
            }
            let Some(name) = existing.file_name() else {
                return Err(Self::path_error(plugin, &path, "invalid target"));
            };
            suffix.push(name.to_owned());
            existing = existing
                .parent()
                .ok_or_else(|| Self::path_error(plugin, &path, "invalid target"))?;
        }
        let mut resolved =
            fs::canonicalize(existing).map_err(|error| Self::path_error(plugin, existing, &error.to_string()))?;
        for component in suffix.iter().rev() {
            resolved.push(component);
        }
        if !resolved.starts_with(&root) {
            return Err(Self::path_error(plugin, &path, "target escapes authorized root"));
        }
        Ok(resolved)
    }

    fn path_error(plugin: &dyn DiscussAgentPlugin, path: &Path, message: &str) -> DiscussError {
        DiscussError::WorkspaceIo {
            plugin: plugin.workspace_label().to_owned(),
            path: path.to_string_lossy().into_owned(),
            message: message.to_owned(),
        }
    }

    fn warning(kind: &str, provider: &str, agent: &str, entry: &PolicyEntry, path: Option<&Path>) -> CleanupWarning {
        CleanupWarning {
            kind: kind.to_owned(),
            provider_name: provider.to_owned(),
            agent_id: Some(agent.to_owned()),
            path: path.map(|p| p.to_string_lossy().into_owned()),
            message: kind.to_owned(),
            level: Some(entry.level),
            set_name: Some(entry.set_name.clone()),
            project: entry.project_id.clone(),
        }
    }
}
