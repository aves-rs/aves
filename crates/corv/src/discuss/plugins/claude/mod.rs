use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use agent_client_protocol::v1::schema::{Meta, ToolCall, ToolCallStatus, ToolCallUpdate};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::super::error::DiscussError;
use super::super::launch_types::{
    LaunchLimitation, LaunchLimitationReason, LaunchLimitationSubject, SessionLaunchConfig,
};
use super::super::library::{
    AgentId, AgentRole, AgentSelectionView, AssetLibrary, CustomAgentDefinition, CustomSkillDefinition,
    SkillDefinition, SkillId,
};
use super::super::policy::{LevelSupport, PolicyLevel, ProviderPolicyCapabilities};
use super::super::types::DiscussUtilityPayload;
use super::files::{RenderedFile, write_rendered_files};
use super::launch;
use super::subagents::{SubagentObservation, tool_status_state};
use super::{
    AgentPolicyEmission, BILLING_INPUT, BILLING_OUTPUT, BILLING_TOTAL, BillingCategorySemantics, ConfigSettings,
    ConnectionStrategy, DiscussAgentPlugin, LaunchContext, LaunchPreparation, ManagedConfig, PluginCaptureState,
    PrimaryAgentSelection, json_object, markdown_metadata, remove_file, render_skill_contents, render_skill_file,
    resolve_agent,
};

pub const CLAUDE_PLUGIN_NAME: &str = "claude-acp";

const AGENTS_DIRECTORY: &str = ".claude/agents";
const SKILLS_DIRECTORY: &str = ".claude/skills";
/// claude-agent-acp's session config option selecting the main-thread custom agent.
const AGENT_CONFIG_ID: &str = "agent";

/// Claude ACP Discuss integration.
pub struct ClaudePlugin;

pub static PLUGIN: ClaudePlugin = ClaudePlugin;

#[derive(Serialize)]
struct AgentFrontmatter<'a> {
    name: &'a str,
    description: &'a str,
    #[serde(flatten)]
    settings: BTreeMap<String, String>,
}

impl DiscussAgentPlugin for ClaudePlugin {
    fn streams_child_sessions(&self) -> bool {
        true
    }

    fn policy_capabilities(&self) -> ProviderPolicyCapabilities {
        policy_capabilities(CLAUDE_PLUGIN_NAME, true, &["default", "acceptEdits", "plan", "dontAsk"])
    }

    fn agent_target_path(&self, root: &Path, id: &AgentId) -> Option<PathBuf> {
        Some(root.join(self.installed_agent_path(id)))
    }

    fn render_agent_with_policy(
        &self,
        library: AssetLibrary,
        id: &AgentId,
        settings: Option<&ConfigSettings>,
        policy: Option<&AgentPolicyEmission>,
    ) -> Result<Vec<RenderedFile>, DiscussError> {
        let mut files = self.render_agent(library, id, settings)?;
        apply_policy(
            &mut files[0],
            id,
            settings,
            policy,
            true,
            false,
            &["default", "acceptEdits", "plan", "dontAsk"],
        )?;
        Ok(files)
    }

    fn install_custom_agent_with_policy(
        &self,
        root: &Path,
        agent: &CustomAgentDefinition,
        role: Option<AgentRole>,
        settings: Option<&ConfigSettings>,
        policy: Option<&AgentPolicyEmission>,
    ) -> Result<(), DiscussError> {
        let mut file = render_agent(&AgentSelectionView::from_custom(agent, role), settings)?;
        apply_policy(
            &mut file,
            &agent.id,
            settings,
            policy,
            true,
            false,
            &["default", "acceptEdits", "plan", "dontAsk"],
        )?;
        write_rendered_files(CLAUDE_PLUGIN_NAME, root, &[file])
    }
    fn managed_config(&self) -> Option<ManagedConfig> {
        Some(ManagedConfig::WorkspaceFile {
            plugin: CLAUDE_PLUGIN_NAME,
            path: ".claude/settings.json",
            default: || Ok("{}".to_owned()),
            validate: |document| json_object(CLAUDE_PLUGIN_NAME, document).map(|_| ()),
        })
    }
    fn billing_semantics(&self) -> BillingCategorySemantics {
        BillingCategorySemantics {
            guaranteed_categories: BILLING_INPUT | BILLING_OUTPUT | BILLING_TOTAL,
            input_includes_cache: Some(false),
            output_excludes_thought: false,
        }
    }

    fn models_dev_provider_id(&self) -> Option<&'static str> {
        Some("anthropic")
    }

    fn connection_strategy(&self) -> ConnectionStrategy {
        ConnectionStrategy::Shared
    }

    fn materializes_session_config(&self) -> bool {
        true
    }

    fn launch_preparation(
        &self,
        _context: &LaunchContext,
        config: &SessionLaunchConfig,
    ) -> Result<LaunchPreparation, DiscussError> {
        launch::validate_supplied_inputs(config)?;
        let limitations = config
            .plugin_references
            .iter()
            .enumerate()
            .map(|(index, _)| LaunchLimitation {
                subject: LaunchLimitationSubject::PluginReference { index },
                reason: LaunchLimitationReason::UnsupportedPluginReference,
            })
            .collect();
        Ok(LaunchPreparation {
            meta: None,
            limitations,
        })
    }

    fn agent_scope_key(&self) -> &'static str {
        "plugin.claude-acp"
    }

    fn capture_tool_call(&self, call: &ToolCall, state: &mut PluginCaptureState) -> Option<DiscussUtilityPayload> {
        self.capture_tool_call_update(&call.clone().into(), state)
    }

    fn capture_tool_call_update(
        &self,
        update: &ToolCallUpdate,
        state: &mut PluginCaptureState,
    ) -> Option<DiscussUtilityPayload> {
        capture_agent_tool(
            &update.tool_call_id.0,
            update.meta.as_ref(),
            update.fields.raw_input.as_ref(),
            update.fields.status.as_ref(),
            state,
        )
    }

    fn skill_scope_key(&self) -> &'static str {
        "plugin.claude-acp"
    }

    /// claude-agent-acp lists `.claude/agents` in its `agent` option and runs the main thread as the selection.
    fn primary_agent_selection(&self, _agent: &AgentSelectionView<'_>) -> PrimaryAgentSelection {
        PrimaryAgentSelection::ConfigOption(AGENT_CONFIG_ID)
    }

    fn workspace_label(&self) -> &'static str {
        CLAUDE_PLUGIN_NAME
    }

    fn render_agent(
        &self,
        library: AssetLibrary,
        agent_id: &AgentId,
        member_settings: Option<&ConfigSettings>,
    ) -> Result<Vec<RenderedFile>, DiscussError> {
        let agent = resolve_agent(library, agent_id)?;
        Ok(vec![render_agent(
            &AgentSelectionView::from_builtin(agent),
            member_settings,
        )?])
    }

    fn destroy_agent(&self, root: &Path, agent_id: &AgentId) -> Result<(), DiscussError> {
        let relative_path = Path::new(AGENTS_DIRECTORY).join(format!("{}.md", agent_id.normalized_destination()));
        remove_file(CLAUDE_PLUGIN_NAME, root, &relative_path)
    }

    fn installed_agent_path(&self, id: &AgentId) -> PathBuf {
        Path::new(AGENTS_DIRECTORY).join(format!("{}.md", id.normalized_destination()))
    }

    fn installed_skill_path(&self, id: &SkillId) -> PathBuf {
        Path::new(SKILLS_DIRECTORY)
            .join(id.normalized_destination())
            .join("SKILL.md")
    }

    fn install_custom_agent(
        &self,
        root: &Path,
        agent: &CustomAgentDefinition,
        role: Option<AgentRole>,
        member_settings: Option<&ConfigSettings>,
    ) -> Result<(), DiscussError> {
        let file = render_agent(&AgentSelectionView::from_custom(agent, role), member_settings)?;
        write_rendered_files(CLAUDE_PLUGIN_NAME, root, &[file])
    }

    fn install_custom_skill(&self, root: &Path, skill: &CustomSkillDefinition) -> Result<(), DiscussError> {
        let mut files = Vec::new();
        for file in &skill.bundle {
            let path = Path::new(SKILLS_DIRECTORY)
                .join(skill.id.normalized_destination())
                .join(&file.relative_path);
            let body = if file.relative_path == "SKILL.md" {
                markdown_metadata(&file.contents)?.2
            } else {
                &file.contents
            };
            let contents = render_skill_contents(
                CLAUDE_PLUGIN_NAME,
                &path,
                &skill.id,
                &skill.description,
                &file.relative_path,
                body,
            )?;
            files.push(RenderedFile {
                relative_path: path,
                contents,
            });
        }
        write_rendered_files(CLAUDE_PLUGIN_NAME, root, &files)
    }

    fn destroy_custom_skill(&self, root: &Path, skill: &CustomSkillDefinition) -> Result<(), DiscussError> {
        for file in &skill.bundle {
            let path = Path::new(SKILLS_DIRECTORY)
                .join(skill.id.normalized_destination())
                .join(&file.relative_path);
            remove_file(CLAUDE_PLUGIN_NAME, root, &path)?;
        }
        Ok(())
    }

    fn render_skill(&self, skill: &SkillDefinition) -> Result<Vec<RenderedFile>, DiscussError> {
        let mut files = Vec::new();
        for file in &skill.bundle {
            let relative_path = Path::new(SKILLS_DIRECTORY)
                .join(skill.id.normalized_destination())
                .join(file.relative_path);
            let contents = render_skill_file(CLAUDE_PLUGIN_NAME, &relative_path, skill, file)?;
            files.push(RenderedFile {
                relative_path,
                contents,
            });
        }
        Ok(files)
    }

    fn destroy_skill(&self, root: &Path, skill: &SkillDefinition) -> Result<(), DiscussError> {
        for file in &skill.bundle {
            let relative_path = Path::new(SKILLS_DIRECTORY)
                .join(skill.id.normalized_destination())
                .join(file.relative_path);
            remove_file(CLAUDE_PLUGIN_NAME, root, &relative_path)?;
        }
        Ok(())
    }
}

/// Shared conservative composition for native agent frontmatter policies.
pub(super) fn policy_capabilities(provider: &str, deny: bool, modes: &[&str]) -> ProviderPolicyCapabilities {
    let mut properties = serde_json::Map::new();
    properties.insert(
        "tools".into(),
        if deny {
            serde_json::json!({"type":"array", "items":{"type":"string", "pattern":"^[^()]+$"}})
        } else {
            serde_json::json!({"type":"array", "items":{"type":"string"}})
        },
    );
    if deny {
        properties.insert(
            "disallowedTools".into(),
            serde_json::json!({"type":"array", "items":{"type":"string", "pattern":"^[^()]+$"}}),
        );
    }
    let key = if deny {
        "permissionMode"
    } else {
        "commandExecutionPolicy"
    };
    properties.insert(key.into(), serde_json::json!({"type":"string", "enum": modes}));
    ProviderPolicyCapabilities {
        provider: provider.to_owned(),
        payload_schema: serde_json::json!({"type":"object", "properties":properties, "additionalProperties":false}),
        levels: [PolicyLevel::Team, PolicyLevel::AgentGlobal, PolicyLevel::AgentProject]
            .into_iter()
            .map(|level| {
                let emittable = level != PolicyLevel::Team;
                LevelSupport {
                    level,
                    emittable,
                    reason: (!emittable)
                        .then(|| "Team policy would follow members into other teams and standalone runs".to_owned()),
                }
            })
            .collect(),
    }
}

pub(super) fn apply_policy(
    file: &mut RenderedFile,
    id: &AgentId,
    settings: Option<&ConfigSettings>,
    policy: Option<&AgentPolicyEmission>,
    deny: bool,
    grok: bool,
    modes: &[&str],
) -> Result<(), DiscussError> {
    let Some(policy) = policy.filter(|p| !p.entries.is_empty()) else {
        return Ok(());
    };
    let invalid = |key: &str| DiscussError::Validation {
        message: format!("agent {id}: invalid or conflicting policy key {key}"),
    };
    let mode_key = if deny {
        "permissionMode"
    } else {
        "commandExecutionPolicy"
    };
    let mut tools: Option<Vec<String>> = None;
    let mut denied: Option<Vec<String>> = None;
    let mut mode: Option<String> = None;
    for entry in &policy.entries {
        let object = entry
            .payload
            .as_object()
            .ok_or_else(|| invalid("payload"))?;
        for (key, value) in object {
            if settings.is_some_and(|s| s.contains_key(key)) {
                return Err(invalid(key));
            }
            match key.as_str() {
                "tools" | "disallowedTools" if key == "tools" || deny => {
                    let list = value
                        .as_array()
                        .ok_or_else(|| invalid(key))?
                        .iter()
                        .map(|v| {
                            v.as_str()
                                .filter(|s| grok || !deny || (!s.is_empty() && !s.contains('(') && !s.contains(')')))
                                .map(str::to_owned)
                                .ok_or_else(|| invalid(key))
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    if key == "tools" {
                        if let Some(existing) = &mut tools {
                            existing.retain(|tool| list.contains(tool));
                        } else {
                            tools = Some(list);
                        }
                    } else {
                        let existing = denied.get_or_insert_with(Vec::new);
                        for tool in list {
                            if !existing.contains(&tool) {
                                existing.push(tool);
                            }
                        }
                    }
                }
                k if k == mode_key => {
                    let value = value
                        .as_str()
                        .filter(|v| modes.contains(v))
                        .ok_or_else(|| invalid(key))?;
                    if mode.as_deref().is_some_and(|old| old != value) {
                        return Err(invalid(key));
                    }
                    mode = Some(value.to_owned());
                }
                _ => return Err(invalid(key)),
            }
        }
    }
    let mut fields = serde_json::Map::new();
    if let Some(tools) = tools {
        fields.insert("tools".into(), serde_json::json!(tools));
    }
    if let Some(denied) = denied {
        fields.insert("disallowedTools".into(), serde_json::json!(denied));
    }
    if let Some(mode) = mode {
        fields.insert(mode_key.into(), serde_json::json!(mode));
    }
    if !fields.is_empty() {
        let yaml = yaml_serde::to_string(&fields).map_err(|e| invalid(&e.to_string()))?;
        let boundary = file.contents[4..]
            .find("\n---\n")
            .ok_or_else(|| invalid("frontmatter"))?
            + 5;
        file.contents.insert_str(boundary, &yaml);
    }
    Ok(())
}

/// claude-agent-acp reports a subagent, for a client without native subagent sessions, as its
/// `Agent` (formerly `Task`) tool call: `_meta.claudeCode.toolName` names the tool, `rawInput`
/// carries `subagent_type` and `description`, and the ACP status follows the subagent. Without
/// the AIR `backgroundSubagents` capability a backgrounded subagent keeps the call in progress
/// until it ends, so the status covers background subagents too.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ClaudeToolMeta {
    tool_name: Option<String>,
    tool_response: Option<Value>,
}

#[derive(Deserialize)]
struct ClaudeToolInput {
    subagent_type: Option<String>,
    description: Option<String>,
}

fn capture_agent_tool(
    capture_id: &str,
    meta: Option<&Meta>,
    raw_input: Option<&Value>,
    status: Option<&ToolCallStatus>,
    state: &mut PluginCaptureState,
) -> Option<DiscussUtilityPayload> {
    let PluginCaptureState::Subagents(tracker) = state else {
        return None;
    };
    if tracker.reports_lifecycle() {
        return None;
    }
    let claude = meta
        .and_then(|meta| meta.get("claudeCode"))
        .and_then(|value| serde_json::from_value::<ClaudeToolMeta>(value.clone()).ok())
        .filter(|meta| {
            meta.tool_response.as_ref().is_none_or(|response| {
                response.as_object().is_some_and(|object| {
                    object
                        .get("subagent_type")
                        .is_none_or(|value| value.is_null() || value.is_string())
                })
            })
        });
    let tool = claude.as_ref().and_then(|meta| meta.tool_name.as_deref());
    if !matches!(tool, Some("Agent" | "Task")) && !tracker.knows(capture_id) {
        return tracker.next();
    }
    let input = raw_input.and_then(|input| serde_json::from_value::<ClaudeToolInput>(input.clone()).ok());
    tracker.observe(SubagentObservation {
        capture_id,
        child_session_id: None,
        agent_name: input
            .as_ref()
            .and_then(|input| input.subagent_type.as_deref())
            .or_else(|| {
                claude
                    .as_ref()
                    .and_then(|meta| meta.tool_response.as_ref())
                    .and_then(|response| response.get("subagent_type"))
                    .and_then(Value::as_str)
            }),
        description: input
            .as_ref()
            .and_then(|input| input.description.as_deref()),
        state: tool_status_state(status),
    });
    tracker.next()
}

fn render_agent(
    agent: &AgentSelectionView<'_>,
    member_settings: Option<&ConfigSettings>,
) -> Result<RenderedFile, DiscussError> {
    let path = PathBuf::from(AGENTS_DIRECTORY).join(format!("{}.md", agent.id.normalized_destination()));
    render_markdown(
        &path,
        &AgentFrontmatter {
            name: agent.id.as_ref(),
            description: agent.description,
            settings: member_settings.cloned().unwrap_or_default(),
        },
        agent.body,
    )
}

fn render_markdown<T: Serialize>(path: &Path, frontmatter: &T, body: &str) -> Result<RenderedFile, DiscussError> {
    let yaml = yaml_serde::to_string(frontmatter).map_err(|source| DiscussError::WorkspaceSerialize {
        plugin: CLAUDE_PLUGIN_NAME.to_string(),
        path: path.to_string_lossy().into_owned(),
        format: "yaml".to_string(),
        message: source.to_string(),
    })?;
    Ok(RenderedFile {
        relative_path: path.to_path_buf(),
        contents: format!("---\n{yaml}---\n\n{body}"),
    })
}

#[cfg(test)]
mod tests {
    use super::super::super::test_library;
    use super::super::super::types::DiscussSubagentRecord;
    use super::super::subagents::SubagentTracker;
    use super::*;

    #[test]
    fn policy_composes_without_widening() {
        use super::super::super::policy::PolicyEntry;
        let library = test_library::library();
        let agent = library.agents_for().next().unwrap();
        let entry = |payload| PolicyEntry {
            set_id: "s".into(),
            set_name: "s".into(),
            revision: 1,
            level: PolicyLevel::AgentGlobal,
            project_id: None,
            payload,
        };
        let mut policy = AgentPolicyEmission {
            agent_id: agent.id.to_string(),
            entries: vec![
                entry(
                    serde_json::json!({"tools":["Read","Edit"],"disallowedTools":["mcp__*"],"permissionMode":"plan"}),
                ),
                entry(
                    serde_json::json!({"tools":["Read"],"disallowedTools":["Bash","mcp__*"],"permissionMode":"plan"}),
                ),
            ],
        };
        let file = PLUGIN
            .render_agent_with_policy(library, &agent.id, None, Some(&policy))
            .unwrap()
            .remove(0);
        assert!(file.contents.contains("tools:\n- Read\n"));
        assert!(file.contents.contains("disallowedTools:"));
        assert!(file.contents.contains("permissionMode: plan"));
        assert!(!file.contents.contains("- Edit"));
        policy
            .entries
            .push(entry(serde_json::json!({"permissionMode":"default"})));
        assert!(
            PLUGIN
                .render_agent_with_policy(library, &agent.id, None, Some(&policy))
                .is_err()
        );
        let caps = PLUGIN.policy_capabilities();
        assert!(!caps.levels[0].emittable && caps.levels[1].emittable && caps.levels[2].emittable);
        assert!(
            !caps
                .payload_schema
                .to_string()
                .contains("bypassPermissions")
        );
    }

    fn subagent(payload: Option<DiscussUtilityPayload>) -> DiscussSubagentRecord {
        match payload {
            Some(DiscussUtilityPayload::Subagent { subagent }) => subagent,
            other => panic!("expected a subagent, got {other:?}"),
        }
    }

    #[test]
    fn agent_tool_calls_report_the_subagent_lifecycle() {
        use super::super::super::types::DiscussSubagentSurfaceState::{Done, Live, Loading};
        let mut state = PluginCaptureState::Subagents(SubagentTracker::default());
        let start: ToolCall = serde_json::from_value(
            serde_json::json!({"sessionUpdate": "tool_call", "toolCallId": "toolu_1", "title": "Agent", "kind": "think",
            "status": "pending", "rawInput": {"description": "Explore auth", "subagent_type": "Explore"},
            "_meta": {"claudeCode": {"toolName": "Agent"}}}),
        )
        .expect("tool call");
        let first = subagent(PLUGIN.capture_tool_call(&start, &mut state));
        assert_eq!((first.surface_state, first.agent_name.as_str()), (Loading, "Explore"));
        assert_eq!(first.description.as_deref(), Some("Explore auth"));
        let running: ToolCallUpdate = serde_json::from_value(
            serde_json::json!({"sessionUpdate": "tool_call_update", "toolCallId": "toolu_1",
            "status": "in_progress", "_meta": {"claudeCode": {"toolName": "Agent"}}}),
        )
        .expect("tool update");
        let live = subagent(PLUGIN.capture_tool_call_update(&running, &mut state));
        assert_eq!((live.surface_state, live.agent_name.as_str()), (Live, "Explore"));
        let done: ToolCallUpdate = serde_json::from_value(
            serde_json::json!({"sessionUpdate": "tool_call_update", "toolCallId": "toolu_1", "status": "completed"}),
        )
        .expect("tool update");
        assert_eq!(
            subagent(PLUGIN.capture_tool_call_update(&done, &mut state)).surface_state,
            Done
        );
        let other: ToolCall = serde_json::from_value(serde_json::json!({"sessionUpdate": "tool_call", "toolCallId": "toolu_2", "title": "Read", "status": "pending",
            "_meta": {"claudeCode": {"toolName": "Read"}}})).expect("tool call");
        assert!(PLUGIN.capture_tool_call(&other, &mut state).is_none());
    }
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn launch_preparation_only_reports_plugin_references() {
        let context = LaunchContext;
        let config = SessionLaunchConfig {
            plugin_references: vec!["plugin".into()],
            ..Default::default()
        };
        let prepared = PLUGIN
            .launch_preparation(&context, &config)
            .expect("preparation");
        assert!(prepared.meta.is_none());
        assert_eq!(prepared.limitations.len(), 1);
        assert_eq!(
            prepared.limitations[0].subject,
            LaunchLimitationSubject::PluginReference { index: 0 }
        );
    }

    #[test]
    fn install_is_idempotent_and_destroy_is_absent_noop() {
        let library = test_library::library();
        let directory = tempdir().expect("temporary workspace");
        let mut agents = test_library::library().agents_for();
        let agent = agents.next().expect("target agent");
        let peer = agents.next().expect("peer agent");
        let peer_path = directory
            .path()
            .join(format!("{AGENTS_DIRECTORY}/{}.md", peer.id.normalized_destination()));
        let skill_path = directory.path().join(".claude/skills/keep.md");
        let command_path = directory.path().join(".claude/commands/keep.md");
        fs::create_dir_all(peer_path.parent().expect("peer parent")).expect("agent directory");
        fs::create_dir_all(skill_path.parent().expect("skill parent")).expect("skill directory");
        fs::create_dir_all(command_path.parent().expect("command parent")).expect("command directory");
        fs::write(&peer_path, "peer agent").expect("peer file");
        fs::write(&skill_path, "peer skill").expect("skill file");
        fs::write(&command_path, "peer command").expect("command file");
        PLUGIN
            .install_team_member(library, directory.path(), &agent.id, None)
            .expect("install succeeds");
        let first = fs::read(
            directory
                .path()
                .join(format!("{AGENTS_DIRECTORY}/{}.md", agent.id.normalized_destination())),
        )
        .expect("agent file exists");
        assert_eq!(fs::read_to_string(&peer_path).expect("peer remains"), "peer agent");
        assert_eq!(fs::read_to_string(&skill_path).expect("skill remains"), "peer skill");
        assert_eq!(
            fs::read_to_string(&command_path).expect("command remains"),
            "peer command"
        );
        fs::write(
            directory
                .path()
                .join(format!("{AGENTS_DIRECTORY}/{}.md", agent.id.normalized_destination())),
            "stale target",
        )
        .expect("stale target");
        PLUGIN
            .install_team_member(library, directory.path(), &agent.id, None)
            .expect("repeat install succeeds");
        let second = fs::read(
            directory
                .path()
                .join(format!("{AGENTS_DIRECTORY}/{}.md", agent.id.normalized_destination())),
        )
        .expect("agent file exists");
        assert_ne!(second, b"stale target");
        assert_eq!(first, second);
        PLUGIN
            .destroy_agent(directory.path(), &agent.id)
            .expect("destroy succeeds");
        assert!(
            !directory
                .path()
                .join(format!("{AGENTS_DIRECTORY}/{}.md", agent.id.normalized_destination()))
                .exists()
        );
        assert_eq!(fs::read_to_string(&peer_path).expect("peer remains"), "peer agent");
        assert_eq!(fs::read_to_string(&skill_path).expect("skill remains"), "peer skill");
        assert_eq!(
            fs::read_to_string(&command_path).expect("command remains"),
            "peer command"
        );
        PLUGIN
            .destroy_agent(directory.path(), &agent.id)
            .expect("absent destroy is a no-op");
    }

    #[test]
    fn team_member_overrides_are_rendered_independently() {
        let library = test_library::library();
        let directory = tempdir().expect("temporary workspace");
        let team = test_library::library()
            .teams_for()
            .find(|team| !team.followers.is_empty())
            .expect("canonical team with follower");
        let follower = team.followers.first().expect("team follower");
        let untouched = team.followers.get(1).expect("second team follower");
        let settings = BTreeMap::from([
            (
                team.leader.clone(),
                ConfigSettings::from([(String::from("model"), String::from("leader-model"))]),
            ),
            (
                follower.clone(),
                ConfigSettings::from([(String::from("model"), String::from("follower-model"))]),
            ),
        ]);
        PLUGIN
            .install_team_with_member_overrides(library, directory.path(), team, &settings)
            .expect("team installs");
        let leader = fs::read_to_string(directory.path().join(format!(
            "{AGENTS_DIRECTORY}/{}.md",
            team.leader.normalized_destination()
        )))
        .expect("leader file exists");
        assert!(leader.contains("model: leader-model"));
        let follower_file = fs::read_to_string(
            directory
                .path()
                .join(format!("{AGENTS_DIRECTORY}/{}.md", follower.normalized_destination())),
        )
        .expect("follower file exists");
        assert!(follower_file.contains("model: follower-model"));
        let untouched_file = fs::read_to_string(
            directory
                .path()
                .join(format!("{AGENTS_DIRECTORY}/{}.md", untouched.normalized_destination())),
        )
        .expect("untouched follower file exists");
        assert!(!untouched_file.contains("model:"));
    }
}
