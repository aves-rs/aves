use std::{
    collections::BTreeMap,
    fs,
    io::{Error as IoError, ErrorKind},
    path::{Path, PathBuf},
};

use agent_client_protocol::v1::schema::{ToolCall, ToolCallStatus, ToolCallUpdate};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::super::DiscussError;
use super::super::launch_types::{
    LaunchLimitation, LaunchLimitationReason, LaunchLimitationSubject, SessionLaunchConfig,
};
use super::super::library::{
    AgentId, AgentRole, AgentSelectionView, AssetLibrary, CustomAgentDefinition, SkillDefinition,
};
use super::super::types::{DiscussSubagentSurfaceState, DiscussUtilityPayload};
use super::files::{RenderedFile, write_rendered_files};
use super::launch::{self, LaunchContext, LaunchPreparation};
use super::subagents::{SubagentObservation, tool_status_state};
use super::{
    BILLING_CACHED_READ, BILLING_CACHED_WRITE, BILLING_INPUT, BILLING_OUTPUT, BILLING_THOUGHT, BILLING_TOTAL,
    BillingCategorySemantics, ConfigSettings, ConnectionStrategy, DefaultAgentPlugin, DiscussAgentPlugin,
    ManagedConfig, PluginCaptureState, PrimaryAgentSelection, destroy_default_skill, json_object, resolve_agent,
};

pub(super) const CODEX_PLUGIN_NAME: &str = "codex-acp";

/// codex-acp reports collaboration, for a client without native subagent sessions, as tool calls
/// titled after the Codex tool. Only `spawnAgent` creates a subagent (one per receiver thread);
/// later calls (`wait`, `sendInput`, `closeAgent`, …) report each known thread's
/// `agentsStates[thread].status`: `pendingInit` | `running` | `interrupted` | `completed` |
/// `errored` | `shutdown` | `notFound`.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CollabInput {
    receiver_thread_ids: Vec<String>,
    #[serde(default)]
    agents_states: BTreeMap<String, CollabAgentState>,
    prompt: Option<String>,
}

#[derive(Deserialize)]
struct CollabAgentState {
    status: Option<CollabStatus>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum CollabStatus {
    PendingInit,
    Running,
    Interrupted,
    Completed,
    Errored,
    Shutdown,
    NotFound,
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SubagentActivity {
    agent_thread_id: String,
    agent_path: String,
    activity_kind: SubagentActivityKind,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum SubagentActivityKind {
    Started,
    Interacted,
    Interrupted,
    Completed,
}

fn capture_collab_tool(
    title: Option<&str>,
    status: Option<&ToolCallStatus>,
    raw_input: Option<&Value>,
    state: &mut PluginCaptureState,
) -> Option<DiscussUtilityPayload> {
    let PluginCaptureState::Subagents(tracker) = state else {
        return None;
    };
    if tracker.reports_lifecycle() {
        return None;
    }
    if let Some(activity) = raw_input.and_then(|input| SubagentActivity::deserialize(input).ok()) {
        let state = match activity.activity_kind {
            SubagentActivityKind::Started => Some(DiscussSubagentSurfaceState::Live),
            SubagentActivityKind::Interacted => None,
            SubagentActivityKind::Interrupted => Some(DiscussSubagentSurfaceState::Error),
            SubagentActivityKind::Completed => Some(DiscussSubagentSurfaceState::Done),
        };
        tracker.observe(SubagentObservation {
            capture_id: &activity.agent_thread_id,
            child_session_id: None,
            agent_name: activity
                .agent_path
                .rsplit('/')
                .find(|part| !part.is_empty()),
            description: None,
            state,
        });
        return tracker.next();
    }
    let Some(input) = raw_input.and_then(|input| serde_json::from_value::<CollabInput>(input.clone()).ok()) else {
        return tracker.next();
    };
    let spawn = title == Some("spawnAgent");
    for thread in &input.receiver_thread_ids {
        if !spawn && !tracker.knows(thread) {
            continue;
        }
        let reported = input
            .agents_states
            .get(thread)
            .and_then(|state| state.status.as_ref())
            .and_then(|status| match status {
                CollabStatus::PendingInit => Some(DiscussSubagentSurfaceState::Loading),
                CollabStatus::Running => Some(DiscussSubagentSurfaceState::Live),
                CollabStatus::Completed | CollabStatus::Shutdown => Some(DiscussSubagentSurfaceState::Done),
                CollabStatus::Interrupted | CollabStatus::Errored | CollabStatus::NotFound => {
                    Some(DiscussSubagentSurfaceState::Error)
                }
                CollabStatus::Other => None,
            });
        // A finished spawn hands the thread off running unless its state says otherwise.
        let state = reported.or_else(|| {
            spawn.then(|| match status {
                Some(ToolCallStatus::Completed) => Some(DiscussSubagentSurfaceState::Live),
                other => tool_status_state(other),
            })?
        });
        tracker.observe(SubagentObservation {
            capture_id: thread,
            child_session_id: None,
            agent_name: None,
            description: if spawn { input.prompt.as_deref() } else { None },
            state,
        });
    }
    tracker.next()
}

const AGENTS_DIRECTORY: &str = ".codex/agents";

/// Codex ACP Discuss integration.
pub(super) struct CodexPlugin;

pub(super) static PLUGIN: CodexPlugin = CodexPlugin;

#[derive(Serialize)]
struct AgentToml<'a> {
    name: &'a str,
    description: &'a str,
    developer_instructions: &'a str,
    #[serde(flatten)]
    settings: BTreeMap<String, String>,
}

impl DiscussAgentPlugin for CodexPlugin {
    fn streams_child_sessions(&self) -> bool {
        true
    }

    fn policy_capabilities(&self) -> super::super::policy::ProviderPolicyCapabilities {
        use super::super::policy::{LevelSupport, PolicyLevel, ProviderPolicyCapabilities};
        let reason = "Codex native roles require config.toml [agents.<name>] table and config_file layer edits; the standalone .codex/agents writer does not perform them";
        ProviderPolicyCapabilities {
            provider: CODEX_PLUGIN_NAME.to_owned(),
            payload_schema: serde_json::json!({"type":"object", "properties":{}, "additionalProperties":false}),
            levels: [PolicyLevel::Team, PolicyLevel::AgentGlobal, PolicyLevel::AgentProject]
                .into_iter()
                .map(|level| LevelSupport {
                    level,
                    emittable: false,
                    reason: Some(reason.to_owned()),
                })
                .collect(),
        }
    }
    fn managed_config(&self) -> Option<ManagedConfig> {
        Some(ManagedConfig::LaunchEnv {
            env_name: "CODEX_CONFIG",
            default: || Ok("{}".to_owned()),
            validate: |document| json_object(CODEX_PLUGIN_NAME, document).map(|_| ()),
        })
    }
    fn billing_semantics(&self) -> BillingCategorySemantics {
        BillingCategorySemantics {
            guaranteed_categories: BILLING_INPUT
                | BILLING_OUTPUT
                | BILLING_THOUGHT
                | BILLING_CACHED_READ
                | BILLING_CACHED_WRITE
                | BILLING_TOTAL,
            input_includes_cache: Some(false),
            output_excludes_thought: false,
        }
    }

    fn models_dev_provider_id(&self) -> Option<&'static str> {
        Some("openai")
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
        let limitations = (0..config.plugin_references.len())
            .map(|index| LaunchLimitation {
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
        "plugin.codex-acp"
    }

    fn capture_tool_call(&self, call: &ToolCall, state: &mut PluginCaptureState) -> Option<DiscussUtilityPayload> {
        self.capture_tool_call_update(&call.clone().into(), state)
    }

    fn capture_tool_call_update(
        &self,
        update: &ToolCallUpdate,
        state: &mut PluginCaptureState,
    ) -> Option<DiscussUtilityPayload> {
        capture_collab_tool(
            update.fields.title.as_deref(),
            update.fields.status.as_ref(),
            update.fields.raw_input.as_ref(),
            state,
        )
    }

    fn skill_scope_key(&self) -> &'static str {
        "plugin.default"
    }

    fn installed_agent_path(&self, id: &AgentId) -> PathBuf {
        Path::new(AGENTS_DIRECTORY).join(format!("{}.toml", id.normalized_destination()))
    }

    fn append_agent_instructions(&self, rendered: &str, instructions: &str) -> Result<String, DiscussError> {
        let error = |message: String| DiscussError::WorkspaceSerialize {
            plugin: CODEX_PLUGIN_NAME.to_owned(),
            path: AGENTS_DIRECTORY.to_owned(),
            format: "toml".to_owned(),
            message,
        };
        let mut document: toml::Value = toml::from_str(rendered).map_err(|source| error(source.to_string()))?;
        let Some(toml::Value::String(body)) = document.get_mut("developer_instructions") else {
            return Err(error("developer_instructions must be a string".to_owned()));
        };
        body.push_str("\n\n");
        body.push_str(instructions);
        toml::to_string(&document).map_err(|source| error(source.to_string()))
    }

    /// codex-acp has no main-agent picker; it applies an appended ACP system prompt as developer instructions.
    fn primary_agent_selection(&self, _agent: &AgentSelectionView<'_>) -> PrimaryAgentSelection {
        PrimaryAgentSelection::SystemPrompt
    }

    fn workspace_label(&self) -> &'static str {
        CODEX_PLUGIN_NAME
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

    fn render_skill(&self, skill: &SkillDefinition) -> Result<Vec<RenderedFile>, DiscussError> {
        DefaultAgentPlugin::render_portable_skill(skill)
    }

    fn destroy_agent(&self, root: &Path, agent_id: &AgentId) -> Result<(), DiscussError> {
        let path = root
            .join(AGENTS_DIRECTORY)
            .join(format!("{}.toml", agent_id.normalized_destination()));
        match fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
            Err(error) => Err(capture_write_error(&path, error)),
        }
    }

    fn install_custom_agent(
        &self,
        root: &Path,
        agent: &CustomAgentDefinition,
        role: Option<AgentRole>,
        member_settings: Option<&ConfigSettings>,
    ) -> Result<(), DiscussError> {
        let file = render_agent(&AgentSelectionView::from_custom(agent, role), member_settings)?;
        write_rendered_files(CODEX_PLUGIN_NAME, root, &[file])
    }

    fn destroy_skill(&self, root: &Path, skill: &SkillDefinition) -> Result<(), DiscussError> {
        destroy_default_skill(root, skill)
    }
}

fn render_agent(
    agent: &AgentSelectionView<'_>,
    member_settings: Option<&ConfigSettings>,
) -> Result<RenderedFile, DiscussError> {
    let path = PathBuf::from(AGENTS_DIRECTORY).join(format!("{}.toml", agent.id.normalized_destination()));
    let contents = toml::to_string(&AgentToml {
        name: agent.id.as_ref(),
        description: agent.description,
        developer_instructions: agent.body,
        settings: member_settings.cloned().unwrap_or_default(),
    })
    .map_err(|source| DiscussError::WorkspaceSerialize {
        plugin: CODEX_PLUGIN_NAME.to_string(),
        path: path.to_string_lossy().into_owned(),
        format: "toml".to_string(),
        message: source.to_string(),
    })?;
    Ok(RenderedFile {
        relative_path: path,
        contents,
    })
}

fn capture_write_error(path: &Path, error: IoError) -> DiscussError {
    DiscussError::WorkspaceIo {
        plugin: CODEX_PLUGIN_NAME.to_string(),
        path: path.to_string_lossy().into_owned(),
        message: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::test_library;
    use super::super::super::types::{DiscussConfigOption, DiscussConfigOptionValue};
    use super::super::subagents::SubagentTracker;
    use super::*;

    #[test]
    fn policy_is_not_emittable() {
        let caps = PLUGIN.policy_capabilities();
        assert!(
            caps.levels
                .iter()
                .all(|level| !level.emittable && level.reason.as_deref().unwrap().contains("config.toml"))
        );
        assert_eq!(caps.payload_schema["additionalProperties"], false);
        let library = test_library::library();
        let agent = library.agents_for().next().unwrap();
        let rendered = PLUGIN.render_agent(library, &agent.id, None).unwrap();
        assert!(!rendered[0].contents.contains("sandbox_mode"));
    }

    #[test]
    fn activity_reports_track_the_child_without_wait_receivers() {
        let mut state = PluginCaptureState::for_plugin(&PLUGIN);
        for (activity, expected) in [
            ("started", DiscussSubagentSurfaceState::Live),
            ("completed", DiscussSubagentSurfaceState::Done),
        ] {
            let call: ToolCallUpdate = serde_json::from_value(serde_json::json!({
                "toolCallId": "activity-call", "status": "in_progress",
                "rawInput": {"activityKind": activity, "agentPath": "/root/handoff_test", "agentThreadId": "child-thread"}
            }))
            .expect("activity update");
            let Some(DiscussUtilityPayload::Subagent { subagent }) = PLUGIN.capture_tool_call_update(&call, &mut state)
            else {
                panic!("expected a subagent activity record");
            };
            assert_eq!(subagent.capture_id, "child-thread");
            assert_eq!(subagent.agent_name, "handoff_test");
            assert_eq!(subagent.surface_state, expected);
        }
    }

    #[test]
    fn collaboration_tool_calls_report_spawned_threads() {
        let mut state = PluginCaptureState::Subagents(SubagentTracker::default());
        let mut capture = |payload: serde_json::Value| {
            let result = if payload["sessionUpdate"] == "tool_call_update" {
                let update: ToolCallUpdate = serde_json::from_value(payload).expect("tool update");
                PLUGIN.capture_tool_call_update(&update, &mut state)
            } else {
                let call: ToolCall = serde_json::from_value(payload).expect("tool call");
                PLUGIN.capture_tool_call(&call, &mut state)
            };
            match result {
                Some(DiscussUtilityPayload::Subagent { subagent }) => {
                    Some((subagent.capture_id, subagent.surface_state))
                }
                _ => None,
            }
        };
        let spawn = serde_json::json!({"sessionUpdate": "tool_call", "toolCallId": "item_1", "title": "spawnAgent",
            "status": "completed", "rawInput": {"prompt": "Map auth", "receiverThreadIds": ["thread-a"],
            "agentsStates": {"thread-a": {"status": "running", "message": null}}}});
        assert_eq!(
            capture(spawn),
            Some(("thread-a".to_string(), DiscussSubagentSurfaceState::Live))
        );
        let unknown = serde_json::json!({"sessionUpdate": "tool_call", "toolCallId": "item_2", "title": "wait",
            "rawInput": {"receiverThreadIds": ["thread-b"], "agentsStates": {"thread-b": {"status": "running"}}}});
        assert_eq!(capture(unknown), None);
        let wait = serde_json::json!({"sessionUpdate": "tool_call_update", "toolCallId": "item_3", "title": "wait",
            "status": "completed", "rawInput": {"receiverThreadIds": ["thread-a"],
            "agentsStates": {"thread-a": {"status": "errored", "message": "boom"}}}});
        assert_eq!(
            capture(wait),
            Some(("thread-a".to_string(), DiscussSubagentSurfaceState::Error))
        );
    }
    use agent_client_protocol::v1::schema::{McpServer, McpServerStdio};
    use tempfile::tempdir;

    fn mode_option(values: &[&str]) -> DiscussConfigOption {
        DiscussConfigOption {
            id: "mode".into(),
            name: "Mode".into(),
            category: "mode".into(),
            value: "agent-full-access".into(),
            options: values
                .iter()
                .map(|value| DiscussConfigOptionValue {
                    value: (*value).into(),
                    label: (*value).into(),
                })
                .collect(),
        }
    }

    #[test]
    fn no_sources_preserves_mode_without_limitations() {
        let result =
            PLUGIN.launch_option_selections(&SessionLaunchConfig::default(), &[mode_option(&["agent", "read-only"])]);
        assert!(result.settings.is_empty());
        assert!(result.limitations.is_empty());
    }

    #[test]
    fn preparation_only_reports_plugin_references() {
        let context = LaunchContext;
        let mut config = SessionLaunchConfig::default();
        config.plugin_references = vec!["one".into(), "two".into()];
        let prepared = PLUGIN
            .launch_preparation(&context, &config)
            .expect("preparation");
        assert!(prepared.meta.is_none());
        assert_eq!(prepared.limitations.len(), 2);
        for (index, limitation) in prepared.limitations.iter().enumerate() {
            assert_eq!(limitation.subject, LaunchLimitationSubject::PluginReference { index });
            assert_eq!(limitation.reason, LaunchLimitationReason::UnsupportedPluginReference);
        }
        config.plugin_references.push("one".into());
        assert!(PLUGIN.launch_preparation(&context, &config).is_err());
        assert_eq!(PLUGIN.connection_strategy(), ConnectionStrategy::Shared);
    }

    #[test]
    fn uses_provider_advertised_launch_and_session_list_capability() {
        let server = McpServer::Stdio(
            McpServerStdio::new("Codex", "npx").args(vec!["-y".into(), "@agentclientprotocol/codex-acp@1.1.7".into()]),
        );

        assert_eq!(PLUGIN.launch_server(&server), server);
        assert!(PLUGIN.supports_session_list(true));
        assert!(!PLUGIN.supports_session_list(false));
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
            .join(format!("{AGENTS_DIRECTORY}/{}.toml", peer.id.normalized_destination()));
        let skill_path = directory.path().join(".agents/skills/keep.md");
        let command_path = directory.path().join(".agents/commands/keep.md");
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
                .join(format!("{AGENTS_DIRECTORY}/{}.toml", agent.id.normalized_destination())),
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
                .join(format!("{AGENTS_DIRECTORY}/{}.toml", agent.id.normalized_destination())),
            "stale target",
        )
        .expect("stale target");
        PLUGIN
            .install_team_member(library, directory.path(), &agent.id, None)
            .expect("repeat install succeeds");
        let second = fs::read(
            directory
                .path()
                .join(format!("{AGENTS_DIRECTORY}/{}.toml", agent.id.normalized_destination())),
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
                .join(format!("{AGENTS_DIRECTORY}/{}.toml", agent.id.normalized_destination()))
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
            "{AGENTS_DIRECTORY}/{}.toml",
            team.leader.normalized_destination()
        )))
        .expect("leader file exists");
        assert!(leader.contains("model = \"leader-model\""));
        let follower_file = fs::read_to_string(
            directory
                .path()
                .join(format!("{AGENTS_DIRECTORY}/{}.toml", follower.normalized_destination())),
        )
        .expect("follower file exists");
        assert!(follower_file.contains("model = \"follower-model\""));
        let untouched_file = fs::read_to_string(directory.path().join(format!(
            "{AGENTS_DIRECTORY}/{}.toml",
            untouched.normalized_destination()
        )))
        .expect("untouched follower file exists");
        assert!(!untouched_file.contains("model ="));
    }
}
