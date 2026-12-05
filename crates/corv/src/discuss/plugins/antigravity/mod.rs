use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, VecDeque},
    env,
    fs::{self, File},
    io::{Error as IoError, ErrorKind, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
};

use agent_client_protocol::v1::schema::{McpServer, ToolCall, ToolCallStatus, ToolCallUpdate};
use chrono::Utc;
use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

use super::super::error::DiscussError;
use super::super::launch_types::{SessionCliLogin, SessionLaunchConfig};
use super::super::library::{
    AgentId, AgentRole, AgentSelectionView, AssetLibrary, CustomAgentDefinition, CustomSkillDefinition,
    SkillDefinition, SkillId, TeamDefinition,
};
use super::super::types::{DiscussSubagentRecord, DiscussUtilityPayload};
use super::claude::{apply_policy, policy_capabilities};
use super::files::{RenderedFile, write_rendered_files};
use super::subagents::{SubagentObservation, SubagentTracker};
use super::{
    AgentPolicyEmission, ConfigSettings, ConnectionStrategy, DiscussAgentPlugin, ManagedConfig, PluginCaptureState,
    PrimaryAgentSelection, json_object, markdown_metadata, render_skill_contents, render_skill_file, resolve_agent,
    resolve_skill,
};

pub(super) const ANTIGRAVITY_PLUGIN_NAME: &str = "antigravity-acp";

/// Antigravity discovers workspace agents and skills in the portable `.agents/` layout.
const AGENTS_DIRECTORY: &str = ".agents/agents";
/// Antigravity discovers workspace skills in the portable `.agents/skills` layout.
const SKILLS_DIRECTORY: &str = ".agents/skills";
/// `agy acp` flag naming the session's main agent.
const AGENT_FLAG: &str = "--agent";
/// Tail window read from `agy`'s parent `transcript.jsonl` when resolving a child session id.
const TRANSCRIPT_TAIL_BYTES: u64 = 512 * 1024;

pub(super) static PLUGIN: AntigravityPlugin = AntigravityPlugin;

/// Google Antigravity (`agy acp`) Discuss integration.
pub(super) struct AntigravityPlugin;

/// Worker-local capture state for Antigravity, pairing subagent tracking with the parent ACP session id.
#[derive(Default)]
pub struct AntigravityCaptureState {
    acp_session_id: Option<String>,
    brain_dir: Option<PathBuf>,
    pending_lookups: VecDeque<PendingAntigravityChildLookup>,
    tracker: SubagentTracker,
}

impl AntigravityCaptureState {
    pub(super) fn set_acp_session_id(&mut self, session_id: String) {
        self.acp_session_id = Some(session_id);
    }

    pub(super) fn subagent_tracker(&mut self) -> &mut SubagentTracker {
        &mut self.tracker
    }

    pub(super) fn take_pending_lookup(&mut self) -> Option<PendingAntigravityChildLookup> {
        self.pending_lookups.pop_front()
    }

    fn transcript_path(&self) -> Option<(&str, PathBuf)> {
        let session_id = self.acp_session_id.as_deref()?;
        Uuid::parse_str(session_id).ok()?;
        let brain_dir = self.brain_dir.clone().or_else(default_brain_dir)?;
        Some((
            session_id,
            brain_dir
                .join(session_id)
                .join(".system_generated")
                .join("logs")
                .join("transcript.jsonl"),
        ))
    }

    fn bound_children(&self) -> BTreeSet<String> {
        // Collect already-bound child ids by checking known records via the lookup helper.
        // We only need uniqueness across concurrent delegations.
        self.pending_lookups
            .iter()
            .flat_map(|lookup| lookup.excluded_children.iter().cloned())
            .collect()
    }
}

/// Deferred lookup for an `invoke_subagent` call whose result had not yet flushed to `transcript.jsonl`.
#[derive(Clone, Debug)]
pub(crate) struct PendingAntigravityChildLookup {
    transcript_path: PathBuf,
    parent_session_id: String,
    record: DiscussSubagentRecord,
    type_name: String,
    role: Option<String>,
    prompt: Option<String>,
    excluded_children: BTreeSet<String>,
}

impl PendingAntigravityChildLookup {
    /// Reads the parent `transcript.jsonl` once and yields an updated subagent payload if the child id appeared.
    pub(crate) fn resolve(&self) -> Option<DiscussUtilityPayload> {
        let child = lookup_child_session_in_transcript(
            &self.transcript_path,
            &self.parent_session_id,
            self.role.as_deref(),
            &self.type_name,
            self.prompt.as_deref(),
            &self.excluded_children,
        )?;
        let mut subagent = self.record.clone();
        subagent.child_session_id = Some(child);
        subagent.last_updated_at = Utc::now().timestamp_millis();
        Some(DiscussUtilityPayload::Subagent { subagent })
    }
}

#[derive(Serialize)]
struct AgentFrontmatter<'a> {
    name: &'a str,
    description: &'a str,
    #[serde(flatten)]
    settings: BTreeMap<String, String>,
}

impl DiscussAgentPlugin for AntigravityPlugin {
    fn capture_tool_call(&self, call: &ToolCall, state: &mut PluginCaptureState) -> Option<DiscussUtilityPayload> {
        self.capture_tool_call_update(&call.clone().into(), state)
    }

    fn capture_tool_call_update(
        &self,
        update: &ToolCallUpdate,
        state: &mut PluginCaptureState,
    ) -> Option<DiscussUtilityPayload> {
        // `agy acp` forwards a child's steps on the parent stream as `<child conversation>:<call>`.
        if let Some((child, _)) = update.tool_call_id.0.split_once(':')
            && Uuid::parse_str(child).is_ok()
        {
            let tracker = state.subagents();
            if tracker.reports_lifecycle() {
                return None;
            }
            let capture = tracker
                .capture_for_child(child)
                .unwrap_or_else(|| child.to_string());
            tracker.observe(SubagentObservation {
                capture_id: &capture,
                child_session_id: Some(child),
                agent_name: None,
                description: None,
                state: None,
            });
            return tracker.next();
        }
        if update.fields.title.as_deref() != Some("Run invoke_subagent") {
            return None;
        }
        let args = update.fields.raw_input.as_ref()?;
        let kind = args.get("TypeName")?.as_str()?;
        let role = args
            .get("Role")
            .and_then(Value::as_str)
            .filter(|role| !role.is_empty());
        let prompt = args.get("Prompt").and_then(Value::as_str);
        let capture_id = update.tool_call_id.0.as_ref();
        let completed = update.fields.status == Some(ToolCallStatus::Completed);

        let (resolved_child, deferred_target) = if completed
            && let PluginCaptureState::Antigravity(antigravity) = state
            && !antigravity.tracker.reports_lifecycle()
            && antigravity
                .tracker
                .get(capture_id)
                .is_none_or(|record| record.child_session_id.is_none())
            && let Some((parent_id, transcript_path)) = antigravity.transcript_path()
        {
            let excluded = antigravity.bound_children();
            let found = lookup_child_session_in_transcript(&transcript_path, parent_id, role, kind, prompt, &excluded)
                .filter(|child| !antigravity.tracker.has_child(child));
            if found.is_some() {
                (found, None)
            } else {
                (None, Some((parent_id.to_owned(), transcript_path, excluded)))
            }
        } else {
            (None, None)
        };

        let tracker = state.subagents();
        if tracker.reports_lifecycle() {
            return None;
        }
        tracker.observe(SubagentObservation {
            capture_id,
            child_session_id: resolved_child.as_deref(),
            agent_name: role.or(Some(kind)),
            description: prompt,
            // The tool only reports dispatch, not the child's lifecycle.
            state: None,
        });
        let next = tracker.next();
        if let Some((parent_session_id, transcript_path, excluded_children)) = deferred_target
            && let PluginCaptureState::Antigravity(antigravity) = state
            && let Some(record) = antigravity.tracker.get(capture_id).cloned()
            && record.child_session_id.is_none()
        {
            antigravity
                .pending_lookups
                .push_back(PendingAntigravityChildLookup {
                    transcript_path,
                    parent_session_id,
                    record,
                    type_name: kind.to_owned(),
                    role: role.map(str::to_owned),
                    prompt: prompt.map(str::to_owned),
                    excluded_children,
                });
        }
        next
    }

    fn supports_child_session_load(&self) -> bool {
        true
    }

    fn policy_capabilities(&self) -> super::super::policy::ProviderPolicyCapabilities {
        policy_capabilities(ANTIGRAVITY_PLUGIN_NAME, false, &["off", "auto", "eager", "sandbox"])
    }

    fn agent_target_path(&self, root: &Path, id: &AgentId) -> Option<PathBuf> {
        Some(root.join(agent_path(id)))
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
            false,
            false,
            &["off", "auto", "eager", "sandbox"],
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
            false,
            false,
            &["off", "auto", "eager", "sandbox"],
        )?;
        write_rendered_files(ANTIGRAVITY_PLUGIN_NAME, root, &[file])
    }
    fn configured_launch_server(
        &self,
        server: &McpServer,
        _workspace: &Path,
        config: &SessionLaunchConfig,
    ) -> Result<McpServer, DiscussError> {
        if config
            .cli_tools
            .iter()
            .any(|tool| tool.login == SessionCliLogin::Required)
        {
            return Err(DiscussError::SessionCliLoginUnsupported);
        }
        if !config.cli_tools.is_empty() {
            return Err(DiscussError::SessionCliToolUnsupported);
        }
        let mut server = server.clone();
        if config
            .mcp_servers
            .iter()
            .any(|mcp| matches!(mcp, McpServer::Http(_)))
        {
            let McpServer::Stdio(server) = &mut server else {
                return Err(DiscussError::Validation {
                    message: "Antigravity HTTP MCP requires a stdio provider".to_owned(),
                });
            };
            if !server.args.iter().any(|arg| arg == "--process-per-session") {
                server.args.push("--process-per-session".to_owned());
            }
        }
        Ok(server)
    }

    fn managed_config(&self) -> Option<ManagedConfig> {
        Some(ManagedConfig::WorkspaceFile {
            plugin: ANTIGRAVITY_PLUGIN_NAME,
            path: ".agents/mcp_config.json",
            default: || Ok(r#"{"mcpServers":{}}"#.to_owned()),
            validate: validate_managed_config,
        })
    }
    /// Each session needs its own process because `--agent` is chosen per launch.
    fn connection_strategy(&self) -> ConnectionStrategy {
        ConnectionStrategy::Isolated
    }

    // Antigravity shares the portable `.agents/` directories with the default
    // plugin, so retention uses the default physical scopes.
    fn agent_scope_key(&self) -> &'static str {
        "plugin.default"
    }

    fn skill_scope_key(&self) -> &'static str {
        "plugin.default"
    }

    /// `agy acp` advertises no ACP system prompt; it selects the main agent with `--agent <name>`.
    fn primary_agent_selection(&self, agent: &AgentSelectionView<'_>) -> PrimaryAgentSelection {
        PrimaryAgentSelection::LaunchArguments(vec![AGENT_FLAG.to_string(), agent.id.to_string()])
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

    fn workspace_label(&self) -> &'static str {
        ANTIGRAVITY_PLUGIN_NAME
    }

    fn destroy_agent(&self, root: &Path, agent_id: &AgentId) -> Result<(), DiscussError> {
        remove_file(root, &agent_path(agent_id))
    }

    fn destroy_team(
        &self,
        library: AssetLibrary,
        root: &Path,
        team: &TeamDefinition,
        retain_agents: &BTreeSet<AgentId>,
        retain_skills: &BTreeSet<SkillId>,
    ) -> Result<(), DiscussError> {
        if !retain_agents.contains(&team.leader) {
            self.destroy_agent(root, &team.leader)?;
        }
        for follower in &team.followers {
            if !retain_agents.contains(follower) {
                self.destroy_agent(root, follower)?;
            }
        }
        for skill_id in &team.skills {
            if !retain_skills.contains(skill_id) {
                let skill = resolve_skill(library, skill_id)?;
                self.destroy_skill(root, skill)?;
            }
        }
        Ok(())
    }

    fn install_custom_agent(
        &self,
        root: &Path,
        agent: &CustomAgentDefinition,
        role: Option<AgentRole>,
        member_settings: Option<&ConfigSettings>,
    ) -> Result<(), DiscussError> {
        let file = render_agent(&AgentSelectionView::from_custom(agent, role), member_settings)?;
        write_rendered_files(ANTIGRAVITY_PLUGIN_NAME, root, &[file])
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
                ANTIGRAVITY_PLUGIN_NAME,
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
        write_rendered_files(ANTIGRAVITY_PLUGIN_NAME, root, &files)
    }

    fn destroy_custom_skill(&self, root: &Path, skill: &CustomSkillDefinition) -> Result<(), DiscussError> {
        for file in &skill.bundle {
            let path = Path::new(SKILLS_DIRECTORY)
                .join(skill.id.normalized_destination())
                .join(&file.relative_path);
            remove_file(root, &path)?;
        }
        Ok(())
    }

    fn render_skill(&self, skill: &SkillDefinition) -> Result<Vec<RenderedFile>, DiscussError> {
        let mut files = Vec::new();
        for file in &skill.bundle {
            let relative_path = skill_path(skill, file.relative_path);
            let contents = render_skill_file(ANTIGRAVITY_PLUGIN_NAME, &relative_path, skill, file)?;
            files.push(RenderedFile {
                relative_path,
                contents,
            });
        }
        Ok(files)
    }

    fn destroy_skill(&self, root: &Path, skill: &SkillDefinition) -> Result<(), DiscussError> {
        for file in &skill.bundle {
            remove_file(root, &skill_path(skill, file.relative_path))?;
        }
        Ok(())
    }
}

fn validate_managed_config(document: &str) -> Result<(), DiscussError> {
    let value = json_object(ANTIGRAVITY_PLUGIN_NAME, document)?;
    let valid = value
        .get("mcpServers")
        .and_then(Value::as_object)
        .is_some_and(|servers| {
            servers.values().all(|server| {
                let Some(server) = server.as_object() else { return false };
                let command = server.get("command").is_some_and(Value::is_string);
                let url = server.get("serverUrl").is_some_and(Value::is_string);
                let args = server.get("args").is_none_or(|value| {
                    value
                        .as_array()
                        .is_some_and(|args| args.iter().all(Value::is_string))
                });
                let env = server.get("env").is_none_or(|value| {
                    value
                        .as_object()
                        .is_some_and(|env| env.values().all(Value::is_string))
                });
                (command || url) && args && env
            })
        });
    if !valid {
        return Err(DiscussError::ManagedConfigValidation {
            plugin: ANTIGRAVITY_PLUGIN_NAME.to_owned(),
            reason: "expected mcpServers entries with command or serverUrl and valid args/env".to_owned(),
        });
    }
    Ok(())
}

fn agent_path(agent_id: &AgentId) -> PathBuf {
    PathBuf::from(AGENTS_DIRECTORY).join(format!("{}.md", agent_id.normalized_destination()))
}

fn skill_path(skill: &SkillDefinition, relative_path: &str) -> PathBuf {
    Path::new(SKILLS_DIRECTORY)
        .join(skill.id.normalized_destination())
        .join(relative_path)
}

fn render_agent(
    agent: &AgentSelectionView<'_>,
    member_settings: Option<&ConfigSettings>,
) -> Result<RenderedFile, DiscussError> {
    let path = agent_path(agent.id);
    let yaml = yaml_serde::to_string(&AgentFrontmatter {
        name: agent.id.as_ref(),
        description: agent.description,
        settings: member_settings.cloned().unwrap_or_default(),
    })
    .map_err(|source| DiscussError::WorkspaceSerialize {
        plugin: ANTIGRAVITY_PLUGIN_NAME.to_string(),
        path: path.to_string_lossy().into_owned(),
        format: "yaml".to_string(),
        message: source.to_string(),
    })?;
    Ok(RenderedFile {
        relative_path: path,
        contents: format!("---\n{yaml}---\n\n{}", agent.body),
    })
}

fn remove_file(root: &Path, relative_path: &Path) -> Result<(), DiscussError> {
    let path = root.join(relative_path);
    match fs::remove_file(&path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(capture_write_error(&path, error)),
    }
}

fn default_brain_dir() -> Option<PathBuf> {
    Some(
        env::home_dir()?
            .join(".gemini")
            .join("antigravity-cli")
            .join("brain"),
    )
}

fn read_transcript_tail(path: &Path) -> Option<String> {
    let mut file = File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let offset = len.saturating_sub(TRANSCRIPT_TAIL_BYTES);
    if offset > 0 {
        file.seek(SeekFrom::Start(offset)).ok()?;
    }
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).ok()?;
    let text = String::from_utf8_lossy(&bytes);
    if offset > 0 {
        // Drop the leading partial line when starting mid-file.
        text.split_once('\n').map(|(_, rest)| rest.to_owned())
    } else {
        Some(text.into_owned())
    }
}

fn unquote_arg(value: &Value) -> Option<Cow<'_, str>> {
    let raw = value.as_str()?;
    if raw.len() >= 2 && raw.starts_with('"') && raw.ends_with('"') {
        serde_json::from_str::<String>(raw)
            .ok()
            .map(Cow::Owned)
            .or(Some(Cow::Borrowed(raw)))
    } else {
        Some(Cow::Borrowed(raw))
    }
}

fn matches_invoke_subagent(call: &Value, role: Option<&str>, type_name: &str, prompt: Option<&str>) -> bool {
    if call.get("name").and_then(Value::as_str) != Some("invoke_subagent") {
        return false;
    }
    let Some(args) = call.get("args") else {
        return false;
    };
    if args.get("TypeName").and_then(unquote_arg).as_deref() != Some(type_name) {
        return false;
    }
    if let Some(expected_role) = role
        && args.get("Role").and_then(unquote_arg).as_deref() != Some(expected_role)
    {
        return false;
    }
    if let Some(expected_prompt) = prompt
        && args.get("Prompt").and_then(unquote_arg).as_deref() != Some(expected_prompt)
    {
        return false;
    }
    true
}

fn extract_child_uuid(content: &str, parent_session_id: &str, excluded: &BTreeSet<String>) -> Option<String> {
    let valid_child = |candidate: &str| {
        candidate != parent_session_id && !excluded.contains(candidate) && Uuid::parse_str(candidate).is_ok()
    };
    let scan_uuids = |haystack: &str| -> Option<String> {
        let bytes = haystack.as_bytes();
        if bytes.len() < 36 {
            return None;
        }
        for start in 0..=bytes.len() - 36 {
            if bytes[start + 8] == b'-'
                && bytes[start + 13] == b'-'
                && bytes[start + 18] == b'-'
                && bytes[start + 23] == b'-'
                && let Some(slice) = haystack.get(start..start + 36)
                && valid_child(slice)
            {
                return Some(slice.to_owned());
            }
        }
        None
    };
    for marker in ["conversationId", "conversation_id"] {
        if let Some(pos) = content.find(marker)
            && let Some(uuid) = scan_uuids(&content[pos + marker.len()..])
        {
            return Some(uuid);
        }
    }
    scan_uuids(content)
}

fn lookup_child_session_in_transcript(
    path: &Path,
    parent_session_id: &str,
    role: Option<&str>,
    type_name: &str,
    prompt: Option<&str>,
    excluded: &BTreeSet<String>,
) -> Option<String> {
    let text = read_transcript_tail(path)?;
    let entries: Vec<Value> = text
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .collect();
    for (idx, entry) in entries.iter().enumerate().rev() {
        if entry.get("type").and_then(Value::as_str) != Some("PLANNER_RESPONSE") {
            continue;
        }
        let Some(tool_calls) = entry.get("tool_calls").and_then(Value::as_array) else {
            continue;
        };
        let Some(call_pos) = tool_calls
            .iter()
            .position(|call| matches_invoke_subagent(call, role, type_name, prompt))
        else {
            continue;
        };
        let results: Vec<&str> = entries[idx + 1..]
            .iter()
            .take_while(|step| step.get("type").and_then(Value::as_str) != Some("PLANNER_RESPONSE"))
            .filter(|step| {
                !matches!(
                    step.get("type").and_then(Value::as_str),
                    Some("SYSTEM_MESSAGE" | "USER_INPUT")
                )
            })
            .filter_map(|step| step.get("content").and_then(Value::as_str))
            .collect();
        if let Some(content) = results.get(call_pos)
            && let Some(child) = extract_child_uuid(content, parent_session_id, excluded)
        {
            return Some(child);
        }
        for content in results {
            if let Some(child) = extract_child_uuid(content, parent_session_id, excluded) {
                return Some(child);
            }
        }
    }
    None
}

fn capture_write_error(path: &Path, error: IoError) -> DiscussError {
    DiscussError::WorkspaceIo {
        plugin: ANTIGRAVITY_PLUGIN_NAME.to_string(),
        path: path.to_string_lossy().into_owned(),
        message: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::launch_types::SessionCliTool;
    use super::super::super::test_library;
    use super::*;
    use agent_client_protocol::v1::schema::{McpServerHttp, McpServerStdio};
    use tempfile::tempdir;

    #[test]
    fn invoke_subagent_identifies_the_delegation_without_claiming_child_completion() {
        use super::super::super::types::DiscussSubagentSurfaceState;

        let call = |status| -> ToolCall {
            serde_json::from_value(serde_json::json!({
                "toolCallId": "call-1", "title": "Run invoke_subagent", "kind": "other", "status": status,
                "rawInput": { "Role": "Workspace Reader", "TypeName": "research", "Prompt": "Read Cargo.toml" }
            }))
            .unwrap()
        };
        let mut state = PluginCaptureState::for_plugin(&PLUGIN);
        let Some(DiscussUtilityPayload::Subagent { subagent }) =
            PLUGIN.capture_tool_call(&call("in_progress"), &mut state)
        else {
            panic!("expected a subagent record");
        };
        assert_eq!(subagent.capture_id, "call-1");
        assert_eq!(subagent.agent_name, "Workspace Reader");
        assert_eq!(subagent.child_session_id, None);
        assert_eq!(subagent.surface_state, DiscussSubagentSurfaceState::Loading);
        assert!(
            PLUGIN
                .capture_tool_call(&call("completed"), &mut state)
                .is_none()
        );
    }

    #[test]
    fn invoke_subagent_resolves_child_session_from_transcript_jsonl() {
        let brain = tempdir().expect("temporary brain dir");
        let parent = "667fd69f-b70c-4628-998c-37858f0a9b73";
        let child_a = "45ec5281-4abc-4d44-b485-70b4a2a25d52";
        let child_b = "9d371c27-541f-4f4d-b155-077da6246ec1";
        let transcript = brain
            .path()
            .join(parent)
            .join(".system_generated")
            .join("logs")
            .join("transcript.jsonl");
        fs::create_dir_all(transcript.parent().unwrap()).unwrap();
        let write_lines = |lines: &[serde_json::Value]| {
            let body = lines
                .iter()
                .map(|line| serde_json::to_string(line).unwrap())
                .collect::<Vec<_>>()
                .join("\n");
            fs::write(&transcript, body).unwrap();
        };

        let planner_step = serde_json::json!({
            "step_index": 10,
            "source": "MODEL",
            "type": "PLANNER_RESPONSE",
            "status": "DONE",
            "tool_calls": [
                {
                    "name": "invoke_subagent",
                    "args": {
                        "Role": "\"ACP Delegate Test\"",
                        "TypeName": "\"research\"",
                        "Prompt": "\"Read Cargo.toml\""
                    }
                },
                {
                    "name": "invoke_subagent",
                    "args": {
                        "Role": "\"Second Worker\"",
                        "TypeName": "\"research\"",
                        "Prompt": "\"Check Makefile\""
                    }
                }
            ]
        });
        let result_a = serde_json::json!({
            "step_index": 11,
            "source": "MODEL",
            "type": "GENERIC",
            "status": "DONE",
            "content": format!("Subagent launched.\n{{\"conversationId\":\"{child_a}\"}}")
        });
        let result_b = serde_json::json!({
            "step_index": 12,
            "source": "MODEL",
            "type": "GENERIC",
            "status": "DONE",
            "content": format!("Subagent launched.\n{{\"conversationId\":\"{child_b}\"}}")
        });
        write_lines(&[planner_step.clone(), result_a.clone(), result_b.clone()]);

        let make_call = |id: &str, role: &str, prompt: &str, status: &str| -> ToolCall {
            serde_json::from_value(serde_json::json!({
                "toolCallId": id, "title": "Run invoke_subagent", "kind": "other", "status": status,
                "rawInput": { "Role": role, "TypeName": "research", "Prompt": prompt }
            }))
            .unwrap()
        };

        let mut state = PluginCaptureState::Antigravity(AntigravityCaptureState {
            acp_session_id: Some(parent.to_owned()),
            brain_dir: Some(brain.path().to_path_buf()),
            ..Default::default()
        });

        let first_started = PLUGIN.capture_tool_call(
            &make_call("call-a", "ACP Delegate Test", "Read Cargo.toml", "in_progress"),
            &mut state,
        );
        assert!(matches!(
            first_started,
            Some(DiscussUtilityPayload::Subagent { ref subagent }) if subagent.child_session_id.is_none()
        ));

        let Some(DiscussUtilityPayload::Subagent { subagent: resolved_a }) = PLUGIN.capture_tool_call(
            &make_call("call-a", "ACP Delegate Test", "Read Cargo.toml", "completed"),
            &mut state,
        ) else {
            panic!("expected call-a to resolve child_session_id from transcript.jsonl");
        };
        assert_eq!(resolved_a.capture_id, "call-a");
        assert_eq!(resolved_a.child_session_id.as_deref(), Some(child_a));
        assert!(state.take_pending_child_lookup().is_none());

        let Some(DiscussUtilityPayload::Subagent { subagent: resolved_b }) = PLUGIN.capture_tool_call(
            &make_call("call-b", "Second Worker", "Check Makefile", "completed"),
            &mut state,
        ) else {
            panic!("expected call-b to resolve its own child_session_id");
        };
        assert_eq!(resolved_b.capture_id, "call-b");
        assert_eq!(resolved_b.child_session_id.as_deref(), Some(child_b));
    }

    #[test]
    fn invoke_subagent_queues_deferred_lookup_when_transcript_flushes_late() {
        let brain = tempdir().expect("temporary brain dir");
        let parent = "667fd69f-b70c-4628-998c-37858f0a9b73";
        let child = "45ec5281-4abc-4d44-b485-70b4a2a25d52";
        let transcript = brain
            .path()
            .join(parent)
            .join(".system_generated")
            .join("logs")
            .join("transcript.jsonl");

        let call: ToolCall = serde_json::from_value(serde_json::json!({
            "toolCallId": "call-late", "title": "Run invoke_subagent", "kind": "other", "status": "completed",
            "rawInput": { "Role": "Late Reader", "TypeName": "research", "Prompt": "Read README" }
        }))
        .unwrap();

        let mut state = PluginCaptureState::Antigravity(AntigravityCaptureState {
            acp_session_id: Some(parent.to_owned()),
            brain_dir: Some(brain.path().to_path_buf()),
            ..Default::default()
        });

        let Some(DiscussUtilityPayload::Subagent { subagent }) = PLUGIN.capture_tool_call(&call, &mut state) else {
            panic!("expected initial subagent record");
        };
        assert_eq!(subagent.child_session_id, None);
        let lookup = state
            .take_pending_child_lookup()
            .expect("expected deferred lookup when transcript has not flushed yet");
        assert!(lookup.resolve().is_none());

        fs::create_dir_all(transcript.parent().unwrap()).unwrap();
        let body = [
            serde_json::json!({
                "type": "PLANNER_RESPONSE",
                "tool_calls": [{
                    "name": "invoke_subagent",
                    "args": { "Role": "\"Late Reader\"", "TypeName": "\"research\"", "Prompt": "\"Read README\"" }
                }]
            }),
            serde_json::json!({
                "type": "GENERIC",
                "content": format!("conversationId: {child}")
            }),
        ]
        .iter()
        .map(|line| serde_json::to_string(line).unwrap())
        .collect::<Vec<_>>()
        .join("\n");
        fs::write(&transcript, body).unwrap();

        let Some(DiscussUtilityPayload::Subagent { subagent }) = lookup.resolve() else {
            panic!("expected deferred lookup to resolve after flush");
        };
        assert_eq!(subagent.capture_id, "call-late");
        assert_eq!(subagent.child_session_id.as_deref(), Some(child));
    }

    #[test]
    fn forwarded_child_step_binds_the_child_session_to_its_delegation() {
        let call = |id: &str, title: &str| -> ToolCall {
            serde_json::from_value(serde_json::json!({
                "toolCallId": id, "title": title, "kind": "other", "status": "in_progress",
                "rawInput": { "Role": "Reader", "TypeName": "research", "Prompt": "Read Cargo.toml" }
            }))
            .unwrap()
        };
        let first = "9914883d-9fc4-4def-b22d-5c4fd1a532af";
        let second = "62655262-532b-455d-902e-dd0b48a5e528";
        let step = |child: &str| call(&[child, ":call-9"].concat(), "echo probe");
        let mut state = PluginCaptureState::for_plugin(&PLUGIN);
        PLUGIN.capture_tool_call(&call("call-1", "Run invoke_subagent"), &mut state);
        let Some(DiscussUtilityPayload::Subagent { subagent }) = PLUGIN.capture_tool_call(&step(first), &mut state)
        else {
            panic!("expected the delegation to gain its child session");
        };
        assert_eq!(subagent.capture_id, "call-1");
        assert_eq!(subagent.child_session_id.as_deref(), Some(first));
        assert!(PLUGIN.capture_tool_call(&step(first), &mut state).is_none());

        PLUGIN.capture_tool_call(&call("call-2", "Run invoke_subagent"), &mut state);
        PLUGIN.capture_tool_call(&call("call-3", "Run invoke_subagent"), &mut state);
        let Some(DiscussUtilityPayload::Subagent { subagent }) = PLUGIN.capture_tool_call(&step(second), &mut state)
        else {
            panic!("expected an ambiguous child to be tracked on its own");
        };
        assert_eq!(subagent.capture_id, second);
        assert_eq!(subagent.child_session_id.as_deref(), Some(second));
    }

    #[test]
    fn native_policy_is_rendered() {
        use super::super::super::policy::{PolicyEntry, PolicyLevel};
        let library = test_library::library();
        let agent = library.agents_for().next().unwrap();
        let policy = AgentPolicyEmission {
            agent_id: agent.id.to_string(),
            entries: vec![PolicyEntry {
                set_id: "s".into(),
                set_name: "s".into(),
                revision: 1,
                level: PolicyLevel::AgentGlobal,
                project_id: None,
                payload: serde_json::json!({"tools":["read_file"],"commandExecutionPolicy":"sandbox"}),
            }],
        };
        let file = PLUGIN
            .render_agent_with_policy(library, &agent.id, None, Some(&policy))
            .unwrap()
            .remove(0);
        assert!(file.contents.contains("tools:"));
        assert!(file.contents.contains("commandExecutionPolicy: sandbox"));
        assert!(
            PLUGIN
                .agent_target_path(Path::new("/project"), &agent.id)
                .unwrap()
                .starts_with("/project/.agents/agents")
        );
        assert_eq!(
            PLUGIN.policy_capabilities().payload_schema["additionalProperties"],
            false
        );
    }

    #[test]
    fn http_mcp_requires_per_session_process() {
        let provider = McpServer::Stdio(McpServerStdio::new("provider", "agy"));
        let mut config = SessionLaunchConfig::default();
        config
            .mcp_servers
            .push(McpServer::Stdio(McpServerStdio::new("local", "server")));
        assert_eq!(
            PLUGIN
                .configured_launch_server(&provider, Path::new("."), &config)
                .unwrap(),
            provider
        );
        config
            .mcp_servers
            .push(McpServer::Http(McpServerHttp::new("remote", "https://example.test")));
        let McpServer::Stdio(launch) = PLUGIN
            .configured_launch_server(&provider, Path::new("."), &config)
            .unwrap()
        else {
            panic!("expected stdio")
        };
        assert_eq!(
            launch
                .args
                .iter()
                .filter(|arg| *arg == "--process-per-session")
                .count(),
            1
        );
        let repeated = PLUGIN
            .configured_launch_server(&McpServer::Stdio(launch), Path::new("."), &config)
            .unwrap();
        let McpServer::Stdio(repeated) = repeated else {
            panic!("expected stdio")
        };
        assert_eq!(
            repeated
                .args
                .iter()
                .filter(|arg| *arg == "--process-per-session")
                .count(),
            1
        );
    }

    #[test]
    fn rules_and_plugin_references_pass_through_without_mcp() {
        let provider = McpServer::Stdio(McpServerStdio::new("provider", "agy"));
        let config = SessionLaunchConfig {
            plugin_references: vec!["plugin".into()],
            ..Default::default()
        };
        assert_eq!(
            PLUGIN
                .configured_launch_server(&provider, Path::new("."), &config)
                .unwrap(),
            provider
        );
    }

    #[test]
    fn cli_tools_return_typed_errors() {
        let provider = McpServer::Stdio(McpServerStdio::new("provider", "agy"));
        let mut config = SessionLaunchConfig {
            cli_tools: vec![SessionCliTool {
                command: "tool".into(),
                login: SessionCliLogin::None,
            }],
            ..Default::default()
        };
        assert!(matches!(
            PLUGIN.configured_launch_server(&provider, Path::new("."), &config),
            Err(DiscussError::SessionCliToolUnsupported)
        ));
        config.cli_tools[0].login = SessionCliLogin::Required;
        assert!(matches!(
            PLUGIN.configured_launch_server(&provider, Path::new("."), &config),
            Err(DiscussError::SessionCliLoginUnsupported)
        ));
    }

    #[test]
    fn renders_portable_agent_and_skill_layout() {
        let library = test_library::library();
        let agent = library.agents_for().next().expect("agent");
        let files = PLUGIN
            .render_agent(library, &agent.id, None)
            .expect("agent rendering");
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].relative_path, agent_path(&agent.id));
        assert!(files[0].contents.starts_with("---\n"));
        assert!(files[0].contents.ends_with(agent.body));
        let skill = library.skills_for().next().expect("skill");
        let files = PLUGIN.render_skill(skill).expect("skill rendering");
        assert_eq!(files.len(), skill.bundle.len());
        for (rendered, source) in files.iter().zip(&skill.bundle) {
            assert_eq!(rendered.relative_path, skill_path(skill, source.relative_path));
            assert_eq!(
                rendered.contents,
                render_skill_file(ANTIGRAVITY_PLUGIN_NAME, &rendered.relative_path, skill, source).unwrap()
            );
        }
        assert_eq!(PLUGIN.workspace_label(), "antigravity-acp");
    }

    #[test]
    fn install_is_idempotent_and_destroy_is_absent_noop() {
        let library = test_library::library();
        let directory = tempdir().expect("temporary workspace");
        let mut agents = test_library::library().agents_for();
        let agent = agents.next().expect("target agent");
        let peer = agents.next().expect("peer agent");
        let target_path = directory.path().join(agent_path(&agent.id));
        let peer_path = directory.path().join(agent_path(&peer.id));
        fs::create_dir_all(peer_path.parent().expect("peer parent")).expect("agent directory");
        fs::write(&peer_path, "peer agent").expect("peer file");

        PLUGIN
            .install_team_member(library, directory.path(), &agent.id, None)
            .expect("install succeeds");
        let first = fs::read_to_string(&target_path).expect("agent file exists");
        assert!(first.starts_with("---\n"));
        assert!(first.contains(&format!("name: {}\n", agent.id.as_ref())));
        assert!(first.contains(&format!("description: {}\n", agent.description)));
        assert!(first.ends_with(agent.body));

        fs::write(&target_path, "stale target").expect("stale target");
        PLUGIN
            .install_team_member(library, directory.path(), &agent.id, None)
            .expect("repeat install succeeds");
        assert_eq!(fs::read_to_string(&target_path).expect("agent file exists"), first);

        PLUGIN
            .destroy_agent(directory.path(), &agent.id)
            .expect("destroy succeeds");
        assert!(!target_path.exists());
        assert_eq!(fs::read_to_string(&peer_path).expect("peer remains"), "peer agent");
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
            .expect("team with follower");
        let follower = team.followers.first().expect("team follower");
        let settings = BTreeMap::from([(
            team.leader.clone(),
            ConfigSettings::from([(String::from("model"), String::from("pro"))]),
        )]);

        PLUGIN
            .install_team_with_member_overrides(library, directory.path(), team, &settings)
            .expect("team installs");

        let leader = fs::read_to_string(directory.path().join(agent_path(&team.leader))).expect("leader file");
        let follower = fs::read_to_string(directory.path().join(agent_path(follower))).expect("follower file");
        assert!(leader.contains("model: pro\n"));
        assert!(!follower.contains("model:"));
    }

    #[test]
    fn primary_agent_is_selected_with_the_agent_launch_flag() {
        let agent = test_library::library().agents_for().next().expect("agent");
        assert_eq!(
            PLUGIN.primary_agent_selection(&AgentSelectionView::from_builtin(agent)),
            PrimaryAgentSelection::LaunchArguments(vec!["--agent".to_string(), agent.id.to_string()])
        );
    }
}
