//! ACP session execution for interactive chats.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    fmt::Debug,
    future::Future,
    path::{Path, PathBuf},
    sync::{Arc, Mutex as SyncMutex},
    time::Duration,
};

use agent_client_protocol::v1::schema::{
    AgentCapabilities, ArchiveSessionRequest, AudioContent, AuthCapabilities, AuthMethod, AuthStatusRequest,
    CancelNotification, ClientCapabilities, ClientSessionCapabilities, CloseSessionRequest, ContentBlock,
    CreateElicitationRequest, CreateElicitationResponse, DeleteSessionRequest, ElicitationAction,
    ElicitationCapabilities, ElicitationFormCapabilities, ElicitationScope, ImageContent, InitializeRequest,
    LoadSessionRequest, McpServer, Meta, NewSessionRequest, NewSessionResponse, PromptRequest,
    RequestPermissionRequest, RequestPermissionResponse, ResourceLink, SessionConfigOptionValue, SessionId,
    SessionInfo, SessionOptionsRequest, SetSessionConfigOptionRequest, SetSessionModeRequest, SubagentCapabilities,
    SystemPrompt, TextContent, TokenUsageCapabilities, UnarchiveSessionRequest,
};
// The protocol version is crate-level; v1::schema does not re-export it.
use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::{ConnectionTo, SessionMessage};
use agent_client_protocol::{
    AcpAgent, Agent, ConnectionTo as RawConnectionTo, Dispatch, DynamicHandlerGuard, Error as AcpError,
    HandleDispatchFrom, Handled, Responder, UntypedMessage, V1,
};
use chrono::{Duration as ChronoDuration, Utc};
use serde::Deserialize;
use serde_json::{Map, Value, from_value, to_value};
use tokio::{
    fs::create_dir_all,
    select,
    sync::{Mutex, broadcast, mpsc, oneshot},
    task::{JoinHandle, spawn},
    time::timeout,
};
use uuid::Uuid;

use super::agent_nodes::AgentNodeTerminalResult;
use super::types::{DiscussAudioAttachment, DiscussImageAttachment, DiscussResourceLink, DiscussSessionModes};
use aves::auth::messages::{IssueJwtInput, RevokeJtiInput};
use aves::auth::{AuthCapability, AuthSudoService, Jwt};
use aves::bus::{BusMcpEndpoint, BusRpcContext, BusSudoService};
use aves::runtime::ServiceReader;

use super::agents::{AssistantTurnBuffer, FlushPayload};
use super::boot::DiscussMcpDomain;
use super::config::{ConfigPreferenceReconciler, primary_agent_option_selection};
use super::database::should_persist_assistant_turn;
use super::error::DiscussError;
use super::launch_types::{LaunchLimitation, SessionLaunchConfig};
use super::library::{AgentSelectionView, ResolvedAgent};
use super::mcp_direct::MCP_MESSAGE_METHOD;
use super::messages::DiscussResponse;
use super::plugins::PrimaryAgentSelection;
use super::plugins::{self, ConfigSettings};
use super::pricing::PriceIndex;
use super::storage::DiscussPersistence;
use super::supervisor::{
    CallbackEvent, CallbackRouteRegistry, CallbackRouteTarget, CallbackRouter, ElicitationCorrelationId,
    ElicitationResponder, SharedMcpRegistrations,
};
use super::types::{
    AcpAgentMessagePayload, AcpDispatchPayload, DiscussAuthAccount, DiscussAuthState, DiscussConfigOption,
    DiscussMcpStatus, DiscussSessionId, DiscussStreamEvent, DiscussTerminalAuthMethod, ElicitationRequestId,
    PendingElicitation, PendingPermission, PermissionRequestId, ProviderSessionInfo, WorkerCommand,
    auth_status_from_response,
};
use super::worker::{run_connected_session, run_isolated};

pub(super) const SESSION_WORKER_JWT_EXPIRATION: ChronoDuration = ChronoDuration::days(30);
const REQUEST_PERMISSION_METHOD: &str = "session/request_permission";

pub(super) struct IssuedWorkerToken {
    pub(super) token: Jwt,
    pub(super) jti: Uuid,
}

#[derive(Default)]
pub(super) struct AgentNodeTerminalState {
    pub(super) limit_error: Option<DiscussError>,
}

impl AgentNodeTerminalState {
    pub(super) fn record_limit_breach(
        &mut self,
        session_id: &str,
        limit: &'static str,
        actual: u64,
        maximum: u64,
    ) -> Result<Option<CancelNotification>, AcpError> {
        if self.limit_error.is_some() {
            return Ok(None);
        }
        self.limit_error = Some(DiscussError::AgentNodeLimitReached {
            limit: limit.to_string(),
            actual,
            maximum,
        });
        Ok(Some(CancelNotification::new(session_id.to_string())))
    }

    pub(super) fn finish(&mut self, output: Value) -> AgentNodeTerminalResult {
        self.limit_error
            .take()
            .map_or(AgentNodeTerminalResult::Succeeded { output }, |error| {
                AgentNodeTerminalResult::Failed { error }
            })
    }
}

/// Identity of one worker launch, independent of its authorization token.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct WorkerLaunchId(Uuid);

impl WorkerLaunchId {
    pub(super) fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

pub(super) struct WorkerSessionParams {
    pub(super) launch_id: WorkerLaunchId,
    pub(super) active_agent: tokio::sync::watch::Sender<Option<String>>,
    pub(super) launch_config: Option<SessionLaunchConfig>,
    pub(super) launch_meta: Option<Meta>,
    pub(super) launch_limitations: Vec<LaunchLimitation>,
    pub(super) stream_tx: mpsc::Sender<DiscussStreamEvent>,
    pub(super) discuss_session_id: DiscussSessionId,
    pub(super) auth_launch_server: McpServer,
    pub(super) session_name: String,
    pub(super) provider_title: Option<String>,
    pub(super) agent_name: String,
    pub(super) primary_agent: Option<ResolvedAgent>,
    pub(super) reconnect_acp_session_id: Option<SessionId>,
    pub(super) persisted_config_options: Vec<DiscussConfigOption>,
    pub(super) session_settings: ConfigSettings,
    pub(super) restored_persisted_transcript: bool,
    pub(super) next_turn_position: i64,
    pub(super) next_usage_ordinal: i64,
    pub(super) price_index: PriceIndex,
    pub(super) agents_workspace: PathBuf,
    pub(super) application_mcp_enabled: bool,
    pub(super) bus_service: ServiceReader<dyn BusSudoService>,
    pub(super) flow_mcp_endpoints: Option<Vec<BusMcpEndpoint>>,
    pub(super) worker_jwt: Jwt,
    pub(super) root_context: BusRpcContext,
    pub(super) mcp_domains: fn() -> Result<Vec<DiscussMcpDomain>, DiscussError>,
    pub(super) broadcast_tx: mpsc::Sender<DiscussResponse>,
    pub(super) persistence: DiscussPersistence,
    pub(super) worker_command_rx: mpsc::Receiver<WorkerCommand>,
    pub(super) capabilities_update_tx: mpsc::Sender<(DiscussSessionId, SessionCapabilitiesCache)>,
    pub(super) activity_update_tx: mpsc::Sender<(DiscussSessionId, bool)>,
    pub(super) worker_ready_tx: mpsc::Sender<WorkerReady>,
    pub(super) agent_defaults: ConfigSettings,
    pub(super) pending_permission_tx: mpsc::Sender<PendingPermissionRegistration>,
    pub(super) pending_permission_cancel_tx: mpsc::Sender<PendingPermissionCancel>,
    pub(super) pending_elicitation_tx: mpsc::Sender<PendingElicitationRegistration>,
    pub(super) pending_elicitation_cancel_tx: mpsc::Sender<PendingElicitationCancel>,
    pub(super) announce_desktop_association: bool,
    pub(super) callback_router: Arc<Mutex<CallbackRouter>>,
    pub(super) callback_routes: Option<Arc<Mutex<CallbackRouteRegistry>>>,
    pub(super) shared_connection: Option<ConnectionTo<Agent>>,
    pub(super) agent_capabilities: Option<AgentCapabilities>,
    pub(super) shared_mcp_capabilities: Option<(bool, bool)>,
    /// Whether the Provider advertises `sessionCapabilities.systemPrompt`.
    pub(super) system_prompt_supported: bool,
    pub(super) title_supported: bool,
    pub(super) shared_mcp_registrations: Option<SharedMcpRegistrations>,
}

pub(super) struct WorkerReady {
    pub(super) launch_id: WorkerLaunchId,
    pub(super) audio_input: bool,
    pub(super) discuss_session_id: DiscussSessionId,
    pub(super) acp_session_id: SessionId,
    pub(super) announce_desktop_association: bool,
    pub(super) supports_config_updates: bool,
}

pub(super) struct PendingPermissionRegistration {
    pub(super) discuss_session_id: DiscussSessionId,
    pub(super) permission_request_id: PermissionRequestId,
    pub(super) pending: PendingPermission,
    pub(super) registration_ack: oneshot::Sender<Result<(), DiscussError>>,
}

pub(super) struct PendingPermissionCancel {
    pub(super) discuss_session_id: DiscussSessionId,
    pub(super) permission_request_id: PermissionRequestId,
    pub(super) cancellation_ack: oneshot::Sender<()>,
}

pub(super) struct PendingElicitationRegistration {
    pub(super) discuss_session_id: DiscussSessionId,
    pub(super) elicitation_request_id: ElicitationRequestId,
    pub(super) pending: PendingElicitation,
    pub(super) registration_ack: oneshot::Sender<Result<(), DiscussError>>,
}

pub(super) struct PendingElicitationCancel {
    pub(super) discuss_session_id: DiscussSessionId,
    pub(super) elicitation_request_id: Option<ElicitationRequestId>,
    pub(super) cancellation_ack: oneshot::Sender<()>,
}

#[derive(Default)]
pub struct SessionAnchorMetadata<'a> {
    pub is_task_session: bool,
    pub team_leader_id: Option<&'a str>,
    pub agent_name: Option<&'a str>,
    pub session_name: Option<&'a str>,
    pub acp_session_id: Option<&'a str>,
    pub display_title: Option<&'a str>,
    pub last_user_prompt: Option<&'a str>,
    pub latest_todo_snapshot_json: Option<&'a str>,
    pub latest_config_options_json: Option<&'a str>,
    pub config_settings_json: Option<&'a str>,
    pub available_commands_json: Option<&'a str>,
    pub clear: SessionAnchorClear,
}

#[derive(Default, Clone, Copy)]
pub struct SessionAnchorClear {
    pub display_title: bool,
    pub latest_config_options_json: bool,
    pub available_commands_json: bool,
}

pub(super) struct AttachedInspectorReaders(pub(super) HashMap<DiscussSessionId, JoinHandle<()>>);

pub(super) fn load_session_request(
    session_id: SessionId,
    agents_workspace: PathBuf,
    mcp_servers: &[McpServer],
) -> LoadSessionRequest {
    let request = LoadSessionRequest::new(session_id, agents_workspace);
    if mcp_servers.is_empty() {
        request
    } else {
        request.mcp_servers(mcp_servers.to_vec())
    }
}

pub(super) async fn reply_unless_closed<T>(mut reply: oneshot::Sender<T>, request: impl Future<Output = T>) -> bool {
    select! {
        result = request => { let _ = reply.send(result); true }
        _ = reply.closed() => false,
    }
}

pub(super) async fn issue_worker_jwt(
    auth_service: Option<&ServiceReader<dyn AuthSudoService>>,
    discuss_session_id: DiscussSessionId,
    exp: ChronoDuration,
) -> Result<IssuedWorkerToken, DiscussError> {
    let service = auth_service
        .and_then(ServiceReader::get)
        .ok_or(DiscussError::WorkerTokenServiceUnavailable)?;
    let output = service
        .issue_jwt(IssueJwtInput {
            sub: worker_subject(discuss_session_id),
            cap: vec![AuthCapability::AllBus],
            exp: (Utc::now() + exp).to_rfc3339(),
        })
        .await
        .map_err(DiscussError::from)?;
    Ok(IssuedWorkerToken {
        token: output.token,
        jti: output.jti,
    })
}

pub(super) fn worker_subject(discuss_session_id: DiscussSessionId) -> String {
    let mut subject = String::from("discuss-session:");
    subject.push_str(&discuss_session_id.to_string());
    subject
}

pub(super) fn provider_sessions_from_schema(sessions: Vec<SessionInfo>) -> Vec<ProviderSessionInfo> {
    sessions
        .into_iter()
        .map(|session| ProviderSessionInfo {
            session_id: session.session_id,
            updated_at: session.updated_at,
            config_options: None,
        })
        .collect()
}

fn explicit_elicitation_session_id(request: &CreateElicitationRequest) -> Option<SessionId> {
    match request.scope() {
        ElicitationScope::Session(scope) => Some(scope.session_id.clone()),
        ElicitationScope::Request(_) => None,
        _ => None,
    }
}

fn elicitation_correlation_id(request: &CreateElicitationRequest) -> Option<ElicitationCorrelationId> {
    to_value(request)
        .ok()?
        .get("elicitationId")
        .and_then(Value::as_str)
        .map(ElicitationCorrelationId::new)
}

/// Revoke a delegated worker token without changing the worker's business outcome.
pub(super) async fn revoke_worker_jti(
    auth_service: Option<&ServiceReader<dyn AuthSudoService>>,
    jti: Option<Uuid>,
    worker_kind: &'static str,
) {
    let Some(jti) = jti else {
        return;
    };
    let Some(service) = auth_service.and_then(ServiceReader::get) else {
        tracing::warn!(target: "application_acp", %jti, worker_kind, "could not revoke delegated worker token because Auth is unavailable");
        return;
    };
    if let Err(error) = service.revoke_jti(RevokeJtiInput { jti }).await {
        tracing::warn!(target: "application_acp", ?error, %jti, worker_kind, "delegated worker token revocation failed; token expiry remains the fallback");
    }
}

/// Routes Provider callbacks to the session worker that owns their ACP session.
pub(super) struct SessionCallbackRouter {
    routes: Arc<Mutex<CallbackRouteRegistry>>,
}

impl SessionCallbackRouter {
    pub(super) fn new(routes: Arc<Mutex<CallbackRouteRegistry>>) -> Self {
        Self { routes }
    }

    async fn target_for_session(&self, session_id: &SessionId) -> Option<CallbackRouteTarget> {
        self.routes
            .lock()
            .await
            .callback_router
            .lock()
            .await
            .session_target(session_id)
            .cloned()
    }

    /// Returns the undelivered event, boxed, when the target has no live queue.
    async fn forward(&self, target: CallbackRouteTarget, event: CallbackEvent) -> Result<(), Box<CallbackEvent>> {
        let queue = self.routes.lock().await.queue_for(&target);
        let Some(queue) = queue else {
            return Err(Box::new(event));
        };
        queue
            .send(event)
            .await
            .map_err(|send_error| Box::new(send_error.0))
    }

    async fn fail_closed(event: CallbackEvent) -> Result<(), AcpError> {
        match event {
            CallbackEvent::Permission { responder, .. } => {
                responder.respond_with_internal_error("callback target is unavailable")?;
            }
            CallbackEvent::Elicitation { responder, .. } => {
                responder.respond(CreateElicitationResponse::new(ElicitationAction::Cancel))?;
            }
            CallbackEvent::ElicitationComplete => {}
        }
        Ok(())
    }

    async fn route_permission(
        &self,
        request: RequestPermissionRequest,
        target: CallbackRouteTarget,
        responder: Responder<RequestPermissionResponse>,
    ) -> Result<(), AcpError> {
        let event = CallbackEvent::Permission {
            request,
            responder,
            target: target.clone(),
        };
        if let Err(event) = self.forward(target, event).await {
            Self::fail_closed(*event).await?;
        }
        Ok(())
    }

    async fn route_elicitation(
        &self,
        request: CreateElicitationRequest,
        raw_request: UntypedMessage,
        session_id: SessionId,
        target: CallbackRouteTarget,
        responder: Responder<Value>,
    ) -> Result<Handled<Dispatch>, AcpError> {
        let correlation_id = elicitation_correlation_id(&request);
        if let Some(correlation_id) = &correlation_id
            && !self
                .routes
                .lock()
                .await
                .callback_router
                .lock()
                .await
                .register_elicitation(correlation_id.clone(), target.clone())
        {
            return Ok(Handled::No {
                message: Dispatch::Request(raw_request, responder),
                retry: false,
            });
        }
        let event = CallbackEvent::Elicitation {
            request,
            acp_session_id: session_id,
            responder: ElicitationResponder::Standard(responder.cast()),
            target: target.clone(),
        };
        if let Err(event) = self.forward(target, event).await {
            if let Some(correlation_id) = &correlation_id {
                self.routes
                    .lock()
                    .await
                    .callback_router
                    .lock()
                    .await
                    .take_elicitation(correlation_id);
            }
            Self::fail_closed(*event).await?;
        }
        Ok(Handled::Yes)
    }

    async fn route_elicitation_complete(&self, notification: UntypedMessage) -> Result<Handled<Dispatch>, AcpError> {
        let Some(correlation_id) = notification
            .params()
            .get("elicitationId")
            .and_then(Value::as_str)
            .map(ElicitationCorrelationId::new)
        else {
            return Ok(Handled::No {
                message: Dispatch::Notification(notification),
                retry: false,
            });
        };
        let Some(target) = self
            .routes
            .lock()
            .await
            .callback_router
            .lock()
            .await
            .elicitation_target(&correlation_id)
        else {
            return Ok(Handled::No {
                message: Dispatch::Notification(notification),
                retry: false,
            });
        };
        let _ = self
            .forward(target, CallbackEvent::ElicitationComplete)
            .await;
        self.routes
            .lock()
            .await
            .callback_router
            .lock()
            .await
            .take_elicitation(&correlation_id);
        Ok(Handled::Yes)
    }
}

impl HandleDispatchFrom<Agent> for SessionCallbackRouter {
    async fn handle_dispatch_from(
        &mut self,
        message: Dispatch,
        _cx: RawConnectionTo<Agent>,
    ) -> Result<Handled<Dispatch>, AcpError> {
        match message {
            Dispatch::Request(request, responder) if request.method() == REQUEST_PERMISSION_METHOD => {
                match from_value::<RequestPermissionRequest>(request.params().clone()) {
                    Ok(permission) => {
                        if let Some(target) = self.target_for_session(&permission.session_id).await {
                            self.route_permission(permission, target, responder.cast::<RequestPermissionResponse>())
                                .await?;
                        } else {
                            responder.respond_with_internal_error("callback target is unavailable")?;
                        }
                    }
                    Err(_) => responder.respond_with_internal_error("invalid permission request")?,
                }
                Ok(Handled::Yes)
            }
            Dispatch::Request(request, responder) if request.method() == plugins::ASK_USER_QUESTION => {
                let responder = ElicitationResponder::Extension(responder, plugins::question_reply);
                if let Some(form) = plugins::question_form(request.params())
                    && let Some(session_id) = explicit_elicitation_session_id(&form)
                    && let Some(target) = self.target_for_session(&session_id).await
                {
                    let event = CallbackEvent::Elicitation {
                        request: form,
                        acp_session_id: session_id,
                        responder,
                        target: target.clone(),
                    };
                    if let Err(event) = self.forward(target, event).await {
                        Self::fail_closed(*event).await?;
                    }
                } else {
                    responder.respond(CreateElicitationResponse::new(ElicitationAction::Cancel))?;
                }
                Ok(Handled::Yes)
            }
            Dispatch::Request(request, responder) => {
                let raw_request = request.clone();
                if let Ok(elicitation) = from_value::<CreateElicitationRequest>(request.params().clone())
                    && let Some(session_id) = explicit_elicitation_session_id(&elicitation)
                    && let Some(target) = self.target_for_session(&session_id).await
                {
                    return self
                        .route_elicitation(elicitation, raw_request.clone(), session_id, target, responder)
                        .await;
                }
                Ok(Handled::No {
                    message: Dispatch::Request(raw_request, responder),
                    retry: false,
                })
            }
            Dispatch::Notification(notification) if notification.method() == "elicitation/complete" => {
                self.route_elicitation_complete(notification).await
            }
            message => Ok(Handled::No { message, retry: false }),
        }
    }

    fn describe_chain(&self) -> impl Debug {
        "SessionCallbackRouter"
    }
}

pub(super) async fn spawn_inspector_reader_reap(reader: JoinHandle<()>) {
    reader.abort();
    let _ = timeout(Duration::from_secs(1), reader).await;
}

impl Drop for AttachedInspectorReaders {
    fn drop(&mut self) {
        for (_, reader) in self.0.drain() {
            spawn(spawn_inspector_reader_reap(reader));
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TerminalAuthExtension {
    command: PathBuf,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    env: BTreeMap<String, String>,
    #[serde(default)]
    label: Option<String>,
}

pub fn initialize_request() -> InitializeRequest {
    let mut meta = Map::new();
    meta.insert("terminal-auth".to_string(), Value::Bool(true));
    // OpenCode's own subagent lifecycle channel (`opencode/session/child_update`); it does not
    // implement the ACP subagents capability declared below.
    meta.insert("opencode/child-session-updates".to_string(), Value::Bool(true));
    let capabilities = ClientCapabilities::new()
        .auth(AuthCapabilities::new().terminal(true))
        .elicitation(ElicitationCapabilities::new().form(ElicitationFormCapabilities::new()))
        .session(ClientSessionCapabilities::new().token_usage(TokenUsageCapabilities::new()))
        .subagents(SubagentCapabilities::new())
        .meta(meta);
    InitializeRequest::new(ProtocolVersion::V1).client_capabilities(capabilities)
}

pub fn terminal_auth_methods(methods: &[AuthMethod], launch_server: &McpServer) -> Vec<DiscussTerminalAuthMethod> {
    methods
        .iter()
        .filter_map(|method| {
            let AuthMethod::Terminal(terminal) = method else {
                return None;
            };
            let extension = terminal
                .meta
                .as_ref()
                .and_then(|meta| meta.get("terminal-auth"))
                .and_then(|value| from_value::<TerminalAuthExtension>(value.clone()).ok())
                .filter(|extension| !extension.command.as_os_str().is_empty());
            let (command, args, mut env, label) = if let Some(extension) = extension {
                (
                    extension.command,
                    extension.args,
                    extension.env,
                    extension.label.unwrap_or_else(|| terminal.name.clone()),
                )
            } else {
                let McpServer::Stdio(server) = launch_server else {
                    return None;
                };
                let mut args = server.args.clone();
                args.extend(terminal.args.clone());
                let env = server
                    .env
                    .iter()
                    .map(|variable| (variable.name.clone(), variable.value.clone()))
                    .collect();
                (server.command.clone(), args, env, terminal.name.clone())
            };
            env.extend(terminal.env.clone());
            Some(DiscussTerminalAuthMethod {
                id: terminal.id.to_string(),
                name: terminal.name.clone(),
                description: terminal.description.clone(),
                label,
                command,
                args,
                env,
            })
        })
        .collect()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum McpTransportSelection {
    None,
    NativeAcp,
    Http,
}

pub fn select_mcp_transport(enabled: bool, native_acp: bool, http: bool) -> McpTransportSelection {
    if !enabled {
        McpTransportSelection::None
    } else if native_acp {
        McpTransportSelection::NativeAcp
    } else if http {
        McpTransportSelection::Http
    } else {
        McpTransportSelection::None
    }
}

pub fn mcp_status_for_transport(
    enabled: bool,
    transport: McpTransportSelection,
    provisioned: bool,
) -> DiscussMcpStatus {
    if !enabled {
        DiscussMcpStatus::Off
    } else if !provisioned {
        DiscussMcpStatus::Broken
    } else {
        match transport {
            McpTransportSelection::NativeAcp => DiscussMcpStatus::Acp,
            McpTransportSelection::Http => DiscussMcpStatus::Fallback,
            McpTransportSelection::None => DiscussMcpStatus::Broken,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct SessionCapabilitiesCache {
    pub(super) list: bool,
    pub(super) load: bool,
    pub(super) set_config_option: bool,
}

impl SessionCapabilitiesCache {
    pub(super) fn from_agent_capabilities(plugin: &dyn plugins::DiscussAgentPlugin, caps: &AgentCapabilities) -> Self {
        Self {
            list: plugin.supports_session_list(caps.session_capabilities.list.is_some()),
            load: caps.load_session,
            set_config_option: false,
        }
    }
}

pub(super) struct SessionWorkerFailure {
    /// Boxed so the worker's `Err` variant stays small.
    pub(super) error: Box<DiscussError>,
    pub(super) terminal_auth_methods: Vec<DiscussTerminalAuthMethod>,
}

pub async fn run(agent: AcpAgent, params: WorkerSessionParams) -> Result<(), SessionWorkerFailure> {
    match params.shared_connection.clone() {
        Some(connection) => run_connected_session(params, connection)
            .await
            .map_err(|error| SessionWorkerFailure {
                error: Box::new(DiscussError::from(error)),
                terminal_auth_methods: Vec::new(),
            }),
        None => run_isolated(agent, params).await,
    }
}

pub(super) async fn ensure_agents_workspace_dir(path: &Path) {
    if let Err(error) = create_dir_all(path).await {
        panic!(
            "ACP agents workspace directory does not exist and could not be created at `{}`: {error}",
            path.display()
        );
    }
}

pub(super) fn flush_cancelled_assistant_turn(buffer: &mut AssistantTurnBuffer) -> Option<FlushPayload> {
    let flush = buffer.flush("cancelled".to_string());
    should_persist_assistant_turn(&flush).then_some(flush)
}

#[derive(Default)]
pub(super) struct McpAcpCapabilityWarningState {
    delivered: bool,
}

impl McpAcpCapabilityWarningState {
    pub(super) async fn publish_once(
        &mut self,
        broadcast_tx: &mpsc::Sender<DiscussResponse>,
        discuss_session_id: DiscussSessionId,
        provider_session_id: &SessionId,
        agent_name: &str,
    ) -> Result<(), DiscussError> {
        if self.delivered {
            return Ok(());
        }
        tracing::debug!(
            target: "application_acp",
            acp_session_id = %provider_session_id.to_string(),
            agent_name = %agent_name,
            "publishing missing MCP-over-ACP capability warning as SessionWarning broadcast"
        );
        broadcast_tx
            .send(DiscussResponse::SessionWarning {
                discuss_session_id,
                acp_session_id: provider_session_id.clone(),
                warning: format!(
                    "agent `{agent_name}` does not advertise MCP-over-ACP capability; \
                     Application MCP tools will not be available for this session"
                ),
            })
            .await
            .map_err(|error| channel_send_error("mcp_capability_warning.broadcast", error.to_string()))?;
        self.delivered = true;
        Ok(())
    }
}

pub(super) async fn publish_mcp_status(
    broadcast_tx: &mpsc::Sender<DiscussResponse>,
    discuss_session_id: DiscussSessionId,
    provider_session_id: &SessionId,
    status: DiscussMcpStatus,
) -> Result<(), DiscussError> {
    broadcast_tx
        .send(DiscussResponse::McpStatus {
            discuss_session_id,
            acp_session_id: provider_session_id.clone(),
            status,
        })
        .await
        .map_err(|error| channel_send_error("mcp_status.broadcast", error.to_string()))?;
    Ok(())
}

const CHILD_TRANSCRIPT_UPDATES: usize = 256;
const CHILD_TRANSCRIPT_BYTES: usize = 4 * 1024 * 1024;
const CHILD_TRANSCRIPT_SESSIONS: usize = 64;
const CHILD_UPDATE_BYTES: usize = 256 * 1024;

type ChildUpdate = (SessionId, Arc<str>);

struct ChildTranscripts {
    children: VecDeque<SessionId>,
    updates: VecDeque<ChildUpdate>,
    bytes: usize,
    live: broadcast::Sender<ChildUpdate>,
}

impl Default for ChildTranscripts {
    fn default() -> Self {
        Self {
            children: VecDeque::new(),
            updates: VecDeque::new(),
            bytes: 0,
            live: broadcast::channel(CHILD_TRANSCRIPT_UPDATES).0,
        }
    }
}

impl ChildTranscripts {
    fn announce(&mut self, child: SessionId) {
        if self.children.contains(&child) {
            return;
        }
        if self.children.len() == CHILD_TRANSCRIPT_SESSIONS {
            self.children.pop_front();
        }
        self.children.push_back(child);
    }

    fn push(&mut self, child: SessionId, params: &Value) {
        let Ok(params) = serde_json::to_string(params) else {
            return;
        };
        if params.len() > CHILD_UPDATE_BYTES {
            return;
        }
        while self.updates.len() >= CHILD_TRANSCRIPT_UPDATES || self.bytes + params.len() > CHILD_TRANSCRIPT_BYTES {
            if let Some((_, removed)) = self.updates.pop_front() {
                self.bytes -= removed.len();
            }
        }
        self.bytes += params.len();
        let update = (child, Arc::from(params));
        self.updates.push_back(update.clone());
        let _ = self.live.send(update);
    }

    /// Announcements stay on the parent stream; only updates for its announced children are claimed.
    fn route(&mut self, source: &SessionId, is_parent: bool, params: &Value) -> bool {
        if is_parent {
            if params
                .pointer("/update/sessionUpdate")
                .and_then(Value::as_str)
                == Some("subagent_update")
                && let Some(child) = params.pointer("/update/sessionId").and_then(Value::as_str)
                && !child.is_empty()
                && child != source.0.as_ref()
            {
                self.announce(SessionId::from(child.to_owned()));
            }
            return false;
        }
        if !self.children.contains(source) {
            return false;
        }
        self.push(source.clone(), params);
        true
    }

    fn subscribe(&self, child: &SessionId) -> Option<(Vec<Arc<str>>, broadcast::Receiver<ChildUpdate>)> {
        if !self.children.contains(child) {
            return None;
        }
        let history = self
            .updates
            .iter()
            .filter(|(id, _)| id == child)
            .map(|(_, params)| params.clone())
            .collect();
        Some((history, self.live.subscribe()))
    }
}

struct SessionMessageRouter {
    session_id: SessionId,
    inspector_parent: Option<SessionId>,
    route_target: CallbackRouteTarget,
    callback_router: Option<Arc<Mutex<CallbackRouter>>>,
    update_tx: mpsc::UnboundedSender<SessionMessage>,
    child_transcripts: Option<Arc<SyncMutex<ChildTranscripts>>>,
}

impl SessionMessageRouter {
    fn new(
        session_id: SessionId,
        route_target: CallbackRouteTarget,
        callback_router: Option<Arc<Mutex<CallbackRouter>>>,
        update_tx: mpsc::UnboundedSender<SessionMessage>,
    ) -> Self {
        Self {
            session_id,
            inspector_parent: None,
            route_target,
            callback_router,
            update_tx,
            child_transcripts: None,
        }
    }

    fn owns_route(&self, session_id: &SessionId) -> bool {
        *session_id == self.session_id
            && self.callback_router.as_ref().is_none_or(|router| {
                router
                    .try_lock()
                    .ok()
                    .and_then(|router| router.session_target(session_id).cloned())
                    .is_some_and(|target| target == self.route_target)
            })
    }
}

impl HandleDispatchFrom<Agent> for SessionMessageRouter {
    async fn handle_dispatch_from(
        &mut self,
        message: Dispatch,
        _cx: RawConnectionTo<Agent>,
    ) -> Result<Handled<Dispatch>, AcpError> {
        // MCP envelopes can name a session, but belong to the shim, not the transcript.
        if matches!(&message, Dispatch::Request(request, _) if request.method() == MCP_MESSAGE_METHOD)
            || matches!(&message, Dispatch::Notification(notification) if notification.method() == MCP_MESSAGE_METHOD)
        {
            return Ok(Handled::No { message, retry: false });
        }
        if let Dispatch::Notification(notification) = &message
            && let Some((parent, child)) =
                plugins::child_transcript_target(notification.method(), notification.params())
        {
            let child_id = SessionId::from(child.to_owned());
            let parent_id = SessionId::from(parent.to_owned());
            if self.inspector_parent.as_ref() == Some(&parent_id) && self.owns_route(&child_id) {
                if let Some(update) = plugins::child_transcript_update(notification.params(), child) {
                    let notification = UntypedMessage::new(
                        "session/update",
                        serde_json::json!({"sessionId": child, "update": update}),
                    )?;
                    self.update_tx
                        .send(SessionMessage::Message(Dispatch::Notification(notification)))
                        .map_err(|_| AcpError::internal_error())?;
                }
                return Ok(Handled::Yes);
            }
            // Let the inspector handle it regardless of handler registration order.
            return Ok(Handled::No { message, retry: false });
        }
        let session_id: Option<SessionId> = match &message {
            // RPC callbacks keep their responder in the callback router, never in transcript data.
            Dispatch::Request(request, _)
                if matches!(
                    request.method(),
                    REQUEST_PERMISSION_METHOD | "elicitation/create" | plugins::ASK_USER_QUESTION
                ) =>
            {
                None
            }
            Dispatch::Request(request, _) => request
                .params()
                .get("sessionId")
                .map(|value| from_value(value.clone()))
                .transpose()?,
            // OpenCode's `child_update` names its owning session `rootSessionId`.
            Dispatch::Notification(notification) => notification
                .params()
                .get("sessionId")
                .or_else(|| notification.params().get("rootSessionId"))
                .map(|value| from_value(value.clone()))
                .transpose()?,
            Dispatch::Response(_, _) => None,
        };
        let route_matches = session_id
            .as_ref()
            .is_some_and(|session_id| self.owns_route(session_id));
        if let (Some(transcripts), Some(source), Dispatch::Notification(notification)) =
            (&self.child_transcripts, &session_id, &message)
            && notification.method() == "session/update"
            && let Ok(mut transcripts) = transcripts.lock()
            && transcripts.route(source, route_matches, notification.params())
        {
            return Ok(Handled::Yes);
        }
        if route_matches {
            self.update_tx
                .send(SessionMessage::Message(message.into_protocol::<V1>()?))
                .map_err(|_| AcpError::internal_error())?;
            return Ok(Handled::Yes);
        }
        Ok(Handled::No { message, retry: false })
    }

    fn describe_chain(&self) -> impl Debug {
        format!("SessionMessageRouter({})", self.session_id)
    }
}

/// Present direct handoffs as conversation in the inspector, not as nested delegation tools.
fn child_transcript_updates(params: Value, parent: &SessionId, child: &SessionId) -> Vec<Value> {
    let Some(update) = params.get("update") else {
        return vec![params];
    };
    if update.get("sessionUpdate").and_then(Value::as_str) != Some("session_message") {
        return vec![params];
    }
    let parent = parent.to_string();
    let child = child.to_string();
    let kind = match (
        update.get("senderSessionId").and_then(Value::as_str),
        update.get("recipientSessionId").and_then(Value::as_str),
    ) {
        (Some(sender), Some(recipient)) if sender == parent && recipient == child => "user_message_chunk",
        (Some(sender), Some(recipient)) if sender == child && recipient == parent => "agent_message_chunk",
        _ => return vec![params],
    };
    update
        .get("content")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|content| serde_json::json!({"sessionId": child, "update": {"sessionUpdate": kind, "content": content}}))
        .collect()
}

pub(super) enum SessionAttachment {
    Root { streams_children: bool },
    Inspector { parent: SessionId },
}

pub struct WorkerSession {
    session_id: SessionId,
    pub(super) modes: Option<DiscussSessionModes>,
    route_target: CallbackRouteTarget,
    connection: ConnectionTo<Agent>,
    update_tx: mpsc::UnboundedSender<SessionMessage>,
    update_rx: mpsc::UnboundedReceiver<SessionMessage>,
    _handler_registration: DynamicHandlerGuard<Agent>,
    callback_router: Arc<Mutex<CallbackRouter>>,
    callback_routes: Option<Arc<Mutex<CallbackRouteRegistry>>>,
    child_transcripts: Option<Arc<SyncMutex<ChildTranscripts>>>,
}

impl WorkerSession {
    pub(super) fn attach(
        connection: ConnectionTo<Agent>,
        response: NewSessionResponse,
        route_target: CallbackRouteTarget,
        callback_router: Arc<Mutex<CallbackRouter>>,
        callback_routes: Option<Arc<Mutex<CallbackRouteRegistry>>>,
        callback_tx: Option<mpsc::Sender<CallbackEvent>>,
        attachment: SessionAttachment,
    ) -> Result<Self, AcpError> {
        let NewSessionResponse { session_id, modes, .. } = response;
        let (update_tx, update_rx) = mpsc::unbounded_channel();
        let mut router = SessionMessageRouter::new(
            session_id.clone(),
            route_target.clone(),
            Some(callback_router.clone()),
            update_tx.clone(),
        );
        let child_transcripts = match attachment {
            SessionAttachment::Root { streams_children } => {
                streams_children.then(|| Arc::new(SyncMutex::new(ChildTranscripts::default())))
            }
            SessionAttachment::Inspector { parent } => {
                router.inspector_parent = Some(parent);
                None
            }
        };
        router.child_transcripts = child_transcripts.clone();
        let handler_registration = connection.add_dynamic_handler(router)?;
        if let (Some(routes), Some(callback_tx)) = (&callback_routes, callback_tx) {
            let registered = routes
                .try_lock()
                .map_err(|_| AcpError::internal_error())?
                .register_queue(route_target.clone(), callback_tx);
            if !registered {
                return Err(AcpError::internal_error());
            }
        }
        if !callback_router
            .try_lock()
            .map_err(|_| AcpError::internal_error())?
            .register_session(session_id.clone(), route_target.clone())
        {
            return Err(AcpError::internal_error());
        }
        Ok(Self {
            session_id,
            modes: modes.map(Into::into),
            route_target,
            connection,
            update_tx,
            update_rx,
            _handler_registration: handler_registration,
            callback_router,
            callback_routes,
            child_transcripts,
        })
    }

    pub fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    /// Replay a native child on the existing read-only inspector stream, then follow live updates.
    pub(super) fn follow_child_transcript(
        &self,
        child: SessionId,
        viewer: DiscussSessionId,
        stream: mpsc::Sender<DiscussStreamEvent>,
    ) -> Result<JoinHandle<()>, DiscussError> {
        let (history, mut live) = self
            .child_transcripts
            .as_ref()
            .and_then(|transcripts| transcripts.lock().ok()?.subscribe(&child))
            .ok_or(DiscussError::ProviderSessionNotFound)?;
        let parent = self.session_id.clone();
        Ok(spawn(async move {
            let mut history = history.into_iter();
            loop {
                let params = if let Some(params) = history.next() {
                    params
                } else {
                    match live.recv().await {
                        Ok((id, params)) if id == child => params,
                        Ok(_) => continue,
                        Err(broadcast::error::RecvError::Closed) => break,
                        Err(error @ broadcast::error::RecvError::Lagged(_)) => {
                            let _ = stream
                                .send(DiscussStreamEvent::SessionFailed {
                                    discuss_session_id: viewer,
                                    error: channel_send_error("follow_child_transcript", error.to_string()),
                                    terminal_auth_methods: Vec::new(),
                                })
                                .await;
                            break;
                        }
                    }
                };
                let Ok(params) = serde_json::from_str::<Value>(&params) else {
                    continue;
                };
                // Parent subagent updates already carry the child's lifecycle.
                if params
                    .pointer("/update/sessionUpdate")
                    .and_then(Value::as_str)
                    == Some("state_update")
                {
                    continue;
                }
                for params in child_transcript_updates(params, &parent, &child) {
                    let event = DiscussStreamEvent::AgentMessage {
                        discuss_session_id: viewer,
                        acp_session_id: child.clone(),
                        payload: AcpAgentMessagePayload::Dispatch {
                            session_id: child.to_string(),
                            dispatch: AcpDispatchPayload::Notification {
                                method: "session/update".to_owned(),
                                params,
                            },
                        },
                        turn_usage: None,
                        turn_author: None,
                    };
                    if stream.send(event).await.is_err() {
                        return;
                    }
                }
            }
        }))
    }

    pub fn connection(&self) -> &ConnectionTo<Agent> {
        &self.connection
    }

    /// Best-effort `session/close` when the agent advertises it; a failure is only logged.
    pub(super) async fn close(&self, close_supported: bool) {
        if close_supported {
            let request = self
                .connection
                .send_request(CloseSessionRequest::new(self.session_id.clone()));
            if let result @ (Err(_) | Ok(Err(_))) = timeout(Duration::from_secs(5), request.block_task()).await {
                tracing::warn!(route = ?self.route_target, ?result, "ACP session close failed");
            }
        }
    }

    pub(super) fn cancel(&self, notification: CancelNotification) -> Result<(), AcpError> {
        self.connection.send_notification(notification)
    }

    pub(super) async fn set_mode(&mut self, mode_id: String) -> Result<(), DiscussError> {
        if self.modes.is_none() {
            return Err(DiscussError::UnsupportedCapability {
                capability: "session_modes".to_string(),
            });
        }
        self.connection
            .send_request(SetSessionModeRequest::new(self.session_id.clone(), mode_id.clone()))
            .block_task()
            .await
            .map_err(DiscussError::from)?;
        if let Some(modes) = &mut self.modes {
            modes.current_mode_id = mode_id;
        }
        Ok(())
    }

    pub(super) async fn set_archived(&self, supported: bool, archived: bool) -> Result<(), DiscussError> {
        if !supported {
            return Ok(());
        }
        if archived {
            self.connection
                .send_request(ArchiveSessionRequest::new(self.session_id.clone()))
                .block_task()
                .await
                .map(|_| ())
                .map_err(DiscussError::from)
        } else {
            self.connection
                .send_request(UnarchiveSessionRequest::new(self.session_id.clone()))
                .block_task()
                .await
                .map(|_| ())
                .map_err(DiscussError::from)
        }
    }

    pub(super) async fn delete(&self, supported: bool) -> Result<(), DiscussError> {
        if !supported {
            return Ok(());
        }
        let request = self
            .connection
            .send_request(DeleteSessionRequest::new(self.session_id.clone()));
        match timeout(Duration::from_secs(5), request.block_task()).await {
            Ok(result) => result.map(|_| ()).map_err(DiscussError::from),
            Err(error) => Err(channel_send_error("delete_session.timeout", error.to_string())),
        }
    }

    pub(super) async fn auth_status(
        &self,
        supported: bool,
    ) -> Result<(DiscussAuthState, Vec<DiscussAuthAccount>), DiscussError> {
        if !supported {
            return Ok((DiscussAuthState::Unknown, Vec::new()));
        }
        self.connection
            .send_request(AuthStatusRequest::new())
            .block_task()
            .await
            .map(auth_status_from_response)
            .map_err(DiscussError::from)
    }

    pub fn send_prompt(&mut self, prompt: impl ToString) -> Result<(), AcpError> {
        self.send_blocks(vec![prompt.to_string().into()])
    }

    pub fn send_user_turn(
        &mut self,
        text: String,
        images: Vec<DiscussImageAttachment>,
        resource_links: Vec<DiscussResourceLink>,
        audio: Vec<DiscussAudioAttachment>,
    ) -> Result<(), AcpError> {
        self.send_blocks(user_turn_blocks(text, images, resource_links, audio))
    }

    fn send_blocks(&mut self, blocks: Vec<ContentBlock>) -> Result<(), AcpError> {
        self.connection
            .send_request_to(Agent, PromptRequest::new(self.session_id.clone(), blocks))
            .on_receiving_result({
                let update_tx = self.update_tx.clone();
                // An error returned here ends the whole connection, which a shared Provider's other
                // sessions also use: a rejected prompt, or one whose worker is gone, stays this session's.
                async move |result| {
                    let _ = update_tx.send(SessionMessage::PromptResponse(result));
                    Ok(())
                }
            })
    }

    pub async fn read_update(&mut self) -> Result<SessionMessage, AcpError> {
        self.update_rx
            .recv()
            .await
            .ok_or_else(AcpError::internal_error)
    }
}

fn user_turn_blocks(
    text: String,
    images: Vec<DiscussImageAttachment>,
    resource_links: Vec<DiscussResourceLink>,
    audio: Vec<DiscussAudioAttachment>,
) -> Vec<ContentBlock> {
    let mut blocks =
        Vec::with_capacity(images.len() + resource_links.len() + audio.len() + usize::from(!text.is_empty()));
    if !text.is_empty() {
        blocks.push(ContentBlock::Text(TextContent::new(text)));
    }
    blocks.extend(
        resource_links
            .into_iter()
            .map(|link| ContentBlock::ResourceLink(ResourceLink::new(link.name, link.uri).mime_type(link.mime_type))),
    );
    blocks.extend(
        images
            .into_iter()
            .map(|image| ContentBlock::Image(ImageContent::new(image.data, image.mime_type))),
    );
    blocks.extend(
        audio
            .into_iter()
            .map(|item| ContentBlock::Audio(AudioContent::new(item.data, item.mime_type))),
    );
    blocks
}

#[cfg(test)]
mod user_turn_tests {
    use super::*;
    use crate::discuss::types::DiscussAuthState;
    use agent_client_protocol::v1::schema::AuthState;

    #[test]
    fn worker_launch_ids_are_unique_without_a_token() {
        let first = WorkerLaunchId::new();
        let second = WorkerLaunchId::new();
        assert_ne!(first, second);
        let ready = WorkerReady {
            launch_id: first,
            audio_input: false,
            discuss_session_id: DiscussSessionId::new(),
            acp_session_id: SessionId::from("provider-session"),
            announce_desktop_association: false,
            supports_config_updates: false,
        };
        assert_eq!(ready.launch_id, first);
    }

    #[test]
    fn authentication_states_map_unknown_extensions() {
        assert_eq!(
            DiscussAuthState::from(AuthState::Authenticated),
            DiscussAuthState::Authenticated
        );
        assert_eq!(
            DiscussAuthState::from(AuthState::Unauthenticated),
            DiscussAuthState::Unauthenticated
        );
        assert_eq!(
            DiscussAuthState::from(AuthState::NotRequired),
            DiscussAuthState::NotRequired
        );
        assert_eq!(DiscussAuthState::from(AuthState::Unknown), DiscussAuthState::Unknown);
        assert_eq!(
            DiscussAuthState::from(AuthState::Other("_future".into())),
            DiscussAuthState::Unknown
        );
    }

    #[test]
    fn resource_links_follow_text() {
        let blocks = user_turn_blocks(
            "hello".to_string(),
            Vec::new(),
            vec![DiscussResourceLink {
                uri: "file:///example".to_string(),
                name: "example".to_string(),
                mime_type: Some("text/plain".to_string()),
            }],
            Vec::new(),
        );
        assert!(matches!(&blocks[0], ContentBlock::Text(text) if text.text == "hello"));
        assert!(
            matches!(&blocks[1], ContentBlock::ResourceLink(link) if link.uri == "file:///example" && link.mime_type.as_deref() == Some("text/plain"))
        );
    }

    #[test]
    fn audio_follows_other_content_and_works_alone() {
        let audio = DiscussAudioAttachment {
            mime_type: "audio/wav".into(),
            data: "YWJj".into(),
        };
        let only = user_turn_blocks(String::new(), Vec::new(), Vec::new(), vec![audio.clone()]);
        assert!(
            matches!(only.as_slice(), [ContentBlock::Audio(item)] if item.data == "YWJj" && item.mime_type == "audio/wav")
        );
        let mixed = user_turn_blocks(
            "hello".into(),
            vec![DiscussImageAttachment {
                mime_type: "image/png".into(),
                data: "aQ==".into(),
            }],
            vec![DiscussResourceLink {
                uri: "file:///example".into(),
                name: "example".into(),
                mime_type: None,
            }],
            vec![audio],
        );
        assert!(
            matches!(mixed.as_slice(), [ContentBlock::Text(_), ContentBlock::ResourceLink(_), ContentBlock::Image(_), ContentBlock::Audio(item)] if item.data == "YWJj" && item.mime_type == "audio/wav")
        );
    }
}

impl Drop for WorkerSession {
    fn drop(&mut self) {
        if let Ok(mut router) = self.callback_router.try_lock() {
            router.remove_target(&self.route_target);
        }
        if let Some(callback_routes) = &self.callback_routes
            && let Ok(mut routes) = callback_routes.try_lock()
        {
            routes.remove_target(&self.route_target);
        }
    }
}

pub(super) struct OpenConfiguredSessionOptions {
    pub(super) launch_meta: Option<Meta>,
    pub(super) launch_config: Option<SessionLaunchConfig>,
    pub(super) reconnect_session_id: Option<SessionId>,
    pub(super) cwd: PathBuf,
    pub(super) options_supported: bool,
    pub(super) mcp_servers: Vec<McpServer>,
    pub(super) primary_agent: Option<ResolvedAgent>,
    pub(super) system_prompt_supported: bool,
    /// The agent advertises `session/close`, so a session that fails setup is closed again.
    pub(super) close_supported: bool,
    pub(super) resolved_config: ConfigSettings,
    pub(super) persisted_config_options: Vec<DiscussConfigOption>,
}

/// Session-open request fields that select the primary Agent before the session exists.
struct PrimaryAgentOpen {
    system_prompt: Option<SystemPrompt>,
    meta: Option<Meta>,
}

impl PrimaryAgentOpen {
    fn for_selection(
        primary_agent: Option<&(AgentSelectionView<'_>, PrimaryAgentSelection)>,
        system_prompt_supported: bool,
    ) -> Result<Self, DiscussError> {
        let mut open = Self {
            system_prompt: None,
            meta: None,
        };
        match primary_agent {
            Some((agent, PrimaryAgentSelection::SystemPrompt)) => {
                if !system_prompt_supported {
                    return Err(DiscussError::UnsupportedCapability {
                        capability: "system_prompt".to_string(),
                    });
                }
                open.system_prompt = Some(SystemPrompt::new(vec![ContentBlock::Text(TextContent::new(
                    agent.body,
                ))]));
            }
            Some((_, PrimaryAgentSelection::SessionMeta(meta))) => open.meta = Some(meta.clone()),
            // Launch arguments were applied to the session's own process before it started.
            Some((_, PrimaryAgentSelection::ConfigOption(_) | PrimaryAgentSelection::LaunchArguments(_))) | None => {}
        }
        Ok(open)
    }
}

pub(super) struct ConfiguredSession {
    pub(super) session: WorkerSession,
    pub(super) config_options: Vec<DiscussConfigOption>,
    pub(super) applied_settings: ConfigSettings,
    pub(super) supports_config_updates: bool,
    pub(super) launch_limitations: Vec<LaunchLimitation>,
}

pub(super) async fn open_configured_session(
    connection: ConnectionTo<Agent>,
    provider_name: &str,
    callback_target: CallbackRouteTarget,
    callback_router: Arc<Mutex<CallbackRouter>>,
    callback_routes: Option<Arc<Mutex<CallbackRouteRegistry>>>,
    callback_tx: Option<mpsc::Sender<CallbackEvent>>,
    options: OpenConfiguredSessionOptions,
) -> Result<ConfiguredSession, DiscussError> {
    tracing::debug!(provider = provider_name, cwd = %options.cwd.display(), reconnect = options.reconnect_session_id.is_some(), "Requesting ACP session open");
    let agent_plugin = plugins::for_agent(provider_name);
    let primary_agent = options.primary_agent.as_ref().map(|agent| {
        let view = agent.selection_view();
        let selection = agent_plugin.primary_agent_selection(&view);
        (view, selection)
    });
    let mut open = PrimaryAgentOpen::for_selection(primary_agent.as_ref(), options.system_prompt_supported)?;
    open.meta = plugins::merge_metadata(open.meta, options.launch_meta)?;
    let options_cwd = options.cwd.clone();
    let (session, mut initial_config_options, initial_config_metadata) =
        if let Some(session_id) = options.reconnect_session_id {
            // Attach before loading: the provider replays history as `session/update` before it answers.
            let mut session = WorkerSession::attach(
                connection.clone(),
                NewSessionResponse::new(session_id.clone()),
                callback_target,
                callback_router,
                callback_routes,
                callback_tx,
                SessionAttachment::Root {
                    streams_children: agent_plugin.streams_child_sessions(),
                },
            )?;
            let response = connection
                .send_request(
                    load_session_request(session_id.clone(), options.cwd.clone(), &options.mcp_servers)
                        .system_prompt(open.system_prompt)
                        .meta(open.meta),
                )
                .block_task()
                .await
                .map_err(|error| {
                    // ACP v1 distinguishes a missing session from other missing resources by sessionId.
                    let session_id_status = match error.data.as_ref().and_then(|data| data.get("sessionId")) {
                        None => "missing",
                        Some(value) if value.as_str() == Some(session_id.0.as_ref()) => "matches",
                        Some(_) => "differs",
                    };
                    let acp_code = error.code.value();
                    if session_id_status == "matches"
                        && (error.code == agent_client_protocol::ErrorCode::RESOURCE_NOT_FOUND
                            || agent_plugin.is_missing_saved_session(&error, session_id.0.as_ref()))
                    {
                        tracing::info!(
                            provider = provider_name,
                            acp_code,
                            session_id_status,
                            "Saved ACP session no longer exists"
                        );
                        DiscussError::ProviderSessionNotFound
                    } else {
                        tracing::warn!(
                            provider = provider_name,
                            acp_code,
                            session_id_status,
                            "ACP session load failed"
                        );
                        error.into()
                    }
                })?;
            session.modes = response.modes.map(Into::into);
            (session, response.config_options, None)
        } else {
            let session_response = connection
                .send_request_to(Agent, {
                    let request = NewSessionRequest::new(options.cwd)
                        .system_prompt(open.system_prompt)
                        .meta(open.meta);
                    if options.mcp_servers.is_empty() {
                        request
                    } else {
                        request.mcp_servers(options.mcp_servers)
                    }
                })
                .block_task()
                .await?;
            let initial_config_options = session_response.config_options.clone();
            let initial_config_metadata = session_response.meta.clone();
            let session = WorkerSession::attach(
                connection,
                session_response,
                callback_target,
                callback_router,
                callback_routes,
                callback_tx,
                SessionAttachment::Root {
                    streams_children: agent_plugin.streams_child_sessions(),
                },
            )?;
            (session, initial_config_options, initial_config_metadata)
        };
    let close_supported = options.close_supported;
    // A session that fails configuration is closed again rather than left open on the provider.
    let configured = async {
    if initial_config_options.as_ref().is_none_or(Vec::is_empty) && options.options_supported {
        let response = session
            .connection()
            .send_request(SessionOptionsRequest::new(options_cwd))
            .block_task()
            .await?;
        initial_config_options = response.config_options;
    }
    tracing::debug!(provider = provider_name, acp_session_id = %session.session_id(), "ACP session open response received");

    let normalized_options =
        agent_plugin.initial_config_options(initial_config_options.clone(), initial_config_metadata.as_ref());
    let supports_config_updates = initial_config_options.is_some() || normalized_options.is_some();
    let mut provider_options = normalized_options.unwrap_or(options.persisted_config_options);
    tracing::debug!(provider = provider_name, acp_session_id = %session.session_id(), primary_agent = ?primary_agent.as_ref().map(|(agent, _)| agent.id.to_string()), option_count = provider_options.len(), "Resolving ACP session configuration");

    let mut applied_settings = options.resolved_config.clone();
    let mut preferences = options.resolved_config;
    if let Some((agent, PrimaryAgentSelection::ConfigOption(config_id))) = &primary_agent {
        let agent_id = agent.id.to_string();
        let selection = primary_agent_option_selection(&provider_options, config_id, &agent_id).ok_or_else(|| {
            DiscussError::Validation {
                message: format!("Provider has no Agent option for assigned Agent `{agent_id}`"),
            }
        })?;
        tracing::debug!(provider = provider_name, acp_session_id = %session.session_id(), agent = %agent_id, "Selecting primary Agent");
        let response = session
            .connection()
            .send_request(SetSessionConfigOptionRequest::new(
                session.session_id().clone(),
                selection.config_id.clone(),
                SessionConfigOptionValue::value_id(selection.value.clone()),
            ))
            .block_task()
            .await?;
        provider_options = agent_plugin
            .initial_config_options(Some(response.config_options), None)
            .unwrap_or_default();
        // The Agent selection is authoritative; a stored preference for the same option must not undo it.
        preferences.remove(&selection.config_id);
        applied_settings.insert(selection.config_id, selection.value);
    }
    let mut reconciler = ConfigPreferenceReconciler::new(&preferences, provider_options);

    while let Some(selection) = reconciler.next() {
        let response = session
            .connection()
            .send_request(SetSessionConfigOptionRequest::new(
                session.session_id().clone(),
                selection.config_id,
                SessionConfigOptionValue::value_id(selection.value),
            ))
            .block_task()
            .await?;
        reconciler.adopt_provider_options(
            agent_plugin
                .initial_config_options(Some(response.config_options), None)
                .unwrap_or_default(),
        );
    }

    let mut provider_options = reconciler.finish();
    let mut launch_limitations = Vec::new();
    if let Some(config) = options.launch_config.as_ref() {
        let selections = agent_plugin.launch_option_selections(config, &provider_options);
        launch_limitations = selections.limitations;
        for (config_id, value) in selections.settings {
            let response = session
                .connection()
                .send_request(SetSessionConfigOptionRequest::new(
                    session.session_id().clone(),
                    config_id.clone(),
                    SessionConfigOptionValue::value_id(value.clone()),
                ))
                .block_task()
                .await?;
            provider_options = agent_plugin
                .initial_config_options(Some(response.config_options), None)
                .unwrap_or_default();
            applied_settings.insert(config_id, value);
        }
    }
    Ok::<_, DiscussError>((provider_options, applied_settings, supports_config_updates, launch_limitations))
    }
    .await;
    match configured {
        Ok((config_options, applied_settings, supports_config_updates, launch_limitations)) => Ok(ConfiguredSession {
            session,
            config_options,
            applied_settings,
            supports_config_updates,
            launch_limitations,
        }),
        Err(error) => {
            session.close(close_supported).await;
            Err(error)
        }
    }
}

pub(super) fn channel_send_error(operation: &'static str, cause: impl Into<String>) -> DiscussError {
    DiscussError::Infrastructure {
        kind: "channel_send".to_string(),
        target_domain: "discuss".to_string(),
        operation: operation.to_string(),
        message: cause.into(),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn child_inspector_displays_handoffs_without_reclassifying_nested_delegations() {
        let parent = SessionId::from("parent".to_owned());
        let child = SessionId::from("child".to_owned());
        let wire = |sender, recipient, text| {
            json!({"sessionId": "child", "update": {
                "sessionUpdate": "session_message", "senderSessionId": sender, "recipientSessionId": recipient,
                "content": [{"type": "text", "text": text}]
            }})
        };
        for (sender, recipient, kind, text) in [
            ("parent", "child", "user_message_chunk", "Read the README"),
            ("child", "parent", "agent_message_chunk", "Here is my report"),
        ] {
            assert_eq!(
                super::child_transcript_updates(wire(sender, recipient, text), &parent, &child),
                vec![
                    json!({"sessionId": "child", "update": {"sessionUpdate": kind, "content": {"type": "text", "text": text}}})
                ]
            );
        }
        let nested = wire("child", "grandchild", "Check the tests");
        assert_eq!(
            super::child_transcript_updates(nested.clone(), &parent, &child),
            vec![nested]
        );
    }
    use super::super::test_library::library;
    use super::*;
    use agent_client_protocol::v1::schema::{RequestPermissionOutcome, ToolCallUpdate, ToolCallUpdateFields};
    use agent_client_protocol::{Channel, Client};
    use serde_json::json;
    use tokio::sync::mpsc::error::TryRecvError;
    use tokio::test as async_test;

    #[test]
    fn streamed_inspector_replays_only_its_announced_child_then_follows_live_updates() {
        let parent = SessionId::from("parent".to_owned());
        let child = SessionId::from("child".to_owned());
        let foreign = SessionId::from("foreign".to_owned());
        let announcement = json!({"sessionId": "parent", "update": {
            "sessionUpdate": "subagent_update", "sessionId": "child"
        }});
        let earlier = json!({"sessionId": "child", "update": {
            "sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "earlier"}
        }});
        let next = json!({"sessionId": "child", "update": {
            "sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "next"}
        }});
        let mut cache = ChildTranscripts::default();
        assert!(!cache.route(&foreign, false, &announcement));
        assert!(cache.subscribe(&child).is_none());
        assert!(!cache.route(&parent, true, &announcement));
        assert!(cache.route(&child, false, &earlier));
        let (history, mut live) = cache.subscribe(&child).expect("announced child");
        assert_eq!(history.len(), 1);
        assert_eq!(serde_json::from_str::<Value>(&history[0]).unwrap(), earlier);
        assert!(cache.route(&child, false, &next));
        let (session, payload) = live.try_recv().expect("live child update");
        assert_eq!(session, child);
        assert_eq!(serde_json::from_str::<Value>(&payload).unwrap(), next);
        assert!(matches!(live.try_recv(), Err(broadcast::error::TryRecvError::Empty)));
    }

    #[async_test]
    async fn permission_bypasses_the_transcript_router_even_when_it_runs_first() {
        let session_id = SessionId::from("provider-session".to_owned());
        let target = CallbackRouteTarget::Chat {
            discuss_session_id: DiscussSessionId::new(),
        };
        let router = Arc::new(Mutex::new(CallbackRouter::default()));
        assert!(
            router
                .lock()
                .await
                .register_session(session_id.clone(), target.clone())
        );
        let (callback_tx, mut callbacks) = mpsc::channel(1);
        let mut routes = CallbackRouteRegistry::new(router.clone());
        assert!(routes.register_queue(target.clone(), callback_tx));
        let (update_tx, mut updates) = mpsc::unbounded_channel();
        let (client_side, agent_side) = Channel::duplex();
        let (response_received, received) = oneshot::channel();
        let request = RequestPermissionRequest::new(
            session_id.clone(),
            ToolCallUpdate::new("tool-call".to_owned(), ToolCallUpdateFields::new()),
            Vec::new(),
        );
        let agent = spawn(
            Agent
                .v1()
                .connect_with(agent_side, async move |connection| {
                    let response = connection.send_request(request).block_task().await?;
                    assert!(matches!(response.outcome, RequestPermissionOutcome::Cancelled));
                    let _ = response_received.send(());
                    Ok(())
                }),
        );
        // Builder handlers run in declaration order, unlike dynamic handlers.
        let client = Client
            .v1()
            .with_handler(SessionMessageRouter::new(
                session_id.clone(),
                target,
                Some(router),
                update_tx,
            ))
            .with_handler(SessionCallbackRouter::new(Arc::new(Mutex::new(routes))))
            .connect_with(client_side, async move |_| {
                let CallbackEvent::Permission { request, responder, .. } =
                    callbacks.recv().await.expect("permission callback")
                else {
                    panic!("expected a permission callback");
                };
                assert_eq!(request.session_id, session_id);
                assert!(matches!(updates.try_recv(), Err(TryRecvError::Empty)));
                responder.respond(RequestPermissionResponse::new(RequestPermissionOutcome::Cancelled))?;
                received.await.expect("provider received the response");
                Ok(())
            });
        timeout(Duration::from_secs(2), client)
            .await
            .expect("permission request was not routed")
            .expect("client connection");
        agent.await.expect("agent task").expect("agent connection");
    }

    #[test]
    fn primary_agent_open_shapes_the_session_request_per_selection() {
        let agent = library().agents_for().next().expect("agent");

        let open = PrimaryAgentOpen::for_selection(
            Some(&(
                AgentSelectionView::from_builtin(agent),
                PrimaryAgentSelection::SystemPrompt,
            )),
            true,
        )
        .expect("open");
        assert_eq!(
            open.system_prompt,
            Some(SystemPrompt::new(vec![ContentBlock::Text(TextContent::new(
                agent.body
            ))]))
        );
        assert!(open.meta.is_none());

        assert!(matches!(
            PrimaryAgentOpen::for_selection(Some(&(AgentSelectionView::from_builtin(agent), PrimaryAgentSelection::SystemPrompt)), false),
            Err(DiscussError::UnsupportedCapability { ref capability }) if capability == "system_prompt"
        ));

        let meta = Meta::from_iter([("agentProfile".to_string(), json!("leader"))]);
        let open = PrimaryAgentOpen::for_selection(
            Some(&(
                AgentSelectionView::from_builtin(agent),
                PrimaryAgentSelection::SessionMeta(meta.clone()),
            )),
            false,
        )
        .expect("open");
        assert_eq!(open.meta, Some(meta));
        assert!(open.system_prompt.is_none());

        let open = PrimaryAgentOpen::for_selection(
            Some(&(
                AgentSelectionView::from_builtin(agent),
                PrimaryAgentSelection::ConfigOption("agent"),
            )),
            false,
        )
        .expect("open");
        assert!(open.system_prompt.is_none() && open.meta.is_none());
    }

    #[test]
    fn form_elicitation_routes_by_session_without_url_correlation() {
        let request: CreateElicitationRequest = from_value(json!({
            "sessionId": "ses_opencode",
            "toolCallId": "call_question",
            "mode": "form",
            "message": "Which package manager?",
            "requestedSchema": {
                "type": "object",
                "properties": {
                    "pm": { "type": "string", "oneOf": [{ "const": "bun", "title": "Bun" }] }
                },
                "required": ["pm"]
            }
        }))
        .expect("OpenCode form request should decode");

        assert_eq!(
            explicit_elicitation_session_id(&request),
            Some(SessionId::new("ses_opencode"))
        );
        assert!(elicitation_correlation_id(&request).is_none());
    }

    #[test]
    fn request_scoped_elicitation_has_no_session_route() {
        let request: CreateElicitationRequest = from_value(json!({
            "requestId": 12,
            "mode": "form",
            "message": "Which package manager?",
            "requestedSchema": { "type": "object", "properties": {} }
        }))
        .expect("request-scoped form should decode");

        assert!(explicit_elicitation_session_id(&request).is_none());
    }
}
