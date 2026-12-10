//! Discuss-owned MCP collation and the service shared by ACP and HTTP transports.

use std::str::FromStr;
use std::{collections::HashSet, error::Error, fmt::Debug, future::Future, pin::Pin, sync::Arc};

use agent_client_protocol::v1::schema::McpServer;
use async_trait::async_trait;
use axum08::http::request::Parts;
use base64::Engine;
use rmcp::ServiceExt;
use rmcp::handler::server::ServerHandler;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ErrorData, Implementation, JsonObject,
    ListResourcesResult, ListToolsResult, PaginatedRequestParams, ProtocolVersion, ReadResourceRequestParams,
    ReadResourceResponse, ReadResourceResult, Resource, ResourceContents, ServerCapabilities, ServerConfig, Tool,
};
use rmcp::service::{RequestContext, RoleServer};
use schemars::Schema;
use serde_json::Value;
use thiserror::Error;
use tokio_util::sync::CancellationToken;

use aves::auth::Jwt;
use aves::bus::{BusRpcContext, DomainPublication, RequestOperationDescriptor};

use super::actor::Actor;
use super::boot::{DiscussMcpDomain, DiscussMcpService};
use super::error::DiscussError;
use super::launch_types::SessionLaunchConfig;
use super::library::AgentId;
use super::mcp_direct::McpAcpTransport;
use super::messages::DiscussResponse;
use super::storage::{
    DiscussPersistence, McpAssignmentScope, delete_custom_mcp, delete_mcp_assignment, delete_mcp_assignments_by_name,
    delete_mcp_assignments_by_scope, insert_mcp_assignment, list_custom_mcps, list_mcp_assignments_by_scope,
    load_custom_mcp, load_discuss_session, upsert_custom_mcp,
};
use super::types::{CustomMcpEntry, CustomMcpScope, DiscussSessionId, DiscussSessionSetup, SensitiveMcpDescriptor};

fn mcp_transport(server: &McpServer) -> Result<(&str, &'static str), DiscussError> {
    match server {
        McpServer::Stdio(server) => Ok((&server.name, "stdio")),
        McpServer::Http(server) => Ok((&server.name, "http")),
        _ => Err(DiscussError::Validation {
            message: "unsupported custom MCP transport".to_owned(),
        }),
    }
}

fn redact_custom_mcp(mut server: McpServer) -> Result<McpServer, DiscussError> {
    match &mut server {
        McpServer::Stdio(config) => {
            config.meta = None;
            for variable in &mut config.env {
                variable.value = "<redacted>".to_owned();
                variable.meta = None;
            }
        }
        McpServer::Http(config) => {
            config.meta = None;
            for header in &mut config.headers {
                header.value = "<redacted>".to_owned();
                header.meta = None;
            }
        }
        _ => {
            return Err(DiscussError::Validation {
                message: "unsupported custom MCP transport".to_owned(),
            });
        }
    }
    Ok(server)
}

fn safe_mcp_name(name: &str) -> Result<(), DiscussError> {
    AgentId::new(name)
        .map(|_| ())
        .map_err(|_| DiscussError::Validation {
            message: "invalid custom MCP name".to_owned(),
        })
}

fn assignment_scope(scope: CustomMcpScope) -> McpAssignmentScope {
    match scope {
        CustomMcpScope::Provider => McpAssignmentScope::Provider,
        CustomMcpScope::Team => McpAssignmentScope::Team,
        CustomMcpScope::Session => McpAssignmentScope::Session,
    }
}

/// Remove assignments for a deleted Team, Provider, or session scope.
pub(super) async fn clear_mcp_scope(
    conn: &turso::Connection,
    scope: CustomMcpScope,
    id: &str,
) -> Result<(), DiscussError> {
    delete_mcp_assignments_by_scope(conn, assignment_scope(scope), id).await
}

impl Actor {
    pub(super) async fn handle_list_provider_mcp_assignments(
        &self,
        provider: &str,
    ) -> Result<DiscussResponse, DiscussError> {
        if !self.agents.contains_key(provider) {
            return Err(DiscussError::UnknownAgent {
                agent_key: provider.to_owned(),
            });
        }
        let conn = self.persistence.acquire_connection().await?;
        let mcp_names = list_mcp_assignments_by_scope(&conn, McpAssignmentScope::Provider, provider).await?;
        Ok(DiscussResponse::ProviderMcpAssignments { mcp_names })
    }

    pub(super) async fn handle_list_custom_mcps(&self) -> Result<DiscussResponse, DiscussError> {
        let conn = self.persistence.acquire_connection().await?;
        let mut entries = Vec::new();
        for row in list_custom_mcps(&conn).await? {
            let (_, kind) = mcp_transport(&row.descriptor)?;
            entries.push(CustomMcpEntry {
                name: row.name,
                transport_kind: kind.to_owned(),
                updated_at_ms: row.updated_at_ms,
                descriptor: SensitiveMcpDescriptor(redact_custom_mcp(row.descriptor)?),
            });
        }
        Ok(DiscussResponse::ListCustomMcps { entries })
    }

    pub(super) async fn handle_write_custom_mcp(
        &self,
        name: &str,
        descriptor: SensitiveMcpDescriptor,
        create: bool,
    ) -> Result<DiscussResponse, DiscussError> {
        safe_mcp_name(name)?;
        if (self.mcp_domains)()?
            .iter()
            .any(|domain| domain.server_name == name)
        {
            return Err(DiscussError::ReservedMcpName);
        }
        if mcp_transport(&descriptor.0)?.0 != name {
            return Err(DiscussError::Validation {
                message: "custom MCP descriptor name mismatch".to_owned(),
            });
        }
        let conn = self.persistence.acquire_connection().await?;
        let exists = load_custom_mcp(&conn, name).await?.is_some();
        if create && exists {
            return Err(DiscussError::DuplicateMcpServerName);
        }
        if !create && !exists {
            return Err(DiscussError::Validation {
                message: "custom MCP does not exist".to_owned(),
            });
        }
        upsert_custom_mcp(&conn, name, &descriptor.0, chrono::Utc::now().timestamp_millis()).await?;
        Ok(DiscussResponse::Success)
    }

    pub(super) async fn handle_delete_custom_mcp(&self, name: &str) -> Result<DiscussResponse, DiscussError> {
        safe_mcp_name(name)?;
        let mut conn = self.persistence.acquire_connection().await?;
        let tx = conn.transaction().await?;
        delete_mcp_assignments_by_name(&tx, name).await?;
        delete_custom_mcp(&tx, name).await?;
        tx.commit().await?;
        Ok(DiscussResponse::Success)
    }

    pub(super) async fn handle_mcp_assignment(
        &self,
        scope: CustomMcpScope,
        id: &str,
        name: &str,
        assign: bool,
    ) -> Result<DiscussResponse, DiscussError> {
        safe_mcp_name(name)?;
        let conn = self.persistence.acquire_connection().await?;
        let mut scope_id = id.to_owned();
        match scope {
            CustomMcpScope::Provider if !self.agents.contains_key(id) => {
                return Err(DiscussError::UnknownAgent {
                    agent_key: id.to_owned(),
                });
            }
            CustomMcpScope::Team => {
                let team = AgentId::new(id).map_err(|_| DiscussError::Validation {
                    message: "invalid Team identity".to_owned(),
                })?;
                self.resolve_team(&team).await?;
            }
            CustomMcpScope::Session => {
                let session = DiscussSessionId::from_str(id).map_err(|_| DiscussError::Validation {
                    message: "invalid session identity".to_owned(),
                })?;
                load_discuss_session(&conn, &session.to_string())
                    .await?
                    .ok_or(DiscussError::SessionNotFound {
                        discuss_session_id: session,
                    })?;
                scope_id = session.to_string();
            }
            _ => {}
        }
        if assign {
            if load_custom_mcp(&conn, name).await?.is_none() {
                return Err(DiscussError::Validation {
                    message: "custom MCP does not exist".to_owned(),
                });
            }
            insert_mcp_assignment(&conn, assignment_scope(scope), &scope_id, name).await?;
        } else {
            delete_mcp_assignment(&conn, assignment_scope(scope), &scope_id, name).await?;
        }
        Ok(DiscussResponse::Success)
    }
}

/// Compose a transient launch copy without modifying its persisted base.
pub(super) async fn composed_launch_config(
    persistence: &DiscussPersistence,
    domains: fn() -> Result<Vec<DiscussMcpDomain>, DiscussError>,
    provider: &str,
    setup: Option<&DiscussSessionSetup>,
    session_id: DiscussSessionId,
    base: Option<&SessionLaunchConfig>,
) -> Result<Option<SessionLaunchConfig>, DiscussError> {
    let team = match setup {
        Some(DiscussSessionSetup::Team { leader_id } | DiscussSessionSetup::TeamAtRoot { leader_id }) => {
            Some(leader_id.as_str())
        }
        _ => None,
    };
    let mut config = base.cloned().unwrap_or_default();
    config.mcp_servers =
        compose_custom_mcps(persistence, domains, provider, team, session_id, &config.mcp_servers).await?;
    Ok((base.is_some() || !config.mcp_servers.is_empty()).then_some(config))
}

pub(super) async fn compose_custom_mcps(
    persistence: &DiscussPersistence,
    domains: fn() -> Result<Vec<DiscussMcpDomain>, DiscussError>,
    provider: &str,
    team: Option<&str>,
    session_id: DiscussSessionId,
    base: &[McpServer],
) -> Result<Vec<McpServer>, DiscussError> {
    let conn = persistence.acquire_connection().await?;
    let reserved: HashSet<_> = domains()?
        .into_iter()
        .map(|domain| domain.server_name)
        .collect();
    let mut servers = Vec::new();
    let session = session_id.to_string();
    for (scope, id) in [
        (McpAssignmentScope::Provider, Some(provider)),
        (McpAssignmentScope::Team, team),
        (McpAssignmentScope::Session, Some(session.as_str())),
    ] {
        if let Some(id) = id {
            for name in list_mcp_assignments_by_scope(&conn, scope, id).await? {
                let row = load_custom_mcp(&conn, &name)
                    .await?
                    .ok_or_else(|| DiscussError::Persistence {
                        code: "db_query".to_owned(),
                        message: "custom MCP assignment has no descriptor".to_owned(),
                    })?;
                servers.push(row.descriptor);
            }
        }
    }
    servers.extend_from_slice(base);
    let mut names = HashSet::new();
    for server in &servers {
        let name = match server {
            McpServer::Stdio(server) => &server.name,
            McpServer::Http(server) => &server.name,
            McpServer::Sse(server) => &server.name,
            McpServer::Acp(server) => &server.name,
            _ => {
                return Err(DiscussError::Validation {
                    message: "unsupported custom MCP descriptor".to_owned(),
                });
            }
        };
        if reserved.contains(name.as_str()) {
            return Err(DiscussError::ReservedMcpName);
        }
        if !names.insert(name) {
            return Err(DiscussError::DuplicateMcpServerName);
        }
    }
    Ok(servers)
}

pub(super) type DetailProjection<E> = fn(&E) -> Value;

/// Per-operation presentation guidance.
pub struct McpOperationGuidance<E: 'static> {
    /// Published operation name.
    pub operation: &'static str,
    /// Safe follow-up derived from the reply.
    pub hint: fn(&Value) -> String,
    /// Curated error projection.
    pub error: fn(&E) -> McpGuidedError,
}

impl<E> Copy for McpOperationGuidance<E> {}
impl<E> Clone for McpOperationGuidance<E> {
    fn clone(&self) -> Self {
        *self
    }
}

/// Safe error fields presented to MCP clients.
pub struct McpGuidedError {
    /// Stable domain, when available.
    pub domain: Option<String>,
    /// Stable error code, when available.
    pub code: Option<String>,
    /// Curated safe message.
    pub message: String,
    /// Additional safe fields, excluding reserved keys.
    pub enrichment: Option<serde_json::Map<String, Value>>,
}

/// Guidance entries for a single route.
pub struct McpGuidanceDesignation<E: 'static> {
    /// Domain route slug.
    pub route_slug: &'static str,
    /// Published operations receiving guidance.
    pub operations: &'static [McpOperationGuidance<E>],
}

impl<E> Copy for McpGuidanceDesignation<E> {}
impl<E> Clone for McpGuidanceDesignation<E> {
    fn clone(&self) -> Self {
        *self
    }
}

/// Resource and guidance designations for MCP composition.
pub struct McpDesignations<'a, E: 'static> {
    /// Routes providing resources.
    pub resources: &'a [McpResourceDesignation],
    /// Routes providing operation guidance.
    pub guidance: &'a [McpGuidanceDesignation<E>],
}

impl<E> Copy for McpDesignations<'_, E> {}
impl<E> Clone for McpDesignations<'_, E> {
    fn clone(&self) -> Self {
        *self
    }
}

/// Names of the published resource operations for one MCP route.
#[derive(Clone, Copy, Debug)]
pub struct McpResourceDesignation {
    /// Domain route slug.
    pub route_slug: &'static str,
    /// Operation listing resources.
    pub list_operation: &'static str,
    /// Operation reading one resource.
    pub read_operation: &'static str,
}

struct McpResources<E: 'static> {
    list: &'static RequestOperationDescriptor<BusRpcContext, E>,
    read: &'static RequestOperationDescriptor<BusRpcContext, E>,
}

/// A collated tool retains the SDK payload and its generated bus descriptor.
struct McpToolSpec<E: 'static> {
    tool: Tool,
    descriptor: &'static RequestOperationDescriptor<BusRpcContext, E>,
    image_response: bool,
    guidance: Option<McpOperationGuidance<E>>,
}

pub(super) struct McpSpec<E: 'static> {
    tools: Vec<McpToolSpec<E>>,
    resources: Option<McpResources<E>>,
}

impl<E: 'static> McpSpec<E> {
    fn tool(&self, name: &str) -> Option<&McpToolSpec<E>> {
        self.tools
            .iter()
            .find(|tool| tool.tool.name.as_ref() == name)
    }
}

/// Collated tools for one published application domain.
pub(super) struct McpDomainSpec<E: 'static> {
    pub(super) server_name: &'static str,
    pub(super) route_slug: &'static str,
    pub(super) spec: Arc<McpSpec<E>>,
}

#[derive(Clone)]
pub(super) struct HttpMcpBearer(pub(super) Jwt);

#[cfg(test)]
pub(super) fn collate_mcp_specs<E: 'static>(
    publications: &[DomainPublication<BusRpcContext, E>],
) -> Result<Vec<McpDomainSpec<E>>, McpCollationError> {
    collate_mcp_specs_with_guidance(publications, &[], &[])
}

pub(super) fn collate_mcp_specs_with_guidance<E: 'static>(
    publications: &[DomainPublication<BusRpcContext, E>],
    designations: &[McpResourceDesignation],
    guidance: &[McpGuidanceDesignation<E>],
) -> Result<Vec<McpDomainSpec<E>>, McpCollationError> {
    let mut routes = HashSet::new();
    for item in guidance {
        if !routes.insert(item.route_slug) {
            return Err(McpCollationError::DuplicateGuidanceDesignation {
                route_slug: item.route_slug.to_owned(),
            });
        }
        if !publications
            .iter()
            .any(|domain| domain.route_slug == item.route_slug)
        {
            return Err(McpCollationError::UnknownGuidanceRoute {
                route_slug: item.route_slug.to_owned(),
            });
        }
    }
    let mut designated_routes = HashSet::new();
    for item in designations {
        if !designated_routes.insert(item.route_slug) {
            return Err(McpCollationError::DuplicateResourceDesignation {
                route_slug: item.route_slug.to_owned(),
            });
        }
        if !publications
            .iter()
            .any(|domain| domain.route_slug == item.route_slug)
        {
            return Err(McpCollationError::MissingResourceOperation {
                operation: item.list_operation.to_owned(),
            });
        }
    }
    publications
        .iter()
        .map(|domain| {
            let mut tools = Vec::new();
            let mut names = HashSet::new();
            let operations: &'static [_] = domain.operations;
            let resources = designations
                .iter()
                .find(|item| item.route_slug == domain.route_slug)
                .map(|item| {
                    let resolve = |name: &str| {
                        operations
                            .iter()
                            .find(|op| op.mcp_eligible && op.operation == name)
                            .ok_or_else(|| McpCollationError::MissingResourceOperation {
                                operation: name.to_owned(),
                            })
                    };
                    Ok::<_, McpCollationError>(McpResources {
                        list: resolve(item.list_operation)?,
                        read: resolve(item.read_operation)?,
                    })
                })
                .transpose()?;
            for descriptor in operations
                .iter()
                .filter(|descriptor| descriptor.mcp_eligible)
            {
                if !names.insert(descriptor.operation) {
                    return Err(McpCollationError::DuplicateQualifiedName {
                        qualified_operation: descriptor.qualified_operation.to_owned(),
                    });
                }
                // Resource providers are intentionally not exposed as tools.
                if resources
                    .as_ref()
                    .is_some_and(|r| std::ptr::eq(r.list, descriptor) || std::ptr::eq(r.read, descriptor))
                {
                    continue;
                }
                let mut tool = build_mcp_tool(descriptor)?;
                tool.guidance = guidance
                    .iter()
                    .find(|item| item.route_slug == domain.route_slug)
                    .and_then(|item| {
                        item.operations
                            .iter()
                            .find(|entry| entry.operation == descriptor.operation)
                    })
                    .copied();
                tools.push(tool);
            }
            if let Some(item) = guidance
                .iter()
                .find(|item| item.route_slug == domain.route_slug)
            {
                for entry in item.operations {
                    if !tools
                        .iter()
                        .any(|tool| tool.descriptor.operation == entry.operation)
                    {
                        return Err(McpCollationError::MissingGuidanceOperation {
                            operation: entry.operation.to_owned(),
                        });
                    }
                }
            }
            Ok(McpDomainSpec {
                server_name: domain.server_name,
                route_slug: domain.route_slug,
                spec: Arc::new(McpSpec { tools, resources }),
            })
        })
        .collect()
}

fn build_mcp_tool<E: 'static>(
    descriptor: &'static RequestOperationDescriptor<BusRpcContext, E>,
) -> Result<McpToolSpec<E>, McpCollationError> {
    let input_schema = schema_object((descriptor.input_schema)())
        .filter(|schema| schema.get("type").and_then(Value::as_str) == Some("object"))
        .ok_or_else(|| McpCollationError::MissingInputSchema {
            qualified_operation: descriptor.qualified_operation.to_owned(),
        })?;
    let output_schema =
        schema_object((descriptor.output_schema)()).ok_or_else(|| McpCollationError::MissingOutputSchema {
            qualified_operation: descriptor.qualified_operation.to_owned(),
        })?;
    let image_response = is_image_output_schema(&output_schema);
    let mut tool = Tool::new(descriptor.operation, descriptor.operation, input_schema);
    if !image_response && output_schema.get("type").and_then(Value::as_str) == Some("object") {
        tool.output_schema = Some(output_schema);
    }
    Ok(McpToolSpec {
        tool,
        descriptor,
        image_response,
        guidance: None,
    })
}

/// Builds tools-only native services. Use `discuss_mcp_domains_with_resources` for resources.
pub fn discuss_mcp_domains<E>(
    publications: &[DomainPublication<BusRpcContext, E>],
    error_details: fn(&E) -> Value,
    application_name: &'static str,
) -> Result<Vec<DiscussMcpDomain>, DiscussError>
where
    E: Error + Send + Sync + 'static,
{
    discuss_mcp_domains_with_resources(publications, &[], error_details, application_name)
}

/// Builds native services with designated resource operations.
pub fn discuss_mcp_domains_with_resources<E>(
    publications: &[DomainPublication<BusRpcContext, E>],
    designations: &[McpResourceDesignation],
    error_details: fn(&E) -> Value,
    application_name: &'static str,
) -> Result<Vec<DiscussMcpDomain>, DiscussError>
where
    E: Error + Send + Sync + 'static,
{
    discuss_mcp_domains_with_guidance(publications, designations, &[], error_details, application_name)
}

/// Builds native services with designated resources and operation guidance.
pub fn discuss_mcp_domains_with_guidance<E>(
    publications: &[DomainPublication<BusRpcContext, E>],
    designations: &[McpResourceDesignation],
    guidance: &[McpGuidanceDesignation<E>],
    error_details: fn(&E) -> Value,
    application_name: &'static str,
) -> Result<Vec<DiscussMcpDomain>, DiscussError>
where
    E: Error + Send + Sync + 'static,
{
    let domains = collate_mcp_specs_with_guidance(publications, designations, guidance)?;
    Ok(domains
        .into_iter()
        .map(|domain| DiscussMcpDomain {
            server_name: domain.server_name,
            service: Arc::new(NativeDiscussMcpService {
                spec: domain.spec,
                error_details,
                application_name,
            }),
        })
        .collect())
}

struct NativeDiscussMcpService<E: 'static> {
    spec: Arc<McpSpec<E>>,
    error_details: DetailProjection<E>,
    application_name: &'static str,
}

#[async_trait]
impl<E: 'static> DiscussMcpService for NativeDiscussMcpService<E>
where
    E: Error + Send + Sync + 'static,
{
    async fn start(
        &self,
        transport: McpAcpTransport,
        cancellation: CancellationToken,
        context: BusRpcContext,
        worker_jwt: Jwt,
    ) -> Option<Pin<Box<dyn Future<Output = ()> + Send>>> {
        let service = ApplicationMcpService::new(
            Arc::clone(&self.spec),
            context,
            worker_jwt,
            self.error_details,
            self.application_name,
        );
        let running = service.serve_with_ct(transport, cancellation).await.ok()?;
        Some(Box::pin(async move {
            let _ = running.waiting().await;
        }))
    }
}

/// Shared rmcp service for a single collated domain.
pub(super) struct ApplicationMcpService<E: 'static> {
    spec: Arc<McpSpec<E>>,
    context: BusRpcContext,
    worker_jwt: Jwt,
    error_details: DetailProjection<E>,
    application_name: &'static str,
}

impl<E: 'static> ApplicationMcpService<E> {
    pub(super) fn new(
        spec: Arc<McpSpec<E>>,
        context: BusRpcContext,
        worker_jwt: Jwt,
        error_details: DetailProjection<E>,
        application_name: &'static str,
    ) -> Self {
        Self {
            spec,
            context,
            worker_jwt,
            error_details,
            application_name,
        }
    }
}

impl<E: Error + Send + Sync + 'static> ApplicationMcpService<E> {
    fn tools_list(&self) -> ListToolsResult {
        ListToolsResult::with_all_items(
            self.spec
                .tools
                .iter()
                .map(|tool| tool.tool.clone())
                .collect(),
        )
    }

    async fn call_tool_for(
        &self,
        request: CallToolRequestParams,
        bearer: Option<&HttpMcpBearer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let tool_name = request.name.as_ref();
        let tool = resolve_mcp_tool(&self.spec, tool_name)?;
        let arguments = Value::Object(request.arguments.unwrap_or_default());
        tracing::debug!(route = tool_name, parameters = %arguments, "MCP route request");
        let context = self
            .context
            .with_jwt(select_request_jwt(bearer, &self.worker_jwt));
        match dispatch_selected_tool(tool, context, arguments).await {
            Ok(value) => {
                tracing::debug!(result = %truncated_debug(&value), "MCP route success");
                if let Some(guidance) = tool.guidance {
                    let mut result = mcp_success_response(tool.image_response, value.clone());
                    if result.is_error == Some(true) {
                        return Ok(mcp_guided_error(McpGuidedError {
                            domain: None,
                            code: None,
                            message: "Image response unavailable".to_owned(),
                            enrichment: None,
                        })
                        .into());
                    }
                    result.content.push(ContentBlock::text(
                        serde_json::json!({"_hint": (guidance.hint)(&value)}).to_string(),
                    ));
                    Ok(result.into())
                } else {
                    Ok(mcp_success_response(tool.image_response, value).into())
                }
            }
            Err(error) => {
                tracing::error!(error = %error, "MCP route error");
                let result = match tool.guidance {
                    Some(guidance) => mcp_guided_error((guidance.error)(&error)),
                    None => mcp_tool_error(&error, self.error_details),
                };
                Ok(result.into())
            }
        }
    }

    async fn dispatch_resource(
        &self,
        descriptor: &'static RequestOperationDescriptor<BusRpcContext, E>,
        bearer: Option<&HttpMcpBearer>,
        arguments: Value,
    ) -> Result<Value, ErrorData> {
        let context = self
            .context
            .with_jwt(select_request_jwt(bearer, &self.worker_jwt));
        (descriptor.dispatch)(context, arguments)
            .await
            .map_err(|error| {
                ErrorData::internal_error(
                    error.to_string(),
                    Some(serde_json::json!({ "error": (self.error_details)(&error), "message": error.to_string() })),
                )
            })
    }

    async fn list_resources_for(&self, bearer: Option<&HttpMcpBearer>) -> Result<ListResourcesResult, ErrorData> {
        let resources = self
            .spec
            .resources
            .as_ref()
            .ok_or_else(ErrorData::method_not_found::<rmcp::model::ListResourcesRequestMethod>)?;
        let value = self
            .dispatch_resource(resources.list, bearer, serde_json::json!({}))
            .await?;
        let items: Vec<Resource> = serde_json::from_value(value.get("resources").cloned().unwrap_or(Value::Null))
            .map_err(|error| ErrorData::internal_error(error.to_string(), None))?;
        Ok(ListResourcesResult::with_all_items(items))
    }

    async fn read_resource_for(
        &self,
        uri: &str,
        bearer: Option<&HttpMcpBearer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        let resources = self
            .spec
            .resources
            .as_ref()
            .ok_or_else(ErrorData::method_not_found::<rmcp::model::ReadResourceRequestMethod>)?;
        let value = self
            .dispatch_resource(resources.read, bearer, serde_json::json!({"uri": uri}))
            .await?;
        let contents = value
            .get("contents")
            .filter(|value| !value.is_null())
            .ok_or_else(|| ErrorData::resource_not_found("resource not found", None))?;
        let contents: ResourceContents = serde_json::from_value(contents.clone())
            .map_err(|error| ErrorData::internal_error(error.to_string(), None))?;
        Ok(ReadResourceResult::new(vec![contents]).into())
    }
}

fn request_bearer(context: &RequestContext<RoleServer>) -> Option<&HttpMcpBearer> {
    context
        .extensions
        .get::<Parts>()
        .and_then(|parts| parts.extensions.get::<HttpMcpBearer>())
}

impl<E: 'static> ServerHandler for ApplicationMcpService<E>
where
    E: Error + Send + Sync + 'static,
{
    fn get_info(&self) -> ServerConfig {
        let capabilities = if self.spec.resources.is_some() {
            ServerCapabilities::builder()
                .enable_tools()
                .enable_resources()
                .build()
        } else {
            ServerCapabilities::builder().enable_tools().build()
        };
        ServerConfig::new(capabilities)
            .with_protocol_version(ProtocolVersion::V_2025_03_26)
            .with_server_info(Implementation::new(self.application_name, env!("CARGO_PKG_VERSION")))
            .with_instructions("Application tools")
    }

    async fn list_tools(
        &self,
        request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let result = self.tools_list();
        tracing::debug!(
            route = "tools/list",
            parameters = %truncated_debug(&request),
            tool_count = result.tools.len(),
            "MCP route request"
        );
        Ok(result)
    }

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        self.list_resources_for(request_bearer(&context)).await
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        self.read_resource_for(&request.uri, request_bearer(&context))
            .await
    }

    fn get_tool(&self, name: &str) -> Option<Tool> {
        self.spec.tool(name).map(|tool| tool.tool.clone())
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        request_context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        self.call_tool_for(request, request_bearer(&request_context))
            .await
    }
}

fn select_request_jwt(bearer: Option<&HttpMcpBearer>, worker_jwt: &Jwt) -> Jwt {
    bearer
        .map(|bearer| bearer.0.clone())
        .unwrap_or_else(|| worker_jwt.clone())
}

async fn dispatch_selected_tool<E: 'static>(
    tool: &McpToolSpec<E>,
    context: BusRpcContext,
    arguments: Value,
) -> Result<Value, E> {
    (tool.descriptor.dispatch)(context, arguments).await
}

fn resolve_mcp_tool<'spec, E: 'static>(
    spec: &'spec McpSpec<E>,
    name: &str,
) -> Result<&'spec McpToolSpec<E>, ErrorData> {
    spec.tool(name).ok_or_else(|| {
        ErrorData::invalid_params(
            format!("unknown MCP tool: {name}"),
            Some(serde_json::json!({ "tool": name })),
        )
    })
}

fn mcp_success_response(image_response: bool, value: Value) -> CallToolResult {
    if image_response {
        image_tool_result(value)
    } else if !value.is_object() {
        CallToolResult::success(vec![ContentBlock::text(value.to_string())])
    } else {
        CallToolResult::structured(value)
    }
}

fn mcp_tool_error<E: Error>(error: &E, error_details: DetailProjection<E>) -> CallToolResult {
    let details = error_details(error);
    let content = serde_json::json!({ "error": details, "message": error.to_string() }).to_string();
    CallToolResult::error(vec![ContentBlock::text(content)])
}

fn mcp_guided_error(error: McpGuidedError) -> CallToolResult {
    let mut fields = serde_json::Map::new();
    fields.insert("message".to_owned(), Value::String(error.message));
    if let Some(domain) = error.domain {
        fields.insert("domain".to_owned(), Value::String(domain));
    }
    if let Some(code) = error.code {
        fields.insert("code".to_owned(), Value::String(code));
    }
    if let Some(enrichment) = error.enrichment {
        for (key, value) in enrichment {
            if !matches!(key.as_str(), "message" | "domain" | "code") {
                fields.insert(key, value);
            }
        }
    }
    CallToolResult::error(vec![ContentBlock::text(
        serde_json::json!({"_error": fields}).to_string(),
    )])
}

/// Publishes an object schema, resolving only local raw JSON pointers with cycle protection.
fn schema_object(schema: Schema) -> Option<Arc<JsonObject>> {
    let value = schema.as_value();
    let mut object = value.as_object()?.clone();
    let mut resolved = value;
    let mut visited = HashSet::new();
    while resolved.get("type").is_none() {
        let Some(reference) = resolved.get("$ref").and_then(Value::as_str) else {
            break;
        };
        if !visited.insert(reference) {
            break;
        }
        let Some(target) = reference
            .strip_prefix('#')
            .and_then(|pointer| value.pointer(pointer))
        else {
            break;
        };
        resolved = target;
    }
    if let Some(schema_type) = resolved.get("type") {
        object.insert("type".to_owned(), schema_type.clone());
    }
    Some(Arc::new(object))
}

/// Converts the renderer contract to native MCP image content without decoding PNG bytes.
fn image_tool_result(value: Value) -> CallToolResult {
    let Value::Object(mut fields) = value else {
        return CallToolResult::error(vec![ContentBlock::text("image tool returned an invalid response")]);
    };
    let Some(Value::Array(bytes)) = fields.remove("image") else {
        return CallToolResult::error(vec![ContentBlock::text("image tool returned no PNG bytes")]);
    };
    let image = bytes
        .into_iter()
        .map(|byte| byte.as_u64().and_then(|byte| u8::try_from(byte).ok()))
        .collect::<Option<Vec<_>>>();
    let Some(image) = image else {
        return CallToolResult::error(vec![ContentBlock::text("image tool returned invalid PNG bytes")]);
    };
    let mut content = vec![ContentBlock::image(
        base64::engine::general_purpose::STANDARD.encode(image),
        "image/png",
    )];
    if let Some(Value::String(text)) = fields.remove("content") {
        content.push(ContentBlock::text(text));
    }
    let mut result = CallToolResult::success(content);
    if let Some(data) = fields.remove("data").filter(|data| !data.is_null()) {
        result.structured_content = Some(data);
    }
    result
}

fn is_image_output_schema(schema: &JsonObject) -> bool {
    let Some(properties) = schema.get("properties").and_then(Value::as_object) else {
        return false;
    };
    let image_required = schema
        .get("required")
        .and_then(Value::as_array)
        .is_some_and(|required| required.iter().any(|field| field.as_str() == Some("image")));
    image_required
        && properties.contains_key("image")
        && properties.contains_key("content")
        && properties.contains_key("data")
}

fn truncated_debug(value: &(impl Debug + ?Sized)) -> String {
    let text = format!("{value:?}");
    let mut chars = text.chars();
    let mut result: String = chars.by_ref().take(480).collect();
    if chars.next().is_some() {
        result.push_str("...");
    }
    result
}

/// Structural failures while collating generated MCP operation metadata.
#[derive(Debug, Error)]
pub(super) enum McpCollationError {
    /// Duplicate guidance route.
    #[error("duplicate MCP guidance designation: {route_slug}")]
    DuplicateGuidanceDesignation { route_slug: String },
    /// Guidance route is not published.
    #[error("unknown MCP guidance route: {route_slug}")]
    UnknownGuidanceRoute { route_slug: String },
    /// Guidance operation is not a published tool.
    #[error("missing MCP guidance operation: {operation}")]
    MissingGuidanceOperation { operation: String },
    /// More than one designation targets the same route.
    #[error("duplicate MCP resource designation: {route_slug}")]
    DuplicateResourceDesignation { route_slug: String },
    /// A resource provider operation is not published.
    #[error("missing MCP resource operation: {operation}")]
    MissingResourceOperation { operation: String },
    /// Two eligible operations share one domain-local tool name.
    #[error("duplicate qualified MCP tool name: {qualified_operation}")]
    DuplicateQualifiedName { qualified_operation: String },
    /// An eligible operation's input schema cannot be published as a JSON object.
    #[error("missing input schema for MCP tool: {qualified_operation}")]
    MissingInputSchema { qualified_operation: String },
    /// An eligible operation's output schema cannot be published as a JSON object.
    #[error("missing output schema for MCP tool: {qualified_operation}")]
    MissingOutputSchema { qualified_operation: String },
}

impl From<McpCollationError> for DiscussError {
    fn from(error: McpCollationError) -> Self {
        Self::McpSetup {
            message: error.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use agent_client_protocol::v1::schema::{EnvVariable, HttpHeader, McpServerHttp, McpServerStdio};
    use serde_json::json;

    use aves::bus::{OperationDispatchFuture, RequestOperationKind};

    use super::*;

    fn safe_hint(_: &Value) -> String {
        "safe follow-up".into()
    }
    fn completed(response: CallToolResponse) -> Value {
        let CallToolResponse::Complete(result) = response else {
            panic!("expected completed tool call")
        };
        serde_json::to_value(result).unwrap()
    }
    fn safe_error(_: &std::io::Error) -> McpGuidedError {
        McpGuidedError {
            domain: Some("domain".into()),
            code: Some("code".into()),
            message: "safe".into(),
            enrichment: None,
        }
    }
    static GUIDANCE: [McpOperationGuidance<std::io::Error>; 1] = [McpOperationGuidance {
        operation: "read",
        hint: safe_hint,
        error: safe_error,
    }];

    fn value_dispatch(_: BusRpcContext, args: Value) -> OperationDispatchFuture<std::io::Error> {
        Box::pin(async move { Ok(args.get("reply").cloned().unwrap_or(Value::Null)) })
    }
    static PRESENTATION_OPERATIONS: [RequestOperationDescriptor<BusRpcContext, std::io::Error>; 2] = [
        RequestOperationDescriptor {
            domain: "presentation",
            operation: "image",
            qualified_operation: "presentation.image",
            canonical_variant: "Image",
            kind: RequestOperationKind::Query,
            mcp_eligible: true,
            input_type: "Input",
            response_type: "Output",
            response_variant: "Image",
            input_schema,
            output_schema: image_output_schema,
            dispatch: value_dispatch,
        },
        RequestOperationDescriptor {
            domain: "presentation",
            operation: "primitive",
            qualified_operation: "presentation.primitive",
            canonical_variant: "Primitive",
            kind: RequestOperationKind::Query,
            mcp_eligible: true,
            input_type: "Input",
            response_type: "Output",
            response_variant: "Primitive",
            input_schema,
            output_schema: string_schema,
            dispatch: value_dispatch,
        },
    ];
    static PRESENTATION_PUBLICATION: [DomainPublication<BusRpcContext, std::io::Error>; 1] = [DomainPublication {
        server_name: "Presentation",
        route_slug: "presentation",
        operations: &PRESENTATION_OPERATIONS,
    }];
    static PRESENTATION_GUIDANCE: [McpOperationGuidance<std::io::Error>; 2] = [
        McpOperationGuidance {
            operation: "image",
            hint: safe_hint,
            error: safe_error,
        },
        McpOperationGuidance {
            operation: "primitive",
            hint: safe_hint,
            error: safe_error,
        },
    ];

    #[tokio::test]
    async fn guided_image_and_primitive_preserve_original_content() {
        let designation = McpGuidanceDesignation {
            route_slug: "presentation",
            operations: &PRESENTATION_GUIDANCE,
        };
        let guided = collate_mcp_specs_with_guidance(&PRESENTATION_PUBLICATION, &[], &[designation]).unwrap();
        let legacy = collate_mcp_specs_with_guidance(&PRESENTATION_PUBLICATION, &[], &[]).unwrap();
        let service = |spec: Arc<McpSpec<std::io::Error>>| {
            ApplicationMcpService::new(
                spec,
                BusRpcContext::unavailable(),
                Jwt::from_opaque("worker".into()),
                io_error_details,
                "test",
            )
        };
        let guided = service(guided[0].spec.clone());
        let legacy = service(legacy[0].spec.clone());
        for (name, reply) in [
            ("image", json!({"image":[1,2,3],"content":"caption","data":{"id":5}})),
            ("primitive", json!("value")),
        ] {
            let request = || serde_json::from_value(json!({"name":name,"arguments":{"reply":reply}})).unwrap();
            let actual = completed(guided.call_tool_for(request(), None).await.unwrap());
            let original = completed(legacy.call_tool_for(request(), None).await.unwrap());
            assert_eq!(actual["structuredContent"], original["structuredContent"]);
            let blocks = actual["content"].as_array().unwrap();
            let original_blocks = original["content"].as_array().unwrap();
            assert_eq!(&blocks[..original_blocks.len()], original_blocks.as_slice());
            assert_eq!(blocks.len(), original_blocks.len() + 1);
            assert_eq!(
                serde_json::from_str::<Value>(blocks.last().unwrap()["text"].as_str().unwrap()).unwrap(),
                json!({"_hint":"safe follow-up"})
            );
        }
        let request = || serde_json::from_value(json!({"name":"image","arguments":{"reply":{"image":[256]}}})).unwrap();
        let actual = completed(guided.call_tool_for(request(), None).await.unwrap());
        assert_eq!(actual["isError"], true);
        assert_eq!(actual["content"].as_array().unwrap().len(), 1);
        assert_eq!(
            serde_json::from_str::<Value>(actual["content"][0]["text"].as_str().unwrap()).unwrap(),
            json!({"_error":{"message":"Image response unavailable"}})
        );
    }

    #[derive(Debug, Error)]
    #[error("SYNTHETIC_DISPLAY_MARKER")]
    struct SyntheticMarkerError;
    fn marker_dispatch(_: BusRpcContext, _: Value) -> OperationDispatchFuture<SyntheticMarkerError> {
        Box::pin(async { Err(SyntheticMarkerError) })
    }
    fn marker_details(_: &SyntheticMarkerError) -> Value {
        json!({"marker":"SYNTHETIC_DETAIL_MARKER"})
    }
    fn marker_error(_: &SyntheticMarkerError) -> McpGuidedError {
        McpGuidedError {
            domain: Some("stable".into()),
            code: Some("failure".into()),
            message: "safe".into(),
            enrichment: None,
        }
    }
    static MARKER_OPERATIONS: [RequestOperationDescriptor<BusRpcContext, SyntheticMarkerError>; 1] =
        [RequestOperationDescriptor {
            domain: "marker",
            operation: "read",
            qualified_operation: "marker.read",
            canonical_variant: "Marker::Read",
            kind: RequestOperationKind::Query,
            mcp_eligible: true,
            input_type: "Input",
            response_type: "Output",
            response_variant: "Read",
            input_schema,
            output_schema: object_output_schema,
            dispatch: marker_dispatch,
        }];
    static MARKER_PUBLICATIONS: [DomainPublication<BusRpcContext, SyntheticMarkerError>; 2] = [
        DomainPublication {
            server_name: "Marker",
            route_slug: "marker",
            operations: &MARKER_OPERATIONS,
        },
        DomainPublication {
            server_name: "Sibling",
            route_slug: "sibling",
            operations: &MARKER_OPERATIONS,
        },
    ];
    static MARKER_GUIDANCE: [McpOperationGuidance<SyntheticMarkerError>; 1] = [McpOperationGuidance {
        operation: "read",
        hint: safe_hint,
        error: marker_error,
    }];

    #[tokio::test]
    async fn synthetic_markers_are_denied_only_on_designated_route() {
        let designation = McpGuidanceDesignation {
            route_slug: "marker",
            operations: &MARKER_GUIDANCE,
        };
        let domains = collate_mcp_specs_with_guidance(&MARKER_PUBLICATIONS, &[], &[designation]).unwrap();
        for (index, domain) in domains.iter().enumerate() {
            let service = ApplicationMcpService::new(
                domain.spec.clone(),
                BusRpcContext::unavailable(),
                Jwt::from_opaque("worker".into()),
                marker_details,
                "test",
            );
            let request = serde_json::from_value(json!({"name":"read","arguments":{}})).unwrap();
            let response = completed(service.call_tool_for(request, None).await.unwrap());
            let serialized = response.to_string();
            assert_eq!(serialized.contains("SYNTHETIC_DISPLAY_MARKER"), index == 1);
            assert_eq!(serialized.contains("SYNTHETIC_DETAIL_MARKER"), index == 1);
            if index == 0 {
                assert_eq!(
                    serde_json::from_str::<Value>(response["content"][0]["text"].as_str().unwrap()).unwrap(),
                    json!({"_error":{"domain":"stable","code":"failure","message":"safe"}})
                );
            }
        }
    }

    #[test]
    fn guidance_collation_checks_route_and_operation() {
        let valid = McpGuidanceDesignation {
            route_slug: "synthetic",
            operations: &GUIDANCE,
        };
        assert!(collate_mcp_specs_with_guidance(&SYNTHETIC_PUBLICATIONS, &[], &[valid]).is_ok());
        assert!(matches!(
            collate_mcp_specs_with_guidance(&SYNTHETIC_PUBLICATIONS, &[], &[valid, valid]),
            Err(McpCollationError::DuplicateGuidanceDesignation { .. })
        ));
        let unknown = McpGuidanceDesignation {
            route_slug: "missing",
            operations: &GUIDANCE,
        };
        assert!(matches!(
            collate_mcp_specs_with_guidance(&SYNTHETIC_PUBLICATIONS, &[], &[unknown]),
            Err(McpCollationError::UnknownGuidanceRoute { .. })
        ));
        let wrong = McpGuidanceDesignation {
            route_slug: "empty",
            operations: &GUIDANCE,
        };
        assert!(matches!(
            collate_mcp_specs_with_guidance(&SYNTHETIC_PUBLICATIONS, &[], &[wrong]),
            Err(McpCollationError::MissingGuidanceOperation { .. })
        ));
    }

    #[test]
    fn guided_errors_preserve_base_and_exclude_raw_markers() {
        let raw = std::io::Error::other("DISPLAY_MARKER");
        let legacy = mcp_tool_error(&raw, |_| json!({"marker":"DETAIL_MARKER"}));
        let legacy = serde_json::to_string(&legacy).unwrap();
        assert!(legacy.contains("DISPLAY_MARKER") && legacy.contains("DETAIL_MARKER"));
        let mut projected = safe_error(&raw);
        projected.enrichment = Some(
            json!({"domain":"bad", "code":"bad", "message":"bad", "recovery":"safe"})
                .as_object()
                .unwrap()
                .clone(),
        );
        let guided = serde_json::to_value(mcp_guided_error(projected)).unwrap();
        let text = guided["content"][0]["text"].as_str().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(text).unwrap(),
            json!({"_error":{"domain":"domain","code":"code","message":"safe","recovery":"safe"}})
        );
        assert!(!guided.to_string().contains("DISPLAY_MARKER") && !guided.to_string().contains("DETAIL_MARKER"));
        let no_identity = mcp_guided_error(McpGuidedError {
            domain: None,
            code: None,
            message: "safe".into(),
            enrichment: None,
        });
        let value = serde_json::to_value(no_identity).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(value["content"][0]["text"].as_str().unwrap()).unwrap(),
            json!({"_error":{"message":"safe"}})
        );
    }

    #[tokio::test]
    async fn guidance_is_scoped_to_the_designated_route() {
        let designation = McpGuidanceDesignation {
            route_slug: "synthetic",
            operations: &GUIDANCE,
        };
        let domains = collate_mcp_specs_with_guidance(&SYNTHETIC_PUBLICATIONS, &[], &[designation]).unwrap();
        let legacy = collate_mcp_specs_with_guidance(&SYNTHETIC_PUBLICATIONS, &[], &[]).unwrap();
        for (index, domain) in domains.iter().take(2).enumerate() {
            let service = ApplicationMcpService::new(
                domain.spec.clone(),
                BusRpcContext::unavailable(),
                Jwt::from_opaque("worker".into()),
                io_error_details,
                "test",
            );
            let baseline = ApplicationMcpService::new(
                legacy[index].spec.clone(),
                BusRpcContext::unavailable(),
                Jwt::from_opaque("worker".into()),
                io_error_details,
                "test",
            );
            for fail in [false, true] {
                let request = || serde_json::from_value(json!({"name":"read", "arguments":{"fail":fail}})).unwrap();
                let actual = completed(service.call_tool_for(request(), None).await.unwrap());
                let original = completed(baseline.call_tool_for(request(), None).await.unwrap());
                if index == 1 {
                    assert_eq!(actual, original);
                    continue;
                }
                if fail {
                    let text = actual["content"][0]["text"].as_str().unwrap();
                    assert_eq!(
                        serde_json::from_str::<Value>(text).unwrap(),
                        json!({"_error":{"domain":"domain","code":"code","message":"safe"}})
                    );
                } else {
                    assert_eq!(actual["structuredContent"], original["structuredContent"]);
                    let blocks = actual["content"].as_array().unwrap();
                    assert_eq!(blocks.len(), original["content"].as_array().unwrap().len() + 1);
                    assert_eq!(
                        serde_json::from_str::<Value>(blocks.last().unwrap()["text"].as_str().unwrap()).unwrap(),
                        json!({"_hint":"safe follow-up"})
                    );
                }
            }
        }
    }

    #[test]
    fn custom_descriptor_debug_redacts_secrets() {
        let stdio = McpServer::Stdio(
            McpServerStdio::new("example", "server")
                .args(vec!["--flag".to_owned()])
                .env(vec![EnvVariable::new("TOKEN", "secret-value")]),
        );
        let http = McpServer::Http(
            McpServerHttp::new("remote", "https://example.test")
                .headers(vec![HttpHeader::new("Authorization", "header-secret")]),
        );
        let stdio_public = serde_json::to_value(redact_custom_mcp(stdio.clone()).unwrap()).unwrap();
        let http_public = serde_json::to_value(redact_custom_mcp(http.clone()).unwrap()).unwrap();
        assert_eq!(stdio_public["command"], "server");
        assert_eq!(stdio_public["args"][0], "--flag");
        assert_eq!(
            stdio_public["env"][0],
            serde_json::json!({"name":"TOKEN", "value":"<redacted>"})
        );
        assert_eq!(http_public["url"], "https://example.test");
        assert_eq!(
            http_public["headers"][0],
            serde_json::json!({"name":"Authorization", "value":"<redacted>"})
        );
        assert!(
            serde_json::to_string(&stdio)
                .unwrap()
                .contains("secret-value")
        );
        assert!(
            serde_json::to_string(&http)
                .unwrap()
                .contains("header-secret")
        );
        assert!(!format!("{:?}", SensitiveMcpDescriptor(stdio)).contains("secret-value"));
        assert!(safe_mcp_name("../unsafe").is_err());
        assert!(safe_mcp_name("safe-name").is_ok());
    }

    static DISPATCHES: AtomicUsize = AtomicUsize::new(0);

    fn input_schema() -> Schema {
        json!({
            "type": "object",
            "properties": { "value": { "type": "string" } },
            "required": ["value"]
        })
        .try_into()
        .expect("object input schema")
    }

    fn object_output_schema() -> Schema {
        json!({
            "type": "object",
            "properties": { "ok": { "type": "boolean" } },
            "required": ["ok"]
        })
        .try_into()
        .expect("object output schema")
    }

    fn string_schema() -> Schema {
        schemars::schema_for!(String)
    }

    fn array_schema() -> Schema {
        schemars::schema_for!(Vec<String>)
    }

    fn image_output_schema() -> Schema {
        json!({
            "type": "object",
            "properties": {
                "image": { "type": "array", "items": { "type": "integer", "minimum": 0, "maximum": 255 } },
                "content": { "type": "string" },
                "data": { "type": "object" }
            },
            "required": ["image"]
        })
        .try_into()
        .expect("image output schema")
    }

    fn invalid_schema() -> Schema {
        false.into()
    }

    fn dispatch(_: BusRpcContext, arguments: Value) -> OperationDispatchFuture<std::io::Error> {
        DISPATCHES.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if arguments.get("fail").and_then(Value::as_bool) == Some(true) {
                Err(std::io::Error::other("typed descriptor failure"))
            } else {
                Ok(json!({ "ok": true }))
            }
        })
    }

    fn io_error_details(error: &std::io::Error) -> Value {
        json!({ "kind": format!("{:?}", error.kind()) })
    }

    fn resource_list_dispatch(_: BusRpcContext, _: Value) -> OperationDispatchFuture<std::io::Error> {
        Box::pin(async {
            Ok(json!({ "resources": [
            { "uri": "test://one", "name": "one", "mimeType": "text/plain" },
            { "uri": "test://two", "name": "two", "description": "second" }
        ] }))
        })
    }

    fn resource_read_dispatch(_: BusRpcContext, arguments: Value) -> OperationDispatchFuture<std::io::Error> {
        Box::pin(async move {
            match arguments.get("uri").and_then(Value::as_str) {
                Some("test://one") => {
                    Ok(json!({ "contents": { "uri": "test://one", "mimeType": "text/plain", "text": "content" } }))
                }
                Some("test://failure") => Err(std::io::Error::other("typed descriptor failure")),
                _ => Ok(json!({ "contents": null })),
            }
        })
    }

    static RESOURCE_OPERATIONS: [RequestOperationDescriptor<BusRpcContext, std::io::Error>; 2] = [
        RequestOperationDescriptor {
            domain: "resource",
            operation: "listResources",
            qualified_operation: "resource.listResources",
            canonical_variant: "Resource::List",
            kind: RequestOperationKind::Query,
            mcp_eligible: true,
            input_type: "Input",
            response_type: "Output",
            response_variant: "List",
            input_schema,
            output_schema: object_output_schema,
            dispatch: resource_list_dispatch,
        },
        RequestOperationDescriptor {
            domain: "resource",
            operation: "readResource",
            qualified_operation: "resource.readResource",
            canonical_variant: "Resource::Read",
            kind: RequestOperationKind::Query,
            mcp_eligible: true,
            input_type: "Input",
            response_type: "Output",
            response_variant: "Read",
            input_schema,
            output_schema: object_output_schema,
            dispatch: resource_read_dispatch,
        },
    ];

    static RESOURCE_PUBLICATION: [DomainPublication<BusRpcContext, std::io::Error>; 1] = [DomainPublication {
        server_name: "Resource",
        route_slug: "resource",
        operations: &RESOURCE_OPERATIONS,
    }];

    const RESOURCE_DESIGNATION: McpResourceDesignation = McpResourceDesignation {
        route_slug: "resource",
        list_operation: "listResources",
        read_operation: "readResource",
    };

    fn resource_service(designations: &[McpResourceDesignation]) -> ApplicationMcpService<std::io::Error> {
        let domains = collate_mcp_specs_with_guidance(&RESOURCE_PUBLICATION, designations, &[]).unwrap();
        ApplicationMcpService::new(
            domains[0].spec.clone(),
            BusRpcContext::unavailable(),
            Jwt::from_opaque("worker".into()),
            io_error_details,
            "test",
        )
    }

    static SYNTHETIC_OPERATIONS: [RequestOperationDescriptor<BusRpcContext, std::io::Error>; 1] =
        [RequestOperationDescriptor {
            domain: "synthetic",
            operation: "read",
            qualified_operation: "synthetic.read",
            canonical_variant: "Synthetic::Read",
            kind: RequestOperationKind::Query,
            mcp_eligible: true,
            input_type: "Input",
            response_type: "ObjectOutput",
            response_variant: "Read",
            input_schema,
            output_schema: object_output_schema,
            dispatch,
        }];

    static DUPLICATE_OPERATIONS: [RequestOperationDescriptor<BusRpcContext, std::io::Error>; 2] = [
        RequestOperationDescriptor {
            domain: "synthetic",
            operation: "read",
            qualified_operation: "synthetic.read",
            canonical_variant: "Synthetic::Read",
            kind: RequestOperationKind::Query,
            mcp_eligible: true,
            input_type: "Input",
            response_type: "ObjectOutput",
            response_variant: "Read",
            input_schema,
            output_schema: object_output_schema,
            dispatch,
        },
        RequestOperationDescriptor {
            domain: "synthetic",
            operation: "read",
            qualified_operation: "synthetic.other_read",
            canonical_variant: "Synthetic::OtherRead",
            kind: RequestOperationKind::Query,
            mcp_eligible: true,
            input_type: "Input",
            response_type: "ObjectOutput",
            response_variant: "OtherRead",
            input_schema,
            output_schema: object_output_schema,
            dispatch,
        },
    ];

    static INELIGIBLE_OPERATIONS: [RequestOperationDescriptor<BusRpcContext, std::io::Error>; 1] =
        [RequestOperationDescriptor {
            domain: "synthetic",
            operation: "hidden",
            qualified_operation: "synthetic.hidden",
            canonical_variant: "Synthetic::Hidden",
            kind: RequestOperationKind::Query,
            mcp_eligible: false,
            input_type: "Input",
            response_type: "ObjectOutput",
            response_variant: "Hidden",
            input_schema,
            output_schema: object_output_schema,
            dispatch,
        }];

    static DUPLICATE_PUBLICATION: [DomainPublication<BusRpcContext, std::io::Error>; 1] = [DomainPublication {
        server_name: "Duplicate",
        route_slug: "duplicate",
        operations: &DUPLICATE_OPERATIONS,
    }];

    static INELIGIBLE_PUBLICATION: [DomainPublication<BusRpcContext, std::io::Error>; 1] = [DomainPublication {
        server_name: "Ineligible",
        route_slug: "ineligible",
        operations: &INELIGIBLE_OPERATIONS,
    }];

    static SYNTHETIC_PUBLICATIONS: [DomainPublication<BusRpcContext, std::io::Error>; 3] = [
        DomainPublication {
            server_name: "Synthetic",
            route_slug: "synthetic",
            operations: &SYNTHETIC_OPERATIONS,
        },
        DomainPublication {
            server_name: "Second",
            route_slug: "second",
            operations: &SYNTHETIC_OPERATIONS,
        },
        DomainPublication {
            server_name: "Empty",
            route_slug: "empty",
            operations: &[],
        },
    ];

    fn descriptor() -> &'static RequestOperationDescriptor<BusRpcContext, std::io::Error> {
        &SYNTHETIC_OPERATIONS[0]
    }

    fn image_descriptor() -> &'static RequestOperationDescriptor<BusRpcContext, std::io::Error> {
        static DESCRIPTOR: RequestOperationDescriptor<BusRpcContext, std::io::Error> = RequestOperationDescriptor {
            domain: "synthetic",
            operation: "render",
            qualified_operation: "synthetic.render",
            canonical_variant: "Synthetic::Render",
            kind: RequestOperationKind::Mutation,
            mcp_eligible: true,
            input_type: "Input",
            response_type: "ImageOutput",
            response_variant: "Render",
            input_schema,
            output_schema: image_output_schema,
            dispatch,
        };
        &DESCRIPTOR
    }

    fn invalid_input_descriptor() -> &'static RequestOperationDescriptor<BusRpcContext, std::io::Error> {
        static DESCRIPTOR: RequestOperationDescriptor<BusRpcContext, std::io::Error> = RequestOperationDescriptor {
            domain: "synthetic",
            operation: "invalid_input",
            qualified_operation: "synthetic.invalid_input",
            canonical_variant: "Synthetic::InvalidInput",
            kind: RequestOperationKind::Query,
            mcp_eligible: true,
            input_type: "Input",
            response_type: "ObjectOutput",
            response_variant: "InvalidInput",
            input_schema: invalid_schema,
            output_schema: object_output_schema,
            dispatch,
        };
        &DESCRIPTOR
    }

    fn invalid_output_descriptor() -> &'static RequestOperationDescriptor<BusRpcContext, std::io::Error> {
        static DESCRIPTOR: RequestOperationDescriptor<BusRpcContext, std::io::Error> = RequestOperationDescriptor {
            domain: "synthetic",
            operation: "invalid_output",
            qualified_operation: "synthetic.invalid_output",
            canonical_variant: "Synthetic::InvalidOutput",
            kind: RequestOperationKind::Query,
            mcp_eligible: true,
            input_type: "Input",
            response_type: "ObjectOutput",
            response_variant: "InvalidOutput",
            input_schema,
            output_schema: invalid_schema,
            dispatch,
        };
        &DESCRIPTOR
    }

    fn array_input_descriptor() -> &'static RequestOperationDescriptor<BusRpcContext, std::io::Error> {
        static DESCRIPTOR: RequestOperationDescriptor<BusRpcContext, std::io::Error> = RequestOperationDescriptor {
            domain: "synthetic",
            operation: "array_input",
            qualified_operation: "synthetic.array_input",
            canonical_variant: "Synthetic::ArrayInput",
            kind: RequestOperationKind::Query,
            mcp_eligible: true,
            input_type: "Array",
            response_type: "ObjectOutput",
            response_variant: "ArrayInput",
            input_schema: array_schema,
            output_schema: object_output_schema,
            dispatch,
        };
        &DESCRIPTOR
    }

    fn string_output_descriptor() -> &'static RequestOperationDescriptor<BusRpcContext, std::io::Error> {
        static DESCRIPTOR: RequestOperationDescriptor<BusRpcContext, std::io::Error> = RequestOperationDescriptor {
            domain: "synthetic",
            operation: "string_output",
            qualified_operation: "synthetic.string_output",
            canonical_variant: "Synthetic::StringOutput",
            kind: RequestOperationKind::Query,
            mcp_eligible: true,
            input_type: "Input",
            response_type: "String",
            response_variant: "StringOutput",
            input_schema,
            output_schema: string_schema,
            dispatch,
        };
        &DESCRIPTOR
    }

    fn array_output_descriptor() -> &'static RequestOperationDescriptor<BusRpcContext, std::io::Error> {
        static DESCRIPTOR: RequestOperationDescriptor<BusRpcContext, std::io::Error> = RequestOperationDescriptor {
            domain: "synthetic",
            operation: "array_output",
            qualified_operation: "synthetic.array_output",
            canonical_variant: "Synthetic::ArrayOutput",
            kind: RequestOperationKind::Query,
            mcp_eligible: true,
            input_type: "Input",
            response_type: "Array",
            response_variant: "ArrayOutput",
            input_schema,
            output_schema: array_schema,
            dispatch,
        };
        &DESCRIPTOR
    }

    #[test]
    fn structured_success_contains_one_text_block_and_the_structured_value() {
        let value = json!({ "Obsidian": [] });
        let result = CallToolResult::structured(value.clone());
        assert_eq!(result.structured_content, Some(value));
        assert_eq!(result.content.len(), 1);
        assert_eq!(result.is_error, Some(false));
    }

    #[test]
    fn success_responses_preserve_object_and_primitive_shapes() {
        let object = mcp_success_response(false, json!({ "x": 1 }));
        assert_eq!(object.structured_content, Some(json!({ "x": 1 })));
        assert_eq!(object.content.len(), 1);
        let primitive = mcp_success_response(false, json!("value"));
        assert_eq!(primitive.content.len(), 1);
        assert_eq!(primitive.is_error, Some(false));
    }

    #[test]
    fn image_results_validate_bytes_and_preserve_optional_payloads() {
        let result = image_tool_result(json!({ "image": [0, 1, 255], "content": "done", "data": {"ok": true} }));
        assert_eq!(result.content.len(), 2);
        assert_eq!(result.structured_content, Some(json!({ "ok": true })));
        let image = result.content[0].as_image().expect("native image block");
        assert_eq!(image.data, "AAH/");
        assert_eq!(image.mime_type, "image/png");
        assert_eq!(result.content[1].as_text().unwrap().text, "done");
        let optional_values = image_tool_result(json!({ "image": [0], "content": 42, "data": null }));
        assert_eq!(optional_values.content.len(), 1);
        assert_eq!(optional_values.structured_content, None);
        let invalid_object = image_tool_result(json!("not an object"));
        assert_eq!(
            invalid_object.content[0].as_text().unwrap().text,
            "image tool returned an invalid response"
        );
        let missing_bytes = image_tool_result(json!({}));
        assert_eq!(
            missing_bytes.content[0].as_text().unwrap().text,
            "image tool returned no PNG bytes"
        );
        let negative_byte = image_tool_result(json!({ "image": [-1] }));
        assert_eq!(
            negative_byte.content[0].as_text().unwrap().text,
            "image tool returned invalid PNG bytes"
        );
        let fractional_byte = image_tool_result(json!({ "image": [1.5] }));
        assert_eq!(
            fractional_byte.content[0].as_text().unwrap().text,
            "image tool returned invalid PNG bytes"
        );
        assert_eq!(image_tool_result(json!({ "image": [256] })).is_error, Some(true));
    }

    #[test]
    fn error_projection_is_wrapped_as_the_stable_unstructured_content() {
        #[derive(Debug, thiserror::Error)]
        #[error("typed failure")]
        struct TypedError;
        let result = mcp_tool_error(&TypedError, |_| json!({ "code": "test" }));
        assert_eq!(result.structured_content, None);
        assert_eq!(result.is_error, Some(true));
        assert_eq!(result.content.len(), 1);
        assert_eq!(
            result.content[0].as_text().unwrap().text,
            r#"{"error":{"code":"test"},"message":"typed failure"}"#
        );
    }

    #[test]
    fn debug_truncation_counts_unicode_characters() {
        for (debug_length, source_chars, truncated) in [(479, 477, false), (480, 478, false), (481, 479, true)] {
            let value = "🦀".repeat(source_chars);
            let result = truncated_debug(&value);
            assert_eq!(result.chars().count(), if truncated { 483 } else { debug_length });
            assert_eq!(result.ends_with("..."), truncated);
            assert!(result.starts_with('"'));
            assert!(
                result
                    .chars()
                    .nth(1)
                    .is_some_and(|character| character == '🦀')
            );
        }
    }

    #[test]
    fn synthetic_descriptor_builds_sdk_tool_and_retains_typed_dispatch() {
        let tool = build_mcp_tool(descriptor()).expect("valid descriptor schemas");
        assert_eq!(tool.tool.name.as_ref(), "read");
        assert_eq!(
            tool.tool.input_schema.get("type"),
            Some(&Value::String("object".into()))
        );
        assert_eq!(
            tool.tool
                .output_schema
                .as_ref()
                .and_then(|schema| schema.get("type")),
            Some(&Value::String("object".into()))
        );
        assert!(!tool.image_response);
        assert_eq!(tool.descriptor.domain, "synthetic");
        assert_eq!(tool.descriptor.operation, "read");
        assert_eq!(tool.descriptor.qualified_operation, "synthetic.read");
        assert_eq!(tool.descriptor.canonical_variant, "Synthetic::Read");
        assert_eq!(tool.descriptor.kind, RequestOperationKind::Query);
        assert!(tool.descriptor.mcp_eligible);
        assert_eq!(tool.descriptor.input_type, "Input");
        assert_eq!(tool.descriptor.response_type, "ObjectOutput");
        assert_eq!(tool.descriptor.response_variant, "Read");
    }

    #[test]
    fn image_descriptor_omits_native_output_schema() {
        let tool = build_mcp_tool(image_descriptor()).expect("valid image descriptor");
        assert!(tool.image_response);
        assert!(tool.tool.output_schema.is_none());
    }

    #[test]
    fn invalid_input_and_output_schemas_keep_qualified_error_identity() {
        assert!(matches!(
            build_mcp_tool(invalid_input_descriptor()),
            Err(McpCollationError::MissingInputSchema { qualified_operation })
                if qualified_operation == "synthetic.invalid_input"
        ));
        assert!(matches!(
            build_mcp_tool(invalid_output_descriptor()),
            Err(McpCollationError::MissingOutputSchema { qualified_operation })
                if qualified_operation == "synthetic.invalid_output"
        ));
        assert!(matches!(
            build_mcp_tool(array_input_descriptor()),
            Err(McpCollationError::MissingInputSchema { qualified_operation })
                if qualified_operation == "synthetic.array_input"
        ));
        assert!(
            build_mcp_tool(array_output_descriptor())
                .expect("array output schema")
                .tool
                .output_schema
                .is_none()
        );
        assert!(
            build_mcp_tool(string_output_descriptor())
                .expect("string output schema")
                .tool
                .output_schema
                .is_none()
        );
    }

    #[test]
    fn tool_lookup_is_domain_local_and_unknown_names_never_dispatch() {
        let spec = McpSpec {
            tools: vec![build_mcp_tool(descriptor()).expect("valid descriptor")],
            resources: None,
        };
        let error = match resolve_mcp_tool(&spec, "missing") {
            Err(error) => error,
            Ok(_) => panic!("unknown tools must not resolve"),
        };
        assert_eq!(error.message, "unknown MCP tool: missing");
    }

    #[test]
    fn collation_preserves_empty_domains_and_allows_same_tool_name_across_domains() {
        let domains = collate_mcp_specs(&SYNTHETIC_PUBLICATIONS).expect("valid publications");
        assert_eq!(domains.len(), 3);
        assert_eq!(domains[0].spec.tools.len(), 1);
        assert_eq!(domains[1].spec.tools.len(), 1);
        assert!(domains[2].spec.tools.is_empty());
        assert!(!Arc::ptr_eq(&domains[0].spec, &domains[1].spec));
    }

    #[test]
    fn resource_designations_resolve_and_remove_only_the_designated_tools() {
        let designation = McpResourceDesignation {
            route_slug: "synthetic",
            list_operation: "read",
            read_operation: "read",
        };
        let domains = collate_mcp_specs_with_guidance(&SYNTHETIC_PUBLICATIONS, &[designation], &[]).unwrap();
        assert!(domains[0].spec.resources.is_some());
        assert!(resolve_mcp_tool(&domains[0].spec, "read").is_err());
        assert!(domains[1].spec.resources.is_none());
        assert!(resolve_mcp_tool(&domains[1].spec, "read").is_ok());
        let missing = McpResourceDesignation {
            read_operation: "missing",
            ..designation
        };
        assert!(matches!(
            collate_mcp_specs_with_guidance(&SYNTHETIC_PUBLICATIONS, &[missing], &[]),
            Err(McpCollationError::MissingResourceOperation { .. })
        ));
    }

    #[test]
    fn resource_capability_is_only_advertised_for_designated_domains() {
        let designation = McpResourceDesignation {
            route_slug: "synthetic",
            list_operation: "read",
            read_operation: "read",
        };
        let domains = collate_mcp_specs_with_guidance(&SYNTHETIC_PUBLICATIONS, &[designation], &[]).unwrap();
        for (index, domain) in domains.iter().enumerate() {
            let service = ApplicationMcpService::new(
                domain.spec.clone(),
                BusRpcContext::unavailable(),
                Jwt::from_opaque("worker".into()),
                io_error_details,
                "test",
            );
            let info = service.get_info();
            assert_eq!(info.protocol_version, ProtocolVersion::V_2025_03_26);
            assert!(info.capabilities.tools.is_some());
            assert_eq!(info.capabilities.resources.is_some(), index == 0);
            if let Some(resources) = info.capabilities.resources {
                assert_ne!(resources.subscribe, Some(true));
                assert_ne!(resources.list_changed, Some(true));
            }
        }
    }

    #[tokio::test]
    async fn resources_list_and_read_project_the_designated_responses() {
        let service = resource_service(&[RESOURCE_DESIGNATION]);
        let bearer = HttpMcpBearer(Jwt::from_opaque("http-token".into()));
        assert!(service.tools_list().tools.is_empty());
        let request: CallToolRequestParams =
            serde_json::from_value(json!({"name":"listResources", "arguments":{}})).unwrap();
        assert_eq!(
            service
                .call_tool_for(request, None)
                .await
                .unwrap_err()
                .message,
            "unknown MCP tool: listResources"
        );
        let list = service.list_resources_for(Some(&bearer)).await.unwrap();
        assert_eq!(list.next_cursor, None);
        assert_eq!(list.resources.len(), 2);
        assert_eq!(list.resources[0].uri, "test://one");
        assert_eq!(list.resources[0].mime_type.as_deref(), Some("text/plain"));
        assert_eq!(list.resources[1].description.as_deref(), Some("second"));
        let read = service.read_resource_for("test://one", None).await.unwrap();
        let ReadResourceResponse::Complete(read) = read else {
            panic!("expected completed resource read");
        };
        let value = serde_json::to_value(read).unwrap();
        assert_eq!(
            value["contents"][0],
            json!({ "uri": "test://one", "mimeType": "text/plain", "text": "content" })
        );
        assert_eq!(
            service
                .read_resource_for("test://missing", None)
                .await
                .unwrap_err()
                .code
                .0,
            -32002
        );
        let error = service
            .read_resource_for("test://failure", Some(&bearer))
            .await
            .unwrap_err();
        assert_eq!(error.code.0, -32603);
        assert_eq!(
            error.data,
            Some(json!({"error": {"kind": "Other"}, "message": "typed descriptor failure"}))
        );
    }

    #[tokio::test]
    async fn legacy_no_designation_preserves_all_tools_and_dispatch() {
        let domains = discuss_mcp_domains(&RESOURCE_PUBLICATION, io_error_details, "test").unwrap();
        assert_eq!(domains.len(), 1);
        let service = resource_service(&[]);
        let info = service.get_info();
        assert!(info.capabilities.tools.is_some());
        assert!(info.capabilities.resources.is_none());
        assert_eq!(service.tools_list().tools.len(), 2);
        for name in ["listResources", "readResource"] {
            assert!(service.get_tool(name).is_some());
            let request: CallToolRequestParams =
                serde_json::from_value(json!({"name": name, "arguments": {"uri":"test://one"}})).unwrap();
            let result = service.call_tool_for(request, None).await.unwrap();
            let CallToolResponse::Complete(result) = result else {
                panic!("expected completed tool call");
            };
            let value = serde_json::to_value(result).unwrap();
            assert!(
                value["structuredContent"]
                    .get(if name == "listResources" {
                        "resources"
                    } else {
                        "contents"
                    })
                    .is_some()
            );
        }
        assert!(resolve_mcp_tool(&service.spec, "missing").is_err());
        assert_eq!(service.list_resources_for(None).await.unwrap_err().code.0, -32601);
    }

    #[test]
    fn collation_filters_ineligible_ops_and_rejects_duplicates_with_qualified_context() {
        let filtered = collate_mcp_specs(&INELIGIBLE_PUBLICATION).expect("valid empty catalog");
        assert!(filtered[0].spec.tools.is_empty());
        assert!(matches!(
            collate_mcp_specs(&DUPLICATE_PUBLICATION),
            Err(McpCollationError::DuplicateQualifiedName { qualified_operation })
                if qualified_operation == "synthetic.other_read"
        ));
    }

    #[test]
    fn schema_resolution_keeps_raw_json_pointer_and_cycle_guard_semantics() {
        let schema: Schema = json!({
            "$defs": { "First": { "$ref": "#/$defs/Second" }, "Second": { "type": "object" } },
            "$ref": "#/$defs/First"
        })
        .try_into()
        .expect("object schema");
        assert_eq!(schema_object(schema).unwrap().get("type"), Some(&json!("object")));

        let cycle: Schema = json!({ "$defs": { "Loop": { "$ref": "#/$defs/Loop" } }, "$ref": "#/$defs/Loop" })
            .try_into()
            .expect("object schema");
        assert_eq!(schema_object(cycle).unwrap().get("type"), None);
        let missing: Schema = json!({ "$ref": "#/$defs/Missing" })
            .try_into()
            .expect("object schema");
        assert_eq!(schema_object(missing).unwrap().get("type"), None);
        let external: Schema = json!({ "$ref": "https://example.test/schema" })
            .try_into()
            .expect("object schema");
        assert_eq!(schema_object(external).unwrap().get("type"), None);
    }

    #[test]
    fn native_token_selection_prefers_http_bearer_and_falls_back_to_worker() {
        let worker = Jwt::from_opaque("worker-token".into());
        let bearer = HttpMcpBearer(Jwt::from_opaque("http-token".into()));
        assert_eq!(select_request_jwt(Some(&bearer), &worker).as_str(), "http-token");
        assert_eq!(select_request_jwt(None, &worker).as_str(), "worker-token");
    }

    #[tokio::test]
    async fn selected_generated_descriptor_dispatches_success_and_typed_failure() {
        let tool = build_mcp_tool(descriptor()).expect("valid descriptor");
        let context = BusRpcContext::unavailable();
        DISPATCHES.store(0, Ordering::SeqCst);
        let success = dispatch_selected_tool(&tool, context.clone(), json!({})).await;
        assert_eq!(success.expect("descriptor success"), json!({ "ok": true }));
        let failure = dispatch_selected_tool(&tool, context, json!({ "fail": true }))
            .await
            .expect_err("descriptor preserves its typed error");
        assert_eq!(failure.to_string(), "typed descriptor failure");
        let error_response = mcp_tool_error(&failure, io_error_details);
        assert_eq!(error_response.is_error, Some(true));
        assert_eq!(error_response.content.len(), 1);
        assert_eq!(error_response.structured_content, None);
        assert_eq!(
            error_response.content[0].as_text().unwrap().text,
            r#"{"error":{"kind":"Other"},"message":"typed descriptor failure"}"#
        );
        assert_eq!(DISPATCHES.load(Ordering::SeqCst), 2);
    }
}
