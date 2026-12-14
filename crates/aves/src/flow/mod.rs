//! Aves-owned Flow runtime domain.

mod actor;
mod adapter;
mod ast;
mod blackboard;
mod catalog;
mod checkpoints;
mod controllers;
mod cron;
mod database;
mod domain;
mod graph;
mod handle;
mod hook;
mod mailbox;
mod mcp;
mod messages;
mod mobility;
mod registration;
mod replication;
mod snapshot;
mod tick;
mod triggers;
mod types;

#[cfg(test)]
mod fixtures;

pub(crate) use ast::resolve_script_limits;

pub use adapter::OwnerLifecycleResult;
pub use ast::{
    AgentNodeConfig, BlackboardBinding, CapabilityRequest, ContentAddressedPath, ContentAddressedRoot, ContentHash,
    FlowNode, NodeConstraints, NodeDataSpace, OrderNodeConfig, RuntimeConstraints, ScriptNodeConfig,
};
pub use blackboard::{BoundInputs, BoundOutputs};
pub use cron::{CronExpression, CronTriggerConfig, FlowTriggerRecord};
pub use database::{ExecutionDocumentLink, FlowStore};
pub use domain::{FlowCheckedTriggerSourceService, FlowControlService, FlowDomain, FlowTriggerSourceService};
pub use graph::{FlowGraph, FlowGraphAst, GraphNode};
pub use hook::{
    FlowAppCheckpointCommittedContext, FlowAppCheckpointContext, FlowAppCheckpointFuture, FlowAppCheckpointResult,
    FlowAppHookContext, FlowAppHookError, FlowAppHookFuture, FlowAppLandingContext, FlowAppRestoreContext,
    FlowAppRestoreFuture, FlowAppTakeoffContext, FlowAppTakeoffFuture, FlowAppTakeoffResult, FlowAppWorkspaceHook,
    FlowWorkspaceFuture, FlowWorkspaceHookBoot, FlowWorkspaceHookFactory, FlowWorkspaceHookFuture,
};
pub use messages::{
    AbortInput, CreateFlowInput, CreateFlowTriggerInput, DeleteFlowInput, DeleteFlowTriggerInput,
    ErasedLifecycleMessage, FireCheckedSourceTriggerInput, FireSourceTriggerInput, FlowBroadcast,
    FlowTriggerDeletedOutput, FlowTriggersListedOutput, FlowsListedOutput, GetExecutionDetailInput, GetFlowInput,
    LifecycleCorrelation, LifecycleError, LifecycleStart, LifecycleSuccess, LifecycleTick, ListActiveExecutionsInput,
    ListFlowTriggersInput, ListFlowsInput, ListSourceTriggersInput, ListTerminalExecutionsInput, SetEnabledInput,
    SourceTriggersListedOutput, StartInput, StartedOutput, UpdateFlowInput, UpdateFlowTriggerInput, dispatch_abort,
    dispatch_create_flow, dispatch_create_flow_trigger, dispatch_delete_flow, dispatch_delete_flow_trigger,
    dispatch_get_execution_detail, dispatch_get_flow, dispatch_list_active_executions, dispatch_list_flow_triggers,
    dispatch_list_flows, dispatch_list_terminal_executions, dispatch_set_enabled, dispatch_start, dispatch_update_flow,
    dispatch_update_flow_trigger, flow_operation_descriptors_with_root_error, flow_specta_operations,
};
pub use mobility::{
    FlowActivationAcknowledgement, FlowAuthorityState, FlowExecutionNativeReferences,
    FlowMobilityCommitAcknowledgement, FlowMobilitySnapshot, FlowYieldAcknowledgement,
};
pub use registration::{
    CancellationDisposition, FlowNodeRegistry, NodeKind, NodeKindDescriptor, NodeKindRegistration,
    NodeLifecycleContext, NodeLifecycleDispatchError, NodeLifecycleResult, NodeRegistrationSupply,
    SideEffectDisposition, WorkspacePreparation, WorkspacePreparationError, WorkspaceSeed,
};
pub use snapshot::{ExecutionSnapshot, ExecutionSnapshotStore, NodeExecutionSnapshot, NodeExecutionStatus};
pub use triggers::{FlowStartRequest, TriggerAdapterRegistration, TriggerRegistry};
pub use types::{
    BlackboardError, ControllerError, FlowAdapterError, FlowBootOptions, FlowCronError, FlowDefinition, FlowError,
    FlowExecutionDetail, FlowExecutionId, FlowExecutionSnapshot, FlowExecutionStatus, FlowGraphLoadError, FlowId,
    FlowInvocationKind, FlowMobilityDestination, FlowNodeId, FlowRegistrationError, FlowSettings, FlowTimestamp,
    FlowWorkspaceMapping, FlowWorkspaceMappingMode, FlowWorkspaceSourceError, FlowWorkspaceSourceService,
    NodeExecutionId, ScriptSourceLocation, SnapshotError, TickError, TriggerRegistrationError, WorkspaceError,
    checked_relative, mapping_destination, validate_mappings,
};
