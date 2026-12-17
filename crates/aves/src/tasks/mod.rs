mod actor;
mod adapter;
mod client;
mod compiler;
mod domain;
mod handle;
mod messages;
mod sandbox;
mod shell;
mod types;

use std::error::Error;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::flow::ContentAddressedRoot;

/// Resolves stored ScriptNode source without accessing its execution workspace.
pub trait StoredScriptSourceReader: Send + Sync {
    /// Reads the exact path from the given content-addressed root.
    fn read_source<'a>(
        &'a self,
        root: &'a ContentAddressedRoot,
        path: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<String, StoredScriptSourceError>> + Send + 'a>>;
}

/// A stored source lookup failure supplied by the embedder.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct StoredScriptSourceError(#[from] pub Box<dyn Error + Send + Sync>);

/// Optional Tasks construction input for stored source resolution.
#[derive(Clone)]
pub struct StoredScriptSourceReaderHandle(Arc<dyn StoredScriptSourceReader>);

impl StoredScriptSourceReaderHandle {
    /// Wraps an embedder-provided reader.
    pub fn new(reader: Arc<dyn StoredScriptSourceReader>) -> Self {
        Self(reader)
    }
}

pub use client::generated_guest_rpc_factory;
pub use domain::{TasksDomain, TasksLifecycleSudoService};
pub use messages::{
    CancelScriptExecutionInput, CancelShellExecutionInput, ScriptNodeTickedOutput, ShellNodeCancelledOutput,
    ShellNodeTickedOutput, StartRuntimeInput, StartScriptInput, StartShellInput, StartedOutput, StopRuntimeInput,
    SuccessOutput, TASKS_REQUEST_PAYLOAD_OPERATIONS, TasksBroadcast, TasksRequestPayload, TasksResponse,
    TickScriptInput, TickShellInput, tasks_specta_operations,
};
pub use shell::run_shell;
pub use types::{
    ScriptNodeCompletion, ScriptNodeFailure, ScriptNodeOutputs, ScriptNodeTickResult, ShellNodeCompletion,
    ShellNodeFailure, ShellNodeTickResult, ShellOutputFiles, ShellPostSpawnFailureKind, ShellRunSpec, ShellTerminal,
    ShellTerminalCause, TasksError,
};
