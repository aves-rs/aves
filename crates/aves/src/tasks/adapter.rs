use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Value, json};

use crate::bus::BusIngress;
use crate::flow::{
    BlackboardBinding, BoundOutputs, CancellationDisposition, ContentAddressedPath, ContentAddressedRoot,
    FlowAdapterError, FlowRegistrationError, NodeKind, NodeKindDescriptor, NodeKindRegistration, NodeLifecycleContext,
    NodeLifecycleDispatchError, NodeLifecycleResult, ScriptNodeConfig, SideEffectDisposition, WorkspacePreparation,
};

use super::StoredScriptSourceReaderHandle;
use super::domain::TasksLifecycleSudoService;
use super::messages::{
    CancelScriptExecutionInput, CancelShellExecutionInput, StartScriptInput, StartShellInput, TickScriptInput,
    TickShellInput,
};
use super::types::{
    ScriptNodeOutputs, ScriptNodeTickResult, ShellNodeCompletion, ShellNodeConfig, ShellNodeFailure,
    ShellNodeTickResult, TasksError,
};

pub(super) struct ScriptNodeOwnerState {
    lifecycle: Arc<dyn TasksLifecycleSudoService>,
    node_bus: Option<BusIngress>,
    source_reader: Option<StoredScriptSourceReaderHandle>,
}

struct ShellNodeOwnerState {
    lifecycle: Arc<dyn TasksLifecycleSudoService>,
}

pub(super) fn script_node_registration(
    lifecycle: Arc<dyn TasksLifecycleSudoService>,
    node_bus: Option<BusIngress>,
    source_reader: Option<StoredScriptSourceReaderHandle>,
) -> NodeKindRegistration {
    let descriptor = NodeKindDescriptor {
        kind: script_node_kind(),
        cancellation: CancellationDisposition::Cancellable,
        side_effects: SideEffectDisposition::Pure,
    };
    let owner_state = Arc::new(ScriptNodeOwnerState {
        lifecycle,
        node_bus,
        source_reader,
    });
    NodeKindRegistration::typed::<ScriptNodeConfig, _, _, _, _, _, _, _>(
        descriptor,
        |configuration| {
            if configuration.entry_point.trim().is_empty() {
                Err(FlowRegistrationError::Configuration {
                    message: "entry point must not be empty".to_owned(),
                })
            } else {
                Ok(())
            }
        },
        |context, configuration| async move {
            let (lifecycle, node_bus, source_reader) = script_owner_state(&context)?;
            let correlation = context.correlation;
            let (source, filename) = resolve_source(
                context.inputs.get("source").and_then(Value::as_str),
                &context.execution_root,
                &configuration.entry_point,
                configuration.source_root.as_ref(),
                &context.node.data_space.code_paths,
                source_reader.as_ref(),
            )
            .await
            .map_err(dispatch_adapter_error)?;
            let (fuel_limit, timeout_secs) = configuration.resolved_limits();
            lifecycle
                .start_script(StartScriptInput {
                    correlation: correlation.clone(),
                    source,
                    filename,
                    input: context.inputs.as_value(),
                    fuel_limit,
                    timeout_secs,
                    workspace_path: context.execution_root,
                    node_token: context.node_token,
                    node_bus,
                })
                .await
                .map_err(|error| NodeLifecycleDispatchError::Owner(Box::new(error)))?;
            Ok(NodeLifecycleResult::Running)
        },
        |context, _configuration| async move {
            let (lifecycle, _, _) = script_owner_state(&context)?;
            let correlation = context.correlation;
            let output = lifecycle
                .tick_script(TickScriptInput {
                    correlation,
                    input: context.inputs.as_value(),
                })
                .await
                .map_err(|error| NodeLifecycleDispatchError::Owner(Box::new(error)))?;
            match output.result {
                ScriptNodeTickResult::Running => Ok(NodeLifecycleResult::Running),
                ScriptNodeTickResult::Succeeded { completion } => {
                    let state = json!({"outputs": completion.outputs, "logs": completion.logs});
                    if !completion.errors.is_empty() {
                        return Ok(NodeLifecycleResult::Failed {
                            message: completion.errors.join("\n"),
                            state,
                        });
                    }
                    match project_script_outputs(&context.node.outputs, completion.outputs) {
                        Ok(outputs) => Ok(NodeLifecycleResult::Succeeded { outputs, state }),
                        Err(error) => Ok(NodeLifecycleResult::Failed {
                            message: error.to_string(),
                            state,
                        }),
                    }
                }
                ScriptNodeTickResult::Failed { failure } => Ok(NodeLifecycleResult::Failed {
                    message: failure.error.to_string(),
                    state: json!({"outputs": failure.outputs, "logs": failure.logs}),
                }),
            }
        },
        |context, _configuration| async move {
            let (lifecycle, _, _) = script_owner_state(&context)?;
            lifecycle
                .cancel_script_execution(CancelScriptExecutionInput {
                    node_execution_id: context.correlation.node_execution_id,
                })
                .await
                .map_err(|error| NodeLifecycleDispatchError::Owner(Box::new(error)))?;
            Ok(NodeLifecycleResult::Failed {
                message: String::from("ScriptNode execution cancelled"),
                state: Value::Null,
            })
        },
        Some(owner_state),
        WorkspacePreparation::new().node_content_roots::<ScriptNodeConfig>(|configuration| {
            configuration.source_root.clone().into_iter().collect()
        }),
    )
}

fn script_node_kind() -> NodeKind {
    NodeKind::parse("ScriptNode").expect("static node kind is valid")
}

pub(super) fn shell_node_registration(lifecycle: Arc<dyn TasksLifecycleSudoService>) -> NodeKindRegistration {
    let descriptor = NodeKindDescriptor {
        kind: shell_node_kind(),
        cancellation: CancellationDisposition::Cancellable,
        side_effects: SideEffectDisposition::SideEffecting,
    };
    let owner_state = Arc::new(ShellNodeOwnerState { lifecycle });
    NodeKindRegistration::typed::<ShellNodeConfig, _, _, _, _, _, _, _>(
        descriptor,
        |configuration| {
            let message = if configuration.interpreter.trim().is_empty() {
                Some("interpreter must not be empty")
            } else if configuration.commands.is_empty() {
                Some("commands must not be empty")
            } else if configuration.cwd.trim().is_empty() {
                Some("cwd must not be empty")
            } else {
                None
            };
            match message {
                Some(message) => Err(FlowRegistrationError::Configuration {
                    message: message.to_owned(),
                }),
                None => Ok(()),
            }
        },
        |context, configuration| async move {
            let lifecycle = shell_owner_state(&context)?;
            lifecycle
                .start_shell(StartShellInput {
                    correlation: context.correlation,
                    interpreter: configuration.interpreter,
                    commands: configuration.commands,
                    cwd: PathBuf::from(configuration.cwd),
                    timeout_secs: configuration.timeout_secs,
                    output: configuration.output,
                    input: context.inputs.as_value(),
                })
                .await
                .map_err(|error| NodeLifecycleDispatchError::Owner(Box::new(error)))?;
            Ok(NodeLifecycleResult::Running)
        },
        |context, _configuration| async move {
            let lifecycle = shell_owner_state(&context)?;
            let output = lifecycle
                .tick_shell(TickShellInput {
                    correlation: context.correlation,
                    input: context.inputs.as_value(),
                })
                .await
                .map_err(|error| NodeLifecycleDispatchError::Owner(Box::new(error)))?;
            match output.result {
                ShellNodeTickResult::Running => Ok(NodeLifecycleResult::Running),
                ShellNodeTickResult::Succeeded { completion } => {
                    let state = shell_completion_state(&completion);
                    let emitted = BTreeMap::from([
                        (String::from("exit_code"), json!(completion.exit_code)),
                        (String::from("stdout"), json!(completion.stdout)),
                        (String::from("stderr"), json!(completion.stderr)),
                    ]);
                    match project_shell_outputs(&context.node.outputs, &emitted) {
                        Ok(outputs) => Ok(NodeLifecycleResult::Succeeded { outputs, state }),
                        Err(error) => Ok(NodeLifecycleResult::Failed {
                            message: error.to_string(),
                            state,
                        }),
                    }
                }
                ShellNodeTickResult::Failed { failure } => Ok(NodeLifecycleResult::Failed {
                    message: failure.error.to_string(),
                    state: shell_failure_state(&failure),
                }),
            }
        },
        |context, _configuration| async move {
            let lifecycle = shell_owner_state(&context)?;
            match lifecycle
                .cancel_shell_execution(CancelShellExecutionInput {
                    node_execution_id: context.correlation.node_execution_id,
                })
                .await
            {
                Ok(output) => {
                    let state = match output.result {
                        ShellNodeTickResult::Running => Value::Null,
                        ShellNodeTickResult::Succeeded { completion } => shell_completion_state(&completion),
                        ShellNodeTickResult::Failed { failure } => shell_failure_state(&failure),
                    };
                    Ok(NodeLifecycleResult::Failed {
                        message: String::from("ShellNode execution cancelled"),
                        state,
                    })
                }
                Err(error) => Ok(NodeLifecycleResult::Failed {
                    message: error.to_string(),
                    state: Value::Null,
                }),
            }
        },
        Some(owner_state),
        WorkspacePreparation::new(),
    )
}

fn shell_node_kind() -> NodeKind {
    NodeKind::parse("ShellNode").expect("static node kind is valid")
}

fn shell_owner_state(
    context: &NodeLifecycleContext,
) -> Result<Arc<dyn TasksLifecycleSudoService>, NodeLifecycleDispatchError> {
    context
        .owner_state
        .as_ref()
        .and_then(|state| state.downcast_ref::<ShellNodeOwnerState>())
        .map(|state| state.lifecycle.clone())
        .ok_or_else(|| NodeLifecycleDispatchError::Owner(Box::new(TasksError::ShellOwnerStateUnavailable)))
}

fn shell_completion_state(completion: &ShellNodeCompletion) -> Value {
    json!({
        "exit_code": completion.exit_code, "stdout": completion.stdout, "stderr": completion.stderr,
        "stdout_dropped_bytes": completion.stdout_dropped_bytes, "stderr_dropped_bytes": completion.stderr_dropped_bytes,
        "stdout_abandoned_tail": completion.stdout_abandoned_tail, "stderr_abandoned_tail": completion.stderr_abandoned_tail,
    })
}

fn shell_failure_state(failure: &ShellNodeFailure) -> Value {
    json!({
        "error": failure.error, "exit_code": failure.exit_code, "stdout": failure.stdout, "stderr": failure.stderr,
        "stdout_dropped_bytes": failure.stdout_dropped_bytes, "stderr_dropped_bytes": failure.stderr_dropped_bytes,
        "stdout_abandoned_tail": failure.stdout_abandoned_tail, "stderr_abandoned_tail": failure.stderr_abandoned_tail,
    })
}

fn project_shell_outputs(
    bindings: &[BlackboardBinding],
    outputs: &BTreeMap<String, Value>,
) -> Result<BoundOutputs, FlowAdapterError> {
    project_outputs(bindings, shell_node_kind(), "ShellNode", |name| {
        outputs.get(name).cloned()
    })
}

type ScriptOwnerParts = (
    Arc<dyn TasksLifecycleSudoService>,
    Option<BusIngress>,
    Option<StoredScriptSourceReaderHandle>,
);

fn script_owner_state(context: &NodeLifecycleContext) -> Result<ScriptOwnerParts, NodeLifecycleDispatchError> {
    context
        .owner_state
        .as_ref()
        .and_then(|state| state.downcast_ref::<ScriptNodeOwnerState>())
        .map(|state| {
            (
                state.lifecycle.clone(),
                state.node_bus.clone(),
                state.source_reader.clone(),
            )
        })
        .ok_or_else(|| {
            NodeLifecycleDispatchError::Owner(Box::new(std::io::Error::other("ScriptNode owner state unavailable")))
        })
}

async fn resolve_source(
    inline: Option<&str>,
    workspace: &Path,
    entry_point: &str,
    root: Option<&ContentAddressedRoot>,
    paths: &[ContentAddressedPath],
    reader: Option<&StoredScriptSourceReaderHandle>,
) -> Result<(String, String), FlowAdapterError> {
    if let Some(source) = inline {
        return Ok((source.to_owned(), entry_point.to_owned()));
    }
    if let (Some(root), Some(reader)) = (root, reader) {
        let selected = select_source_path(root, paths)?;
        let source = reader
            .0
            .read_source(root, &selected.path)
            .await
            .map_err(|source| FlowAdapterError::Owner {
                kind: script_node_kind(),
                source: Box::new(source),
            })?;
        return Ok((source, source_filename(&selected.path)));
    }
    source_from_workspace(workspace, entry_point, root, paths)
}

fn source_from_workspace(
    workspace: &Path,
    entry_point: &str,
    root: Option<&ContentAddressedRoot>,
    paths: &[ContentAddressedPath],
) -> Result<(String, String), FlowAdapterError> {
    let source_path = if let Some(root) = root {
        source_filename(&select_source_path(root, paths)?.path)
    } else {
        entry_point.to_owned()
    };
    let source = fs::read_to_string(if root.is_some() {
        workspace.join("code").join(&source_path)
    } else {
        workspace.join(&source_path)
    })
    .map_err(|source| FlowAdapterError::Owner {
        kind: script_node_kind(),
        source: Box::new(source),
    })?;
    Ok((source, source_path))
}

fn select_source_path<'a>(
    root: &ContentAddressedRoot,
    paths: &'a [ContentAddressedPath],
) -> Result<&'a ContentAddressedPath, FlowAdapterError> {
    let mut matching_paths = paths.iter().filter(|path| path.root == *root);
    let selected = matching_paths
        .next()
        .ok_or_else(|| FlowAdapterError::InvalidOwnerInput {
            kind: script_node_kind(),
            message: "ScriptNode source root requires a configured code path".to_owned(),
        })?;
    if matching_paths.next().is_some() {
        return Err(FlowAdapterError::InvalidOwnerInput {
            kind: script_node_kind(),
            message: "ScriptNode source root requires exactly one configured code path".to_owned(),
        });
    }
    Ok(selected)
}

fn source_filename(path: &str) -> String {
    path.strip_prefix("code/").unwrap_or(path).to_owned()
}

fn project_script_outputs(
    bindings: &[BlackboardBinding],
    outputs: ScriptNodeOutputs,
) -> Result<BoundOutputs, FlowAdapterError> {
    project_outputs(bindings, script_node_kind(), "ScriptNode", |name| {
        outputs.get(name).cloned()
    })
}

fn project_outputs(
    bindings: &[BlackboardBinding],
    kind: NodeKind,
    label: &str,
    lookup: impl Fn(&str) -> Option<Value>,
) -> Result<BoundOutputs, FlowAdapterError> {
    let mut values = BTreeMap::new();
    for binding in bindings {
        let value = lookup(&binding.name).ok_or_else(|| FlowAdapterError::InvalidOwnerInput {
            kind: kind.clone(),
            message: format!("{label} did not emit configured output {}", binding.name),
        })?;
        values.insert(binding.name.clone(), value);
    }
    Ok(BoundOutputs::new(values))
}

fn dispatch_adapter_error(error: FlowAdapterError) -> NodeLifecycleDispatchError {
    match error {
        FlowAdapterError::Owner { source, .. } => NodeLifecycleDispatchError::Owner(source),
        other => NodeLifecycleDispatchError::Owner(Box::new(other)),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    use super::super::messages::{
        ScriptNodeTickedOutput, ShellNodeCancelledOutput, ShellNodeTickedOutput, StartRuntimeInput, StartedOutput,
        StopRuntimeInput, SuccessOutput,
    };
    use crate::bus::BusRpcContext;
    use crate::flow::{
        BlackboardBinding, BoundInputs, FlowExecutionId, FlowId, FlowNode, FlowNodeId, LifecycleCorrelation,
        NodeConstraints, NodeDataSpace, NodeExecutionId,
    };
    use async_trait::async_trait;
    use uuid::Uuid;

    use super::*;

    #[derive(Default)]
    struct RecordingTasks(Mutex<Vec<StartScriptInput>>);

    #[async_trait]
    impl TasksLifecycleSudoService for RecordingTasks {
        async fn start_script(&self, input: StartScriptInput) -> Result<StartedOutput, TasksError> {
            let correlation = input.correlation.clone();
            self.0.lock().unwrap().push(input);
            Ok(StartedOutput { correlation })
        }
        async fn tick_script(&self, _: TickScriptInput) -> Result<ScriptNodeTickedOutput, TasksError> {
            unreachable!()
        }
        async fn cancel_script_execution(&self, _: CancelScriptExecutionInput) -> Result<SuccessOutput, TasksError> {
            unreachable!()
        }
        async fn start_shell(&self, _: StartShellInput) -> Result<StartedOutput, TasksError> {
            unreachable!()
        }
        async fn tick_shell(&self, _: TickShellInput) -> Result<ShellNodeTickedOutput, TasksError> {
            unreachable!()
        }
        async fn cancel_shell_execution(
            &self,
            _: CancelShellExecutionInput,
        ) -> Result<ShellNodeCancelledOutput, TasksError> {
            unreachable!()
        }
        async fn start_runtime(&self, _: StartRuntimeInput) -> Result<SuccessOutput, TasksError> {
            unreachable!()
        }
        async fn stop_runtime(&self, _: StopRuntimeInput) -> Result<SuccessOutput, TasksError> {
            unreachable!()
        }
    }

    async fn dispatch(
        tasks: Arc<RecordingTasks>,
        reader: Option<StoredScriptSourceReaderHandle>,
        workspace: &Path,
        root: Option<ContentAddressedRoot>,
        paths: Vec<ContentAddressedPath>,
        inline: Option<&str>,
    ) -> Result<NodeLifecycleResult, NodeLifecycleDispatchError> {
        let registration = script_node_registration(tasks, None, reader);
        let config = ScriptNodeConfig {
            source_root: root,
            entry_point: "entry.ts".into(),
            fuel_limit: 0,
            timeout_secs: 0,
        };
        let node_id = FlowNodeId(Uuid::new_v4());
        let node = FlowNode {
            id: node_id,
            label: "test".into(),
            constraints: NodeConstraints::default(),
            data_space: NodeDataSpace {
                code_paths: paths,
                state_paths: vec![],
            },
            inputs: vec![],
            outputs: vec![],
            node_kind: script_node_kind(),
            configuration: serde_json::to_value(&config).unwrap(),
        };
        let inputs: BoundInputs =
            serde_json::from_value(json!({"values": inline.map(|s| json!({"source": s})).unwrap_or(json!({}))}))
                .unwrap();
        let context = NodeLifecycleContext {
            correlation: LifecycleCorrelation {
                node_kind: script_node_kind(),
                flow_id: FlowId(Uuid::new_v4()),
                flow_node_id: node_id,
                flow_execution_id: FlowExecutionId(Uuid::new_v4()),
                node_execution_id: NodeExecutionId(Uuid::new_v4()),
            },
            execution_root: workspace.to_path_buf(),
            node,
            inputs,
            node_token: None,
            bus_context: BusRpcContext::unavailable(),
            mcp_ports: crate::flow::FlowMcpPorts::new(None),
            owner_state: None,
        };
        registration.dispatch_start(context, Box::new(config)).await
    }

    #[derive(Default)]
    struct Reader {
        calls: Mutex<Vec<(ContentAddressedRoot, String)>>,
        fail: bool,
    }

    impl super::super::StoredScriptSourceReader for Reader {
        fn read_source<'a>(
            &'a self,
            root: &'a ContentAddressedRoot,
            path: &'a str,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<String, super::super::StoredScriptSourceError>> + Send + 'a>,
        > {
            Box::pin(async move {
                self.calls
                    .lock()
                    .unwrap()
                    .push((root.clone(), path.to_owned()));
                if self.fail {
                    return Err(super::super::StoredScriptSourceError(Box::new(std::io::Error::other(
                        "reader failed",
                    ))));
                }
                Ok(root.digest.to_string())
            })
        }
    }

    fn root(bytes: &[u8]) -> ContentAddressedRoot {
        ContentAddressedRoot {
            digest: iroh_blobs::Hash::new(bytes).to_string().try_into().unwrap(),
        }
    }

    #[tokio::test]
    async fn dispatch_reads_each_revision_and_preserves_workspace() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("sentinel"), "unchanged").unwrap();
        let tasks = Arc::new(RecordingTasks::default());
        let reader = Arc::new(Reader::default());
        let handle = StoredScriptSourceReaderHandle::new(reader.clone());
        let first = root(b"first");
        let second = root(b"second");
        let paths = vec![
            ContentAddressedPath {
                root: first.clone(),
                path: "code/src/main.ts".into(),
            },
            ContentAddressedPath {
                root: second.clone(),
                path: "code/src/main.ts".into(),
            },
        ];
        dispatch(
            tasks.clone(),
            Some(handle.clone()),
            dir.path(),
            Some(first.clone()),
            paths.clone(),
            Some("inline"),
        )
        .await
        .unwrap();
        assert!(reader.calls.lock().unwrap().is_empty());
        for revision in [&first, &second, &first] {
            dispatch(
                tasks.clone(),
                Some(handle.clone()),
                dir.path(),
                Some(revision.clone()),
                paths.clone(),
                None,
            )
            .await
            .unwrap();
        }
        assert_eq!(
            *reader.calls.lock().unwrap(),
            vec![
                (first.clone(), "code/src/main.ts".into()),
                (second.clone(), "code/src/main.ts".into()),
                (first.clone(), "code/src/main.ts".into())
            ]
        );
        let starts = tasks.0.lock().unwrap();
        assert_eq!(starts.len(), 4);
        assert_eq!(
            (&starts[0].source, &starts[0].filename),
            (&"inline".to_owned(), &"entry.ts".to_owned())
        );
        for (start, revision) in starts[1..].iter().zip([&first, &second, &first]) {
            assert_eq!(start.source, revision.digest.to_string());
            assert_eq!(start.filename, "src/main.ts");
        }
        assert!(
            starts
                .iter()
                .all(|start| start.workspace_path == dir.path())
        );
        assert_eq!(fs::read_to_string(dir.path().join("sentinel")).unwrap(), "unchanged");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn dispatch_failure_and_fallbacks_do_not_read_through_the_reader() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("code")).unwrap();
        fs::write(dir.path().join("code/main.ts"), "workspace").unwrap();
        fs::write(dir.path().join("entry.ts"), "rootless").unwrap();
        let tasks = Arc::new(RecordingTasks::default());
        let reader = Arc::new(Reader {
            fail: true,
            ..Default::default()
        });
        let handle = StoredScriptSourceReaderHandle::new(reader.clone());
        let revision = root(b"root");
        let paths = vec![ContentAddressedPath {
            root: revision.clone(),
            path: "code/main.ts".into(),
        }];
        let error = dispatch(
            tasks.clone(),
            Some(handle.clone()),
            dir.path(),
            Some(revision.clone()),
            paths.clone(),
            None,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(error, NodeLifecycleDispatchError::Owner(source) if source.downcast_ref::<super::super::StoredScriptSourceError>().is_some())
        );
        assert!(tasks.0.lock().unwrap().is_empty());
        dispatch(
            tasks.clone(),
            None,
            dir.path(),
            Some(revision.clone()),
            paths.clone(),
            None,
        )
        .await
        .unwrap();
        dispatch(
            tasks.clone(),
            Some(handle.clone()),
            dir.path(),
            None,
            paths.clone(),
            None,
        )
        .await
        .unwrap();
        let starts = tasks.0.lock().unwrap();
        assert_eq!(
            (&starts[0].source, &starts[0].filename),
            (&"workspace".to_owned(), &"main.ts".to_owned())
        );
        assert_eq!(
            (&starts[1].source, &starts[1].filename),
            (&"rootless".to_owned(), &"entry.ts".to_owned())
        );
        assert!(
            starts
                .iter()
                .all(|start| start.workspace_path == dir.path())
        );
        drop(starts);
        assert_eq!(reader.calls.lock().unwrap().len(), 1);
        for invalid_paths in [vec![], vec![paths[0].clone(), paths[0].clone()]] {
            let error = dispatch(
                tasks.clone(),
                Some(handle.clone()),
                dir.path(),
                Some(revision.clone()),
                invalid_paths,
                None,
            )
            .await
            .unwrap_err();
            assert!(
                matches!(error, NodeLifecycleDispatchError::Owner(source) if matches!(source.downcast_ref::<FlowAdapterError>(), Some(FlowAdapterError::InvalidOwnerInput { .. })))
            );
        }
        assert_eq!(reader.calls.lock().unwrap().len(), 1);
        assert_eq!(
            fs::read_to_string(dir.path().join("code/main.ts")).unwrap(),
            "workspace"
        );
        assert_eq!(fs::read_to_string(dir.path().join("entry.ts")).unwrap(), "rootless");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
    }

    #[tokio::test]
    async fn source_reader_precedence_revisions_and_workspace_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("sentinel"), "unchanged").unwrap();
        let reader = Arc::new(Reader::default());
        let handle = StoredScriptSourceReaderHandle::new(reader.clone());
        let first = root(b"first");
        let second = root(b"second");
        let paths = [
            ContentAddressedPath {
                root: first.clone(),
                path: "code/src/main.ts".into(),
            },
            ContentAddressedPath {
                root: second.clone(),
                path: "code/src/main.ts".into(),
            },
        ];
        let inline = resolve_source(
            Some("inline"),
            dir.path(),
            "entry.ts",
            Some(&first),
            &paths,
            Some(&handle),
        )
        .await
        .unwrap();
        assert_eq!(inline, ("inline".into(), "entry.ts".into()));
        assert!(reader.calls.lock().unwrap().is_empty());
        for revision in [&first, &second] {
            let resolved = resolve_source(None, dir.path(), "entry.ts", Some(revision), &paths, Some(&handle))
                .await
                .unwrap();
            assert_eq!(resolved, (revision.digest.to_string(), "src/main.ts".into()));
        }
        assert_eq!(
            *reader.calls.lock().unwrap(),
            vec![(first, "code/src/main.ts".into()), (second, "code/src/main.ts".into())]
        );
        assert_eq!(fs::read_to_string(dir.path().join("sentinel")).unwrap(), "unchanged");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn source_reader_failure_and_workspace_fallbacks() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("code")).unwrap();
        fs::write(dir.path().join("code/main.ts"), "workspace").unwrap();
        fs::write(dir.path().join("entry.ts"), "rootless").unwrap();
        let root = root(b"root");
        let paths = [ContentAddressedPath {
            root: root.clone(),
            path: "code/main.ts".into(),
        }];
        let reader = Arc::new(Reader {
            fail: true,
            ..Default::default()
        });
        let handle = StoredScriptSourceReaderHandle::new(reader.clone());
        let error = resolve_source(None, dir.path(), "entry.ts", Some(&root), &paths, Some(&handle))
            .await
            .unwrap_err();
        assert!(matches!(error, FlowAdapterError::Owner { .. }));
        assert!(matches!(
            dispatch_adapter_error(error),
            NodeLifecycleDispatchError::Owner(_)
        ));
        assert_eq!(reader.calls.lock().unwrap().len(), 1);
        assert_eq!(
            resolve_source(None, dir.path(), "entry.ts", Some(&root), &paths, None)
                .await
                .unwrap(),
            ("workspace".into(), "main.ts".into())
        );
        assert_eq!(
            resolve_source(None, dir.path(), "entry.ts", None, &paths, Some(&handle))
                .await
                .unwrap(),
            ("rootless".into(), "entry.ts".into())
        );
        assert_eq!(reader.calls.lock().unwrap().len(), 1);
        assert!(matches!(
            resolve_source(None, dir.path(), "entry.ts", Some(&root), &[], Some(&handle)).await,
            Err(FlowAdapterError::InvalidOwnerInput { .. })
        ));
        assert!(matches!(
            resolve_source(
                None,
                dir.path(),
                "entry.ts",
                Some(&root),
                &[paths[0].clone(), paths[0].clone()],
                Some(&handle)
            )
            .await,
            Err(FlowAdapterError::InvalidOwnerInput { .. })
        ));
    }

    #[test]
    fn projects_named_script_outputs_to_matching_blackboard_bindings() {
        let bindings = vec![
            BlackboardBinding {
                name: String::from("summary"),
                key: String::from("run_summary"),
            },
            BlackboardBinding {
                name: String::from("metrics"),
                key: String::from("run_metrics"),
            },
        ];
        let outputs = super::super::types::ScriptNodeOutputs::new(BTreeMap::from([
            (String::from("summary"), serde_json::json!("complete")),
            (String::from("metrics"), serde_json::json!({"count": 2})),
            (String::from("unbound"), serde_json::json!(true)),
        ]));

        let projected = project_script_outputs(&bindings, outputs).unwrap();

        assert_eq!(
            projected,
            BoundOutputs::new(BTreeMap::from([
                (String::from("summary"), serde_json::json!("complete")),
                (String::from("metrics"), serde_json::json!({"count": 2})),
            ]))
        );
    }

    #[test]
    fn rejects_missing_configured_script_output() {
        let bindings = vec![BlackboardBinding {
            name: String::from("summary"),
            key: String::from("run_summary"),
        }];

        let error = project_script_outputs(&bindings, super::super::types::ScriptNodeOutputs::default()).unwrap_err();

        assert!(matches!(
            error,
            FlowAdapterError::InvalidOwnerInput { kind, .. } if kind == script_node_kind()
        ));
    }
}
