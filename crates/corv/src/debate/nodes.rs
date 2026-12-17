use std::sync::Arc;
use std::time::Duration;

use aves::flow::{
    BoundOutputs, CancellationDisposition, FlowRegistrationError, NodeKind, NodeKindDescriptor, NodeKindRegistration,
    NodeLifecycleContext, NodeLifecycleDispatchError, NodeLifecycleResult, SideEffectDisposition, WorkspacePreparation,
};
use serde_json::{Value, json};

use super::domain::DebateNodeLifecycleService;
use super::messages::{CancelNodeInput, DebateNodeTickResult, StartNodeInput, TickNodeInput};
use super::types::{DebateError, DebateNodeConfig, DebateOutcome, DebateParticipantSession, DebateRolePolicy};

struct Owner {
    lifecycle: Arc<dyn DebateNodeLifecycleService>,
}

fn owner(context: &NodeLifecycleContext) -> Result<&Owner, NodeLifecycleDispatchError> {
    context
        .owner_state
        .as_ref()
        .and_then(|state| state.downcast_ref())
        .ok_or_else(|| {
            error(DebateError::Infrastructure {
                kind: "unavailable".into(),
                message: "Debate node owner unavailable".into(),
            })
        })
}

fn error(source: impl std::error::Error + Send + Sync + 'static) -> NodeLifecycleDispatchError {
    NodeLifecycleDispatchError::Owner(Box::new(source))
}

fn valid_policy(policy: &DebateRolePolicy, config: &DebateNodeConfig) -> bool {
    !policy.roles.is_empty()
        && !policy.rules.is_empty()
        && policy.roles.iter().enumerate().all(|(i, role)| {
            !role.name.trim().is_empty()
                && !policy.roles[..i]
                    .iter()
                    .any(|other| other.name == role.name)
        })
        && policy.rules.iter().all(|rule| {
            policy
                .roles
                .iter()
                .find(|role| role.name == rule.role)
                .is_some_and(|role| {
                    let eligible = config
                        .participants
                        .iter()
                        .filter(|p| p.roles.contains(&role.name))
                        .count()
                        + usize::from(role.includes_user);
                    rule.required > 0 && rule.required as usize <= eligible
                })
        })
}

pub(super) fn validate(config: &DebateNodeConfig) -> Result<(), FlowRegistrationError> {
    let room = &config.room;
    let valid = !config.question.trim().is_empty() && !config.participants.is_empty()
        && room.mic_timeout_secs > 0 && room.mic_timeout_secs <= i64::MAX as u64
        && room.max_live_proposals > 0 && room.flow_timeout_secs > 0
        && tokio::time::Instant::now().checked_add(Duration::from_secs(room.flow_timeout_secs)).is_some()
        && valid_policy(&room.agreement, config) && valid_policy(&room.disagreement, config)
        && config.participants.iter().all(|participant| {
            !participant.label.trim().is_empty() && !participant.roles.is_empty()
                && participant.roles.iter().all(|name| room.agreement.roles.iter().chain(&room.disagreement.roles).any(|role| &role.name == name))
                && !matches!(&participant.session, DebateParticipantSession::New { agent_key, .. } if agent_key.trim().is_empty())
        });
    if valid {
        Ok(())
    } else {
        Err(FlowRegistrationError::Configuration {
            message: "invalid debate configuration".into(),
        })
    }
}

/// Register the Flow-owned Debate lifecycle without workspace copy sources.
pub(super) fn debate_node_registration(lifecycle: Arc<dyn DebateNodeLifecycleService>) -> NodeKindRegistration {
    NodeKindRegistration::typed::<DebateNodeConfig, _, _, _, _, _, _, _>(
        NodeKindDescriptor {
            kind: NodeKind::parse("DebateNode").expect("static node kind is valid"),
            cancellation: CancellationDisposition::Cancellable,
            side_effects: SideEffectDisposition::Pure,
        },
        validate,
        |context, config| async move {
            if context
                .node
                .outputs
                .iter()
                .any(|binding| !["answer", "backers", "outcome"].contains(&binding.name.as_str()))
            {
                return Err(error(DebateError::InvalidRoomSetup));
            }
            owner(&context)?
                .lifecycle
                .start_node(StartNodeInput {
                    correlation: context.correlation.clone(),
                    config,
                    workspace: context.execution_root.clone(),
                })
                .await
                .map_err(error)?;
            Ok(NodeLifecycleResult::Running)
        },
        |context, _| async move {
            let result = owner(&context)?
                .lifecycle
                .tick_node(TickNodeInput {
                    correlation: context.correlation.clone(),
                })
                .await
                .map_err(error)?
                .result;
            match result {
                DebateNodeTickResult::Running => Ok(NodeLifecycleResult::Running),
                DebateNodeTickResult::Complete(DebateOutcome::Cancelled) => Ok(NodeLifecycleResult::Cancelled),
                DebateNodeTickResult::Complete(DebateOutcome::Failed) => Ok(NodeLifecycleResult::Failed {
                    message: "Debate failed".into(),
                    state: json!(DebateOutcome::Failed),
                }),
                DebateNodeTickResult::Complete(outcome) => {
                    let state = serde_json::to_value(&outcome).map_err(error)?;
                    let (answer, backers) = match &outcome {
                        DebateOutcome::Consensus { answer, backers, .. } => (json!(answer), json!(backers)),
                        _ => (Value::Null, Value::Null),
                    };
                    let outputs = context
                        .node
                        .outputs
                        .iter()
                        .map(|binding| {
                            let value = match binding.name.as_str() {
                                "answer" => answer.clone(),
                                "backers" => backers.clone(),
                                "outcome" => state.clone(),
                                _ => Value::Null,
                            };
                            (binding.name.clone(), value)
                        })
                        .collect();
                    Ok(NodeLifecycleResult::Succeeded {
                        outputs: BoundOutputs::new(outputs),
                        state,
                    })
                }
            }
        },
        |context, _| async move {
            owner(&context)?
                .lifecycle
                .cancel_node(CancelNodeInput {
                    node_execution_id: context.correlation.node_execution_id,
                })
                .await
                .map_err(error)?;
            Ok(NodeLifecycleResult::Cancelled)
        },
        Some(Arc::new(Owner { lifecycle })),
        WorkspacePreparation::new(),
    )
}
