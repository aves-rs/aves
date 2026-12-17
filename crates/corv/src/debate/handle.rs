use std::sync::Arc;

use aves::auth::AuthProjection;
use aves::bus::EventBus;
use aves::utils::buffers::DEFAULT_BUFFER_SIZE;
use tokio::sync::{broadcast, mpsc};
use turso::Database;

use crate::discuss::{DiscussBroadcast, DiscussIdentityService, ResolveSessionIdentityInput};

use super::actor::{Actor, ResolvedRequest, run_actor};
use super::domain::{
    DebateDomain, DebateGeneratedHandler, DebateKernelServices, DebateNodeLifecycleServiceImpl,
    DebateOperatorServiceImpl,
};
use super::messages::{DebateBroadcast, DebateRequest, DebateRequestPayload};
use super::nodes::debate_node_registration;
use super::storage;
use super::types::{DebateError, DebateParticipantId};

/// Construct the Debate actor and its verified-identity admission loop.
pub(super) async fn new<Root>(
    bus: &mut EventBus<Root>,
    services: DebateKernelServices,
) -> DebateGeneratedHandler<Root, DebateBroadcast>
where
    Root: Clone + Send + 'static,
    DebateBroadcast: Into<Root> + Clone + Send + 'static,
    DiscussBroadcast: TryFrom<Root>,
{
    let DebateKernelServices {
        boot,
        identity_service,
        streaming_service,
        saved_workspace_service,
        operator_service,
        node_lifecycle_service,
        node_registration_supply,
        root_context,
    } = services;
    let identity = identity_service
        .get()
        .expect("Discuss identity service must be published first");
    let streaming = streaming_service
        .get()
        .expect("Discuss streaming service must be published first");
    let saved = saved_workspace_service
        .get()
        .expect("Discuss workspace service must be published first");
    let channels = bus.register::<DebateDomain, DebateRequest, DebateBroadcast>();
    let (resolved_tx, resolved_rx) = mpsc::channel(DEFAULT_BUFFER_SIZE);
    let (actor_tx, actor_rx) = mpsc::channel(DEFAULT_BUFFER_SIZE);
    let (idle_tx, idle_rx) = mpsc::channel(DEFAULT_BUFFER_SIZE);
    let (operator, operator_rx) = DebateOperatorServiceImpl::channel(DEFAULT_BUFFER_SIZE);
    let (node, node_service_rx) = DebateNodeLifecycleServiceImpl::channel(DEFAULT_BUFFER_SIZE);
    node_registration_supply.push(debate_node_registration(node.clone()));
    let actor = Actor::new(resolved_rx, actor_rx, idle_rx, boot, root_context, streaming, saved).await;
    let database = actor.database.clone();
    tokio::spawn(run_actor(actor));
    tokio::spawn(admit(channels.requests_rx, resolved_tx, identity, database));
    tokio::spawn(forward_idle(channels.broadcasts_rx, idle_tx));
    let _ = operator_service.publish(operator);
    let _ = node_lifecycle_service.publish(node);
    let (_unused_tx, unused_rx) = mpsc::channel(DEFAULT_BUFFER_SIZE);
    DebateGeneratedHandler::new(
        unused_rx,
        actor_tx,
        channels.broadcasts_tx,
        operator_rx,
        node_service_rx,
    )
}

pub(super) async fn admit(
    mut requests: mpsc::Receiver<(DebateRequest, AuthProjection)>,
    sender: mpsc::Sender<ResolvedRequest>,
    identity: Arc<dyn DiscussIdentityService>,
    database: Arc<Database>,
) {
    while let Some((request, projection)) = requests.recv().await {
        if !matches!(
            &request.payload,
            DebateRequestPayload::Listen
                | DebateRequestPayload::RaiseHand
                | DebateRequestPayload::LowerHand
                | DebateRequestPayload::Speak { .. }
                | DebateRequestPayload::Propose { .. }
                | DebateRequestPayload::Agree { .. }
                | DebateRequestPayload::Disagree { .. }
                | DebateRequestPayload::GetProposal { .. }
        ) {
            let _ = request.reply_to.send(Err(DebateError::NotParticipant));
            continue;
        }
        match resolve_caller(&identity, &database, projection).await {
            Ok(caller) => {
                let resolved = ResolvedRequest {
                    payload: request.payload,
                    caller: Some(caller),
                    reply_to: request.reply_to,
                };
                if let Err(error) = sender.send(resolved).await {
                    let _ = error.0.reply_to.send(Err(DebateError::Infrastructure {
                        kind: "channel_send".into(),
                        message: "Debate actor unavailable".into(),
                    }));
                    break;
                }
            }
            Err(error) => {
                let _ = request.reply_to.send(Err(error));
            }
        }
    }
}

async fn resolve_caller(
    identity: &Arc<dyn DiscussIdentityService>,
    database: &Database,
    projection: AuthProjection,
) -> Result<DebateParticipantId, DebateError> {
    let resolved = identity
        .resolve_session_identity(ResolveSessionIdentityInput {
            issuer: projection.issuer,
            subject: projection.sub,
            allow_provider_label: false,
        })
        .await
        .map_err(|_| DebateError::UnboundCaller)?;
    if resolved.node_execution_id.is_some() {
        return Err(DebateError::UnboundCaller);
    }
    let conn = database.connect()?;
    storage::participant_for_session(&conn, resolved.discuss_session_id)
        .await?
        .ok_or(DebateError::NotParticipant)
}

async fn forward_idle<Root: Clone + Send + 'static>(
    mut broadcasts: broadcast::Receiver<Root>,
    sender: mpsc::Sender<crate::discuss::DiscussSessionId>,
) where
    DiscussBroadcast: TryFrom<Root>,
{
    loop {
        match broadcasts.recv().await {
            Ok(event) => {
                let session = match DiscussBroadcast::try_from(event) {
                    Ok(DiscussBroadcast::SessionActivity {
                        discuss_session_id,
                        active: false,
                    }) => Some(discuss_session_id),
                    _ => None,
                };
                if let Some(session) = session
                    && sender.send(session).await.is_err()
                {
                    break;
                }
            }
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => break,
        }
    }
}
