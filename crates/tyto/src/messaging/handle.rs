use std::path::PathBuf;

use tokio::sync::{broadcast, mpsc, oneshot};

use aves::bus::{BusRpcContext, EventBus};
use aves::flow::{FlowBroadcast, NodeRegistrationSupply};

use super::actor::{Actor, run_actor};
use super::domain::{
    MessagingDomain, MessagingGeneratedHandler, MessagingKernelServices, MessagingRoutineServiceImpl,
    MessagingRuntimeServiceImpl,
};
use super::messages::{MessagingBroadcast, MessagingRequest, MessagingRequestPayload};

const REQUEST_BUFFER_SIZE: usize = 64;

pub(super) struct Handle<Root>
where
    Root: Clone + Send + 'static,
    MessagingBroadcast: Into<Root> + Clone + Send + 'static,
{
    generated_handler: MessagingGeneratedHandler<Root, MessagingBroadcast>,
    flow_rx: broadcast::Receiver<Root>,
    actor_tasks: mpsc::Sender<MessagingRequest>,
}

/// Constructs Tyto's actor and generated bus handler.
pub(super) async fn new<Root>(
    bus: &mut EventBus<Root>,
    config_dir: PathBuf,
    node_registration_supply: NodeRegistrationSupply,
    services: MessagingKernelServices,
    context: BusRpcContext,
) -> Handle<Root>
where
    Root: Clone + Send + 'static,
    MessagingBroadcast: Into<Root> + Clone + Send + 'static,
    FlowBroadcast: TryFrom<Root>,
{
    let channels = bus.register::<MessagingDomain, MessagingRequest, MessagingBroadcast>();
    let flow_rx = channels.broadcasts_tx.subscribe();

    let (actor_tasks, actor_rx) = mpsc::channel(REQUEST_BUFFER_SIZE);
    let (broadcast_tx, broadcast_rx) = mpsc::channel(REQUEST_BUFFER_SIZE);
    let (runtime_impl, runtime_rx) = MessagingRuntimeServiceImpl::channel(REQUEST_BUFFER_SIZE);
    let (routine_impl, routine_rx) = MessagingRoutineServiceImpl::channel(REQUEST_BUFFER_SIZE);

    let actor = Actor::new(
        actor_rx,
        broadcast_tx,
        config_dir,
        node_registration_supply,
        services.flows,
        context,
    )
    .await
    .expect("Tyto message store opens");
    tokio::spawn(run_actor(actor));

    let _ = services.runtime.publish(runtime_impl);
    let _ = services.routine.publish(routine_impl);

    let generated_handler = MessagingGeneratedHandler::new(
        channels.requests_rx,
        actor_tasks.clone(),
        channels.broadcasts_tx,
        broadcast_rx,
        runtime_rx,
        routine_rx,
    );

    Handle {
        generated_handler,
        flow_rx,
        actor_tasks,
    }
}

impl<Root> Handle<Root>
where
    Root: Clone + Send + 'static,
    MessagingBroadcast: Into<Root> + Clone + Send + 'static,
    FlowBroadcast: TryFrom<Root>,
{
    pub(super) async fn run(mut self) {
        let handler = self.generated_handler.run();
        tokio::pin!(handler);
        let mut pending = false;
        loop {
            tokio::select! {
                _ = &mut handler => break,
                event = self.flow_rx.recv() => match event {
                    Ok(root) => {
                        if matches!(FlowBroadcast::try_from(root), Ok(FlowBroadcast::TriggersChanged)) {
                            pending = true;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                },
                permit = self.actor_tasks.reserve(), if pending => match permit {
                    Ok(permit) => {
                        let (reply_to, _reply) = oneshot::channel();
                        permit.send(MessagingRequest { payload: MessagingRequestPayload::TriggersChanged, reply_to });
                        pending = false;
                    }
                    Err(_) => break,
                },
            }
        }
    }
}
