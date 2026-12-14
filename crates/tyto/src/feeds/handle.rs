use std::path::PathBuf;
use std::sync::Arc;

use aves::bus::EventBus;
use aves::flow::FlowBroadcast;
use tokio::sync::{broadcast, mpsc, oneshot};

use super::actor::{Actor, Clock, run_actor};
use super::domain::{FeedsDomain, FeedsGeneratedHandler, FeedsKernelServices};
use super::fetch::HttpsFetcher;
use super::messages::{FeedsBroadcast, FeedsRequest, FeedsRequestPayload};

const REQUEST_BUFFER_SIZE: usize = 64;

pub(super) struct Handle<Root>
where
    Root: Clone + Send + 'static,
    FeedsBroadcast: Into<Root> + Clone + Send + 'static,
{
    generated_handler: FeedsGeneratedHandler<Root, FeedsBroadcast>,
    flow_rx: broadcast::Receiver<Root>,
    actor_tasks: mpsc::Sender<FeedsRequest>,
}

pub(super) async fn new<Root>(
    bus: &mut EventBus<Root>,
    config_dir: PathBuf,
    services: FeedsKernelServices,
) -> Handle<Root>
where
    Root: Clone + Send + 'static,
    FeedsBroadcast: Into<Root> + Clone + Send + 'static,
    FlowBroadcast: TryFrom<Root>,
{
    let channels = bus.register::<FeedsDomain, FeedsRequest, FeedsBroadcast>();
    let flow_rx = channels.broadcasts_tx.subscribe();
    let (actor_tasks, actor_rx) = mpsc::channel(REQUEST_BUFFER_SIZE);
    let (broadcast_tx, broadcast_rx) = mpsc::channel(REQUEST_BUFFER_SIZE);
    let generated_handler = FeedsGeneratedHandler::new(
        channels.requests_rx,
        actor_tasks.clone(),
        channels.broadcasts_tx,
        broadcast_rx,
    );
    let clock: Clock = Arc::new(|| chrono::Utc::now().timestamp());
    let actor = Actor::new(
        actor_rx,
        broadcast_tx,
        config_dir,
        Arc::new(HttpsFetcher::new()),
        clock,
        services.flows,
    )
    .await
    .expect("Feeds store opens");
    tokio::spawn(run_actor(actor));

    Handle {
        generated_handler,
        flow_rx,
        actor_tasks,
    }
}

impl<Root> Handle<Root>
where
    Root: Clone + Send + 'static,
    FeedsBroadcast: Into<Root> + Clone + Send + 'static,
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
                        permit.send(FeedsRequest { payload: FeedsRequestPayload::TriggersChanged, reply_to });
                        pending = false;
                    }
                    Err(_) => break,
                },
            }
        }
    }
}
