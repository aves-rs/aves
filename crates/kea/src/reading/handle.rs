use aves::bus::{BusRpcContext, EventBus};
use std::path::PathBuf;
use tokio::sync::mpsc;

use super::actor::{Actor, run_actor};
use super::domain::{ReadingDomain, ReadingGeneratedHandler};
use super::messages::{ReadingBroadcast, ReadingRequest};
use super::plugins::PluginRegistry;
use super::services::ReadingAppInput;
use super::staging::Staging;
use super::store::ReadingStore;

pub(super) struct Handle<Root: Clone + Send + 'static>
where
    ReadingBroadcast: Into<Root> + Clone + Send + 'static,
{
    handler: ReadingGeneratedHandler<Root, ReadingBroadcast>,
}

impl<Root: Clone + Send + 'static> Handle<Root>
where
    ReadingBroadcast: Into<Root> + Clone + Send + 'static,
{
    pub(super) async fn new(
        bus: &mut EventBus<Root>,
        context: BusRpcContext,
        data_dir: PathBuf,
        input: ReadingAppInput,
    ) -> Self {
        let (requests, receiver) = mpsc::channel(64);
        let (broadcasts, broadcast_rx) = mpsc::channel(64);
        let channels = bus.register::<ReadingDomain, ReadingRequest, ReadingBroadcast>();
        let handler =
            ReadingGeneratedHandler::new(channels.requests_rx, requests, channels.broadcasts_tx, broadcast_rx);
        let store = ReadingStore::open(&data_dir)
            .await
            .expect("Reading store must open");
        let actor = Actor::new(
            receiver,
            store,
            Staging::new(&data_dir),
            PluginRegistry::builtin(),
            input,
            context,
            broadcasts,
        );
        tokio::spawn(run_actor(actor));
        Self { handler }
    }

    pub(super) async fn run(self) {
        self.handler.run().await;
    }
}
