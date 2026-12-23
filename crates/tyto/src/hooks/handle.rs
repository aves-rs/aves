use std::path::PathBuf;

use aves::bus::EventBus;
use aves::utils::buffers::DEFAULT_BUFFER_SIZE;
use tokio::sync::mpsc;

use super::actor::{Actor, run_actor};
use super::domain::{
    HooksDomain, HooksGeneratedHandler, HooksKernelServices, HooksLifecycleServiceImpl, HooksManagementServiceImpl,
    HooksSecretServiceImpl,
};
use super::messages::{HooksBroadcast, HooksRequest};

pub(super) async fn new<Root>(
    bus: &mut EventBus<Root>,
    data_dir: PathBuf,
    services: HooksKernelServices,
) -> HooksGeneratedHandler<Root, HooksBroadcast>
where
    Root: Clone + Send + 'static,
    HooksBroadcast: Into<Root> + Clone + Send + 'static,
{
    let channels = bus.register::<HooksDomain, HooksRequest, HooksBroadcast>();
    let (actor_tasks, actor_rx) = mpsc::channel(DEFAULT_BUFFER_SIZE);
    let (lifecycle_impl, lifecycle_rx) = HooksLifecycleServiceImpl::channel(DEFAULT_BUFFER_SIZE);
    let (management_impl, management_rx) = HooksManagementServiceImpl::channel(DEFAULT_BUFFER_SIZE);
    let (secret_impl, secret_rx) = HooksSecretServiceImpl::channel(DEFAULT_BUFFER_SIZE);

    let actor = Actor::new(actor_rx, data_dir)
        .await
        .expect("Hooks store opens");
    tokio::spawn(run_actor(actor));

    let _ = services.lifecycle.publish(lifecycle_impl);
    let _ = services.management.publish(management_impl);
    let _ = services.secret.publish(secret_impl);

    HooksGeneratedHandler::new(
        channels.requests_rx,
        actor_tasks,
        channels.broadcasts_tx,
        lifecycle_rx,
        management_rx,
        secret_rx,
    )
}
