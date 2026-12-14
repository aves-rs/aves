use aves::bus::{BusRpcContext, EventBus};
use aves::config::BootDirectories;
use aves::flow::{FlowBroadcast, FlowCheckedTriggerSourceService, FlowTriggerSourceService};
use aves::runtime::{
    ConstructionFacade, DomainCallbacks, DomainDescriptorFactory, DomainFuture, ServiceReader,
    dispatch_lifecycle_request,
};

use super::error::FeedsError;
use super::handle::new as new_handle;
use super::messages::{FeedsBroadcast, FeedsRequest, FeedsRequestPayload};

/// Feeds lifecycle marker; runtime state belongs to the domain handle.
pub struct FeedsDomain;

/// Flow services used to list candidates and fire them with an atomic check.
pub(super) struct FeedsKernelServices {
    pub(super) flows: ServiceReader<dyn FlowTriggerSourceService>,
    pub(super) checked_flows: ServiceReader<dyn FlowCheckedTriggerSourceService>,
}

aves::domain! {
    marker FeedsDomain;

    request FeedsRequestPayload => FeedsResponse
    error = FeedsError
    transport = FeedsError
    target = "feeds";
}

pub(super) use __Feeds_generated_routing::FeedsGeneratedHandler;

impl<Root> DomainDescriptorFactory<EventBus<Root>> for FeedsDomain
where
    Root: Clone + Send + 'static,
    FeedsBroadcast: Into<Root> + Clone + Send + 'static,
    FlowBroadcast: TryFrom<Root>,
{
    fn callbacks() -> DomainCallbacks<EventBus<Root>> {
        fn construct<'facade, 'bus, Root>(
            facade: &'facade mut ConstructionFacade<'bus, EventBus<Root>>,
        ) -> DomainFuture<'facade>
        where
            Root: Clone + Send + 'static,
            FeedsBroadcast: Into<Root> + Clone + Send + 'static,
            FlowBroadcast: TryFrom<Root>,
        {
            let context = facade.root_context().clone();
            let directories = facade.reader::<BootDirectories>();
            let services = FeedsKernelServices {
                flows: facade.reader(),
                checked_flows: facade.reader(),
            };
            let bus = facade.bus_mut();
            Box::pin(async move {
                let data_dir = directories
                    .get()
                    .expect("Config boot directories must be published first")
                    .data_dir
                    .clone();
                let handler = new_handle(bus, data_dir, services, context).await;
                tokio::spawn(async move { handler.run().await });
            })
        }

        DomainCallbacks {
            new: construct::<Root>,
            start: |context| Box::pin(lifecycle(context, FeedsRequestPayload::StartServer)),
            stop: |context| Box::pin(lifecycle(context, FeedsRequestPayload::StopServer)),
        }
    }
}

async fn lifecycle(context: BusRpcContext, payload: FeedsRequestPayload) {
    let _ = dispatch_lifecycle_request::<FeedsDomain, _, _, _>(context, |reply_to| FeedsRequest { payload, reply_to })
        .await;
}
