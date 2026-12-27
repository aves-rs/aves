use aves::bus::{BusRpcContext, EventBus};
use aves::config::BootDirectories;
use aves::runtime::{
    ConstructionFacade, DomainCallbacks, DomainDescriptorFactory, DomainFuture, dispatch_lifecycle_request,
};
use aves::utils::errors::SharedInfraError;

use super::handle::Handle;
use super::messages::{ReadingBroadcast, ReadingRequest, ReadingRequestPayload};
use super::services::ReadingAppInput;
use super::types::ReadingError;

/// Marker for local reading-device transport operations.
pub struct ReadingDomain;

aves::domain! {
    marker ReadingDomain;
    request ReadingRequestPayload => ReadingResponse
    error = ReadingError
    transport = SharedInfraError
    target = "reading";
    outbound ReadingBroadcast => ReadingBroadcast { event => event, }
}

pub(super) use __Reading_generated_routing::ReadingGeneratedHandler;

impl ReadingDomain {
    async fn lifecycle(context: BusRpcContext, payload: ReadingRequestPayload) {
        let _ = dispatch_lifecycle_request::<ReadingDomain, _, _, _>(context, |reply_to| ReadingRequest {
            payload,
            reply_to,
        })
        .await;
    }
}

impl<Root> DomainDescriptorFactory<EventBus<Root>> for ReadingDomain
where
    Root: Clone + Send + 'static,
    ReadingBroadcast: Into<Root> + Clone + Send + 'static,
{
    fn callbacks() -> DomainCallbacks<EventBus<Root>> {
        fn construct<'a, 'b, Root>(facade: &'a mut ConstructionFacade<'b, EventBus<Root>>) -> DomainFuture<'a>
        where
            Root: Clone + Send + 'static,
            ReadingBroadcast: Into<Root> + Clone + Send + 'static,
        {
            let directories = facade.reader::<BootDirectories>();
            let input = facade
                .input::<ReadingAppInput>()
                .cloned()
                .expect("Reading application services must be supplied");
            let context = facade.root_context().clone();
            let bus = facade.bus_mut();
            Box::pin(async move {
                let data_dir = directories
                    .get()
                    .expect("Config boot directories must be published first")
                    .data_dir
                    .clone();
                let handle = Handle::new(bus, context, data_dir, input).await;
                tokio::spawn(handle.run());
            })
        }
        DomainCallbacks {
            new: construct::<Root>,
            start: |context| Box::pin(ReadingDomain::lifecycle(context, ReadingRequestPayload::StartRuntime)),
            stop: |context| Box::pin(ReadingDomain::lifecycle(context, ReadingRequestPayload::StopRuntime)),
        }
    }
}
