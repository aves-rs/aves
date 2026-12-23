use aves::bus::{BusRpcContext, EventBus};
use aves::config::BootDirectories;
use aves::runtime::{
    ConstructionFacade, DomainCallbacks, DomainDescriptorFactory, DomainFuture, ServicePublisher,
    dispatch_lifecycle_request,
};

use super::error::HooksError;
use super::handle::new as new_handle;
use super::messages::{
    ClearEndpointInput, CreateSourceInput, DeleteSourceInput, DisableSourceInput, DiscoverSourcesInput,
    DiscoveryOutput, EditSourceInput, EnableSourceInput, EndpointOutput, HooksBroadcast, HooksPrivilegedClearEndpoint,
    HooksPrivilegedCreateSource, HooksPrivilegedDeleteSource, HooksPrivilegedDisableSource,
    HooksPrivilegedDiscoverSources, HooksPrivilegedEditSource, HooksPrivilegedEnableSource, HooksPrivilegedListSources,
    HooksPrivilegedLookupSource, HooksPrivilegedReadEndpoint, HooksPrivilegedRemoveSecret, HooksPrivilegedSetEndpoint,
    HooksPrivilegedStartServer, HooksPrivilegedStopServer, HooksPrivilegedSupplySecret, HooksPrivilegedTakeReceipts,
    HooksRequest, HooksRequestPayload, HooksSudoServicePrivilegeMapping, ListSourcesInput, LookupOutput,
    LookupSourceInput, ReadEndpointInput, ReceiptsOutput, RemoveSecretInput, SetEndpointInput, SourceOutput,
    SourcesOutput, StartServerInput, StopServerInput, SuccessOutput, SupplySecretInput, TakeReceiptsInput,
};

/// Hooks lifecycle marker.
pub struct HooksDomain;

pub(super) struct HooksKernelServices {
    pub(super) lifecycle: ServicePublisher<dyn HooksLifecycleService>,
    pub(super) management: ServicePublisher<dyn HooksManagementService>,
    pub(super) secret: ServicePublisher<dyn HooksSecretService>,
}

aves::domain! {
    marker HooksDomain;

    request HooksRequestPayload => HooksResponse
    error = HooksError
    transport = HooksError
    target = "hooks";

    pub service HooksLifecycleService {
        StartServer => Success,
        StopServer => Success,
    }

    pub service HooksManagementService {
        ListSources => Sources,
        CreateSource => Source,
        EditSource => Source,
        EnableSource => Success,
        DisableSource => Success,
        DeleteSource => Success,
        ReadEndpoint => Endpoint,
        SetEndpoint => Success,
        ClearEndpoint => Success,
        DiscoverSources => Discovery,
        LookupSource => Lookup,
        TakeReceipts => Receipts,
    }

    pub service HooksSecretService {
        SupplySecret => Success,
        RemoveSecret => Success,
    }
}

pub(super) use __Hooks_generated_routing::HooksGeneratedHandler;

impl<Root> DomainDescriptorFactory<EventBus<Root>> for HooksDomain
where
    Root: Clone + Send + 'static,
    HooksBroadcast: Into<Root> + Clone + Send + 'static,
{
    fn callbacks() -> DomainCallbacks<EventBus<Root>> {
        fn construct<'facade, 'bus, Root>(
            facade: &'facade mut ConstructionFacade<'bus, EventBus<Root>>,
        ) -> DomainFuture<'facade>
        where
            Root: Clone + Send + 'static,
            HooksBroadcast: Into<Root> + Clone + Send + 'static,
        {
            let directories = facade.reader::<BootDirectories>();
            let services = HooksKernelServices {
                lifecycle: facade.publisher(),
                management: facade.publisher(),
                secret: facade.publisher(),
            };
            let bus = facade.bus_mut();
            Box::pin(async move {
                let data_dir = directories
                    .get()
                    .expect("Config boot directories must be published first")
                    .data_dir
                    .clone();
                let handler = new_handle(bus, data_dir, services).await;
                tokio::spawn(async move { handler.run().await });
            })
        }

        DomainCallbacks {
            new: construct::<Root>,
            start: |context| Box::pin(lifecycle(context, HooksRequestPayload::StartServer)),
            stop: |context| Box::pin(lifecycle(context, HooksRequestPayload::StopServer)),
        }
    }
}

async fn lifecycle(context: BusRpcContext, payload: HooksRequestPayload) {
    let _ = dispatch_lifecycle_request::<HooksDomain, _, _, _>(context, |reply_to| HooksRequest { payload, reply_to })
        .await;
}
