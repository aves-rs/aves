use crate::bus::{BusRpcContext, EventBus};
use crate::config::BootDirectories;
use crate::machine::MachinePeerService;
use crate::runtime::{
    ConstructionFacade, DomainCallbacks, DomainDescriptorFactory, DomainFuture, dispatch_lifecycle_request,
};
use crate::utils::errors::SharedInfraError;

use super::application::CoordinationAppFactory;
use super::handle::Handle;

/// Required application factory supplied when constructing the coordination domain.
#[derive(Clone)]
pub struct CoordinationAppInput(pub CoordinationAppFactory);
impl CoordinationAppInput {
    /// Supplies the factory for hosted coordination applications.
    pub fn new(factory: CoordinationAppFactory) -> Self {
        Self(factory)
    }
}
use super::messages::{
    CoordinationBroadcast, CoordinationPrivilegedSignMachineRecord, CoordinationPrivilegedStartAllServers,
    CoordinationPrivilegedStopAllServers, CoordinationRequest, CoordinationRequestPayload, CoordinationResponse,
    CoordinationSudoServicePrivilegeMapping, ServerStartedOutput, ServerStoppedOutput, SignMachineRecordInput,
    SignedMachineRecordOutput, StartAllServersInput, StopAllServersInput,
};
use super::types::CoordinationError;

/// Marker for application-neutral chain coordination bus requests.
pub struct CoordinationDomain;

aves::domain! {
    marker CoordinationDomain;

    request CoordinationRequestPayload => CoordinationResponse
    error = CoordinationError
    transport = SharedInfraError
    target = "coordination";

    pub service CoordinationSigningService {
        SignMachineRecord => SignedMachineRecord,
    }

    pub service CoordinationLifecycleService {
        StartAllServers => ServerStarted,
        StopAllServers => ServerStopped,
    }

    outbound CoordinationBroadcast => CoordinationBroadcast {
        event => event,
    }
}

pub(super) use __Coordination_generated_routing::CoordinationGeneratedHandler;

impl<Root> DomainDescriptorFactory<EventBus<Root>> for CoordinationDomain
where
    Root: Clone + Send + 'static,
    CoordinationBroadcast: Into<Root>,
{
    fn callbacks() -> DomainCallbacks<EventBus<Root>> {
        fn new_domain<'a, 'b, Root>(facade: &'a mut ConstructionFacade<'b, EventBus<Root>>) -> DomainFuture<'a>
        where
            Root: Clone + Send + 'static,
            CoordinationBroadcast: Into<Root>,
        {
            let directories = facade.reader::<BootDirectories>();
            let sync_services = facade.reader::<dyn MachinePeerService>();
            let signing_service = facade.publisher::<dyn CoordinationSigningService>();
            let app_service = facade.publisher::<super::handle::CoordinationAppService>();
            let app_factory = facade
                .input::<CoordinationAppInput>()
                .cloned()
                .expect("Coordination application must be supplied explicitly")
                .0;
            let bus = facade.bus_mut();
            Box::pin(async move {
                let data_dir = directories
                    .get()
                    .expect("Config boot directories must be published first")
                    .data_dir
                    .clone();
                let handle = Handle::new(bus, data_dir, sync_services, signing_service, app_service, app_factory).await;
                tokio::spawn(handle.run());
            })
        }

        DomainCallbacks {
            new: new_domain::<Root>,
            start: |context| Box::pin(CoordinationDomain::start(context)),
            stop: |context| Box::pin(CoordinationDomain::stop(context)),
        }
    }
}

impl CoordinationDomain {
    /// Start the coordination server through its typed lifecycle request.
    async fn start(context: BusRpcContext) {
        let result =
            dispatch_lifecycle_request::<CoordinationDomain, _, _, _>(context, |reply_to| CoordinationRequest {
                reply_to,
                payload: CoordinationRequestPayload::StartAllServers,
            })
            .await;
        if !matches!(&result, Some(Ok(CoordinationResponse::ServerStarted))) {
            tracing::error!(?result, "coordination server start was not acknowledged");
        }
    }

    /// Stop the coordination server through its typed lifecycle request.
    async fn stop(context: BusRpcContext) {
        let result =
            dispatch_lifecycle_request::<CoordinationDomain, _, _, _>(context, |reply_to| CoordinationRequest {
                reply_to,
                payload: CoordinationRequestPayload::StopAllServers,
            })
            .await;
        if !matches!(&result, Some(Ok(CoordinationResponse::ServerStopped))) {
            tracing::error!(?result, "coordination server stop was not acknowledged");
        }
    }
}
