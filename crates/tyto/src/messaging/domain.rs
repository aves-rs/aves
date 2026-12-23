use aves::bus::{BusRpcContext, EventBus};
use aves::config::BootDirectories;
use aves::flow::{
    FlowBroadcast, FlowTriggerRecord, FlowTriggerSourceService, NodeRegistrationSupply, TriggerRegistrationError,
    TriggerRegistry,
};
use aves::runtime::{
    ConstructionFacade, DomainCallbacks, DomainDescriptorFactory, DomainFuture, ServicePublisher, ServiceReader,
    dispatch_lifecycle_request,
};

use super::handle::new as new_handle;
use super::messages::{
    AddRoutineRegistrationInput, MessagingBroadcast, MessagingPrivilegedAddRoutineRegistration,
    MessagingPrivilegedRefreshRoutineRegistrations, MessagingPrivilegedRemoveCredential,
    MessagingPrivilegedRemoveRoutineRegistration, MessagingPrivilegedSupplyCredential,
    MessagingPrivilegedTakeRoutineReceipts, MessagingPrivilegedUpdateRoutineRegistration, MessagingRequest,
    MessagingRequestPayload, MessagingResponse, MessagingSudoServicePrivilegeMapping, RefreshRoutineRegistrationsInput,
    RemoveCredentialInput, RemoveRoutineRegistrationInput, RoutineReceiptsTakenOutput, RoutineRegistrationAddedOutput,
    RoutineRegistrationRemovedOutput, RoutineRegistrationUpdatedOutput, RoutineRegistrationsRefreshedOutput,
    SuccessOutput, SupplyCredentialInput, TakeRoutineReceiptsInput, UpdateRoutineRegistrationInput,
};
use super::types::{MessagingError, SubscriptionTriggerConfig};

pub(super) const SUBSCRIPTION_TRIGGER_ADAPTER_KIND: &str = "messaging";

pub(super) fn is_connection_trigger(trigger: &FlowTriggerRecord, connection_id: &str) -> bool {
    trigger.adapter_kind == SUBSCRIPTION_TRIGGER_ADAPTER_KIND
        && trigger
            .adapter_config
            .get("connection_id")
            .and_then(serde_json::Value::as_str)
            == Some(connection_id)
}

/// Flow adapter kind for application-owned routine message bindings.
pub const ROUTINE_TRIGGER_ADAPTER_KIND: &str = "messaging_routine";

/// Inbound channel runtime composed independently of the application's root broadcast.
pub struct MessagingDomain;

pub(super) struct MessagingKernelServices {
    pub(super) runtime: ServicePublisher<dyn MessagingRuntimeService>,
    pub(super) routine: ServicePublisher<dyn MessagingRoutineService>,
    pub(super) flows: ServiceReader<dyn FlowTriggerSourceService>,
}

aves::domain! {
    marker MessagingDomain;

    request MessagingRequestPayload => MessagingResponse
    error = MessagingError
    transport = MessagingError
    target = "messaging";

    pub service MessagingRuntimeService {
        SupplyCredential => Success,
        RemoveCredential => Success,
    }

    pub service MessagingRoutineService {
        AddRoutineRegistration => RoutineRegistrationAdded,
        UpdateRoutineRegistration => RoutineRegistrationUpdated,
        RemoveRoutineRegistration => RoutineRegistrationRemoved,
        RefreshRoutineRegistrations => RoutineRegistrationsRefreshed,
        TakeRoutineReceipts => RoutineReceiptsTaken,
    }

    outbound MessagingResponse => MessagingBroadcast {
        SubscriptionTrigger => Trigger,
        ChannelMessage { body, metadata } => ChannelMessage { body, metadata },
    }
}

pub(super) use __Messaging_generated_routing::MessagingGeneratedHandler;

impl<Root> DomainDescriptorFactory<EventBus<Root>> for MessagingDomain
where
    Root: Clone + Send + 'static,
    MessagingBroadcast: Into<Root> + Clone + Send + 'static,
    FlowBroadcast: TryFrom<Root>,
{
    /// Builds the handler at construction and routes start/stop through Aves lifecycle requests.
    fn callbacks() -> DomainCallbacks<EventBus<Root>> {
        fn construct<'facade, 'bus, Root>(
            facade: &'facade mut ConstructionFacade<'bus, EventBus<Root>>,
        ) -> DomainFuture<'facade>
        where
            Root: Clone + Send + 'static,
            MessagingBroadcast: Into<Root> + Clone + Send + 'static,
            FlowBroadcast: TryFrom<Root>,
        {
            let context = facade.root_context().clone();
            let directories = facade.reader::<BootDirectories>();

            let node_registration_supply = facade
                .input::<NodeRegistrationSupply>()
                .expect("NodeRegistrationSupply is a construction input")
                .clone();

            let services = MessagingKernelServices {
                runtime: facade.publisher(),
                routine: facade.publisher(),
                flows: facade.reader(),
            };

            let bus = facade.bus_mut();
            Box::pin(async move {
                let data_dir = directories
                    .get()
                    .expect("Config boot directories must be published first")
                    .data_dir
                    .clone();
                let handler = new_handle(bus, data_dir, node_registration_supply, services, context.clone()).await;
                tokio::spawn(async move { handler.run().await });
            })
        }
        DomainCallbacks {
            new: construct::<Root>,
            start: |context| Box::pin(lifecycle(context, MessagingRequestPayload::StartServer)),
            stop: |context| Box::pin(lifecycle(context, MessagingRequestPayload::StopServer)),
        }
    }
}

/// Dispatches a lifecycle payload through the normal Aves domain routing.
async fn lifecycle(context: BusRpcContext, payload: MessagingRequestPayload) {
    let _ = dispatch_lifecycle_request::<MessagingDomain, _, _, _>(context, |reply_to| MessagingRequest {
        payload,
        reply_to,
    })
    .await;
}

/// Registers Tyto-owned configuration validation without making Flow depend on Tyto.
pub fn messaging_trigger_registry() -> TriggerRegistry {
    let mut registry = TriggerRegistry::new();
    registry
        .register_configuration::<SubscriptionTriggerConfig, _>(SUBSCRIPTION_TRIGGER_ADAPTER_KIND, |configuration| {
            if configuration.connection_id.0.is_nil() {
                return Err(TriggerRegistrationError::InvalidConfiguration {
                    reason: "a non-nil connection UUID is required",
                });
            }
            Ok(())
        })
        .expect("subscription trigger configuration registers once");
    registry
        .register_configuration::<SubscriptionTriggerConfig, _>(ROUTINE_TRIGGER_ADAPTER_KIND, |configuration| {
            if configuration.connection_id.0.is_nil() {
                return Err(TriggerRegistrationError::InvalidConfiguration {
                    reason: "a non-nil connection UUID is required",
                });
            }
            if configuration.allowed_senders.is_empty() {
                return Err(TriggerRegistrationError::InvalidConfiguration {
                    reason: "a nonempty sender allowlist is required",
                });
            }
            Ok(())
        })
        .expect("routine trigger configuration registers once");
    registry
}
