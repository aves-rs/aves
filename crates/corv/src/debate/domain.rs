use aves::bus::{BusRpcContext, EventBus};
use aves::flow::NodeRegistrationSupply;
use aves::runtime::{
    ConstructionFacade, DomainCallbacks, DomainDescriptorFactory, DomainFuture, ServicePublisher, ServiceReader,
};
use aves::utils::errors::SharedInfraError;

use crate::discuss::{DiscussBroadcast, DiscussIdentityService, DiscussSavedWorkspaceService, DiscussStreamingService};

use super::actor::DebateBootOptions;
use super::handle::new as construct_debate_domain;
use super::messages::{
    AddOperatorCommentInput, AddOperatorCommentOutput, ArchiveRoomInput, ArchiveRoomOutput, CancelNodeInput,
    CastUserVoteInput, CastUserVoteOutput, DebateBroadcast, DebatePrivilegedAddOperatorComment,
    DebatePrivilegedArchiveRoom, DebatePrivilegedCancelNode, DebatePrivilegedCastUserVote, DebatePrivilegedDeleteRoom,
    DebatePrivilegedEndRoom, DebatePrivilegedGetRoom, DebatePrivilegedGrantMic, DebatePrivilegedListRooms,
    DebatePrivilegedListen, DebatePrivilegedPauseRoom, DebatePrivilegedReorderQueue, DebatePrivilegedResumeRoom,
    DebatePrivilegedSetMuted, DebatePrivilegedSetupRoom, DebatePrivilegedStartNode, DebatePrivilegedTickNode,
    DebateRequest, DebateRequestPayload, DebateSudoServicePrivilegeMapping, DeleteRoomInput, DeleteRoomOutput,
    EndRoomInput, EndRoomOutput, GetRoomInput, GetRoomOutput, GrantMicInput, GrantMicOutput, ListRoomsInput,
    ListRoomsOutput, ListenInput, ListenOutput, NodeCancelledOutput, NodeStartedOutput, NodeTickedOutput,
    PauseRoomInput, PauseRoomOutput, ReorderQueueInput, ReorderQueueOutput, ResumeRoomInput, ResumeRoomOutput,
    SetMutedInput, SetMutedOutput, SetupRoomInput, SetupRoomOutput, StartNodeInput, TickNodeInput,
};
use super::types::DebateError;

/// Debate lifecycle marker; the actor owns runtime state.
pub struct DebateDomain;

/// Construction inputs and published services for the Debate handle.
pub(super) struct DebateKernelServices {
    pub(super) boot: DebateBootOptions,
    pub(super) identity_service: ServiceReader<dyn DiscussIdentityService>,
    pub(super) streaming_service: ServiceReader<dyn DiscussStreamingService>,
    pub(super) saved_workspace_service: ServiceReader<dyn DiscussSavedWorkspaceService>,
    pub(super) operator_service: ServicePublisher<dyn DebateOperatorService>,
    pub(super) node_lifecycle_service: ServicePublisher<dyn DebateNodeLifecycleService>,
    pub(super) node_registration_supply: NodeRegistrationSupply,
    pub(super) root_context: BusRpcContext,
}

aves::domain! {
    marker DebateDomain;
    request DebateRequestPayload => DebateResponse
    error = DebateError
    transport = SharedInfraError
    target = "debate";

    pub service DebateOperatorService {
        Listen => Listen,
        SetupRoom => SetupRoom,
        GetRoom => GetRoom,
        ListRooms => ListRooms,
        AddOperatorComment => AddOperatorComment,
        CastUserVote => CastUserVote,
        ReorderQueue => ReorderQueue,
        GrantMic => GrantMic,
        SetMuted => SetMuted,
        PauseRoom => PauseRoom,
        ResumeRoom => ResumeRoom,
        EndRoom => EndRoom,
        ArchiveRoom => ArchiveRoom,
        DeleteRoom => DeleteRoom,
    }

    pub service DebateNodeLifecycleService {
        StartNode => NodeStarted,
        TickNode => NodeTicked,
        CancelNode => NodeCancelled,
    }
}

pub(super) use __Debate_generated_routing::DebateGeneratedHandler;

impl DebateDomain {
    async fn construct_and_run<Root>(bus: &mut EventBus<Root>, services: DebateKernelServices)
    where
        Root: Clone + Send + 'static,
        DebateBroadcast: Into<Root> + Clone + Send + 'static,
        DiscussBroadcast: TryFrom<Root>,
    {
        let handler = construct_debate_domain(bus, services).await;
        tokio::spawn(async move { handler.run().await });
    }
}

impl<Root> DomainDescriptorFactory<EventBus<Root>> for DebateDomain
where
    Root: Clone + Send + 'static,
    DebateBroadcast: Into<Root> + Clone + Send + 'static,
    DiscussBroadcast: TryFrom<Root>,
{
    fn callbacks() -> DomainCallbacks<EventBus<Root>> {
        fn new_domain<'facade, 'bus, Root>(
            facade: &'facade mut ConstructionFacade<'bus, EventBus<Root>>,
        ) -> DomainFuture<'facade>
        where
            Root: Clone + Send + 'static,
            DebateBroadcast: Into<Root> + Clone + Send + 'static,
            DiscussBroadcast: TryFrom<Root>,
        {
            let boot = facade
                .input::<DebateBootOptions>()
                .expect("Debate boot options must be supplied explicitly");
            let services = DebateKernelServices {
                boot: DebateBootOptions {
                    config_dir: boot.config_dir.clone(),
                    stream_tx: boot.stream_tx.clone(),
                },
                identity_service: facade.reader(),
                streaming_service: facade.reader(),
                saved_workspace_service: facade.reader(),
                operator_service: facade.publisher(),
                node_lifecycle_service: facade.publisher(),
                root_context: facade.root_context().clone(),
                node_registration_supply: facade
                    .input::<NodeRegistrationSupply>()
                    .cloned()
                    .expect("Debate node registration supply construction input"),
            };
            Box::pin(DebateDomain::construct_and_run(facade.bus_mut(), services))
        }

        DomainCallbacks {
            new: new_domain::<Root>,
            start: |_| Box::pin(async {}),
            stop: |_| Box::pin(async {}),
        }
    }
}
