use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};

use crate::bus::EventBus;
use crate::machine::MachinePeerService;
use crate::runtime::{ServicePublisher, ServiceReader};
use crate::utils::buffers::DEFAULT_BUFFER_SIZE;

use super::actor::{Actor, run_actor};
use super::application::{ApplicationTransaction, CoordinationAppFactory};
use super::domain::{
    CoordinationDomain, CoordinationGeneratedHandler, CoordinationLifecycleServiceImpl, CoordinationSigningService,
    CoordinationSigningServiceImpl,
};
use super::messages::SubmissionStatus;
use super::messages::{CoordinationBroadcast, CoordinationRequest};
use super::types::{CoordinationError, CoordinationEventId, DomainId, SignedBody};
use crate::utils::errors::SharedInfraError;

pub(super) enum AppCommand {
    Submit(
        DomainId,
        SignedBody<ApplicationTransaction>,
        oneshot::Sender<Result<CoordinationEventId, CoordinationError>>,
    ),
    Status(
        DomainId,
        CoordinationEventId,
        oneshot::Sender<Result<SubmissionStatus, CoordinationError>>,
    ),
    Query(
        DomainId,
        String,
        oneshot::Sender<Result<Option<serde_json::Value>, CoordinationError>>,
    ),
    Sign(
        DomainId,
        ApplicationTransaction,
        oneshot::Sender<Result<SignedBody<ApplicationTransaction>, CoordinationError>>,
    ),
}

/// Internal application access to a hosted coordination chain, never a bus operation.
pub struct CoordinationAppService {
    sender: mpsc::Sender<AppCommand>,
}

impl CoordinationAppService {
    async fn call<T>(
        &self,
        make: impl FnOnce(oneshot::Sender<Result<T, CoordinationError>>) -> AppCommand,
    ) -> Result<T, CoordinationError> {
        let (reply, receive) = oneshot::channel();
        self.sender
            .send(make(reply))
            .await
            .map_err(|error| SharedInfraError::ChannelSend {
                target_domain: "coordination".into(),
                operation: "application".into(),
                cause: error.to_string(),
            })?;
        receive
            .await
            .map_err(|error| SharedInfraError::OneshotReplyMissing {
                target_domain: "coordination".into(),
                operation: "application".into(),
                cause: error.to_string(),
            })?
    }

    /// Signs an application transaction with the local machine key.
    pub async fn sign(
        &self,
        domain: DomainId,
        body: ApplicationTransaction,
    ) -> Result<SignedBody<ApplicationTransaction>, CoordinationError> {
        self.call(|reply| AppCommand::Sign(domain, body, reply))
            .await
    }

    /// Admits a signed application transaction and returns its event identity.
    pub async fn submit(
        &self,
        domain: DomainId,
        body: SignedBody<ApplicationTransaction>,
    ) -> Result<CoordinationEventId, CoordinationError> {
        self.call(|reply| AppCommand::Submit(domain, body, reply))
            .await
    }

    /// Reads the durable submission disposition.
    pub async fn submission_status(
        &self,
        domain: DomainId,
        event_id: CoordinationEventId,
    ) -> Result<SubmissionStatus, CoordinationError> {
        self.call(|reply| AppCommand::Status(domain, event_id, reply))
            .await
    }

    /// Reads the committed application projection for a key.
    pub async fn query(&self, domain: DomainId, key: &str) -> Result<Option<serde_json::Value>, CoordinationError> {
        self.call(|reply| AppCommand::Query(domain, key.to_owned(), reply))
            .await
    }
}

/// Owns coordination bus routing and keeps its generated handler running.
pub(super) struct Handle<Root>
where
    Root: Clone + Send + 'static,
    CoordinationBroadcast: Into<Root>,
{
    generated_handler: CoordinationGeneratedHandler<Root, CoordinationBroadcast>,
    lifecycle_service: std::sync::Arc<CoordinationLifecycleServiceImpl>,
}

impl<Root> Handle<Root>
where
    Root: Clone + Send + 'static,
    CoordinationBroadcast: Into<Root>,
{
    /// Registers the bus domain and starts its request-owning actor.
    pub(super) async fn new(
        bus: &mut EventBus<Root>,
        config_dir: PathBuf,
        sync_services: ServiceReader<dyn MachinePeerService>,
        signing_service: ServicePublisher<dyn CoordinationSigningService>,
        app_service: ServicePublisher<CoordinationAppService>,
        app_factory: Option<CoordinationAppFactory>,
    ) -> Self {
        let admission = bus.admission_registry();
        let channels = bus.register::<CoordinationDomain, CoordinationRequest, CoordinationBroadcast>();
        let (actor_tasks, actor_tasks_rx) = mpsc::channel(DEFAULT_BUFFER_SIZE);
        let (broadcasts, broadcast_rx) = mpsc::channel(DEFAULT_BUFFER_SIZE);
        let (service, service_rx) = CoordinationSigningServiceImpl::channel(DEFAULT_BUFFER_SIZE);
        let (lifecycle_service, lifecycle_rx) = CoordinationLifecycleServiceImpl::channel(DEFAULT_BUFFER_SIZE);
        assert!(
            signing_service.publish(service).is_ok(),
            "coordination signing service must publish once"
        );
        let (app_tx, app_rx) = mpsc::channel(DEFAULT_BUFFER_SIZE);
        assert!(
            app_service
                .publish(Arc::new(CoordinationAppService { sender: app_tx }))
                .is_ok(),
            "coordination application service must publish once"
        );
        let mut actor = Actor::new(actor_tasks_rx, config_dir, None, admission, broadcasts, app_factory).await;
        actor.set_app_service_receiver(app_rx);
        actor.set_peer_services_reader(sync_services);
        tokio::spawn(run_actor(actor));

        Self {
            lifecycle_service,
            generated_handler: CoordinationGeneratedHandler::new(
                channels.requests_rx,
                actor_tasks,
                channels.broadcasts_tx,
                broadcast_rx,
                service_rx,
                lifecycle_rx,
            ),
        }
    }

    /// Routes public requests until the bus or actor channels close.
    pub(super) async fn run(self) {
        let _lifecycle_service = self.lifecycle_service;
        self.generated_handler.run().await;
    }
}
