use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use aves::flow::{FlowCheckedTriggerSourceService, FlowTriggerSourceService};
use aves::runtime::ServiceReader;
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior, interval_at};
use uuid::Uuid;

use super::database::{FeedsStore, FeedsStoreError};
use super::enrichment::EnrichedArtifacts;
use super::error::FeedsError;
use super::fetch::{FeedFetcher, FetchError, FetchOutcome};
use super::flow::{self, DispatchItem};
use super::messages::{FeedsRequest, FeedsRequestPayload, FeedsResponse};
use super::retention;

pub(super) type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;
pub(super) type InventoryResult = (u64, u64, Option<HashMap<Uuid, Uuid>>);

pub(super) struct FetchResult {
    pub(super) feed_id: Uuid,
    pub(super) generation: i64,
    pub(super) epoch: u64,
    pub(super) outcome: Result<FetchOutcome, FetchError>,
    pub(super) fetched_at: i64,
}

pub(super) struct EnrichmentResult {
    pub(super) feed_id: Uuid,
    pub(super) generation: i64,
    pub(super) epoch: u64,
    pub(super) item_id: String,
    pub(super) artifacts: EnrichedArtifacts,
}

pub(super) struct InFlightPoll {
    pub(super) generation: i64,
    pub(super) epoch: u64,
    pub(super) waiters: Vec<oneshot::Sender<Result<FeedsResponse, FeedsError>>>,
}

pub(super) struct PendingDispatch {
    pub(super) feed_id: Uuid,
    pub(super) generation: i64,
    pub(super) epoch: u64,
    pub(super) item: DispatchItem,
    pub(super) awaiting_enrichment: bool,
}

pub(super) struct Actor {
    pub(super) receiver: mpsc::Receiver<FeedsRequest>,
    pub(super) config_dir: PathBuf,
    pub(super) store: Option<FeedsStore>,
    pub(super) fetcher: Arc<dyn FeedFetcher>,
    pub(super) clock: Clock,
    pub(super) flows: ServiceReader<dyn FlowTriggerSourceService>,
    pub(super) checked_flows: ServiceReader<dyn FlowCheckedTriggerSourceService>,
    pub(super) running: bool,
    pub(super) epoch: u64,
    pub(super) tasks: JoinSet<()>,
    pub(super) fetch_tx: mpsc::Sender<FetchResult>,
    pub(super) fetch_rx: mpsc::Receiver<FetchResult>,
    pub(super) enrich_tx: mpsc::Sender<EnrichmentResult>,
    pub(super) enrich_rx: mpsc::Receiver<EnrichmentResult>,
    pub(super) inflight: HashMap<Uuid, InFlightPoll>,
    pub(super) pending_dispatch: HashMap<String, PendingDispatch>,
    pub(super) enriching: HashSet<String>,
    pub(super) inventory: HashMap<Uuid, Uuid>,
    pub(super) fetch_slots: Arc<Semaphore>,
    pub(super) cancellations: HashMap<Uuid, watch::Sender<bool>>,
    pub(super) inventory_tx: mpsc::Sender<InventoryResult>,
    pub(super) inventory_rx: mpsc::Receiver<InventoryResult>,
    pub(super) inventory_version: u64,
    pub(super) startup_inventory_version: Option<u64>,
}

impl From<FeedsStoreError> for FeedsError {
    fn from(error: FeedsStoreError) -> Self {
        Self::Store {
            reason: error.to_string(),
        }
    }
}

impl Actor {
    pub(super) async fn new(
        receiver: mpsc::Receiver<FeedsRequest>,
        config_dir: PathBuf,
        fetcher: Arc<dyn FeedFetcher>,
        clock: Clock,
        flows: ServiceReader<dyn FlowTriggerSourceService>,
        checked_flows: ServiceReader<dyn FlowCheckedTriggerSourceService>,
    ) -> Result<Self, FeedsError> {
        let store = Some(FeedsStore::open(&config_dir).await?);
        let (fetch_tx, fetch_rx) = mpsc::channel(64);
        let (enrich_tx, enrich_rx) = mpsc::channel(64);
        let (inventory_tx, inventory_rx) = mpsc::channel(64);
        Ok(Self {
            receiver,
            config_dir,
            store,
            fetcher,
            clock,
            flows,
            checked_flows,
            running: false,
            epoch: 0,
            tasks: JoinSet::new(),
            fetch_tx,
            fetch_rx,
            enrich_tx,
            enrich_rx,
            inflight: HashMap::new(),
            pending_dispatch: HashMap::new(),
            enriching: HashSet::new(),
            inventory: HashMap::new(),
            fetch_slots: Arc::new(Semaphore::new(4)),
            cancellations: HashMap::new(),
            inventory_tx,
            inventory_rx,
            inventory_version: 0,
            startup_inventory_version: None,
        })
    }

    pub(super) async fn store(&mut self) -> Result<&FeedsStore, FeedsError> {
        if self.store.is_none() {
            self.store = Some(FeedsStore::open(&self.config_dir).await?);
        }
        Ok(self.store.as_ref().expect("opened"))
    }

    pub(super) fn refresh_inventory(&mut self) {
        self.inventory_version += 1;
        let version = self.inventory_version;
        let epoch = self.epoch;
        let flows = self.flows.clone();
        let tx = self.inventory_tx.clone();
        self.tasks.spawn(async move {
            let inventory = flow::read_inventory(&flows).await;
            let _ = tx.send((epoch, version, inventory)).await;
        });
    }

    pub(super) async fn apply_inventory(&mut self, result: InventoryResult) {
        if !self.running || result.0 != self.epoch {
            return;
        }
        if result.1 == self.inventory_version
            && let Some(inventory) = result.2
        {
            self.inventory = inventory;
        }
        if result.1 == self.inventory_version
            && self
                .startup_inventory_version
                .is_some_and(|startup| result.1 >= startup)
        {
            self.startup_inventory_version = None;
            let ready: Vec<_> = self.pending_dispatch.keys().cloned().collect();
            for item_id in ready {
                self.dispatch_pending(&item_id).await;
            }
        }
    }

    pub(super) fn feed_cancellation(&mut self, id: Uuid) -> watch::Receiver<bool> {
        self.cancellations
            .entry(id)
            .or_insert_with(|| watch::channel(false).0)
            .subscribe()
    }

    pub(super) fn cancel_feed_work(&mut self, id: Uuid) {
        if let Some(cancel) = self.cancellations.remove(&id) {
            let _ = cancel.send(true);
        }
        if let Some(poll) = self.inflight.remove(&id) {
            for waiter in poll.waiters {
                let _ = waiter.send(Err(FeedsError::Internal {
                    reason: "feed changed during polling".into(),
                }));
            }
        }
        // The task still owns its retention exclusion until its result settles.
        self.pending_dispatch
            .retain(|_, pending| pending.feed_id != id);
    }

    async fn handle_message(&mut self, request: FeedsRequest) {
        let result = match request.payload {
            FeedsRequestPayload::StartServer => match self.store().await {
                Ok(_) => {
                    self.running = true;
                    self.refresh_inventory();
                    self.startup_inventory_version = Some(self.inventory_version);
                    Ok(FeedsResponse::Success)
                }
                Err(error) => Err(error),
            },
            FeedsRequestPayload::StopServer => {
                self.running = false;
                self.epoch = self
                    .epoch
                    .checked_add(1)
                    .expect("feeds runtime epoch exhausted");
                self.tasks.abort_all();
                while self.tasks.join_next().await.is_some() {}
                for (_, poll) in self.inflight.drain() {
                    for waiter in poll.waiters {
                        let _ = waiter.send(Err(FeedsError::Internal {
                            reason: "feeds server stopped".into(),
                        }));
                    }
                }
                self.pending_dispatch.clear();
                self.startup_inventory_version = None;
                self.enriching.clear();
                self.cancellations.clear();
                if let Some(store) = self.store.take() {
                    store.maintain().await;
                }
                Ok(FeedsResponse::Success)
            }
            FeedsRequestPayload::TriggersChanged => {
                self.refresh_inventory();
                Ok(FeedsResponse::Success)
            }
            FeedsRequestPayload::CreateFeed { input } => self.create_feed(input).await,
            FeedsRequestPayload::ListFeeds => self.list_feeds().await,
            FeedsRequestPayload::EditFeed { id, input } => self.edit_feed(id.0, input).await,
            FeedsRequestPayload::SetFeedEnabled { id, enabled } => self.set_feed_enabled(id.0, enabled).await,
            FeedsRequestPayload::DeleteFeed { id } => self.delete_feed(id.0).await,
            FeedsRequestPayload::RefreshFeed { id } => {
                self.request_refresh(id.0, request.reply_to).await;
                return;
            }
            FeedsRequestPayload::ListFeedItems { feed_id, offset, limit } => {
                self.list_feed_items(feed_id.0, offset, limit).await
            }
            FeedsRequestPayload::ReadFeedItem { item_id } => self.read_feed_item(item_id.0).await,
            FeedsRequestPayload::MarkFeedItemRead { item_id } => self.mark_feed_item_read(item_id.0).await,
            FeedsRequestPayload::MarkFeedItemUnread { item_id } => self.mark_feed_item_unread(item_id.0).await,
        };
        let _ = request.reply_to.send(result);
    }
}

pub(super) async fn run_actor(mut actor: Actor) {
    let poll_period = Duration::from_secs(60);
    let sweep_period = Duration::from_secs(300);
    let mut poll = interval_at(Instant::now() + poll_period, poll_period);
    let mut sweep = interval_at(Instant::now() + sweep_period, sweep_period);
    poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
    sweep.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            request = actor.receiver.recv() => {
                let Some(request) = request else { break; };
                let was_running = actor.running;
                actor.handle_message(request).await;
                if !was_running && actor.running {
                    poll = interval_at(Instant::now() + poll_period, poll_period);
                    sweep = interval_at(Instant::now() + sweep_period, sweep_period);
                    poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
                    sweep.set_missed_tick_behavior(MissedTickBehavior::Delay);
                }
            }
            _ = poll.tick(), if actor.running => actor.poll_tick().await,
            result = actor.fetch_rx.recv() => {
                if let Some(result) = result { actor.handle_fetch_result(result).await; }
            }
            result = actor.enrich_rx.recv() => {
                if let Some(result) = result { actor.handle_enrichment_result(result).await; }
            }
            result = actor.inventory_rx.recv() => {
                if let Some(result) = result { actor.apply_inventory(result).await; }
            }
            _ = sweep.tick(), if actor.running => {
                let now = (actor.clock)();
                if let Some(store) = &actor.store
                    && let Err(error) = retention::sweep(store, now, &actor.enriching).await
                {
                    tracing::warn!(%error, "Feeds retention sweep failed");
                }
            }
            Some(_) = actor.tasks.join_next(), if !actor.tasks.is_empty() => {}
        }
    }
}

#[cfg(test)]
mod tests;
