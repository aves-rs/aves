use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicI64, Ordering},
};

use aves::flow::{
    FireCheckedSourceTriggerInput, FireSourceTriggerInput, FlowCheckedTriggerSourceService, FlowError, FlowExecutionId,
    FlowTriggerRecord, FlowTriggerSourceService, ListSourceTriggersInput, SourceTriggersListedOutput, StartedOutput,
};
use aves::runtime::ServiceReader;
use tempfile::TempDir;
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

use super::super::super::error::FeedsError;
use super::super::super::fetch::{FeedFetcher, FetchError, FetchOutcome, FetchRequest};
use super::super::super::messages::{FeedsRequest, FeedsRequestPayload, FeedsResponse};
use super::super::{Actor, Clock};

type FetchReply = Result<FetchOutcome, FetchError>;

struct ScriptedFetch {
    result: FetchReply,
    gate: Option<oneshot::Receiver<()>>,
    entered: Option<oneshot::Sender<()>>,
}

#[derive(Default)]
pub(super) struct MockFetcher {
    scripts: Mutex<HashMap<String, VecDeque<ScriptedFetch>>>,
    pub(super) requests: Mutex<Vec<FetchRequest>>,
}

impl MockFetcher {
    pub(super) fn push(&self, url: &str, result: FetchReply) {
        self.enqueue(url, result, None, None);
    }

    pub(super) fn push_gated(&self, url: &str, result: FetchReply) -> oneshot::Sender<()> {
        self.push_gated_with_started(url, result).0
    }

    pub(super) fn push_gated_with_started(
        &self,
        url: &str,
        result: FetchReply,
    ) -> (oneshot::Sender<()>, oneshot::Receiver<()>) {
        let (release, gate) = oneshot::channel();
        let (entered, started) = oneshot::channel();
        self.enqueue(url, result, Some(gate), Some(entered));
        (release, started)
    }

    fn enqueue(
        &self,
        url: &str,
        result: FetchReply,
        gate: Option<oneshot::Receiver<()>>,
        entered: Option<oneshot::Sender<()>>,
    ) {
        self.scripts
            .lock()
            .unwrap()
            .entry(url.to_owned())
            .or_default()
            .push_back(ScriptedFetch { result, gate, entered });
    }
}

#[async_trait::async_trait]
impl FeedFetcher for MockFetcher {
    async fn fetch(&self, request: FetchRequest) -> FetchReply {
        let url = request.url.to_string();
        self.requests.lock().unwrap().push(request);
        let scripted = self
            .scripts
            .lock()
            .unwrap()
            .get_mut(&url)
            .and_then(VecDeque::pop_front)
            .expect("no scripted response for fetch URL");
        if let Some(entered) = scripted.entered {
            let _ = entered.send(());
        }
        if let Some(gate) = scripted.gate {
            gate.await.expect("fetch gate dropped without release");
        }
        scripted.result
    }
}

#[derive(Clone, Default)]
pub(super) struct TestClock(Arc<AtomicI64>);

impl TestClock {
    pub(super) fn new(now: i64) -> Self {
        Self(Arc::new(AtomicI64::new(now)))
    }
    pub(super) fn set(&self, now: i64) {
        self.0.store(now, Ordering::SeqCst);
    }
    pub(super) fn advance(&self, seconds: i64) {
        self.0.fetch_add(seconds, Ordering::SeqCst);
    }
    pub(super) fn clock(&self) -> Clock {
        let now = self.0.clone();
        Arc::new(move || now.load(Ordering::SeqCst))
    }
}

#[derive(Default)]
pub(super) struct StubFlows {
    pub(super) inventory: Mutex<Vec<FlowTriggerRecord>>,
    pub(super) current: Mutex<HashMap<Uuid, (String, serde_json::Value)>>,
    pub(super) disabled: Mutex<HashSet<Uuid>>,
    pub(super) fail_inventory: AtomicBool,
    pub(super) checked_calls: Mutex<Vec<FireCheckedSourceTriggerInput>>,
    pub(super) accepted_starts: Mutex<Vec<Uuid>>,
    pub(super) unchecked_calls: Mutex<Vec<FireSourceTriggerInput>>,
    pub(super) inventory_gate: Mutex<Option<oneshot::Receiver<()>>>,
    pub(super) fire_gate: Mutex<Option<oneshot::Receiver<()>>>,
}

impl StubFlows {
    pub(super) fn set_triggers(&self, triggers: Vec<FlowTriggerRecord>) {
        let current = triggers
            .iter()
            .map(|trigger| {
                (
                    trigger.trigger_id,
                    (trigger.adapter_kind.clone(), trigger.adapter_config.clone()),
                )
            })
            .collect();
        *self.current.lock().unwrap() = current;
        *self.disabled.lock().unwrap() = triggers
            .iter()
            .filter(|trigger| !trigger.enabled)
            .map(|trigger| trigger.trigger_id)
            .collect();
        *self.inventory.lock().unwrap() = triggers;
    }
}

#[async_trait::async_trait]
impl FlowTriggerSourceService for StubFlows {
    async fn list_source_triggers(
        &self,
        input: ListSourceTriggersInput,
    ) -> Result<SourceTriggersListedOutput, FlowError> {
        assert_eq!(input.adapter_kind, "feeds");
        let gate = self.inventory_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            let _ = gate.await;
        }
        if self.fail_inventory.load(Ordering::SeqCst) {
            return Err(FlowError::TriggerNotFound);
        }
        Ok(SourceTriggersListedOutput {
            triggers: self.inventory.lock().unwrap().clone(),
        })
    }

    async fn fire_source_trigger(&self, input: FireSourceTriggerInput) -> Result<StartedOutput, FlowError> {
        self.unchecked_calls.lock().unwrap().push(input);
        Err(FlowError::TriggerNotFound)
    }
}

#[async_trait::async_trait]
impl FlowCheckedTriggerSourceService for StubFlows {
    async fn fire_checked_source_trigger(
        &self,
        input: FireCheckedSourceTriggerInput,
    ) -> Result<StartedOutput, FlowError> {
        let matches = self
            .current
            .lock()
            .unwrap()
            .get(&input.trigger_id)
            .is_some_and(|(kind, config)| {
                *kind == input.expected_adapter_kind && *config == input.expected_adapter_config
            })
            && !self.disabled.lock().unwrap().contains(&input.trigger_id);
        let trigger_id = input.trigger_id;
        self.checked_calls.lock().unwrap().push(input);
        let gate = self.fire_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            let _ = gate.await;
        }
        if !matches {
            return Err(FlowError::TriggerNotFound);
        }
        self.accepted_starts.lock().unwrap().push(trigger_id);
        Ok(StartedOutput {
            execution_id: FlowExecutionId(Uuid::new_v4()),
        })
    }
}

pub(super) async fn actor_for(
    dir: &TempDir,
    fetcher: Arc<MockFetcher>,
    flows: Arc<StubFlows>,
    clock: TestClock,
) -> Actor {
    let (_, receiver) = mpsc::channel(16);
    Actor::new(
        receiver,
        dir.path().to_path_buf(),
        fetcher,
        clock.clock(),
        ServiceReader::from_published_test_service(flows.clone()),
        ServiceReader::from_published_test_service(flows),
    )
    .await
    .unwrap()
}

pub(super) async fn request(actor: &mut Actor, payload: FeedsRequestPayload) -> Result<FeedsResponse, FeedsError> {
    let (reply_to, mut reply) = oneshot::channel();
    actor
        .handle_message(FeedsRequest { payload, reply_to })
        .await;
    loop {
        tokio::select! {
            result = &mut reply => return result.expect("actor dropped reply"),
            Some(result) = actor.fetch_rx.recv() => actor.handle_fetch_result(result).await,
            Some(result) = actor.enrich_rx.recv() => actor.handle_enrichment_result(result).await,
            Some(result) = actor.inventory_rx.recv() => actor.apply_inventory(result).await,
        }
    }
}

/// Settle all actor-owned workers and the results they produce. Release gates first.
pub(super) async fn pump(actor: &mut Actor) {
    loop {
        if let Ok(result) = actor.fetch_rx.try_recv() {
            actor.handle_fetch_result(result).await;
        } else if let Ok(result) = actor.enrich_rx.try_recv() {
            actor.handle_enrichment_result(result).await;
        } else if let Ok(result) = actor.inventory_rx.try_recv() {
            actor.apply_inventory(result).await;
        } else if actor.tasks.is_empty() {
            break;
        } else {
            tokio::select! {
                Some(result) = actor.fetch_rx.recv() => actor.handle_fetch_result(result).await,
                Some(result) = actor.enrich_rx.recv() => actor.handle_enrichment_result(result).await,
                Some(result) = actor.inventory_rx.recv() => actor.apply_inventory(result).await,
                Some(result) = actor.tasks.join_next() => result.expect("actor worker failed"),
            }
        }
    }
}

/// Drive the actor until a specific scripted fetch reaches its closed gate.
pub(super) async fn pump_until_gated(actor: &mut Actor, mut started: oneshot::Receiver<()>) {
    loop {
        tokio::select! {
            result = &mut started => { result.expect("gated fetch never started"); return; }
            Some(result) = actor.fetch_rx.recv() => actor.handle_fetch_result(result).await,
            Some(result) = actor.enrich_rx.recv() => actor.handle_enrichment_result(result).await,
            Some(result) = actor.inventory_rx.recv() => actor.apply_inventory(result).await,
            Some(result) = actor.tasks.join_next(), if !actor.tasks.is_empty() => result.expect("actor worker failed"),
        }
    }
}

pub(super) fn rss1_fixture() -> &'static [u8] {
    include_bytes!("../../fixtures/rss1_rdf.xml")
}
pub(super) fn rss2_fixture() -> &'static [u8] {
    include_bytes!("../../fixtures/rss2.xml")
}
pub(super) fn atom_fixture() -> &'static [u8] {
    include_bytes!("../../fixtures/atom.xml")
}
