use std::collections::HashMap;

use aves::utils::uuid::SpectaUuid;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::limits::RECEIPT_SIZE_LIMIT_BYTES;

use super::channels::{CHANNEL_MESSAGE_BUFFER_SIZE, MessagingPlugin, MessagingSubscription, MessagingTask};
use super::messages::ListenerType;
use super::routine::{RoutineDesiredSet, RoutineFilterSnapshot, RoutineReceipt, project_routine_receipt};
use super::types::{MessagingSubscriptionError, NormalizedMessage};

const ROUTINE_INTAKE_CAPACITY: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct InflowIncarnation(Uuid);

impl InflowIncarnation {
    pub(super) fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

pub(super) struct RoutineIntake {
    pub(super) sender: mpsc::Sender<RoutineReceipt>,
    receiver: mpsc::Receiver<RoutineReceipt>,
}

impl Default for RoutineIntake {
    fn default() -> Self {
        let (sender, receiver) = mpsc::channel(ROUTINE_INTAKE_CAPACITY);
        Self { sender, receiver }
    }
}

impl RoutineIntake {
    pub(super) fn take(&mut self, count: usize) -> Vec<RoutineReceipt> {
        let mut receipts = Vec::new();
        while receipts.len() < count {
            match self.receiver.try_recv() {
                Ok(receipt) => receipts.push(receipt),
                Err(_) => break,
            }
        }
        receipts
    }
}

#[derive(Default)]
pub(super) struct RoutineState {
    pub(super) desired: RoutineDesiredSet,
    pub(super) live: HashMap<String, RoutineLiveRegistration>,
    pub(super) intake: RoutineIntake,
}

pub(super) struct RoutineLiveRegistration {
    pub(super) routine_id: String,
    pub(super) snapshot: RoutineFilterSnapshot,
    pub(super) snapshot_id: SpectaUuid,
    pub(super) incarnation: InflowIncarnation,
    pub(super) input: mpsc::Sender<NormalizedMessage>,
    pub(super) filter_task: MessagingTask,
    pub(super) receipt_task: JoinHandle<()>,
}

impl Drop for RoutineLiveRegistration {
    fn drop(&mut self) {
        self.filter_task.abort();
        self.receipt_task.abort();
    }
}

pub(super) fn spawn_routine_receipt_task(
    provider: ListenerType,
    routine_id: String,
    snapshot: RoutineFilterSnapshot,
    snapshot_id: SpectaUuid,
    mut output: mpsc::Receiver<NormalizedMessage>,
    intake: mpsc::Sender<RoutineReceipt>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(message) = output.recv().await {
            let Some(receipt) = project_routine_receipt(provider, &routine_id, snapshot_id, &snapshot, &message) else {
                continue;
            };
            match serde_json::to_vec(&receipt) {
                Ok(serialized) if serialized.len() as u64 <= RECEIPT_SIZE_LIMIT_BYTES => {}
                Ok(_) => {
                    tracing::warn!(%routine_id, "Routine receipt exceeds size limit");
                    continue;
                }
                Err(error) => {
                    tracing::warn!(%routine_id, %error, "Could not serialize routine receipt");
                    continue;
                }
            }
            if let Err(error) = intake.try_send(receipt) {
                tracing::warn!(%routine_id, %error, "Routine intake refused receipt");
            }
        }
    })
}

pub(super) async fn attach_routine_registration(
    state: &mut RoutineState,
    plugin: &mut dyn MessagingPlugin,
    provider: ListenerType,
    routine_id: String,
    snapshot: RoutineFilterSnapshot,
    snapshot_id: SpectaUuid,
    incarnation: InflowIncarnation,
) -> Result<(), MessagingSubscriptionError> {
    let (input, input_rx) = mpsc::channel(CHANNEL_MESSAGE_BUFFER_SIZE);
    let (output_tx, output_rx) = mpsc::channel(CHANNEL_MESSAGE_BUFFER_SIZE);
    let subscription = MessagingSubscription {
        subscribed_channels: snapshot.subscribed_channels.clone(),
        allowed_senders: snapshot.allowed_senders.clone(),
    };
    let filter_task = plugin
        .run_filters(subscription, input_rx, output_tx)
        .await?;
    let receipt_task = spawn_routine_receipt_task(
        provider,
        routine_id.clone(),
        snapshot.clone(),
        snapshot_id,
        output_rx,
        state.intake.sender.clone(),
    );
    state.live.insert(
        routine_id.clone(),
        RoutineLiveRegistration {
            routine_id,
            snapshot,
            snapshot_id,
            incarnation,
            input,
            filter_task,
            receipt_task,
        },
    );
    Ok(())
}

pub(super) async fn replace_routine_registration(
    state: &mut RoutineState,
    plugin: &mut dyn MessagingPlugin,
    provider: ListenerType,
    routine_id: String,
    snapshot: RoutineFilterSnapshot,
    snapshot_id: SpectaUuid,
    incarnation: InflowIncarnation,
) -> Result<(), MessagingSubscriptionError> {
    if state.live.get(&routine_id).is_some_and(|live| {
        live.snapshot == snapshot
            && live.snapshot_id == snapshot_id
            && live.incarnation == incarnation
            && !live.filter_task.is_finished()
            && !live.receipt_task.is_finished()
    }) {
        return Ok(());
    }
    remove_routine_registration(state, &routine_id);
    attach_routine_registration(state, plugin, provider, routine_id, snapshot, snapshot_id, incarnation).await
}

pub(super) fn remove_routine_registration(state: &mut RoutineState, routine_id: &str) {
    state.live.remove(routine_id);
}

pub(super) fn offer_routine_copy(
    state: &RoutineState,
    connection_id: SpectaUuid,
    incarnation: InflowIncarnation,
    message: &NormalizedMessage,
) {
    for live in state.live.values() {
        if live.snapshot.connection_id != connection_id || live.incarnation != incarnation {
            continue;
        }
        if let Err(error) = live.input.try_send(message.clone()) {
            tracing::warn!(routine_id = %live.routine_id, %connection_id, %error, "Routine input refused message");
        }
    }
}
