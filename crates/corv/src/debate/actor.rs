use std::collections::{HashMap, HashSet};
use std::future::{Future, pending};
use std::path::PathBuf;
use std::sync::Arc;

use aves::utils::buffers::DEFAULT_BUFFER_SIZE;
use aves::utils::database::open_database_at_path;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, sleep_until};
use turso::Database;

use crate::discuss::{DiscussSavedWorkspaceService, DiscussSessionId, DiscussStreamingService};

use super::messages::{DebateLedgerEntry, DebateRequest, DebateRequestPayload, DebateResponse};
use super::migration::DEBATE_MIGRATION_RUNNER;
use super::types::{
    DebateError, DebateParticipantId, DebateRefusal, DebateRoomChange, DebateRoomId, DebateStreamEvent,
};
use super::{contributions, prompts};

#[cfg(test)]
mod tests;

/// Inputs supplied by the embedding runtime.
pub struct DebateBootOptions {
    /// Directory containing discuss.db.
    pub config_dir: PathBuf,
    /// Bounded, best-effort live room stream.
    pub stream_tx: mpsc::Sender<DebateStreamEvent>,
}

/// Request with its caller resolved outside the actor's trust boundary.
pub(super) struct ResolvedRequest {
    pub(super) payload: DebateRequestPayload,
    pub(super) caller: Option<DebateParticipantId>,
    pub(super) reply_to: oneshot::Sender<Result<DebateResponse, DebateError>>,
}

/// Delivery classification for a private prompt.
pub(super) enum PromptDelivery {
    Delivered,
    Deferred,
    Unknown,
}

/// Completions from work that must not block the actor loop.
pub(super) enum OffLoopResult {
    FileRead {
        participant: DebateParticipantId,
        result: Result<String, DebateRefusal>,
    },
    SessionSpawn {
        participant: DebateParticipantId,
        result: Result<DiscussSessionId, DebateError>,
    },
    PromptSend {
        participant: DebateParticipantId,
        result: PromptDelivery,
    },
    ActivitySnapshot {
        session: DiscussSessionId,
        result: Result<bool, DebateError>,
    },
    SavedWorkspace {
        participant: DebateParticipantId,
        workspace: Option<PathBuf>,
    },
}

/// Deadlines share a single actor-owned timer driver.
#[derive(Clone, Copy)]
pub(super) enum DeadlineKind {
    MicExpiry(DebateRoomId),
    FlowTimeout(DebateRoomId),
    ListenWait(DebateParticipantId),
}

pub(super) struct Deadline {
    pub(super) at: Instant,
    pub(super) kind: DeadlineKind,
}

/// Serialized owner of room coordination and in-flight prompt slots.
pub(super) struct Actor {
    pub(super) database: Arc<Database>,
    receiver: mpsc::Receiver<ResolvedRequest>,
    inbound: mpsc::Receiver<DebateRequest>,
    idle: mpsc::Receiver<DiscussSessionId>,
    off_loop_tx: mpsc::Sender<OffLoopResult>,
    off_loop_rx: mpsc::Receiver<OffLoopResult>,
    pub(super) deadlines: Vec<Deadline>,
    pub(super) in_flight_prompts: HashSet<DebateParticipantId>,
    pub(super) prompt_pending_ids: HashSet<DebateParticipantId>,
    pub(super) prompt_idle_observed: HashSet<DebateParticipantId>,
    pub(super) prompt_jobs: HashMap<DebateParticipantId, prompts::PromptJob>,
    pub(super) spawning_sessions: HashSet<DebateParticipantId>,
    pub(super) discuss_context: aves::BusRpcContext,
    pub(super) discuss_streaming: Arc<dyn DiscussStreamingService>,
    pub(super) saved_workspace: Arc<dyn DiscussSavedWorkspaceService>,
    pub(super) listen_waiters: HashMap<DebateParticipantId, oneshot::Sender<Result<DebateResponse, DebateError>>>,
    pub(super) pending_contributions: HashMap<DebateParticipantId, contributions::PendingContribution>,
    stream_tx: mpsc::Sender<DebateStreamEvent>,
    sequences: HashMap<DebateRoomId, u64>,
}

impl Actor {
    pub(super) async fn new(
        receiver: mpsc::Receiver<ResolvedRequest>,
        inbound: mpsc::Receiver<DebateRequest>,
        idle: mpsc::Receiver<DiscussSessionId>,
        boot: DebateBootOptions,
        discuss_context: aves::BusRpcContext,
        discuss_streaming: Arc<dyn DiscussStreamingService>,
        saved_workspace: Arc<dyn DiscussSavedWorkspaceService>,
    ) -> Self {
        let database = open_database_at_path(&boot.config_dir.join("discuss.db"))
            .await
            .expect("could not open Debate database");
        DEBATE_MIGRATION_RUNNER
            .apply(&database)
            .await
            .expect("could not migrate Debate database");
        let (off_loop_tx, off_loop_rx) = mpsc::channel(DEFAULT_BUFFER_SIZE);
        Self {
            database: Arc::new(database),
            receiver,
            inbound,
            idle,
            off_loop_tx,
            off_loop_rx,
            deadlines: Vec::new(),
            in_flight_prompts: Default::default(),
            prompt_pending_ids: HashSet::new(),
            prompt_idle_observed: HashSet::new(),
            prompt_jobs: HashMap::new(),
            spawning_sessions: HashSet::new(),
            discuss_context,
            discuss_streaming,
            saved_workspace,
            listen_waiters: HashMap::new(),
            pending_contributions: HashMap::new(),
            stream_tx: boot.stream_tx,
            sequences: HashMap::new(),
        }
    }

    async fn handle_message(&mut self, request: ResolvedRequest) {
        let ResolvedRequest {
            payload,
            caller,
            reply_to: reply,
        } = request;
        use DebateRequestPayload::*;
        let result = match payload {
            Listen => {
                self.handle_listen(caller, reply).await;
                return;
            }
            Speak { content } => {
                self.handle_speak(caller, content, reply).await;
                return;
            }
            Propose {
                title,
                answer,
                argument,
            } => {
                self.handle_propose(caller, title, answer, argument, reply)
                    .await;
                return;
            }
            RaiseHand => self.handle_raise_hand(caller).await,
            LowerHand => self.handle_lower_hand(caller).await,
            Agree { proposal_id } => self.handle_agree(caller, proposal_id).await,
            Disagree { proposal_id } => self.handle_disagree(caller, proposal_id).await,
            GetProposal { proposal_id } => self.handle_get_proposal(caller, proposal_id).await,
            SetupRoom {
                question,
                config,
                participants,
            } => self.handle_setup_room(question, config, participants).await,
            GetRoom { room_id } => self.handle_get_room(room_id).await,
            ListRooms => self.handle_list_rooms().await,
            AddOperatorComment { room_id, content } => self.handle_operator_comment(room_id, content).await,
            CastUserVote {
                room_id,
                proposal_id,
                agree,
            } => {
                self.handle_cast_user_vote(room_id, proposal_id, agree)
                    .await
            }
            ReorderQueue { room_id, queue } => self.handle_reorder_queue(room_id, queue).await,
            GrantMic { room_id, member } => self.handle_grant_mic(room_id, member).await,
            SetMuted {
                room_id,
                participant_id,
                muted,
            } => self.handle_set_muted(room_id, participant_id, muted).await,
            PauseRoom { room_id } => self.handle_pause(room_id).await,
            ResumeRoom { room_id } => self.handle_resume(room_id).await,
            EndRoom { room_id, reason } => self.handle_end_room(room_id, reason).await,
            ArchiveRoom { room_id } => self.handle_archive_room(room_id).await,
            DeleteRoom { room_id } => self.handle_delete_room(room_id).await,
            StartNode {
                correlation,
                config,
                workspace,
            } => self.handle_start_node(correlation, config, workspace).await,
            TickNode { correlation } => self.handle_tick_node(correlation).await,
            CancelNode { node_execution_id } => self.handle_cancel_node(node_execution_id).await,
        };
        let _ = reply.send(result);
    }

    pub(super) fn emit_room_changed(&mut self, room_id: DebateRoomId, change: DebateRoomChange) {
        self.emit_room_event(room_id, |sequence| DebateStreamEvent::RoomChanged {
            room_id,
            sequence,
            change,
        });
    }

    /// Publish a committed entry on the same sequence as other room changes.
    pub(super) fn emit_ledger_entry(&mut self, room_id: DebateRoomId, entry: DebateLedgerEntry) {
        self.emit_room_event(room_id, |sequence| DebateStreamEvent::LedgerEntryAppended {
            room_id,
            sequence,
            entry,
        });
    }

    fn emit_room_event(&mut self, room_id: DebateRoomId, event: impl FnOnce(u64) -> DebateStreamEvent) {
        let sequence = self.sequences.entry(room_id).or_default();
        let Some(next) = sequence.checked_add(1) else {
            tracing::error!("Debate room event sequence exhausted");
            return;
        };
        *sequence = next;
        if let Err(error) = self.stream_tx.try_send(event(next)) {
            match error {
                mpsc::error::TrySendError::Full(_) => tracing::warn!("Debate room event dropped: stream full"),
                mpsc::error::TrySendError::Closed(_) => tracing::warn!("Debate room event dropped: stream closed"),
            }
        }
    }

    pub(super) fn spawn_off_loop(&self, work: impl Future<Output = OffLoopResult> + Send + 'static) {
        let sender = self.off_loop_tx.clone();
        tokio::spawn(async move {
            let result = work.await;
            if sender.send(result).await.is_err() {
                tracing::debug!("Debate actor stopped before off-loop completion");
            }
        });
    }
}

pub(super) async fn run_actor(mut actor: Actor) {
    actor.resume_rooms().await;
    let (mut public_open, mut inbound_open, mut idle_open) = (true, true, true);
    while public_open || inbound_open {
        let next = actor.deadlines.iter().map(|deadline| deadline.at).min();
        tokio::select! {
            request = actor.receiver.recv(), if public_open => match request {
                Some(request) => actor.handle_message(request).await,
                None => public_open = false,
            },
            request = actor.inbound.recv(), if inbound_open => match request {
                Some(DebateRequest { payload, reply_to }) => {
                    actor.handle_message(ResolvedRequest { payload, caller: None, reply_to }).await
                }
                None => inbound_open = false,
            },
            session = actor.idle.recv(), if idle_open => match session {
                Some(session) => actor.on_idle(session).await,
                None => idle_open = false,
            },
            Some(result) = actor.off_loop_rx.recv() => actor.handle_off_loop_result(result).await,
            _ = async { match next { Some(at) => sleep_until(at).await, None => pending().await } } => {
                let now = Instant::now();
                while let Some(index) = actor.deadlines.iter().position(|deadline| deadline.at <= now) {
                    let deadline = actor.deadlines.swap_remove(index);
                    actor.handle_expiry(deadline.kind).await;
                }
            }
        }
    }
}
