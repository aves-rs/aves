use std::path::PathBuf;
use std::time::Duration;

use aves::flow::{FlowExecutionId, LifecycleCorrelation, NodeExecutionId};
use tokio::time::Instant;

use super::actor::{Actor, Deadline, DeadlineKind};
use super::messages::{DebateNodeTickResult, DebateResponse, DebateRoomStatus};
use super::storage;
use super::types::{DebateError, DebateNodeConfig, DebateRoomId};

impl Actor {
    /// Restore durable rooms without replaying in-flight requests or turns.
    pub(super) async fn resume_rooms(&mut self) {
        if let Err(error) = self.restore_rooms().await {
            tracing::warn!(%error, "Debate room recovery failed");
        }
    }

    async fn restore_rooms(&mut self) -> Result<(), DebateError> {
        let conn = self.database.connect()?;
        for room in storage::list_rooms(&conn).await? {
            if room.archived || room.outcome.is_some() || matches!(room.status, DebateRoomStatus::Ended) {
                continue;
            }
            let interrupted_holder = if let Some(mut mic) = storage::mic_load(&conn, room.id).await? {
                if let Some(holder) = mic.holder_id {
                    mic.granted_at = None;
                    mic.interrupted_grant = true;
                    storage::mic_set(&conn, &mic).await?;
                    Some(holder)
                } else {
                    None
                }
            } else {
                None
            };
            self.deadlines.retain(|deadline| {
                !matches!(deadline.kind,
                DeadlineKind::MicExpiry(id) | DeadlineKind::FlowTimeout(id) if id == room.id)
            });
            if room.flow_execution_id.is_some() && room.node_execution_id.is_some() {
                let now = Instant::now();
                if let Some(at) = now.checked_add(Duration::from_secs(room.config.flow_timeout_secs)) {
                    self.deadlines.push(Deadline {
                        at,
                        kind: DeadlineKind::FlowTimeout(room.id),
                    });
                } else {
                    tracing::warn!(room_id = ?room.id, "Debate Flow timeout exceeds clock range");
                }
            }
            if let Some(holder) = interrupted_holder
                && let Err(error) = self.nudge_participants(room.id, &[holder]).await
            {
                tracing::warn!(room_id = ?room.id, %error, "Debate recovery nudge failed");
            }
        }
        Ok(())
    }

    /// Find the durable room for a resumed Flow execution.
    pub(super) async fn reattach_flow_room(
        &self,
        flow_execution_id: FlowExecutionId,
        node_execution_id: NodeExecutionId,
    ) -> Result<Option<DebateRoomId>, DebateError> {
        let conn = self.database.connect()?;
        Ok(
            storage::find_room_by_flow(&conn, &flow_execution_id.to_string(), &node_execution_id.to_string())
                .await?
                .map(|room| room.id),
        )
    }
    pub(super) async fn handle_start_node(
        &mut self,
        correlation: LifecycleCorrelation,
        config: DebateNodeConfig,
        workspace: PathBuf,
    ) -> Result<DebateResponse, DebateError> {
        async {
            let flow = correlation.flow_execution_id;
            let node = correlation.node_execution_id;
            let room_id = match self.reattach_flow_room(flow, node).await? {
                Some(room) => room,
                None => {
                    let at = Instant::now()
                        .checked_add(Duration::from_secs(config.room.flow_timeout_secs))
                        .ok_or(DebateError::InvalidRoomSetup)?;
                    let room = self
                        .create_room_from_config(
                            config.question,
                            config.room,
                            config.participants,
                            Some((flow.to_string(), node.to_string())),
                            Some(workspace),
                        )
                        .await?;
                    self.deadlines.push(Deadline {
                        at,
                        kind: DeadlineKind::FlowTimeout(room),
                    });
                    room
                }
            };
            Ok(DebateResponse::NodeStarted { room_id })
        }
        .await
    }
    pub(super) async fn handle_tick_node(
        &mut self,
        correlation: LifecycleCorrelation,
    ) -> Result<DebateResponse, DebateError> {
        async {
            let room_id = self
                .reattach_flow_room(correlation.flow_execution_id, correlation.node_execution_id)
                .await?
                .ok_or(DebateError::UnknownRoom)?;
            let room = storage::load_room(&self.database.connect()?, room_id)
                .await?
                .ok_or(DebateError::UnknownRoom)?;
            let result = room
                .outcome
                .map(DebateNodeTickResult::Complete)
                .unwrap_or(DebateNodeTickResult::Running);
            Ok(DebateResponse::NodeTicked { result })
        }
        .await
    }
    pub(super) async fn handle_cancel_node(
        &mut self,
        node_execution_id: NodeExecutionId,
    ) -> Result<DebateResponse, DebateError> {
        async {
            let rooms = storage::list_rooms(&self.database.connect()?).await?;
            let node_id = node_execution_id.to_string();
            let room = rooms
                .into_iter()
                .find(|room| room.node_execution_id.as_deref() == Some(node_id.as_str()))
                .ok_or(DebateError::UnknownRoom)?;
            self.cancel_room(room.id).await?;
            Ok(DebateResponse::NodeCancelled)
        }
        .await
    }
}
