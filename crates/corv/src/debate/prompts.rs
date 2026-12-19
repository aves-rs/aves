use std::path::PathBuf;

use crate::discuss::{
    DiscussError, DiscussSessionId, DiscussTranscriptPage, LoadSessionInput, NewSessionInput, SendUserTurnInput,
    dispatch_load_session, send_new_session,
};

use super::actor::{Actor, OffLoopResult, PromptDelivery};
use super::storage::{load_participants, load_room};
use super::types::{DebateError, DebateParticipantId, DebateParticipantSession, DebateRoomId};

pub(super) struct PromptJob {
    session: DiscussSessionId,
    text: String,
}

impl Actor {
    /// Spawn independent chat workers for new participants without blocking the room.
    /// Application MCP is required because it supplies the Debate tools.
    pub(super) async fn spawn_participants(&mut self, room_id: DebateRoomId) -> Result<(), DebateError> {
        let conn = self.database.connect()?;
        for participant in load_participants(&conn, room_id).await? {
            let DebateParticipantSession::New { agent_key, setup } = participant.spawn_provenance else {
                continue;
            };
            if !self.spawning_sessions.insert(participant.id) {
                continue;
            }
            let context = self.discuss_context.clone();
            self.spawn_off_loop(async move {
                let result = async {
                    let jwt = context
                        .jwt()
                        .map_err(|_| infra("spawn", "authentication unavailable"))?;
                    let sender = context
                        .bus_sender()
                        .map_err(|_| infra("spawn", "bus unavailable"))?;
                    send_new_session(
                        jwt,
                        &sender,
                        NewSessionInput {
                            requires_mcp_isolation: false,
                            launch_config: None,
                            discuss_session_id: participant.session_id,
                            agent_key,
                            session_name: Some(participant.label),
                            setup: Some(setup),
                            session_cwd: participant.workspace_root.map(PathBuf::from),
                            application_mcp_enabled: Some(true),
                        },
                    )
                    .await
                    .map_err(|_| infra("spawn", "session creation failed"))?;
                    Ok(participant.session_id)
                }
                .await;
                OffLoopResult::SessionSpawn {
                    participant: participant.id,
                    result,
                }
            });
        }
        Ok(())
    }

    /// Queue private introductions and attempt delivery to idle sessions.
    pub(super) async fn send_opening_prompts(&mut self, room_id: DebateRoomId) -> Result<(), DebateError> {
        let conn = self.database.connect()?;
        let room = load_room(&conn, room_id)
            .await?
            .ok_or(DebateError::UnknownRoom)?;
        let participants = load_participants(&conn, room_id).await?;
        let members = participants
            .iter()
            .map(|p| format!("{} ({})", p.label, p.roles.join(", ")))
            .collect::<Vec<_>>()
            .join("; ");
        let quorum = serde_json::to_string(&room.config.agreement)?;
        for participant in participants {
            if !self.prompt_pending_ids.insert(participant.id) {
                continue;
            }
            self.prompt_jobs.insert(participant.id, PromptJob {
                session: participant.session_id,
                text: format!("This chat is private. Debate question: {}\nParticipants and roles: {}\nAgreement quorum: {}\nCall debate.listen to participate.", room.question, members, quorum),
            });
        }
        self.prompt_pending().await;
        Ok(())
    }

    /// Queue one idle nudge for each selected participant.
    pub(super) async fn nudge_participants(
        &mut self,
        room_id: DebateRoomId,
        ids: &[DebateParticipantId],
    ) -> Result<(), DebateError> {
        let conn = self.database.connect()?;
        let mut sessions = Vec::new();
        for participant in load_participants(&conn, room_id).await? {
            if ids.contains(&participant.id) && self.prompt_pending_ids.insert(participant.id) {
                self.prompt_jobs.entry(participant.id).or_insert_with(|| PromptJob {
                    session: participant.session_id,
                    text: "If you have something new to contribute, raise your hand; otherwise call debate.listen again.".into(),
                });
                sessions.push(participant.session_id);
            }
        }
        for session in sessions {
            self.on_idle(session).await;
        }
        Ok(())
    }

    /// Initiate checks for queued prompts; the actor owns each in-flight slot.
    pub(super) async fn prompt_pending(&mut self) {
        let sessions: Vec<_> = self
            .prompt_jobs
            .iter()
            .filter(|(id, _)| self.prompt_pending_ids.contains(*id) && !self.spawning_sessions.contains(*id))
            .map(|(_, job)| job.session)
            .collect();
        for session in sessions {
            self.on_idle(session).await;
        }
    }

    /// Retry only an explicitly scheduled pending prompt after its deadline.
    #[cfg(test)]
    pub(super) async fn on_deferred_prompt(&mut self, participant: DebateParticipantId) {
        if self.prompt_pending_ids.contains(&participant)
            && let Some(session) = self.prompt_jobs.get(&participant).map(|job| job.session)
        {
            self.on_idle(session).await;
        }
    }

    /// Cross-check the worker snapshot before sending after an idle boundary.
    pub(super) async fn on_idle(&mut self, session: DiscussSessionId) {
        let Some((&participant, _)) = self.prompt_jobs.iter().find(|(id, job)| {
            job.session == session && self.prompt_pending_ids.contains(*id) && !self.spawning_sessions.contains(*id)
        }) else {
            return;
        };
        if !self.in_flight_prompts.insert(participant) {
            self.prompt_idle_observed.insert(participant);
            return;
        }
        let context = self.discuss_context.clone();
        self.spawn_off_loop(async move {
            let result = dispatch_load_session(
                &context,
                LoadSessionInput {
                    discuss_session_id: session,
                    page: Some(DiscussTranscriptPage {
                        part_limit: 1,
                        before: None,
                    }),
                },
            )
            .await
            .map(|output| output.session.active_turn)
            .map_err(|_| infra("snapshot", "session snapshot unavailable"));
            OffLoopResult::ActivitySnapshot { session, result }
        });
    }

    /// Validation is a deterministic pre-send rejection and is deferred like busy,
    /// without inspecting its message; transport ambiguity is never retried.
    pub(super) async fn handle_off_loop_result(&mut self, result: OffLoopResult) {
        match result {
            OffLoopResult::SessionSpawn { participant, result } => {
                self.spawning_sessions.remove(&participant);
                match result {
                    Ok(session) => self.on_idle(session).await,
                    Err(error) => tracing::warn!(?participant, %error, "Debate participant session failed"),
                }
            }
            OffLoopResult::ActivitySnapshot { session, result } => {
                let Some((&participant, job)) = self
                    .prompt_jobs
                    .iter()
                    .find(|(_, job)| job.session == session)
                else {
                    return;
                };
                match result {
                    Ok(false) => {
                        let text = job.text.clone();
                        let streaming = self.discuss_streaming.clone();
                        self.spawn_off_loop(async move {
                            let result = match streaming
                                .send_user_turn(SendUserTurnInput {
                                    discuss_session_id: session,
                                    text,
                                    images: Vec::new(),
                                    audio: Vec::new(),
                                    resource_links: Vec::new(),
                                })
                                .await
                            {
                                Ok(_) => PromptDelivery::Delivered,
                                Err(
                                    DiscussError::Validation { .. }
                                    | DiscussError::SessionNotFound { .. }
                                    | DiscussError::ProviderNotRunning { .. }
                                    | DiscussError::ShuttingDown,
                                ) => PromptDelivery::Deferred,
                                Err(_) => PromptDelivery::Unknown,
                            };
                            OffLoopResult::PromptSend { participant, result }
                        });
                    }
                    Ok(true) => {
                        self.in_flight_prompts.remove(&participant);
                        if self.prompt_idle_observed.remove(&participant) {
                            self.on_idle(session).await;
                        }
                    }
                    Err(error) => {
                        self.in_flight_prompts.remove(&participant);
                        self.prompt_idle_observed.remove(&participant);
                        tracing::warn!(?participant, %error, "Debate session activity unavailable");
                    }
                }
            }
            OffLoopResult::PromptSend { participant, result } => {
                self.in_flight_prompts.remove(&participant);
                let idle_observed = self.prompt_idle_observed.remove(&participant);
                match result {
                    PromptDelivery::Delivered => {
                        self.prompt_pending_ids.remove(&participant);
                        self.prompt_jobs.remove(&participant);
                    }
                    PromptDelivery::Deferred => {
                        tracing::warn!(?participant, "Discuss rejected a Debate prompt; awaiting idle");
                        if idle_observed
                            && let Some(session) = self.prompt_jobs.get(&participant).map(|job| job.session)
                        {
                            self.on_idle(session).await;
                        }
                    }
                    PromptDelivery::Unknown => {
                        self.prompt_pending_ids.remove(&participant);
                        self.prompt_jobs.remove(&participant);
                        tracing::warn!(?participant, "Debate prompt delivery unknown; not retrying");
                    }
                }
            }
            OffLoopResult::FileRead { participant, result } => self.on_file_read(participant, result).await,
            OffLoopResult::SavedWorkspace { participant, workspace } => {
                if let Some(workspace) = workspace {
                    let result = async {
                        let conn = self.database.connect()?;
                        super::storage::set_participant_workspace_root(&conn, participant, &workspace.to_string_lossy())
                            .await
                    }
                    .await;
                    if let Err(error) = result {
                        tracing::warn!(%error, "Debate workspace update failed");
                    }
                }
            }
        }
    }
}

fn infra(kind: &str, message: &str) -> DebateError {
    DebateError::Infrastructure {
        kind: kind.into(),
        message: message.into(),
    }
}
