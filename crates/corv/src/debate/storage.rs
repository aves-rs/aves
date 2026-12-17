//! Room persistence. Callers combine related writes in one transaction.

use serde::de::DeserializeOwned;
use turso::{Connection, Row};

use super::messages::DebateRoomStatus;
use super::types::{
    DebateError, DebateMember, DebateOutcome, DebateParticipantId, DebateParticipantSession, DebateProposalId,
    DebateRoomConfig, DebateRoomId,
};
use crate::discuss::DiscussSessionId;

const ROOMS_INSERT: &str = include_str!("queries/debate_rooms_insert.sql");
const ROOMS_LOAD: &str = include_str!("queries/debate_rooms_load.sql");
const ROOMS_LIST: &str = include_str!("queries/debate_rooms_list.sql");
const ROOMS_STATUS: &str = include_str!("queries/debate_rooms_update_status.sql");
const ROOMS_OUTCOME: &str = include_str!("queries/debate_rooms_outcome.sql");
const ROOMS_ARCHIVE: &str = include_str!("queries/debate_rooms_archive.sql");
const ROOMS_DELETE: &str = include_str!("queries/debate_rooms_delete.sql");
const ROOMS_FIND_FLOW: &str = include_str!("queries/debate_rooms_find_flow.sql");
const PARTICIPANTS_INSERT: &str = include_str!("queries/debate_participants_insert.sql");
const PARTICIPANTS_LOAD: &str = include_str!("queries/debate_participants_load_room.sql");
const PARTICIPANTS_OVERLAP: &str = include_str!("queries/debate_participants_overlap_check.sql");
const PARTICIPANTS_MUTED: &str = include_str!("queries/debate_participants_set_muted.sql");
const PARTICIPANTS_WORKSPACE: &str = include_str!("queries/debate_participants_set_workspace.sql");
const PARTICIPANTS_SESSION: &str = include_str!("queries/debate_participants_find_session.sql");
const LEDGER_APPEND: &str = include_str!("queries/debate_ledger_append.sql");
const LEDGER_READ: &str = include_str!("queries/debate_ledger_read_range.sql");
const CURSORS_READ: &str = include_str!("queries/debate_cursors_read.sql");
const CURSORS_ADVANCE: &str = include_str!("queries/debate_cursors_advance.sql");
const QUEUE_PUSH: &str = include_str!("queries/debate_queue_push.sql");
const QUEUE_REMOVE: &str = include_str!("queries/debate_queue_remove.sql");
const QUEUE_LIST: &str = include_str!("queries/debate_queue_list.sql");
const QUEUE_REORDER: &str = include_str!("queries/debate_queue_reorder.sql");
const MIC_LOAD: &str = include_str!("queries/debate_mic_load.sql");
const MIC_SET: &str = include_str!("queries/debate_mic_set.sql");
const PARTICIPANT_ROOM: &str = include_str!("queries/debate_participant_room.sql");
const CURRENT_AGREEMENT: &str = include_str!("queries/debate_current_agreement.sql");

#[derive(Clone, Debug)]
pub(super) struct RoomRow {
    pub id: DebateRoomId,
    pub question: String,
    pub config: DebateRoomConfig,
    pub status: DebateRoomStatus,
    pub outcome: Option<DebateOutcome>,
    pub flow_execution_id: Option<String>,
    pub node_execution_id: Option<String>,
    pub archived: bool,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Clone, Debug)]
pub(super) struct ParticipantRow {
    pub id: DebateParticipantId,
    pub room_id: DebateRoomId,
    pub session_id: DiscussSessionId,
    pub label: String,
    pub roles: Vec<String>,
    pub muted: bool,
    pub spawn_provenance: DebateParticipantSession,
    pub workspace_root: Option<String>,
}

#[derive(Clone, Debug)]
pub(super) struct LedgerEntry {
    pub room_id: DebateRoomId,
    pub sequence: i64,
    pub kind: LedgerKind,
    pub author_id: Option<DebateParticipantId>,
    pub proposal_id: Option<DebateProposalId>,
    pub markdown: String,
    pub created_at: i64,
}

#[derive(Clone, Debug)]
pub(super) struct QueueEntry {
    pub participant_id: DebateParticipantId,
}

#[derive(Clone, Debug)]
pub(super) struct MicRow {
    pub room_id: DebateRoomId,
    pub holder_id: Option<DebateParticipantId>,
    pub granted_at: Option<i64>,
    pub window_seconds: i64,
    pub interrupted_grant: bool,
}

/// Persisted ledger categories, independent of the public ledger projection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LedgerKind {
    Speak,
    OperatorComment,
    System,
    Proposal,
}

impl LedgerKind {
    fn as_db_text(self) -> &'static str {
        match self {
            Self::Speak => "speak",
            Self::OperatorComment => "operator_comment",
            Self::System => "system",
            Self::Proposal => "proposal",
        }
    }

    fn from_db_text(value: &str) -> Result<Self, DebateError> {
        match value {
            "speak" => Ok(Self::Speak),
            "operator_comment" => Ok(Self::OperatorComment),
            "system" => Ok(Self::System),
            "proposal" => Ok(Self::Proposal),
            _ => Err(invalid_db_value()),
        }
    }
}

fn status_to_db(status: &DebateRoomStatus) -> &'static str {
    match status {
        DebateRoomStatus::Active => "active",
        DebateRoomStatus::Paused => "paused",
        DebateRoomStatus::Ended => "terminal",
    }
}

fn status_from_db(value: &str) -> Result<DebateRoomStatus, DebateError> {
    match value {
        "active" => Ok(DebateRoomStatus::Active),
        "paused" => Ok(DebateRoomStatus::Paused),
        "terminal" => Ok(DebateRoomStatus::Ended),
        _ => Err(invalid_db_value()),
    }
}

fn invalid_db_value() -> DebateError {
    DebateError::Persistence {
        code: "invalid_db_value".to_owned(),
        message: "Invalid persisted debate value".to_owned(),
    }
}

fn decode_id<T: DeserializeOwned>(value: String) -> Result<T, DebateError> {
    Ok(serde_json::from_value(serde_json::Value::String(value))?)
}

fn decode_optional_id<T: DeserializeOwned>(value: Option<String>) -> Result<Option<T>, DebateError> {
    value.map(decode_id).transpose()
}

fn room_id(id: DebateRoomId) -> String {
    id.0.0.to_string()
}
fn participant_id(id: DebateParticipantId) -> String {
    id.0.0.to_string()
}

fn decode_room(row: &Row) -> Result<RoomRow, DebateError> {
    let outcome: Option<String> = row.get(4)?;
    Ok(RoomRow {
        id: decode_id(row.get(0)?)?,
        question: row.get(1)?,
        config: serde_json::from_str(&row.get::<String>(2)?)?,
        status: status_from_db(&row.get::<String>(3)?)?,
        outcome: outcome
            .map(|value| serde_json::from_str(&value))
            .transpose()?,
        flow_execution_id: row.get(5)?,
        node_execution_id: row.get(6)?,
        archived: row.get::<i64>(7)? != 0,
        created_at: row.get(8)?,
        updated_at: row.get(9)?,
    })
}

// Rooms and participants
pub(super) async fn create_room(conn: &Connection, room: &RoomRow) -> Result<(), DebateError> {
    conn.execute(
        ROOMS_INSERT,
        (
            room_id(room.id),
            room.question.clone(),
            serde_json::to_string(&room.config)?,
            status_to_db(&room.status).to_owned(),
            i64::from(!matches!(room.status, DebateRoomStatus::Ended)),
            room.outcome
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?,
            room.flow_execution_id.clone(),
            room.node_execution_id.clone(),
            i64::from(room.archived),
            room.created_at,
            room.updated_at,
        ),
    )
    .await?;
    Ok(())
}

pub(super) async fn load_room(conn: &Connection, id: DebateRoomId) -> Result<Option<RoomRow>, DebateError> {
    let mut rows = conn.query(ROOMS_LOAD, (room_id(id),)).await?;
    rows.next().await?.as_ref().map(decode_room).transpose()
}

pub(super) async fn list_rooms(conn: &Connection) -> Result<Vec<RoomRow>, DebateError> {
    let mut rows = conn.query(ROOMS_LIST, ()).await?;
    let mut result = Vec::new();
    while let Some(row) = rows.next().await? {
        result.push(decode_room(&row)?);
    }
    Ok(result)
}

pub(super) async fn set_room_status(
    conn: &Connection,
    id: DebateRoomId,
    status: &DebateRoomStatus,
    now: i64,
) -> Result<(), DebateError> {
    if conn
        .execute(ROOMS_STATUS, (room_id(id), status_to_db(status).to_owned(), now))
        .await?
        == 0
    {
        return Err(if load_room(conn, id).await?.is_some() {
            DebateError::RoomTerminal
        } else {
            DebateError::UnknownRoom
        });
    }
    Ok(())
}

pub(super) async fn set_outcome(
    conn: &Connection,
    id: DebateRoomId,
    outcome: &DebateOutcome,
    now: i64,
) -> Result<(), DebateError> {
    if conn
        .execute(ROOMS_OUTCOME, (room_id(id), serde_json::to_string(outcome)?, now))
        .await?
        == 0
    {
        return Err(if load_room(conn, id).await?.is_some() {
            DebateError::RoomTerminal
        } else {
            DebateError::UnknownRoom
        });
    }
    Ok(())
}

pub(super) async fn add_participant(conn: &Connection, participant: &ParticipantRow) -> Result<(), DebateError> {
    let session = participant.session_id.0.0.to_string();
    let mut existing = conn.query(PARTICIPANTS_OVERLAP, (session.clone(),)).await?;
    if existing.next().await?.is_some() {
        return Err(DebateError::SessionAlreadyActive);
    }
    drop(existing);
    let result = conn
        .execute(
            PARTICIPANTS_INSERT,
            (
                participant_id(participant.id),
                room_id(participant.room_id),
                session.clone(),
                participant.label.clone(),
                serde_json::to_string(&participant.roles)?,
                i64::from(participant.muted),
                serde_json::to_string(&participant.spawn_provenance)?,
                participant.workspace_root.clone(),
            ),
        )
        .await;
    match result {
        Ok(0) => Err(if load_room(conn, participant.room_id).await?.is_some() {
            DebateError::RoomTerminal
        } else {
            DebateError::UnknownRoom
        }),
        Ok(_) => Ok(()),
        Err(error @ turso::Error::Constraint(_)) => {
            let mut rows = conn.query(PARTICIPANTS_OVERLAP, (session,)).await?;
            if rows.next().await?.is_some() {
                Err(DebateError::SessionAlreadyActive)
            } else {
                Err(error.into())
            }
        }
        Err(error) => Err(error.into()),
    }
}

pub(super) async fn load_participants(conn: &Connection, id: DebateRoomId) -> Result<Vec<ParticipantRow>, DebateError> {
    let mut rows = conn.query(PARTICIPANTS_LOAD, (room_id(id),)).await?;
    let mut result = Vec::new();
    while let Some(row) = rows.next().await? {
        let provenance: String = row.get(6)?;
        result.push(ParticipantRow {
            id: decode_id(row.get(0)?)?,
            room_id: decode_id(row.get(1)?)?,
            session_id: decode_id(row.get(2)?)?,
            label: row.get(3)?,
            roles: serde_json::from_str(&row.get::<String>(4)?)?,
            muted: row.get::<i64>(5)? != 0,
            spawn_provenance: serde_json::from_str(&provenance)?,
            workspace_root: row.get(7)?,
        });
    }
    Ok(result)
}

pub(super) async fn set_muted(
    conn: &Connection,
    room: DebateRoomId,
    participant: DebateParticipantId,
    muted: bool,
) -> Result<(), DebateError> {
    conn.execute(
        PARTICIPANTS_MUTED,
        (room_id(room), participant_id(participant), i64::from(muted)),
    )
    .await?;
    Ok(())
}

pub(super) async fn set_participant_workspace_root(
    conn: &Connection,
    participant: DebateParticipantId,
    root: &str,
) -> Result<(), DebateError> {
    conn.execute(PARTICIPANTS_WORKSPACE, (participant_id(participant), root.to_owned()))
        .await?;
    Ok(())
}

pub(super) async fn participant_for_session(
    conn: &Connection,
    session: DiscussSessionId,
) -> Result<Option<DebateParticipantId>, DebateError> {
    let mut rows = conn
        .query(PARTICIPANTS_SESSION, (session.to_string(),))
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(decode_id(row.get(0)?)?)),
        None => Ok(None),
    }
}

pub(super) async fn participant_room(
    conn: &Connection,
    participant: DebateParticipantId,
) -> Result<Option<DebateRoomId>, DebateError> {
    let mut rows = conn
        .query(PARTICIPANT_ROOM, (participant_id(participant),))
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(decode_id(row.get(0)?)?)),
        None => Ok(None),
    }
}

pub(super) async fn current_agreement(
    conn: &Connection,
    room: DebateRoomId,
    participant: DebateParticipantId,
) -> Result<Option<DebateProposalId>, DebateError> {
    let mut rows = conn
        .query(CURRENT_AGREEMENT, (room_id(room), participant_id(participant)))
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(decode_id(row.get(0)?)?)),
        None => Ok(None),
    }
}

// Ledger and delivery cursor
pub(super) async fn append_ledger(conn: &Connection, entry: &LedgerEntry) -> Result<i64, DebateError> {
    if load_room(conn, entry.room_id).await?.is_none() {
        return Err(DebateError::UnknownRoom);
    }
    let query = conn
        .query(
            LEDGER_APPEND,
            (
                room_id(entry.room_id),
                entry.kind.as_db_text().to_owned(),
                entry.author_id.map(participant_id),
                entry.markdown.clone(),
                entry.created_at,
                entry.proposal_id.map(proposal_id),
            ),
        )
        .await;
    let mut rows = match query {
        Ok(rows) => rows,
        Err(error @ turso::Error::Constraint(_)) => {
            if load_room(conn, entry.room_id).await?.is_none() {
                return Err(DebateError::UnknownRoom);
            }
            return Err(error.into());
        }
        Err(error) => return Err(error.into()),
    };
    let Some(row) = rows.next().await? else {
        return Err(DebateError::UnknownRoom);
    };
    Ok(row.get(0)?)
}

pub(super) async fn read_ledger_since(
    conn: &Connection,
    room: DebateRoomId,
    sequence: i64,
) -> Result<Vec<LedgerEntry>, DebateError> {
    let mut rows = conn.query(LEDGER_READ, (room_id(room), sequence)).await?;
    let mut result = Vec::new();
    while let Some(row) = rows.next().await? {
        result.push(LedgerEntry {
            room_id: decode_id(row.get(0)?)?,
            sequence: row.get(1)?,
            kind: LedgerKind::from_db_text(&row.get::<String>(2)?)?,
            author_id: decode_optional_id(row.get(3)?)?,
            proposal_id: decode_optional_id(row.get(6)?)?,
            markdown: row.get(4)?,
            created_at: row.get(5)?,
        });
    }
    Ok(result)
}

pub(super) async fn read_cursor(
    conn: &Connection,
    room: DebateRoomId,
    participant: DebateParticipantId,
) -> Result<Option<i64>, DebateError> {
    let mut rows = conn
        .query(CURSORS_READ, (room_id(room), participant_id(participant)))
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(row.get(0)?)),
        None => Ok(None),
    }
}

pub(super) async fn advance_cursor(
    conn: &Connection,
    room: DebateRoomId,
    participant: DebateParticipantId,
    sequence: i64,
) -> Result<(), DebateError> {
    if let Err(error) = conn
        .execute(CURSORS_ADVANCE, (room_id(room), participant_id(participant), sequence))
        .await
    {
        let error = DebateError::from(error);
        tracing::warn!(error = %error, "debate cursor advance failed");
        return Err(error);
    }
    Ok(())
}

/// Commit a terminal outcome and its ledger entry together.
pub(super) async fn set_outcome_with_ledger(
    conn: &mut Connection,
    room: DebateRoomId,
    outcome: &DebateOutcome,
    now: i64,
    entry: &LedgerEntry,
) -> Result<i64, DebateError> {
    if entry.room_id != room {
        return Err(DebateError::UnknownRoom);
    }
    let tx = conn.transaction().await?;
    set_outcome(&tx, room, outcome, now).await?;
    let sequence = append_ledger(&tx, entry).await?;
    tx.commit().await?;
    Ok(sequence)
}

// Queue, mic, Flow correlation and lifecycle
pub(super) async fn queue_push(
    conn: &Connection,
    room: DebateRoomId,
    participant: DebateParticipantId,
    now: i64,
) -> Result<(), DebateError> {
    conn.execute(QUEUE_PUSH, (room_id(room), participant_id(participant), now))
        .await?;
    Ok(())
}
pub(super) async fn queue_remove(
    conn: &Connection,
    room: DebateRoomId,
    participant: DebateParticipantId,
) -> Result<(), DebateError> {
    conn.execute(QUEUE_REMOVE, (room_id(room), participant_id(participant)))
        .await?;
    Ok(())
}
pub(super) async fn queue_list(conn: &Connection, room: DebateRoomId) -> Result<Vec<QueueEntry>, DebateError> {
    let mut rows = conn.query(QUEUE_LIST, (room_id(room),)).await?;
    let mut result = Vec::new();
    while let Some(row) = rows.next().await? {
        result.push(QueueEntry {
            participant_id: decode_id(row.get(0)?)?,
        });
    }
    Ok(result)
}
pub(super) async fn queue_reorder(
    conn: &mut Connection,
    room: DebateRoomId,
    participants: &[DebateParticipantId],
) -> Result<(), DebateError> {
    let tx = conn.transaction().await?;
    let current = queue_list(&tx, room).await?;
    if current.len() != participants.len()
        || participants.iter().any(|id| {
            current
                .iter()
                .filter(|entry| entry.participant_id == *id)
                .count()
                != 1
        })
        || current.iter().any(|entry| {
            participants
                .iter()
                .filter(|id| **id == entry.participant_id)
                .count()
                != 1
        })
    {
        return Err(DebateError::InvalidQueueOrder);
    }
    for (index, id) in participants.iter().enumerate() {
        tx.execute(QUEUE_REORDER, (room_id(room), participant_id(*id), -(index as i64) - 1))
            .await?;
    }
    for (index, id) in participants.iter().enumerate() {
        tx.execute(QUEUE_REORDER, (room_id(room), participant_id(*id), index as i64 + 1))
            .await?;
    }
    tx.commit().await?;
    Ok(())
}
pub(super) async fn mic_load(conn: &Connection, room: DebateRoomId) -> Result<Option<MicRow>, DebateError> {
    let mut rows = conn.query(MIC_LOAD, (room_id(room),)).await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    Ok(Some(MicRow {
        room_id: decode_id(row.get(0)?)?,
        holder_id: decode_optional_id(row.get(1)?)?,
        granted_at: row.get(2)?,
        window_seconds: row.get(3)?,
        interrupted_grant: row.get::<i64>(4)? != 0,
    }))
}
pub(super) async fn mic_set(conn: &Connection, mic: &MicRow) -> Result<(), DebateError> {
    conn.execute(
        MIC_SET,
        (
            room_id(mic.room_id),
            mic.holder_id.map(participant_id),
            mic.granted_at,
            mic.window_seconds,
            i64::from(mic.interrupted_grant),
        ),
    )
    .await?;
    Ok(())
}
pub(super) async fn find_room_by_flow(
    conn: &Connection,
    flow: &str,
    node: &str,
) -> Result<Option<RoomRow>, DebateError> {
    let mut rows = conn
        .query(ROOMS_FIND_FLOW, (flow.to_owned(), node.to_owned()))
        .await?;
    rows.next().await?.as_ref().map(decode_room).transpose()
}
pub(super) async fn archive_room(conn: &Connection, room: DebateRoomId, now: i64) -> Result<(), DebateError> {
    if conn.execute(ROOMS_ARCHIVE, (room_id(room), now)).await? == 0 {
        return terminal_error(conn, room).await;
    }
    Ok(())
}
pub(super) async fn delete_room(conn: &Connection, room: DebateRoomId) -> Result<(), DebateError> {
    if conn.execute(ROOMS_DELETE, (room_id(room),)).await? == 0 {
        return terminal_error(conn, room).await;
    }
    Ok(())
}
async fn terminal_error(conn: &Connection, room: DebateRoomId) -> Result<(), DebateError> {
    Err(if load_room(conn, room).await?.is_some() {
        DebateError::RoomStillActive
    } else {
        DebateError::UnknownRoom
    })
}

// Proposals, agreements and votes
const PROPOSALS_INSERT: &str = include_str!("queries/debate_proposals_insert.sql");
const PROPOSALS_LOAD: &str = include_str!("queries/debate_proposals_load.sql");
const PROPOSALS_SET_LIVE: &str = include_str!("queries/debate_proposals_set_inactive.sql");
const AGREEMENTS_MOVE: &str = include_str!("queries/debate_agreements_move.sql");
const AGREEMENTS_DELETE: &str = include_str!("queries/debate_agreements_delete.sql");
const VOTES_UPSERT: &str = include_str!("queries/debate_votes_upsert.sql");
const VOTES_DELETE: &str = include_str!("queries/debate_votes_delete.sql");
const VOTES_LOAD: &str = include_str!("queries/debate_votes_load.sql");
const ROOMS_OUTCOME_COMMIT: &str = include_str!("queries/debate_rooms_outcome_commit.sql");

#[derive(Clone, Debug)]
pub(super) struct ProposalRow {
    pub id: DebateProposalId,
    pub room_id: DebateRoomId,
    pub author_id: DebateParticipantId,
    pub title: String,
    pub answer: String,
    pub supporting_markdown: String,
    pub live: bool,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Vote {
    Agree,
    Disagree,
}

#[derive(Default)]
pub(super) struct VoterLists {
    pub agree: Vec<DebateMember>,
    pub disagree: Vec<DebateMember>,
    pub undecided: Vec<DebateMember>,
}

fn proposal_id(id: DebateProposalId) -> String {
    id.0.0.to_string()
}

fn voter_parts(voter: &DebateMember) -> (&'static str, Option<String>) {
    match voter {
        DebateMember::User => ("user", None),
        DebateMember::Participant(id) => ("participant", Some(participant_id(*id))),
    }
}

fn decode_voter(kind: String, id: Option<String>) -> Result<DebateMember, DebateError> {
    match (kind.as_str(), id) {
        ("user", None) => Ok(DebateMember::User),
        ("participant", Some(id)) => Ok(DebateMember::Participant(decode_id(id)?)),
        _ => Err(invalid_db_value()),
    }
}

fn decode_proposal(row: &Row) -> Result<ProposalRow, DebateError> {
    Ok(ProposalRow {
        id: decode_id(row.get(0)?)?,
        room_id: decode_id(row.get(1)?)?,
        author_id: decode_id(row.get(2)?)?,
        title: row.get(3)?,
        answer: row.get(4)?,
        supporting_markdown: row.get(5)?,
        live: row.get::<i64>(6)? != 0,
        created_at: row.get(7)?,
        updated_at: row.get(8)?,
    })
}

pub(super) async fn insert_proposal(conn: &Connection, proposal: &ProposalRow) -> Result<(), DebateError> {
    conn.execute(
        PROPOSALS_INSERT,
        (
            room_id(proposal.room_id),
            proposal_id(proposal.id),
            participant_id(proposal.author_id),
            proposal.title.clone(),
            proposal.answer.clone(),
            proposal.supporting_markdown.clone(),
            i64::from(proposal.live),
            proposal.created_at,
            proposal.updated_at,
        ),
    )
    .await?;
    Ok(())
}

pub(super) async fn proposals(conn: &Connection, room: DebateRoomId) -> Result<Vec<ProposalRow>, DebateError> {
    let mut rows = conn.query(PROPOSALS_LOAD, (room_id(room),)).await?;
    let mut result = Vec::new();
    while let Some(row) = rows.next().await? {
        result.push(decode_proposal(&row)?);
    }
    Ok(result)
}

pub(super) async fn find_live_by_answer(
    conn: &Connection,
    room: DebateRoomId,
    answer: &str,
) -> Result<Option<ProposalRow>, DebateError> {
    Ok(proposals(conn, room)
        .await?
        .into_iter()
        .find(|p| p.live && p.answer == answer))
}

pub(super) async fn read_proposal(
    conn: &Connection,
    room: DebateRoomId,
    id: DebateProposalId,
) -> Result<Option<ProposalRow>, DebateError> {
    Ok(proposals(conn, room)
        .await?
        .into_iter()
        .find(|p| p.id == id))
}

pub(super) async fn set_proposal_live(
    conn: &Connection,
    room: DebateRoomId,
    id: DebateProposalId,
    live: bool,
    now: i64,
) -> Result<(), DebateError> {
    if conn
        .execute(
            PROPOSALS_SET_LIVE,
            (room_id(room), proposal_id(id), i64::from(live), now),
        )
        .await?
        == 0
    {
        return Err(invalid_db_value());
    }
    Ok(())
}

pub(super) async fn voter_lists(
    conn: &Connection,
    room: DebateRoomId,
    id: DebateProposalId,
    members: &[DebateMember],
) -> Result<VoterLists, DebateError> {
    let mut result = VoterLists::default();
    let mut rows = conn
        .query(VOTES_LOAD, (room_id(room), proposal_id(id)))
        .await?;
    while let Some(row) = rows.next().await? {
        let member = decode_voter(row.get(0)?, row.get(1)?)?;
        match row.get::<String>(2)?.as_str() {
            "agree" => result.agree.push(member),
            "disagree" => result.disagree.push(member),
            _ => return Err(invalid_db_value()),
        }
    }
    result.undecided = members
        .iter()
        .filter(|member| !result.agree.contains(member) && !result.disagree.contains(member))
        .cloned()
        .collect();
    Ok(result)
}

/// Replace a member's position and, for agreement, their room-wide agreement.
pub(super) async fn set_vote(
    conn: &mut Connection,
    room: DebateRoomId,
    id: DebateProposalId,
    voter: &DebateMember,
    vote: Vote,
    now: i64,
) -> Result<(), DebateError> {
    let tx = conn.transaction().await?;
    let (kind, voter_id) = voter_parts(voter);
    let kind = kind.to_owned();
    let agreeing = vote == Vote::Agree;
    let agreement_target = if agreeing { None } else { Some(proposal_id(id)) };
    tx.execute(
        AGREEMENTS_DELETE,
        (room_id(room), kind.clone(), voter_id.clone(), agreement_target),
    )
    .await?;
    tx.execute(
        VOTES_DELETE,
        (
            room_id(room),
            kind.clone(),
            voter_id.clone(),
            proposal_id(id),
            i64::from(agreeing),
        ),
    )
    .await?;
    if agreeing {
        tx.execute(
            AGREEMENTS_MOVE,
            (room_id(room), kind.clone(), voter_id.clone(), proposal_id(id)),
        )
        .await?;
    }
    let value = if agreeing { "agree" } else { "disagree" };
    tx.execute(
        VOTES_UPSERT,
        (room_id(room), proposal_id(id), kind, voter_id, value.to_owned(), now),
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

pub(super) async fn move_agreement(
    conn: &mut Connection,
    room: DebateRoomId,
    id: DebateProposalId,
    voter: &DebateMember,
    now: i64,
) -> Result<(), DebateError> {
    set_vote(conn, room, id, voter, Vote::Agree, now).await
}

/// Commit the consensus, accepted proposal state and system ledger entry atomically.
pub(super) async fn terminalize_consensus(
    conn: &mut Connection,
    room: DebateRoomId,
    id: DebateProposalId,
    outcome: &DebateOutcome,
    now: i64,
    entry: &LedgerEntry,
) -> Result<i64, DebateError> {
    if entry.room_id != room
        || !matches!(entry.kind, LedgerKind::System)
        || !matches!(outcome, DebateOutcome::Consensus { proposal_id, .. } if *proposal_id == id)
    {
        return Err(invalid_db_value());
    }
    let tx = conn.transaction().await?;
    set_proposal_live(&tx, room, id, false, now).await?;
    if tx
        .execute(
            ROOMS_OUTCOME_COMMIT,
            (room_id(room), serde_json::to_string(outcome)?, now),
        )
        .await?
        == 0
    {
        return Err(if load_room(&tx, room).await?.is_some() {
            DebateError::RoomTerminal
        } else {
            DebateError::UnknownRoom
        });
    }
    let sequence = append_ledger(&tx, entry).await?;
    tx.commit().await?;
    Ok(sequence)
}
