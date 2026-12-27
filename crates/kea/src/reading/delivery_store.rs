use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use turso::{Row, params, transaction::TransactionBehavior};
use uuid::Uuid;

use super::store::ReadingStore;
use super::types::{
    Delivery, DeliveryFailure, DeliveryId, DeliveryKind, DeliveryState, Origin, ReadingAccountId, ReadingError,
    RemoteDocumentId,
};

const INSERT: &str = include_str!("queries/delivery_insert.sql");
const GET: &str = include_str!("queries/delivery_get.sql");
const BY_REFERENCE: &str = include_str!("queries/delivery_by_reference.sql");
const LIST_ORIGIN: &str = include_str!("queries/delivery_list_origin.sql");
const LIST_ACTIVE: &str = include_str!("queries/delivery_list_active.sql");
const TRANSITION: &str = include_str!("queries/delivery_transition.sql");
const DELETE_ORIGIN: &str = include_str!("queries/delivery_delete_origin.sql");

pub(super) struct NewDelivery {
    pub(super) origin: Origin,
    pub(super) account_id: ReadingAccountId,
    pub(super) kind: DeliveryKind,
    pub(super) source_path: PathBuf,
    pub(super) reference: Option<String>,
}

pub(super) enum Claim {
    Claimed(Delivery),
    Existing(Delivery),
    Held(Option<Delivery>),
}

#[derive(Default)]
pub(super) struct DeliveryUpdate {
    pub(super) remote_id: Option<RemoteDocumentId>,
    pub(super) document_id: Option<String>,
    pub(super) failure: Option<DeliveryFailure>,
}

impl ReadingStore {
    pub(super) async fn claim(&self, new: NewDelivery) -> Result<Claim, ReadingError> {
        let mut connection = self.connection().await?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .map_err(|_| ReadingError::Storage)?;
        if let Some(reference) = &new.reference {
            let mut rows = tx
                .query(BY_REFERENCE, (reference.as_str(),))
                .await
                .map_err(|_| ReadingError::Storage)?;
            let existing = rows
                .next()
                .await
                .map_err(|_| ReadingError::Storage)?
                .as_ref()
                .map(decode)
                .transpose()?;
            drop(rows);
            if let Some(delivery) = existing {
                tx.commit().await.map_err(|_| ReadingError::Storage)?;
                return Ok(Claim::Existing(delivery));
            }
        }
        let mut rows = tx
            .query(LIST_ORIGIN, (new.origin.0.as_str(),))
            .await
            .map_err(|_| ReadingError::Storage)?;
        let mut held = false;
        while let Some(row) = rows.next().await.map_err(|_| ReadingError::Storage)? {
            let delivery = decode(&row)?;
            if delivery.account_id == new.account_id && delivery.state.is_active() {
                held = true;
                break;
            }
        }
        drop(rows);
        if held && new.kind == DeliveryKind::Writer {
            tx.commit().await.map_err(|_| ReadingError::Storage)?;
            return Ok(Claim::Held(None));
        }
        let delivery = make_delivery(
            new,
            if held {
                DeliveryState::Failed
            } else {
                DeliveryState::Uploading
            },
            if held { Some(DeliveryFailure::SlotHeld) } else { None },
        )?;
        insert(&tx, &delivery).await?;
        tx.commit().await.map_err(|_| ReadingError::Storage)?;
        Ok(if held {
            Claim::Held(Some(delivery))
        } else {
            Claim::Claimed(delivery)
        })
    }

    pub(super) async fn record_failed_handoff(
        &self,
        new: NewDelivery,
        failure: DeliveryFailure,
    ) -> Result<Delivery, ReadingError> {
        if new.kind != DeliveryKind::Handoff || new.reference.is_none() {
            return Err(ReadingError::InvalidState);
        }
        let mut connection = self.connection().await?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .map_err(|_| ReadingError::Storage)?;
        let mut rows = tx
            .query(
                BY_REFERENCE,
                (new.reference.as_deref().ok_or(ReadingError::InvalidState)?,),
            )
            .await
            .map_err(|_| ReadingError::Storage)?;
        let existing = rows
            .next()
            .await
            .map_err(|_| ReadingError::Storage)?
            .as_ref()
            .map(decode)
            .transpose()?;
        drop(rows);
        let delivery = if let Some(existing) = existing {
            existing
        } else {
            let delivery = make_delivery(new, DeliveryState::Failed, Some(failure))?;
            insert(&tx, &delivery).await?;
            delivery
        };
        tx.commit().await.map_err(|_| ReadingError::Storage)?;
        Ok(delivery)
    }

    pub(super) async fn reclaim(&self, id: DeliveryId) -> Result<bool, ReadingError> {
        let mut connection = self.connection().await?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .map_err(|_| ReadingError::Storage)?;
        let mut rows = tx
            .query(GET, (id.0.to_string(),))
            .await
            .map_err(|_| ReadingError::Storage)?;
        let delivery = rows
            .next()
            .await
            .map_err(|_| ReadingError::Storage)?
            .as_ref()
            .map(decode)
            .transpose()?;
        drop(rows);
        let Some(delivery) = delivery else {
            return Err(ReadingError::UnknownDelivery);
        };
        if delivery.state != DeliveryState::Failed {
            tx.commit().await.map_err(|_| ReadingError::Storage)?;
            return Ok(false);
        }
        let mut rows = tx
            .query(LIST_ORIGIN, (delivery.origin.0.as_str(),))
            .await
            .map_err(|_| ReadingError::Storage)?;
        let mut held = false;
        while let Some(row) = rows.next().await.map_err(|_| ReadingError::Storage)? {
            let other = decode(&row)?;
            if other.account_id == delivery.account_id && other.state.is_active() {
                held = true;
                break;
            }
        }
        drop(rows);
        let state = if held {
            DeliveryState::Failed
        } else {
            DeliveryState::Uploading
        };
        let failure = if held {
            Some(failure_name(DeliveryFailure::SlotHeld))
        } else {
            None
        };
        let changed = tx
            .execute(
                TRANSITION,
                params![
                    id.0.to_string(),
                    state_name(state),
                    None::<String>,
                    None::<String>,
                    failure,
                    now()?,
                    "failed"
                ],
            )
            .await
            .map_err(|_| ReadingError::Storage)?;
        tx.commit().await.map_err(|_| ReadingError::Storage)?;
        Ok(!held && changed == 1)
    }

    pub(super) async fn delivery(&self, id: DeliveryId) -> Result<Option<Delivery>, ReadingError> {
        let connection = self.connection().await?;
        let mut rows = connection
            .query(GET, (id.0.to_string(),))
            .await
            .map_err(|_| ReadingError::Storage)?;
        rows.next()
            .await
            .map_err(|_| ReadingError::Storage)?
            .as_ref()
            .map(decode)
            .transpose()
    }

    pub(super) async fn delivery_by_reference(&self, reference: &str) -> Result<Option<Delivery>, ReadingError> {
        let connection = self.connection().await?;
        let mut rows = connection
            .query(BY_REFERENCE, (reference,))
            .await
            .map_err(|_| ReadingError::Storage)?;
        rows.next()
            .await
            .map_err(|_| ReadingError::Storage)?
            .as_ref()
            .map(decode)
            .transpose()
    }

    pub(super) async fn deliveries_for_origin(&self, origin: &Origin) -> Result<Vec<Delivery>, ReadingError> {
        let connection = self.connection().await?;
        let mut rows = connection
            .query(LIST_ORIGIN, (origin.0.as_str(),))
            .await
            .map_err(|_| ReadingError::Storage)?;
        let mut result = Vec::new();
        while let Some(row) = rows.next().await.map_err(|_| ReadingError::Storage)? {
            result.push(decode(&row)?);
        }
        Ok(result)
    }

    pub(super) async fn active_deliveries(
        &self,
        account: Option<ReadingAccountId>,
    ) -> Result<Vec<Delivery>, ReadingError> {
        let connection = self.connection().await?;
        let account = account.map(|id| id.0.to_string());
        let mut rows = connection
            .query(LIST_ACTIVE, (account.as_deref(),))
            .await
            .map_err(|_| ReadingError::Storage)?;
        let mut result = Vec::new();
        while let Some(row) = rows.next().await.map_err(|_| ReadingError::Storage)? {
            result.push(decode(&row)?);
        }
        Ok(result)
    }

    pub(super) async fn transition(
        &self,
        id: DeliveryId,
        from: &[DeliveryState],
        to: DeliveryState,
        update: DeliveryUpdate,
    ) -> Result<bool, ReadingError> {
        let mut connection = self.connection().await?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .map_err(|_| ReadingError::Storage)?;
        for state in from {
            let changed = tx
                .execute(
                    TRANSITION,
                    params![
                        id.0.to_string(),
                        state_name(to),
                        update.remote_id.as_ref().map(|id| id.0.as_str()),
                        update.document_id.as_deref(),
                        update.failure.map(failure_name),
                        now()?,
                        state_name(*state)
                    ],
                )
                .await
                .map_err(|_| ReadingError::Storage)?;
            if changed == 1 {
                tx.commit().await.map_err(|_| ReadingError::Storage)?;
                return Ok(true);
            }
        }
        tx.commit().await.map_err(|_| ReadingError::Storage)?;
        Ok(false)
    }

    pub(super) async fn forget_origin(&self, origin: &Origin) -> Result<(), ReadingError> {
        let mut connection = self.connection().await?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .map_err(|_| ReadingError::Storage)?;
        let mut rows = tx
            .query(LIST_ORIGIN, (origin.0.as_str(),))
            .await
            .map_err(|_| ReadingError::Storage)?;
        let mut active = Vec::new();
        while let Some(row) = rows.next().await.map_err(|_| ReadingError::Storage)? {
            let delivery = decode(&row)?;
            if delivery.state.is_active() {
                active.push(delivery);
            }
        }
        drop(rows);
        for delivery in active {
            tx.execute(
                TRANSITION,
                params![
                    delivery.id.0.to_string(),
                    "cancelled",
                    None::<String>,
                    None::<String>,
                    None::<String>,
                    now()?,
                    state_name(delivery.state)
                ],
            )
            .await
            .map_err(|_| ReadingError::Storage)?;
        }
        tx.execute(DELETE_ORIGIN, (origin.0.as_str(),))
            .await
            .map_err(|_| ReadingError::Storage)?;
        tx.commit().await.map_err(|_| ReadingError::Storage)?;
        Ok(())
    }

    pub(super) async fn origins(&self) -> Result<Vec<Origin>, ReadingError> {
        let connection = self.connection().await?;
        let mut rows = connection
            .query(LIST_ORIGIN, (None::<String>,))
            .await
            .map_err(|_| ReadingError::Storage)?;
        let mut result = Vec::new();
        while let Some(row) = rows.next().await.map_err(|_| ReadingError::Storage)? {
            let origin = Origin(row.get(1).map_err(|_| ReadingError::Storage)?);
            if !result.contains(&origin) {
                result.push(origin);
            }
        }
        Ok(result)
    }
}

fn make_delivery(
    new: NewDelivery,
    state: DeliveryState,
    failure: Option<DeliveryFailure>,
) -> Result<Delivery, ReadingError> {
    let timestamp = now()?;
    Ok(Delivery {
        id: DeliveryId(Uuid::new_v4()),
        origin: new.origin,
        account_id: new.account_id,
        kind: new.kind,
        source_path: new.source_path,
        reference: new.reference,
        remote_id: None,
        document_id: None,
        state,
        failure,
        created_at: timestamp,
        updated_at: timestamp,
    })
}

async fn insert(tx: &turso::transaction::Transaction<'_>, delivery: &Delivery) -> Result<(), ReadingError> {
    let path = delivery.source_path.to_str().ok_or(ReadingError::Storage)?;
    tx.execute(
        INSERT,
        params![
            delivery.id.0.to_string(),
            delivery.origin.0.as_str(),
            delivery.account_id.0.to_string(),
            kind_name(delivery.kind),
            path,
            delivery.reference.as_deref(),
            state_name(delivery.state),
            delivery.failure.map(failure_name),
            delivery.created_at
        ],
    )
    .await
    .map_err(|_| ReadingError::Storage)?;
    Ok(())
}

fn now() -> Result<i64, ReadingError> {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| ReadingError::Storage)?
            .as_secs(),
    )
    .map_err(|_| ReadingError::Storage)
}
fn kind_name(kind: DeliveryKind) -> &'static str {
    match kind {
        DeliveryKind::Writer => "writer",
        DeliveryKind::Handoff => "handoff",
    }
}
fn state_name(state: DeliveryState) -> &'static str {
    match state {
        DeliveryState::Uploading => "uploading",
        DeliveryState::UploadFailed => "upload_failed",
        DeliveryState::UploadUnknown => "upload_unknown",
        DeliveryState::AwaitingReturn => "awaiting_return",
        DeliveryState::Returning => "returning",
        DeliveryState::Returned => "returned",
        DeliveryState::Failed => "failed",
        DeliveryState::Cancelled => "cancelled",
    }
}
fn failure_name(failure: DeliveryFailure) -> &'static str {
    match failure {
        DeliveryFailure::SlotHeld => "slot_held",
        DeliveryFailure::NotSendable => "not_sendable",
        DeliveryFailure::Upload => "upload",
        DeliveryFailure::UploadUnknown => "upload_unknown",
        DeliveryFailure::Download => "download",
        DeliveryFailure::MarksNotReproduced => "marks_not_reproduced",
        DeliveryFailure::Sink => "sink",
    }
}

fn decode(row: &Row) -> Result<Delivery, ReadingError> {
    let id: String = row.get(0).map_err(|_| ReadingError::Storage)?;
    let account: String = row.get(2).map_err(|_| ReadingError::Storage)?;
    let kind: String = row.get(3).map_err(|_| ReadingError::Storage)?;
    let path: String = row.get(4).map_err(|_| ReadingError::Storage)?;
    let remote: Option<String> = row.get(6).map_err(|_| ReadingError::Storage)?;
    let state: String = row.get(8).map_err(|_| ReadingError::Storage)?;
    let failure: Option<String> = row.get(9).map_err(|_| ReadingError::Storage)?;
    Ok(Delivery {
        id: DeliveryId(Uuid::parse_str(&id).map_err(|_| ReadingError::Storage)?),
        origin: Origin(row.get(1).map_err(|_| ReadingError::Storage)?),
        account_id: ReadingAccountId(Uuid::parse_str(&account).map_err(|_| ReadingError::Storage)?),
        kind: match kind.as_str() {
            "writer" => DeliveryKind::Writer,
            "handoff" => DeliveryKind::Handoff,
            _ => return Err(ReadingError::Storage),
        },
        source_path: path.into(),
        reference: row.get(5).map_err(|_| ReadingError::Storage)?,
        remote_id: remote.map(RemoteDocumentId),
        document_id: row.get(7).map_err(|_| ReadingError::Storage)?,
        state: match state.as_str() {
            "uploading" => DeliveryState::Uploading,
            "upload_failed" => DeliveryState::UploadFailed,
            "upload_unknown" => DeliveryState::UploadUnknown,
            "awaiting_return" => DeliveryState::AwaitingReturn,
            "returning" => DeliveryState::Returning,
            "returned" => DeliveryState::Returned,
            "failed" => DeliveryState::Failed,
            "cancelled" => DeliveryState::Cancelled,
            _ => return Err(ReadingError::Storage),
        },
        failure: failure
            .map(|value| match value.as_str() {
                "slot_held" => Ok(DeliveryFailure::SlotHeld),
                "not_sendable" => Ok(DeliveryFailure::NotSendable),
                "upload" => Ok(DeliveryFailure::Upload),
                "upload_unknown" => Ok(DeliveryFailure::UploadUnknown),
                "download" => Ok(DeliveryFailure::Download),
                "marks_not_reproduced" => Ok(DeliveryFailure::MarksNotReproduced),
                "sink" => Ok(DeliveryFailure::Sink),
                _ => Err(ReadingError::Storage),
            })
            .transpose()?,
        created_at: row.get(10).map_err(|_| ReadingError::Storage)?,
        updated_at: row.get(11).map_err(|_| ReadingError::Storage)?,
    })
}
