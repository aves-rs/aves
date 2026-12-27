use std::path::Path;
use std::sync::Arc;

use aves::utils::database::{
    DatabaseConcurrency, MigrationRunner, connect_database, maintain_database, open_database_at_path_with_concurrency,
};
use turso::{Connection, Database, Row};
use uuid::Uuid;

use super::migrations::MIGRATIONS;
use super::types::{AccountState, DeviceKey, ReadingAccount, ReadingAccountId, ReadingError};

const INSERT: &str = include_str!("queries/account_insert.sql");
const GET: &str = include_str!("queries/account_get.sql");
const LIST: &str = include_str!("queries/account_list.sql");
const SETTINGS: &str = include_str!("queries/account_settings.sql");
const STATE: &str = include_str!("queries/account_state.sql");
const DELETE: &str = include_str!("queries/account_delete.sql");
const BY_IDENTITY: &str = include_str!("queries/account_by_identity.sql");

#[derive(Clone)]
pub(super) struct ReadingStore {
    database: Arc<Database>,
}

impl ReadingStore {
    pub(super) async fn open(data_dir: &Path) -> Result<Self, ReadingError> {
        let path = data_dir.join("reading.db");
        let concurrency = if cfg!(test) {
            DatabaseConcurrency::SingleProcess
        } else {
            DatabaseConcurrency::MultiProcessWal
        };
        let database = open_database_at_path_with_concurrency(&path, concurrency)
            .await
            .map_err(|_| ReadingError::Storage)?;
        MigrationRunner::new("__reading_migrations", MIGRATIONS)
            .apply(&database)
            .await
            .map_err(|_| ReadingError::Storage)?;
        maintain_database(&database, &path).await;
        Ok(Self {
            database: Arc::new(database),
        })
    }

    pub(super) async fn connection(&self) -> Result<Connection, ReadingError> {
        connect_database(&self.database)
            .await
            .map_err(|_| ReadingError::Storage)
    }

    pub(super) async fn insert_account(&self, account: &ReadingAccount) -> Result<(), ReadingError> {
        self.connection()
            .await?
            .execute(
                INSERT,
                (
                    account.id.0.to_string(),
                    account.device.0.as_str(),
                    account.identity.as_str(),
                    account.folder.as_deref(),
                    account.tag.as_deref(),
                    state_name(account.state),
                ),
            )
            .await
            .map_err(|_| ReadingError::Storage)?;
        Ok(())
    }

    pub(super) async fn account(&self, id: ReadingAccountId) -> Result<Option<ReadingAccount>, ReadingError> {
        let connection = self.connection().await?;
        let mut rows = connection
            .query(GET, (id.0.to_string(),))
            .await
            .map_err(|_| ReadingError::Storage)?;
        rows.next()
            .await
            .map_err(|_| ReadingError::Storage)?
            .as_ref()
            .map(read_account)
            .transpose()
    }

    pub(super) async fn account_by_identity(
        &self,
        device: &DeviceKey,
        identity: &str,
    ) -> Result<Option<ReadingAccount>, ReadingError> {
        let connection = self.connection().await?;
        let mut rows = connection
            .query(BY_IDENTITY, (device.0.as_str(), identity))
            .await
            .map_err(|_| ReadingError::Storage)?;
        rows.next()
            .await
            .map_err(|_| ReadingError::Storage)?
            .as_ref()
            .map(read_account)
            .transpose()
    }

    pub(super) async fn accounts(&self) -> Result<Vec<ReadingAccount>, ReadingError> {
        let connection = self.connection().await?;
        let mut rows = connection
            .query(LIST, ())
            .await
            .map_err(|_| ReadingError::Storage)?;
        let mut accounts = Vec::new();
        while let Some(row) = rows.next().await.map_err(|_| ReadingError::Storage)? {
            accounts.push(read_account(&row)?);
        }
        Ok(accounts)
    }

    pub(super) async fn update_settings(
        &self,
        id: ReadingAccountId,
        folder: Option<String>,
        tag: Option<String>,
    ) -> Result<(), ReadingError> {
        let changed = self
            .connection()
            .await?
            .execute(SETTINGS, (id.0.to_string(), folder.as_deref(), tag.as_deref()))
            .await
            .map_err(|_| ReadingError::Storage)?;
        if changed == 0 {
            return Err(ReadingError::UnknownAccount);
        }
        Ok(())
    }

    pub(super) async fn set_account_state(
        &self,
        id: ReadingAccountId,
        state: AccountState,
    ) -> Result<(), ReadingError> {
        let changed = self
            .connection()
            .await?
            .execute(STATE, (id.0.to_string(), state_name(state)))
            .await
            .map_err(|_| ReadingError::Storage)?;
        if changed == 0 {
            return Err(ReadingError::UnknownAccount);
        }
        Ok(())
    }

    pub(super) async fn delete_account(&self, id: ReadingAccountId) -> Result<(), ReadingError> {
        let changed = self
            .connection()
            .await?
            .execute(DELETE, (id.0.to_string(),))
            .await
            .map_err(|_| ReadingError::Storage)?;
        if changed == 0 {
            return Err(ReadingError::UnknownAccount);
        }
        Ok(())
    }
}

fn state_name(state: AccountState) -> &'static str {
    match state {
        AccountState::Connected => "connected",
        AccountState::Disconnected => "disconnected",
        AccountState::NeedsReconnect => "needs_reconnect",
    }
}

fn read_account(row: &Row) -> Result<ReadingAccount, ReadingError> {
    let id: String = row.get(0).map_err(|_| ReadingError::Storage)?;
    let state: String = row.get(5).map_err(|_| ReadingError::Storage)?;
    Ok(ReadingAccount {
        id: ReadingAccountId(Uuid::parse_str(&id).map_err(|_| ReadingError::Storage)?),
        device: DeviceKey(row.get(1).map_err(|_| ReadingError::Storage)?),
        identity: row.get(2).map_err(|_| ReadingError::Storage)?,
        folder: row.get(3).map_err(|_| ReadingError::Storage)?,
        tag: row.get(4).map_err(|_| ReadingError::Storage)?,
        state: match state.as_str() {
            "connected" => AccountState::Connected,
            "disconnected" => AccountState::Disconnected,
            "needs_reconnect" => AccountState::NeedsReconnect,
            _ => return Err(ReadingError::Storage),
        },
    })
}
