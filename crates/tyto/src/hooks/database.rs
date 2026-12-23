use std::path::{Path, PathBuf};

use aves::utils::database::{
    DatabaseError, MigrationRunner, connect_database, maintain_database, open_database_at_path,
};
use aves::utils::uuid::SpectaUuid;
use thiserror::Error;
use turso::{Connection, Database, Error as TursoError, Row};
use uuid::Uuid;

use super::migrations::HOOKS_MIGRATIONS;
use super::types::{HookEndpoint, HookProvider, HookSource};

const LIST: &str = include_str!("queries/hooks_sources_list.sql");
const GET: &str = include_str!("queries/hooks_sources_get.sql");
const INSERT: &str = include_str!("queries/hooks_sources_insert.sql");
const UPDATE: &str = include_str!("queries/hooks_sources_update.sql");
const DELETE: &str = include_str!("queries/hooks_sources_delete.sql");
const ENDPOINT_GET: &str = include_str!("queries/hooks_endpoint_get.sql");
const ENDPOINT_UPSERT: &str = include_str!("queries/hooks_endpoint_upsert.sql");
const ENDPOINT_DELETE: &str = include_str!("queries/hooks_endpoint_delete.sql");

#[derive(Debug, Error)]
pub(super) enum HooksStoreError {
    #[error(transparent)]
    Database(#[from] DatabaseError),
    #[error(transparent)]
    Turso(#[from] TursoError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("invalid persisted hook source")]
    InvalidSource,
    #[error("hook source not found")]
    NotFound,
    #[error("hook source version exhausted")]
    VersionExhausted,
}

pub(super) struct HooksStore {
    database: Database,
    path: PathBuf,
}

fn provider_name(provider: HookProvider) -> &'static str {
    match provider {
        HookProvider::GitHub => "github",
    }
}

fn source_params(source: &HookSource) -> Result<impl turso::params::IntoParams, HooksStoreError> {
    Ok(turso::params![
        source.id.0.to_string(),
        source.display_name.clone(),
        provider_name(source.provider),
        source.repository.clone(),
        serde_json::to_string(&source.event_filter)?,
        i64::from(source.enabled),
        source.secret_ref.clone(),
        i64::from(source.version)
    ])
}

fn read_source(row: &Row) -> Result<HookSource, HooksStoreError> {
    let id: String = row.get(0)?;
    let provider: String = row.get(2)?;
    let filter: String = row.get(4)?;
    let version: i64 = row.get(7)?;
    Ok(HookSource {
        id: SpectaUuid(Uuid::parse_str(&id).map_err(|_| HooksStoreError::InvalidSource)?),
        display_name: row.get(1)?,
        provider: match provider.as_str() {
            "github" => HookProvider::GitHub,
            _ => return Err(HooksStoreError::InvalidSource),
        },
        repository: row.get(3)?,
        event_filter: serde_json::from_str(&filter)?,
        enabled: row.get::<i64>(5)? != 0,
        secret_ref: row.get(6)?,
        version: u32::try_from(version).map_err(|_| HooksStoreError::InvalidSource)?,
    })
}

impl HooksStore {
    pub(super) async fn open(config_dir: &Path) -> Result<Self, HooksStoreError> {
        let path = config_dir.join("messages.db");
        let database = open_database_at_path(path.clone()).await?;
        MigrationRunner::new("__hooks_migrations", HOOKS_MIGRATIONS)
            .apply(&database)
            .await?;
        Ok(Self { database, path })
    }

    async fn connection(&self) -> Result<Connection, HooksStoreError> {
        Ok(connect_database(&self.database).await?)
    }

    pub(super) async fn maintain(&self) {
        maintain_database(&self.database, &self.path).await;
    }

    pub(super) async fn list_sources(&self) -> Result<Vec<HookSource>, HooksStoreError> {
        let connection = self.connection().await?;
        let mut rows = connection.query(LIST, ()).await?;
        let mut result = Vec::new();
        while let Some(row) = rows.next().await? {
            result.push(read_source(&row)?);
        }
        Ok(result)
    }

    #[cfg(test)]
    pub(super) async fn get_source(&self, id: Uuid) -> Result<Option<HookSource>, HooksStoreError> {
        let connection = self.connection().await?;
        let mut rows = connection.query(GET, (id.to_string(),)).await?;
        rows.next().await?.as_ref().map(read_source).transpose()
    }

    pub(super) async fn insert_source(&self, source: &HookSource) -> Result<(), HooksStoreError> {
        self.connection()
            .await?
            .execute(INSERT, source_params(source)?)
            .await?;
        Ok(())
    }

    /// Advances the persisted version together with the replacement settings.
    pub(super) async fn update_source(&self, source: &HookSource) -> Result<HookSource, HooksStoreError> {
        let mut connection = self.connection().await?;
        let transaction = connection.transaction().await?;
        let mut rows = transaction.query(GET, (source.id.0.to_string(),)).await?;
        let current = rows
            .next()
            .await?
            .as_ref()
            .map(read_source)
            .transpose()?
            .ok_or(HooksStoreError::NotFound)?;
        drop(rows);
        let mut updated = source.clone();
        updated.version = current
            .version
            .checked_add(1)
            .ok_or(HooksStoreError::VersionExhausted)?;
        transaction
            .execute(UPDATE, source_params(&updated)?)
            .await?;
        transaction.commit().await?;
        Ok(updated)
    }

    /// Rotating one reference fences every source that uses it, atomically.
    pub(super) async fn advance_secret_versions(&self, secret_ref: &str) -> Result<Vec<HookSource>, HooksStoreError> {
        let mut connection = self.connection().await?;
        let transaction = connection.transaction().await?;
        let mut rows = transaction.query(LIST, ()).await?;
        let mut updated = Vec::new();
        while let Some(row) = rows.next().await? {
            let mut source = read_source(&row)?;
            if source.secret_ref == secret_ref {
                source.version = source
                    .version
                    .checked_add(1)
                    .ok_or(HooksStoreError::VersionExhausted)?;
                updated.push(source);
            }
        }
        drop(rows);
        for source in &updated {
            transaction.execute(UPDATE, source_params(source)?).await?;
        }
        transaction.commit().await?;
        Ok(updated)
    }

    pub(super) async fn delete_source(&self, id: Uuid) -> Result<(), HooksStoreError> {
        self.connection()
            .await?
            .execute(DELETE, (id.to_string(),))
            .await?;
        Ok(())
    }

    pub(super) async fn get_endpoint(&self) -> Result<Option<HookEndpoint>, HooksStoreError> {
        let connection = self.connection().await?;
        let mut rows = connection.query(ENDPOINT_GET, ()).await?;
        rows.next()
            .await?
            .map(|row| Ok(HookEndpoint { address: row.get(0)? }))
            .transpose()
    }

    pub(super) async fn set_endpoint(&self, endpoint: &HookEndpoint) -> Result<(), HooksStoreError> {
        self.connection()
            .await?
            .execute(ENDPOINT_UPSERT, (endpoint.address.as_str(),))
            .await?;
        Ok(())
    }

    pub(super) async fn delete_endpoint(&self) -> Result<(), HooksStoreError> {
        self.connection()
            .await?
            .execute(ENDPOINT_DELETE, ())
            .await?;
        Ok(())
    }
}
