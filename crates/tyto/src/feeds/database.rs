use std::path::{Path, PathBuf};

use thiserror::Error;
use turso::{Connection, Database, Error as TursoError};

use aves::utils::database::{
    DatabaseError, MigrationRunner, connect_database, maintain_database, open_database_at_path,
};

use super::migrations::FEEDS_MIGRATIONS;

/// Typed errors raised by the Feeds store.
#[derive(Debug, Error)]
pub(super) enum FeedsStoreError {
    #[error(transparent)]
    Database(#[from] DatabaseError),
    #[error(transparent)]
    Turso(#[from] TursoError),
    #[error("{0} not found")]
    NotFound(&'static str),
}

/// Durable database handle owned by the Feeds domain.
pub(super) struct FeedsStore {
    pub(super) database: Database,
    pub(super) path: PathBuf,
}

impl FeedsStore {
    /// Opens and migrates `config_dir/messages.db` using the Feeds ledger.
    pub(super) async fn open(config_dir: &Path) -> Result<Self, FeedsStoreError> {
        let path = config_dir.join("messages.db");
        let database = open_database_at_path(path.clone()).await?;
        MigrationRunner::new("__feeds_migrations", FEEDS_MIGRATIONS)
            .apply(&database)
            .await?;
        Ok(Self { database, path })
    }

    pub(super) async fn connection(&self) -> Result<Connection, FeedsStoreError> {
        Ok(connect_database(&self.database).await?)
    }

    /// Performs Aves database maintenance for the Feeds store.
    pub(super) async fn maintain(&self) {
        maintain_database(&self.database, &self.path).await;
    }
}
