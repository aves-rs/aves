use std::any::Any;
use std::sync::Arc;

use async_trait::async_trait;
use aves::bus::BusRpcContext;
use thiserror::Error;
use zeroize::Zeroizing;

use super::types::{Origin, ReadingAccountId, ReadingError, ReturnedDocument};

/// Application-owned secret storage for account tokens.
#[async_trait]
pub trait ReadingCredentials: Send + Sync {
    async fn read(&self, id: ReadingAccountId) -> Result<Option<Zeroizing<String>>, ReadingError>;
    async fn write(&self, id: ReadingAccountId, token: Zeroizing<String>) -> Result<(), ReadingError>;
    async fn delete(&self, id: ReadingAccountId) -> Result<(), ReadingError>;
}

/// A safe, opaque application storage failure.
#[derive(Debug, Clone, Copy, Error)]
#[error("returned document sink unavailable")]
pub struct SinkError;

/// Publishes a returned PDF and returns its application document identity.
#[async_trait]
pub trait ReturnedDocumentSink: Send + Sync {
    async fn accept(&self, context: &BusRpcContext, document: &ReturnedDocument) -> Result<String, SinkError>;
}

/// Holds the application's per-origin fence until dropped.
pub type OriginPermit = Box<dyn Any + Send>;

/// Origin admission failed because it disappeared or cannot be checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum OriginError {
    #[error("origin no longer exists")]
    Gone,
    #[error("origin unavailable")]
    Unavailable,
}

/// Serializes origin lifecycle operations; a permit holder must not wait on the Reading actor.
#[async_trait]
pub trait OriginGate: Send + Sync {
    async fn admit(&self, origin: &Origin) -> Result<OriginPermit, OriginError>;
    async fn discard(&self, origin: &Origin) -> Result<(), SinkError>;
}

/// Application-supplied services required to construct Reading.
#[derive(Clone)]
pub struct ReadingAppInput {
    pub credentials: Arc<dyn ReadingCredentials>,
    pub sink: Arc<dyn ReturnedDocumentSink>,
    pub origins: Arc<dyn OriginGate>,
}

impl ReadingAppInput {
    /// Supplies credentials, return publication, and origin admission.
    pub fn new(
        credentials: Arc<dyn ReadingCredentials>,
        sink: Arc<dyn ReturnedDocumentSink>,
        origins: Arc<dyn OriginGate>,
    ) -> Self {
        Self {
            credentials,
            sink,
            origins,
        }
    }
}
