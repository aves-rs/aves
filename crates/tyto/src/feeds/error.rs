//! Serializable errors at the Feeds domain boundary.

use std::io::Error as IoError;

use aves::ErrorCode;
use aves::bus::DispatchContextError;
use aves::runtime::GeneratedCallError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Error as JsonError, Map, Value, json};
use specta::Type;
use thiserror::Error;
use tokio::sync::mpsc::error::SendError;

/// Stable, transportable Feeds failures.
#[derive(Error, Debug, Clone, Serialize, Deserialize, Type, JsonSchema, ErrorCode)]
pub enum FeedsError {
    #[error("invalid feed URL: {reason}")]
    InvalidUrl { reason: String },
    #[error("invalid feed settings: {reason}")]
    InvalidSettings { reason: String },
    #[error("not found: {what}")]
    NotFound { what: String },
    #[error("feed is disabled")]
    FeedDisabled,
    #[error("feed backoff active until {until}")]
    BackoffActive { until: i64 },
    /// The Feeds server is stopped and cannot complete a refresh.
    #[error("feeds server stopped")]
    ServerStopped,
    #[error("feed item has been purged")]
    ItemPurged,
    #[error("feed parse failed: {reason}")]
    Parse { reason: String },
    #[error("feed store failed: {reason}")]
    Store { reason: String },
    #[error("feed fetch failed: {reason}")]
    Fetch { reason: String },
    #[error("Flow service is unavailable")]
    FlowUnavailable,
    #[error("internal feed error: {reason}")]
    Internal { reason: String },
    #[error("bus dispatch failed: {message}")]
    BusDispatch { message: String },
    #[error("bus authentication failed: {message}")]
    BusAuthentication { message: String },
    #[error("unexpected bus response: expected {expected}, received {actual}")]
    UnexpectedBusResponse { expected: String, actual: String },
    #[error("channel send error for {target_domain}.{operation}: {cause}")]
    ChannelSend {
        target_domain: String,
        operation: String,
        cause: String,
    },
    #[error("oneshot reply channel closed for {target_domain}.{operation}: {cause}")]
    OneshotReplyMissing {
        target_domain: String,
        operation: String,
        cause: String,
    },
    #[error("io error at {path}: {message}")]
    Io { path: String, message: String },
    #[error("serialization error: {message}")]
    Serialization { message: String },
}

impl FeedsError {
    /// Canonical identity for an embedding application's root error adapter.
    pub fn rpc_identity(&self) -> (&str, &str, Map<String, Value>) {
        ("feeds", self.rpc_code(), Map::new())
    }

    /// Return the client-visible structured error.
    pub fn into_wire_error(self) -> Value {
        let (domain, code, details) = self.rpc_identity();
        json!({ "DomainError": {
            "domain": domain, "code": code, "message": self.to_string(), "details": details,
        }})
    }
}

impl From<GeneratedCallError<FeedsError>> for FeedsError {
    fn from(error: GeneratedCallError<FeedsError>) -> Self {
        match error {
            GeneratedCallError::DomainError(error) => error,
            GeneratedCallError::Authentication(error) => Self::BusAuthentication {
                message: error.to_string(),
            },
            GeneratedCallError::InputClosed => Self::ChannelSend {
                target_domain: "feeds".into(),
                operation: "generated.dispatch".into(),
                cause: "input closed".into(),
            },
            GeneratedCallError::ReplyDropped => Self::OneshotReplyMissing {
                target_domain: "feeds".into(),
                operation: "generated.reply".into(),
                cause: "reply dropped".into(),
            },
            GeneratedCallError::UnexpectedResponse { expected, actual } => {
                Self::UnexpectedBusResponse { expected, actual }
            }
        }
    }
}

impl From<DispatchContextError> for FeedsError {
    fn from(error: DispatchContextError) -> Self {
        Self::BusDispatch {
            message: error.to_string(),
        }
    }
}

impl From<IoError> for FeedsError {
    fn from(error: IoError) -> Self {
        Self::Io {
            path: String::new(),
            message: error.to_string(),
        }
    }
}

impl From<JsonError> for FeedsError {
    fn from(error: JsonError) -> Self {
        Self::Serialization {
            message: error.to_string(),
        }
    }
}

impl<T> From<SendError<T>> for FeedsError {
    fn from(_: SendError<T>) -> Self {
        Self::ChannelSend {
            target_domain: "feeds".into(),
            operation: "broadcast".into(),
            cause: "receiver closed".into(),
        }
    }
}
