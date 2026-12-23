//! Serializable failures at the Hooks domain boundary.

use aves::ErrorCode;
use aves::bus::DispatchContextError;
use aves::runtime::GeneratedCallError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use specta::Type;
use thiserror::Error;
use tokio::sync::mpsc::error::SendError;

/// Stable Hooks failures, without external error or credential contents.
#[derive(Error, Debug, Clone, Serialize, Deserialize, Type, JsonSchema, ErrorCode)]
pub enum HooksError {
    #[error("hook source not found")]
    UnknownSource,
    /// The reason identifies a condition, never secret material or payload text.
    #[error("invalid hook source settings: {reason}")]
    InvalidSourceSettings { reason: String },
    /// The reason identifies a condition, never secret material or payload text.
    #[error("invalid or unbindable hook endpoint: {reason}")]
    InvalidEndpoint { reason: String },
    #[error("hook secret reference is missing")]
    MissingSecretReference,
    #[error("hooks server stopped")]
    ServerStopped,
    #[error("hook store unavailable")]
    Store,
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
    #[error("channel receive error for {target_domain}.{operation}: {cause}")]
    ChannelRecv {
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
}

impl From<GeneratedCallError<HooksError>> for HooksError {
    fn from(error: GeneratedCallError<HooksError>) -> Self {
        match error {
            GeneratedCallError::DomainError(error) => error,
            GeneratedCallError::Authentication(error) => Self::BusAuthentication {
                message: error.to_string(),
            },
            GeneratedCallError::InputClosed => Self::ChannelSend {
                target_domain: "hooks".into(),
                operation: "generated.dispatch".into(),
                cause: "input closed".into(),
            },
            GeneratedCallError::ReplyDropped => Self::OneshotReplyMissing {
                target_domain: "hooks".into(),
                operation: "generated.reply".into(),
                cause: "reply dropped".into(),
            },
            GeneratedCallError::UnexpectedResponse { expected, actual } => {
                Self::UnexpectedBusResponse { expected, actual }
            }
        }
    }
}

impl From<DispatchContextError> for HooksError {
    fn from(error: DispatchContextError) -> Self {
        Self::BusDispatch {
            message: error.to_string(),
        }
    }
}

impl<T> From<SendError<T>> for HooksError {
    fn from(_: SendError<T>) -> Self {
        Self::ChannelSend {
            target_domain: "hooks".into(),
            operation: "broadcast".into(),
            cause: "receiver closed".into(),
        }
    }
}

impl HooksError {
    /// Canonical identity for an embedding application's root error adapter.
    pub fn rpc_identity(&self) -> (&str, &str, Map<String, Value>) {
        ("hooks", self.rpc_code(), Map::new())
    }

    /// Return the client-visible structured error.
    pub fn into_wire_error(self) -> Value {
        let (domain, code, details) = self.rpc_identity();
        json!({ "DomainError": {
            "domain": domain, "code": code, "message": self.to_string(), "details": details,
        }})
    }
}
