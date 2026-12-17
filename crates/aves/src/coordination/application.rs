//! Application extension contract for a Coordination chain.
//!
//! `CoordinationApp` supplies `genesis_state(&self) -> Value`,
//! `validate_payload(&self, body: &Value) -> Result<(), CoordinationAppRejection>`,
//! `apply(&self, state: &mut Value, body: &Value, height: Height) -> Result<(), CoordinationAppRejection>`,
//! and `query(&self, state: &Value, key: &str) -> Option<Value>`.
//! `CoordinationAppFactory` is an `Arc<dyn Fn() -> Arc<dyn CoordinationApp> + Send + Sync>`.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::types::{Height, RegisteredTransaction};

/// Deterministic, replay-pure application extension over a chain-owned JSON slot.
pub trait CoordinationApp: Send + Sync + 'static {
    /// Returns the initial application state for a new chain.
    fn genesis_state(&self) -> Value;
    /// Checks an application payload before admission.
    fn validate_payload(&self, body: &Value) -> Result<(), CoordinationAppRejection>;
    /// Applies a committed payload at its canonical height; errors leave state unchanged.
    fn apply(&self, state: &mut Value, body: &Value, height: Height) -> Result<(), CoordinationAppRejection>;
    /// Projects a value from committed application state.
    fn query(&self, state: &Value, key: &str) -> Option<Value>;
}

/// Deterministic application rejection, mapped to existing chain rejection reasons.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoordinationAppRejection {
    /// The payload is invalid.
    InvalidPayload,
    /// An existing action conflicts with the payload.
    ConflictingAction,
}

/// Builds one application extension per hosted chain.
pub type CoordinationAppFactory = Arc<dyn Fn() -> Arc<dyn CoordinationApp> + Send + Sync>;

/// Opaque application payload signed using the chain's machine-key scheme.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplicationTransaction {
    /// Application-defined JSON payload.
    pub body: Value,
}

impl RegisteredTransaction for ApplicationTransaction {
    const PURPOSE: &'static str = "aves.coordination.application.v1";
}
