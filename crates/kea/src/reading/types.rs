use std::path::PathBuf;

use aves::bus::DispatchContextError;
use aves::runtime::GeneratedCallError;
use aves::utils::errors::SharedInfraError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use specta::{Type, Types, datatype::DataType};
use thiserror::Error;
use uuid::Uuid;

/// Device plugin identity.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, Type, JsonSchema)]
#[serde(transparent)]
pub struct DeviceKey(pub String);

/// An application-owned, opaque origin identity.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, Type, JsonSchema)]
#[serde(transparent)]
pub struct Origin(pub String);

/// A device-owned document identity.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, Type, JsonSchema)]
#[serde(transparent)]
pub struct RemoteDocumentId(pub String);

/// Kind of an item on a reading device.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum DeviceItemKind {
    Document,
    Folder,
}

/// A readable item on a connected account.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DeviceItem {
    pub id: RemoteDocumentId,
    pub name: String,
    pub parent: Option<RemoteDocumentId>,
    pub kind: DeviceItemKind,
}

/// Reading account identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(transparent)]
pub struct ReadingAccountId(#[schemars(with = "String")] pub Uuid);

impl ReadingAccountId {
    /// Returns the underlying UUID.
    pub fn as_uuid(&self) -> &Uuid {
        &self.0
    }
}

impl Type for ReadingAccountId {
    fn definition(types: &mut Types) -> DataType {
        String::definition(types)
    }
}

/// Delivery identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(transparent)]
pub struct DeliveryId(#[schemars(with = "String")] pub Uuid);

impl Type for DeliveryId {
    fn definition(types: &mut Types) -> DataType {
        String::definition(types)
    }
}

/// Connection status of a reading account.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum AccountState {
    Connected,
    Disconnected,
    NeedsReconnect,
}

/// Account settings and identity, without credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ReadingAccount {
    pub id: ReadingAccountId,
    pub device: DeviceKey,
    pub identity: String,
    pub folder: Option<String>,
    pub tag: Option<String>,
    pub state: AccountState,
}

/// How a delivery was initiated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum DeliveryKind {
    Writer,
    Handoff,
}

/// Durable delivery lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum DeliveryState {
    Uploading,
    UploadFailed,
    UploadUnknown,
    AwaitingReturn,
    Returning,
    Returned,
    Failed,
    Cancelled,
}

impl DeliveryState {
    /// Whether this delivery retains its origin/account slot.
    pub fn is_active(self) -> bool {
        matches!(
            self,
            Self::Uploading | Self::UploadFailed | Self::UploadUnknown | Self::AwaitingReturn | Self::Returning
        )
    }
}

/// Reason a delivery could not proceed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum DeliveryFailure {
    SlotHeld,
    NotSendable,
    Upload,
    UploadUnknown,
    Download,
    MarksNotReproduced,
    Sink,
}

/// Durable delivery record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Delivery {
    pub id: DeliveryId,
    pub origin: Origin,
    pub account_id: ReadingAccountId,
    pub kind: DeliveryKind,
    pub source_path: PathBuf,
    pub reference: Option<String>,
    pub remote_id: Option<RemoteDocumentId>,
    pub document_id: Option<String>,
    pub state: DeliveryState,
    pub failure: Option<DeliveryFailure>,
    pub created_at: i64,
    pub updated_at: i64,
}

/// PDF returned to its originating application.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ReturnedDocument {
    pub delivery_id: DeliveryId,
    pub origin: Origin,
    pub remote_id: RemoteDocumentId,
    pub name: String,
    pub pdf: Vec<u8>,
}

/// Safe errors crossing the Reading domain boundary.
#[derive(Error, Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum ReadingError {
    #[error("unknown account")]
    UnknownAccount,
    #[error("unknown delivery")]
    UnknownDelivery,
    #[error("unknown device")]
    UnknownDevice,
    #[error("device unavailable")]
    DeviceUnavailable,
    #[error("account disconnected")]
    AccountDisconnected,
    #[error("account not ready")]
    AccountNotReady,
    #[error("delivery slot held")]
    SlotHeld,
    #[error("source unreadable")]
    SourceUnreadable,
    #[error("source is not a PDF")]
    NotPdf,
    #[error("account identity mismatch")]
    IdentityMismatch,
    #[error("pairing failed")]
    Pairing,
    #[error("credentials unavailable")]
    Credentials,
    #[error("storage unavailable")]
    Storage,
    #[error("invalid state")]
    InvalidState,
    #[error("channel send error")]
    ChannelSend,
    #[error("channel receive error")]
    ChannelReceive,
    #[error("bus authentication failed")]
    BusAuthentication,
    #[error("bus dispatch failed")]
    BusDispatch,
    #[error("unexpected bus response")]
    UnexpectedBusResponse,
    #[error("serialization failed")]
    Serialization,
}

impl ReadingError {
    /// Stable client-facing code and safe details.
    pub fn rpc_identity(&self) -> (&'static str, Map<String, Value>) {
        let code = match self {
            Self::UnknownAccount => "UnknownAccount",
            Self::UnknownDelivery => "UnknownDelivery",
            Self::UnknownDevice => "UnknownDevice",
            Self::DeviceUnavailable => "DeviceUnavailable",
            Self::AccountDisconnected => "AccountDisconnected",
            Self::AccountNotReady => "AccountNotReady",
            Self::SlotHeld => "SlotHeld",
            Self::SourceUnreadable => "SourceUnreadable",
            Self::NotPdf => "NotPdf",
            Self::IdentityMismatch => "IdentityMismatch",
            Self::Pairing => "Pairing",
            Self::Credentials => "Credentials",
            Self::Storage => "Storage",
            Self::InvalidState => "InvalidState",
            Self::ChannelSend => "ChannelSend",
            Self::ChannelReceive => "ChannelReceive",
            Self::BusAuthentication => "BusAuthentication",
            Self::BusDispatch => "BusDispatch",
            Self::UnexpectedBusResponse => "UnexpectedBusResponse",
            Self::Serialization => "Serialization",
        };
        (code, Map::new())
    }
}

impl From<SharedInfraError> for ReadingError {
    fn from(error: SharedInfraError) -> Self {
        match error {
            SharedInfraError::ChannelSend { .. } => Self::ChannelSend,
            SharedInfraError::ChannelRecv { .. }
            | SharedInfraError::OneshotReplyTimeout { .. }
            | SharedInfraError::OneshotReplyMissing { .. } => Self::ChannelReceive,
        }
    }
}

impl From<GeneratedCallError<ReadingError>> for ReadingError {
    fn from(error: GeneratedCallError<ReadingError>) -> Self {
        match error {
            GeneratedCallError::DomainError(error) => error,
            GeneratedCallError::Authentication(_) => Self::BusAuthentication,
            GeneratedCallError::InputClosed => Self::ChannelSend,
            GeneratedCallError::ReplyDropped => Self::ChannelReceive,
            GeneratedCallError::UnexpectedResponse { .. } => Self::UnexpectedBusResponse,
        }
    }
}

impl From<DispatchContextError> for ReadingError {
    fn from(_: DispatchContextError) -> Self {
        Self::BusDispatch
    }
}

impl From<serde_json::Error> for ReadingError {
    fn from(_: serde_json::Error) -> Self {
        Self::Serialization
    }
}
