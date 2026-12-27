use super::domain::ReadingDomain;
use super::types::{
    Delivery, DeliveryId, DeviceItem, DeviceKey, Origin, ReadingAccount, ReadingAccountId, ReadingError,
};
use aves::bus::BusRpcContext;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use tokio::sync::oneshot;

pub struct ReadingRequest {
    pub payload: ReadingRequestPayload,
    pub reply_to: oneshot::Sender<Result<ReadingResponse, ReadingError>>,
}

#[aves::bus_requests(marker = ReadingDomain, context = BusRpcContext, root_error = ReadingError, domain_error = ReadingError)]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ReadingRequestPayload {
    #[operation(name = "listReadingDevices", kind = "query", response = ReadingDevicesListedOutput, response_variant = "ReadingDevicesListed")]
    ListReadingDevices {},
    #[operation(name = "listReadingAccounts", kind = "query", response = ReadingAccountsListedOutput, response_variant = "ReadingAccountsListed")]
    ListReadingAccounts {},
    #[operation(name = "listFromDevice", kind = "query", response = DeviceItemsListedOutput, response_variant = "DeviceItemsListed")]
    ListFromDevice { account_id: ReadingAccountId },
    #[operation(name = "connectReadingAccount", kind = "mutation", response = ReadingAccountConnectedOutput, response_variant = "ReadingAccountConnected")]
    ConnectReadingAccount { device: DeviceKey, code: String },
    #[operation(name = "saveReadingAccountSettings", kind = "mutation", response = ReadingAccountSavedOutput, response_variant = "ReadingAccountSaved")]
    SaveReadingAccountSettings {
        account_id: ReadingAccountId,
        folder: Option<String>,
        tag: Option<String>,
    },
    #[operation(name = "disconnectReadingAccount", kind = "mutation", response = ReadingAccountDisconnectedOutput, response_variant = "ReadingAccountDisconnected")]
    DisconnectReadingAccount { account_id: ReadingAccountId },
    #[operation(name = "reconnectReadingAccount", kind = "mutation", response = ReadingAccountReconnectedOutput, response_variant = "ReadingAccountReconnected")]
    ReconnectReadingAccount { account_id: ReadingAccountId, code: String },
    #[operation(name = "forgetReadingAccount", kind = "mutation", response = ReadingAccountForgottenOutput, response_variant = "ReadingAccountForgotten")]
    ForgetReadingAccount { account_id: ReadingAccountId },
    #[operation(name = "sendToDevice", kind = "mutation", response = DocumentSentOutput, response_variant = "DocumentSent")]
    SendToDevice {
        origin: Origin,
        account_id: ReadingAccountId,
        path: PathBuf,
    },
    #[operation(name = "handOffDocument", kind = "mutation", response = DocumentHandedOffOutput, response_variant = "DocumentHandedOff")]
    HandOffDocument {
        origin: Origin,
        account_id: ReadingAccountId,
        path: PathBuf,
        reference: String,
    },
    #[operation(name = "listDeliveries", kind = "query", response = DeliveriesListedOutput, response_variant = "DeliveriesListed")]
    ListDeliveries { origin: Origin },
    #[operation(name = "readDeliveryByReference", kind = "query", response = DeliveryReadOutput, response_variant = "DeliveryRead")]
    ReadDeliveryByReference { reference: String },
    #[operation(name = "cancelDelivery", kind = "mutation", response = DeliveryCancelledOutput, response_variant = "DeliveryCancelled")]
    CancelDelivery { delivery_id: DeliveryId },
    #[operation(name = "retryDelivery", kind = "mutation", response = DeliveryRetriedOutput, response_variant = "DeliveryRetried")]
    RetryDelivery { delivery_id: DeliveryId },
    #[operation(name = "forgetReadingOrigin", kind = "mutation", response = OriginForgottenOutput, response_variant = "OriginForgotten")]
    ForgetReadingOrigin { origin: Origin },
    #[serde(skip)]
    StartRuntime,
    #[serde(skip)]
    StopRuntime,
}

#[aves::bus_responses]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ReadingResponse {
    ReadingDevicesListed {
        devices: Vec<DeviceKey>,
    },
    ReadingAccountsListed {
        accounts: Vec<ReadingAccount>,
    },
    DeviceItemsListed {
        items: Vec<DeviceItem>,
    },
    ReadingAccountConnected {
        account: ReadingAccount,
    },
    ReadingAccountSaved {
        account: ReadingAccount,
    },
    ReadingAccountDisconnected {
        account: ReadingAccount,
    },
    ReadingAccountReconnected {
        account: ReadingAccount,
    },
    ReadingAccountForgotten,
    DocumentSent {
        delivery: Delivery,
    },
    DocumentHandedOff {
        delivery: Delivery,
    },
    DeliveriesListed {
        deliveries: Vec<Delivery>,
    },
    DeliveryRead {
        delivery: Option<Delivery>,
    },
    DeliveryCancelled {
        delivery: Delivery,
    },
    DeliveryRetried {
        delivery: Delivery,
    },
    OriginForgotten,
    #[serde(skip)]
    RuntimeStarted,
    #[serde(skip)]
    RuntimeStopped,
}

/// Reading state invalidations and successfully returned documents.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ReadingBroadcast {
    DocumentReturned {
        delivery_id: DeliveryId,
        origin: Origin,
        document_id: String,
    },
    AccountsChanged,
    DeliveriesChanged {
        origin: Origin,
    },
}
