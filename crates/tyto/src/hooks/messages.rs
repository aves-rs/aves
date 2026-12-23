//! Internal privileged Hooks requests and responses.

use aves::bus::BusRpcContext;
use aves::utils::uuid::SpectaUuid;
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;
use zeroize::Zeroizing;

use super::error::HooksError;
use super::types::{EditHookSource, HookDiscovery, HookEndpoint, HookLookup, HookReceipt, HookSource, NewHookSource};

pub(super) struct HooksRequest {
    pub(super) payload: HooksRequestPayload,
    pub(super) reply_to: oneshot::Sender<Result<HooksResponse, HooksError>>,
}

/// Hooks has no public operations; every request is runtime-internal.
#[aves::bus_requests(context = BusRpcContext, root_error = HooksError, domain_error = HooksError)]
#[derive(Clone, Serialize, Deserialize)]
pub enum HooksRequestPayload {
    #[privileged(reason = "Hooks runtime lifecycle is owned by Aves")]
    StartServer,
    #[privileged(reason = "Hooks runtime lifecycle is owned by Aves")]
    StopServer,
    #[privileged(reason = "Hooks source management is application-owned")]
    ListSources,
    #[privileged(reason = "Hooks source management is application-owned")]
    CreateSource { input: NewHookSource },
    #[privileged(reason = "Hooks source management is application-owned")]
    EditSource { id: SpectaUuid, input: EditHookSource },
    #[privileged(reason = "Hooks source management is application-owned")]
    EnableSource { id: SpectaUuid },
    #[privileged(reason = "Hooks source management is application-owned")]
    DisableSource { id: SpectaUuid },
    #[privileged(reason = "Hooks source management is application-owned")]
    DeleteSource { id: SpectaUuid },
    #[privileged(reason = "Hooks endpoint management is application-owned")]
    ReadEndpoint,
    #[privileged(reason = "Hooks endpoint management is application-owned")]
    SetEndpoint { endpoint: HookEndpoint },
    #[privileged(reason = "Hooks endpoint management is application-owned")]
    ClearEndpoint,
    #[privileged(reason = "Hooks secret supply is application-owned")]
    SupplySecret {
        secret_ref: String,
        #[serde(skip, default = "empty_secret")]
        secret: Zeroizing<String>,
    },
    #[privileged(reason = "Hooks secret removal is application-owned")]
    RemoveSecret { secret_ref: String },
    #[privileged(reason = "Hooks discovery is application-owned")]
    DiscoverSources,
    #[privileged(reason = "Hooks lookup is application-owned")]
    LookupSource { id: SpectaUuid },
    #[privileged(reason = "Hooks receipts are application-owned")]
    TakeReceipts { count: u32 },
}

fn empty_secret() -> Zeroizing<String> {
    Zeroizing::new(String::new())
}

impl std::fmt::Debug for HooksRequestPayload {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SupplySecret { secret_ref, .. } => formatter
                .debug_struct("SupplySecret")
                .field("secret_ref", secret_ref)
                .field("secret", &"<redacted>")
                .finish(),
            other => formatter
                .debug_tuple("HooksRequestPayload")
                .field(&std::mem::discriminant(other))
                .finish(),
        }
    }
}

/// Responses to privileged Hooks requests.
#[aves::bus_responses]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum HooksResponse {
    Success,
    Sources { sources: Vec<HookSource> },
    Source { source: HookSource },
    Endpoint { endpoint: Option<HookEndpoint> },
    Discovery { discovery: HookDiscovery },
    Lookup { lookup: HookLookup },
    Receipts { receipts: Vec<HookReceipt> },
}

/// Uninhabited registration marker; Hooks emits no broadcasts.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum HooksBroadcast {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_input_is_zeroizing_and_payload_skips_and_redacts_it() {
        let input = SupplySecretInput {
            secret_ref: "example".into(),
            secret: Zeroizing::new("sensitive-value".into()),
        };
        let payload = HooksRequestPayload::from(input);
        assert!(!format!("{payload:?}").contains("sensitive-value"));
        let serialized = serde_json::to_string(&payload).unwrap();
        assert!(!serialized.contains("sensitive-value"));
        let restored: HooksRequestPayload = serde_json::from_str(&serialized).unwrap();
        match restored {
            HooksRequestPayload::SupplySecret { secret, .. } => assert!(secret.is_empty()),
            _ => panic!("expected secret supply"),
        }
    }

    #[test]
    fn receipt_input_carries_count() {
        let payload = HooksRequestPayload::from(TakeReceiptsInput { count: 7 });
        assert!(matches!(payload, HooksRequestPayload::TakeReceipts { count: 7 }));
    }
}
