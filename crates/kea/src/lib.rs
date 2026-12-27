//! Knowledge notes, search, JSON Data, and Canvas dashboards on the Aves runtime.

mod knowledge;
mod reading;

pub use reading::domain::ReadingDomain;
pub use reading::messages::{
    CancelDeliveryInput, ConnectReadingAccountInput, DeliveriesListedOutput, DeliveryCancelledOutput,
    DeliveryReadOutput, DeliveryRetriedOutput, DeviceItemsListedOutput, DisconnectReadingAccountInput,
    DocumentHandedOffOutput, DocumentSentOutput, ForgetReadingAccountInput, ForgetReadingOriginInput,
    HandOffDocumentInput, ListDeliveriesInput, ListFromDeviceInput, ListReadingAccountsInput, ListReadingDevicesInput,
    OriginForgottenOutput, ReadDeliveryByReferenceInput, ReadingAccountConnectedOutput,
    ReadingAccountDisconnectedOutput, ReadingAccountForgottenOutput, ReadingAccountReconnectedOutput,
    ReadingAccountSavedOutput, ReadingAccountsListedOutput, ReadingBroadcast, ReadingDevicesListedOutput,
    ReconnectReadingAccountInput, RetryDeliveryInput, SaveReadingAccountSettingsInput, SendToDeviceInput,
    dispatch_cancel_delivery, dispatch_connect_reading_account, dispatch_disconnect_reading_account,
    dispatch_forget_reading_account, dispatch_forget_reading_origin, dispatch_hand_off_document,
    dispatch_list_deliveries, dispatch_list_from_device, dispatch_list_reading_accounts, dispatch_list_reading_devices,
    dispatch_read_delivery_by_reference, dispatch_reconnect_reading_account, dispatch_retry_delivery,
    dispatch_save_reading_account_settings, dispatch_send_to_device,
};

pub use reading::{
    AccountState, Delivery, DeliveryFailure, DeliveryId, DeliveryKind, DeliveryState, DeviceItem, DeviceItemKind,
    DeviceKey, Origin, OriginError, OriginGate, OriginPermit, ReadingAccount, ReadingAccountId, ReadingAppInput,
    ReadingCredentials, ReadingError, RemoteDocumentId, ReturnedDocument, ReturnedDocumentSink, SinkError,
};

pub use knowledge::{
    CreateKnowledgeInput, CreateKnowledgeRequest, DeleteKnowledgeInput, DeleteKnowledgeResult, GetKnowledgeInput,
    GetVaultStatsInput, KnowledgeBroadcast, KnowledgeConfig, KnowledgeContentType, KnowledgeCreatedOutput,
    KnowledgeDeletedOutput, KnowledgeDomain, KnowledgeError, KnowledgeFoundOutput, KnowledgeListedOutput,
    KnowledgeSearchedOutput, KnowledgeTreeListedOutput, KnowledgeUpdatedOutput, ListKnowledgeInput,
    ListKnowledgeTreeInput, RegisterVaultInput, SearchKnowledgeInput, SearchMode, UnregisterVaultInput,
    UpdateKnowledgeInput, UpsertDataInput, UpsertDataRequest, VaultCreateKnowledgeRequest, VaultIndexState,
    VaultKnowledge, VaultKnowledgeFilters, VaultKnowledgeSearchResponse, VaultKnowledgeSearchResult,
    VaultKnowledgeTreeEntry, VaultKnowledgeTreeEntryKind, VaultListKnowledgeRequest, VaultRegisteredOutput,
    VaultSearchKnowledgeRequest, VaultStats, VaultStatsFoundOutput, VaultUnregisteredOutput,
    VaultUpdateKnowledgeRequest, dispatch_create_knowledge, dispatch_delete_knowledge, dispatch_get_knowledge,
    dispatch_get_vault_stats, dispatch_list_knowledge, dispatch_list_knowledge_tree, dispatch_register_vault,
    dispatch_search_knowledge, dispatch_unregister_vault, dispatch_update_knowledge, dispatch_upsert_data,
    knowledge_operation_descriptors_with_root_error, knowledge_specta_operations,
};
