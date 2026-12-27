mod remarkable;

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use zeroize::Zeroizing;

use super::types::{DeviceItem, DeviceKey, RemoteDocumentId};

/// Pairing result; the secret must not be formatted or logged.
pub(crate) struct PairedAccount {
    pub(crate) token: Zeroizing<String>,
    pub(crate) identity: String,
}

/// Opaque plugin failure; never carries provider error text or credentials.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PluginError;

/// Upload failures distinguish a known non-start from an ambiguous outcome.
pub(crate) enum UploadError {
    NotStarted,
    Unknown,
}

/// Completion observation for an exact remote document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CompletionState {
    Complete,
    Pending,
    Missing,
}

/// Return failures distinguish unavailable content from unreproducible marks.
pub(crate) enum ReturnError {
    Unavailable,
    MarksNotReproduced,
}

/// The only operations a device implementation exposes to Reading.
#[async_trait]
pub(crate) trait DevicePlugin: Send + Sync {
    fn device(&self) -> DeviceKey;
    async fn pair(&self, code: &str) -> Result<PairedAccount, PluginError>;
    fn identity(&self, token: &str) -> Result<String, PluginError>;
    async fn upload(&self, token: &str, name: &str, body: Vec<u8>) -> Result<RemoteDocumentId, UploadError>;
    /// Return readable items in the account.
    async fn list(&self, token: &str) -> Result<Vec<DeviceItem>, PluginError>;
    async fn completion(
        &self,
        token: &str,
        id: &RemoteDocumentId,
        folder: Option<&str>,
        tag: Option<&str>,
    ) -> Result<CompletionState, PluginError>;
    async fn return_document(&self, token: &str, id: &RemoteDocumentId) -> Result<Vec<u8>, ReturnError>;
}

/// Registry of implementations by their opaque device identity.
pub(crate) struct PluginRegistry {
    plugins: HashMap<DeviceKey, Arc<dyn DevicePlugin>>,
}

impl PluginRegistry {
    pub(crate) fn builtin() -> Self {
        Self::new(vec![Arc::new(remarkable::Plugin)])
    }

    pub(crate) fn new(plugins: Vec<Arc<dyn DevicePlugin>>) -> Self {
        Self {
            plugins: plugins
                .into_iter()
                .map(|plugin| (plugin.device(), plugin))
                .collect(),
        }
    }

    pub(crate) fn get(&self, device: &DeviceKey) -> Option<Arc<dyn DevicePlugin>> {
        self.plugins.get(device).cloned()
    }

    pub(crate) fn devices(&self) -> Vec<DeviceKey> {
        self.plugins.keys().cloned().collect()
    }
}
