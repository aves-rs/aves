use std::collections::HashMap;

use uuid::Uuid;
use zeroize::Zeroizing;

use super::actor::{Actor, Outcome, Reply};
use super::delivery_store::DeliveryUpdate;
use super::messages::{ReadingBroadcast, ReadingResponse};
use super::plugins::{PairedAccount, PluginError};
use super::services::OriginError;
use super::types::{AccountState, DeliveryState, DeviceKey, ReadingAccount, ReadingAccountId, ReadingError};

type Response = Result<ReadingResponse, ReadingError>;

impl Actor {
    pub(super) async fn verified_token(&self, account_id: ReadingAccountId) -> Result<Zeroizing<String>, ReadingError> {
        let account = self
            .store
            .account(account_id)
            .await?
            .ok_or(ReadingError::UnknownAccount)?;
        if account.state == AccountState::Disconnected {
            return Err(ReadingError::AccountDisconnected);
        }
        if account.state != AccountState::Connected {
            return Err(ReadingError::AccountNotReady);
        }
        let token = self
            .credentials
            .read(account_id)
            .await
            .map_err(|_| ReadingError::Credentials)?;
        let valid = token
            .as_ref()
            .and_then(|token| {
                self.registry
                    .get(&account.device)
                    .and_then(|plugin| plugin.identity(token.as_str()).ok())
            })
            .is_some_and(|identity| identity == account.identity);
        if valid {
            return token.ok_or(ReadingError::AccountNotReady);
        }
        self.store
            .set_account_state(account_id, AccountState::NeedsReconnect)
            .await?;
        let _ = self
            .broadcasts
            .send(ReadingBroadcast::AccountsChanged)
            .await;
        Err(ReadingError::AccountNotReady)
    }

    pub(super) async fn list_devices(&self) -> Response {
        Ok(ReadingResponse::ReadingDevicesListed {
            devices: self.registry.devices(),
        })
    }

    pub(super) async fn list_accounts(&self) -> Response {
        Ok(ReadingResponse::ReadingAccountsListed {
            accounts: self.store.accounts().await?,
        })
    }

    pub(super) async fn list_from_device(&self, account_id: ReadingAccountId, reply: Reply) {
        let resolved = async {
            let account = self
                .store
                .account(account_id)
                .await?
                .ok_or(ReadingError::UnknownAccount)?;
            let plugin = self
                .registry
                .get(&account.device)
                .ok_or(ReadingError::UnknownDevice)?;
            let token = self.verified_token(account_id).await?;
            Ok::<_, ReadingError>((plugin, token))
        }
        .await;
        let (plugin, token) = match resolved {
            Ok(value) => value,
            Err(error) => {
                let _ = reply.send(Err(error));
                return;
            }
        };
        let network = self.network.clone();
        tokio::spawn(async move {
            let result = match network.acquire_owned().await {
                Ok(_permit) => plugin
                    .list(token.as_str())
                    .await
                    .map(|items| ReadingResponse::DeviceItemsListed { items }),
                Err(_) => Err(PluginError),
            }
            .map_err(|_| ReadingError::DeviceUnavailable);
            let _ = reply.send(result);
        });
    }

    pub(super) async fn save_settings(
        &self,
        id: ReadingAccountId,
        folder: Option<String>,
        tag: Option<String>,
    ) -> Response {
        fn clean(value: Option<String>) -> Option<String> {
            value.and_then(|value| {
                let value = value.trim();
                (!value.is_empty()).then(|| value.to_owned())
            })
        }
        self.store
            .update_settings(id, clean(folder), clean(tag))
            .await?;
        let account = self
            .store
            .account(id)
            .await?
            .ok_or(ReadingError::UnknownAccount)?;
        let _ = self
            .broadcasts
            .send(ReadingBroadcast::AccountsChanged)
            .await;
        Ok(ReadingResponse::ReadingAccountSaved { account })
    }

    pub(super) async fn disconnect(&self, id: ReadingAccountId) -> Response {
        self.store
            .account(id)
            .await?
            .ok_or(ReadingError::UnknownAccount)?;
        self.store
            .set_account_state(id, AccountState::Disconnected)
            .await?;
        let _ = self
            .broadcasts
            .send(ReadingBroadcast::AccountsChanged)
            .await;
        self.credentials
            .delete(id)
            .await
            .map_err(|_| ReadingError::Credentials)?;
        let account = self
            .store
            .account(id)
            .await?
            .ok_or(ReadingError::UnknownAccount)?;
        Ok(ReadingResponse::ReadingAccountDisconnected { account })
    }

    pub(super) async fn forget(&self, id: ReadingAccountId) -> Response {
        self.store
            .account(id)
            .await?
            .ok_or(ReadingError::UnknownAccount)?;
        self.store
            .set_account_state(id, AccountState::Disconnected)
            .await?;
        let _ = self
            .broadcasts
            .send(ReadingBroadcast::AccountsChanged)
            .await;
        for delivery in self.store.active_deliveries(Some(id)).await? {
            let _permit = match self.origins.admit(&delivery.origin).await {
                Ok(permit) => Some(permit),
                Err(OriginError::Gone) => None,
                Err(OriginError::Unavailable) => return Err(ReadingError::InvalidState),
            };
            self.staging.remove(delivery.id).await?;
            if self
                .store
                .transition(
                    delivery.id,
                    &[delivery.state],
                    DeliveryState::Cancelled,
                    DeliveryUpdate::default(),
                )
                .await?
            {
                let _ = self
                    .broadcasts
                    .send(ReadingBroadcast::DeliveriesChanged {
                        origin: delivery.origin,
                    })
                    .await;
            }
        }
        self.credentials
            .delete(id)
            .await
            .map_err(|_| ReadingError::Credentials)?;
        self.store.delete_account(id).await?;
        let _ = self
            .broadcasts
            .send(ReadingBroadcast::AccountsChanged)
            .await;
        Ok(ReadingResponse::ReadingAccountForgotten)
    }

    pub(super) fn connect(&self, device: DeviceKey, code: String, reply: Reply) {
        let Some(plugin) = self.registry.get(&device) else {
            let _ = reply.send(Err(ReadingError::UnknownDevice));
            return;
        };
        let network = self.network.clone();
        let outcomes = self.outcomes.clone();
        tokio::spawn(async move {
            let result = match network.acquire_owned().await {
                Ok(_permit) => plugin.pair(&code).await,
                Err(_) => Err(PluginError),
            };
            let _ = outcomes
                .send(Outcome::Paired {
                    target: None,
                    device,
                    result,
                    reply,
                })
                .await;
        });
    }

    pub(super) fn reconnect(&self, id: ReadingAccountId, code: String, reply: Reply) {
        let store = self.store.clone();
        let plugins: HashMap<_, _> = self
            .registry
            .devices()
            .into_iter()
            .filter_map(|device| self.registry.get(&device).map(|plugin| (device, plugin)))
            .collect();
        let network = self.network.clone();
        let outcomes = self.outcomes.clone();
        tokio::spawn(async move {
            let account = match store.account(id).await {
                Ok(Some(account)) => account,
                Ok(None) => {
                    let _ = reply.send(Err(ReadingError::UnknownAccount));
                    return;
                }
                Err(error) => {
                    let _ = reply.send(Err(error));
                    return;
                }
            };
            let device = account.device;
            let Some(plugin) = plugins.get(&device) else {
                let _ = reply.send(Err(ReadingError::UnknownDevice));
                return;
            };
            let result = match network.acquire_owned().await {
                Ok(_permit) => plugin.pair(&code).await,
                Err(_) => Err(PluginError),
            };
            let _ = outcomes
                .send(Outcome::Paired {
                    target: Some(id),
                    device,
                    result,
                    reply,
                })
                .await;
        });
    }

    pub(super) async fn finish_pairing(
        &self,
        target: Option<ReadingAccountId>,
        device: DeviceKey,
        result: Result<PairedAccount, PluginError>,
        reply: Reply,
    ) {
        let result = self.pairing_result(target, device, result).await;
        let _ = reply.send(result);
    }

    async fn pairing_result(
        &self,
        target: Option<ReadingAccountId>,
        device: DeviceKey,
        result: Result<PairedAccount, PluginError>,
    ) -> Response {
        let paired = result.map_err(|_| ReadingError::Pairing)?;
        let plugin = self
            .registry
            .get(&device)
            .ok_or(ReadingError::UnknownDevice)?;
        let identity = plugin
            .identity(paired.token.as_str())
            .map_err(|_| ReadingError::Pairing)?;
        if identity != paired.identity {
            return Err(ReadingError::IdentityMismatch);
        }
        let existing = if let Some(id) = target {
            let account = self
                .store
                .account(id)
                .await?
                .ok_or(ReadingError::UnknownAccount)?;
            if account.device != device || account.identity != identity {
                return Err(ReadingError::IdentityMismatch);
            }
            Some(account)
        } else {
            self.store.account_by_identity(&device, &identity).await?
        };
        let mut account = existing.unwrap_or_else(|| ReadingAccount {
            id: ReadingAccountId(Uuid::new_v4()),
            device,
            identity,
            folder: None,
            tag: None,
            state: AccountState::Disconnected,
        });
        if self.store.account(account.id).await?.is_none() {
            self.store.insert_account(&account).await?;
        }
        self.credentials
            .write(account.id, paired.token)
            .await
            .map_err(|_| ReadingError::Credentials)?;
        self.store
            .set_account_state(account.id, AccountState::Connected)
            .await?;
        account.state = AccountState::Connected;
        let _ = self
            .broadcasts
            .send(ReadingBroadcast::AccountsChanged)
            .await;
        Ok(if target.is_some() {
            ReadingResponse::ReadingAccountReconnected { account }
        } else {
            ReadingResponse::ReadingAccountConnected { account }
        })
    }
}
