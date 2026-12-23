use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use aves::utils::uuid::SpectaUuid;
use uuid::Uuid;
use zeroize::Zeroizing;

use super::database::{HooksStore, HooksStoreError};
use super::error::HooksError;
use super::intake::PublishedSource;
use super::types::{
    EditHookSource, HookDiscovery, HookEndpoint, HookEventFilter, HookLookup, HookSource, HookSourceSummary,
    NewHookSource,
};

/// Listener facts supplied by the actor, which owns the listener lifecycle.
#[derive(Debug, Clone, Copy)]
pub(super) struct ListenerState {
    pub(super) server_running: bool,
    pub(super) endpoint_configured: bool,
    pub(super) listener_bound: bool,
}

/// Memory-only secret material and generations retained across removal.
#[derive(Default)]
pub(super) struct SourceSecretState {
    secrets: HashMap<String, Arc<Zeroizing<Vec<u8>>>>,
    generations: HashMap<String, u64>,
    counter: u64,
}

impl fmt::Debug for SourceSecretState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SourceSecretState(<redacted>)")
    }
}

fn store_error(error: HooksStoreError) -> HooksError {
    tracing::warn!(%error, "hooks store operation failed");
    match error {
        HooksStoreError::NotFound => HooksError::UnknownSource,
        _ => HooksError::Store,
    }
}

fn validate(repository: &str, filter: &HookEventFilter, secret_ref: &str) -> Result<(), HooksError> {
    let valid_part = |part: &str| {
        !part.is_empty()
            && part != "."
            && part != ".."
            && part
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    };
    if !repository
        .split_once('/')
        .is_some_and(|(owner, name)| valid_part(owner) && valid_part(name))
    {
        return Err(HooksError::InvalidSourceSettings {
            reason: "repository must be owner/repository".into(),
        });
    }
    filter.validate()?;
    if secret_ref.trim().is_empty() {
        return Err(HooksError::MissingSecretReference);
    }
    Ok(())
}

/// Actor-owned registry. Changes enter the live map only after a store commit.
pub(super) struct HooksSourceRegistry {
    store: HooksStore,
    sources: Option<HashMap<SpectaUuid, HookSource>>,
    secrets: SourceSecretState,
}

impl HooksSourceRegistry {
    pub(super) async fn maintain(&self) {
        self.store.maintain().await;
    }

    pub(super) fn new(store: HooksStore) -> Self {
        Self {
            store,
            sources: None,
            secrets: SourceSecretState::default(),
        }
    }

    pub(super) async fn load(&mut self) -> Result<(), HooksError> {
        match self.store.list_sources().await {
            Ok(sources) => {
                self.sources = Some(
                    sources
                        .into_iter()
                        .map(|source| (source.id, source))
                        .collect(),
                );
                Ok(())
            }
            Err(error) => {
                self.sources = None;
                Err(store_error(error))
            }
        }
    }

    fn sources(&self) -> Result<&HashMap<SpectaUuid, HookSource>, HooksError> {
        self.sources.as_ref().ok_or(HooksError::Store)
    }

    fn apply(&mut self, source: HookSource) {
        // Mutations check that the map is loaded before their first await.
        self.sources
            .as_mut()
            .expect("sources loaded")
            .insert(source.id, source);
    }

    pub(super) fn list_sources(&self) -> Result<Vec<HookSource>, HooksError> {
        let mut sources: Vec<_> = self.sources()?.values().cloned().collect();
        sources.sort_by_key(|source| source.id.0);
        Ok(sources)
    }

    pub(super) async fn create_source(&mut self, input: NewHookSource) -> Result<HookSource, HooksError> {
        self.sources()?;
        validate(&input.repository, &input.event_filter, &input.secret_ref)?;
        let source = HookSource {
            id: SpectaUuid(Uuid::new_v4()),
            display_name: input.display_name,
            provider: input.provider,
            repository: input.repository,
            event_filter: input.event_filter,
            enabled: input.enabled,
            secret_ref: input.secret_ref,
            version: 1,
        };
        self.store
            .insert_source(&source)
            .await
            .map_err(store_error)?;
        self.apply(source.clone());
        Ok(source)
    }

    fn source(&self, id: SpectaUuid) -> Result<HookSource, HooksError> {
        self.sources()?
            .get(&id)
            .cloned()
            .ok_or(HooksError::UnknownSource)
    }

    pub(super) async fn edit_source(
        &mut self,
        id: SpectaUuid,
        input: EditHookSource,
    ) -> Result<HookSource, HooksError> {
        let mut source = self.source(id)?;
        validate(&input.repository, &input.event_filter, &input.secret_ref)?;
        source.display_name = input.display_name;
        source.provider = input.provider;
        source.repository = input.repository;
        source.event_filter = input.event_filter;
        source.secret_ref = input.secret_ref;
        let source = self
            .store
            .update_source(&source)
            .await
            .map_err(store_error)?;
        self.apply(source.clone());
        Ok(source)
    }

    pub(super) async fn set_source_enabled(&mut self, id: SpectaUuid, enabled: bool) -> Result<HookSource, HooksError> {
        let mut source = self.source(id)?;
        source.enabled = enabled;
        let source = self
            .store
            .update_source(&source)
            .await
            .map_err(store_error)?;
        self.apply(source.clone());
        Ok(source)
    }

    pub(super) async fn delete_source(&mut self, id: SpectaUuid) -> Result<(), HooksError> {
        self.source(id)?;
        self.store.delete_source(id.0).await.map_err(store_error)?;
        self.sources.as_mut().expect("sources loaded").remove(&id);
        Ok(())
    }

    pub(super) async fn get_endpoint(&self) -> Result<Option<HookEndpoint>, HooksError> {
        self.sources()?;
        self.store.get_endpoint().await.map_err(store_error)
    }

    pub(super) async fn set_endpoint(&mut self, endpoint: &HookEndpoint) -> Result<(), HooksError> {
        self.sources()?;
        self.store.set_endpoint(endpoint).await.map_err(store_error)
    }

    pub(super) async fn clear_endpoint(&mut self) -> Result<(), HooksError> {
        self.sources()?;
        self.store.delete_endpoint().await.map_err(store_error)
    }

    pub(super) async fn supply_secret(
        &mut self,
        reference: String,
        secret: Zeroizing<String>,
    ) -> Result<Vec<HookSource>, HooksError> {
        self.sources()?;
        if reference.trim().is_empty() {
            return Err(HooksError::MissingSecretReference);
        }
        if secret.is_empty() {
            return Err(HooksError::InvalidSourceSettings {
                reason: "secret must not be empty".into(),
            });
        }
        let generation = self
            .secrets
            .counter
            .checked_add(1)
            .ok_or(HooksError::Store)?;
        let sources = self
            .store
            .advance_secret_versions(&reference)
            .await
            .map_err(store_error)?;
        for source in &sources {
            self.apply(source.clone());
        }
        self.secrets.counter = generation;
        self.secrets
            .generations
            .insert(reference.clone(), generation);
        self.secrets
            .secrets
            .insert(reference, Arc::new(Zeroizing::new(secret.as_bytes().to_vec())));
        Ok(sources)
    }

    pub(super) async fn remove_secret(&mut self, reference: &str) -> Result<Vec<HookSource>, HooksError> {
        self.sources()?;
        if reference.trim().is_empty() {
            return Err(HooksError::MissingSecretReference);
        }
        let generation = self
            .secrets
            .counter
            .checked_add(1)
            .ok_or(HooksError::Store)?;
        let sources = self
            .store
            .advance_secret_versions(reference)
            .await
            .map_err(store_error)?;
        for source in &sources {
            self.apply(source.clone());
        }
        self.secrets.counter = generation;
        self.secrets
            .generations
            .insert(reference.to_owned(), generation);
        self.secrets.secrets.remove(reference);
        Ok(sources)
    }

    fn available(&self, source: &HookSource, listener: ListenerState) -> bool {
        listener.server_running
            && listener.endpoint_configured
            && listener.listener_bound
            && source.enabled
            && self.secrets.secrets.contains_key(&source.secret_ref)
    }

    pub(super) fn discovery(&self, listener: ListenerState) -> HookDiscovery {
        if !listener.server_running || !listener.listener_bound {
            return HookDiscovery::Unavailable;
        }
        match self.list_sources() {
            Ok(sources) => HookDiscovery::Available {
                sources: sources
                    .into_iter()
                    .map(|source| HookSourceSummary {
                        id: source.id,
                        display_name: source.display_name.clone(),
                        provider: source.provider,
                        repository: source.repository.clone(),
                        version: source.version,
                        available: self.available(&source, listener),
                    })
                    .collect(),
            },
            Err(_) => HookDiscovery::Unavailable,
        }
    }

    pub(super) fn lookup(&self, id: SpectaUuid, listener: ListenerState) -> Result<HookLookup, HooksError> {
        Ok(match self.sources()?.get(&id) {
            Some(source) => HookLookup::Found {
                available: self.available(source, listener),
                version: source.version,
            },
            None => HookLookup::UnknownSource,
        })
    }

    pub(super) fn published_sources(&self, listener: ListenerState) -> HashMap<SpectaUuid, PublishedSource> {
        let Some(sources) = &self.sources else {
            return HashMap::new();
        };
        sources
            .values()
            .map(|source| {
                let published = PublishedSource {
                    id: source.id,
                    available: self.available(source, listener),
                    version: source.version,
                    secret_generation: self
                        .secrets
                        .generations
                        .get(&source.secret_ref)
                        .copied()
                        .unwrap_or(0),
                    secret: self.secrets.secrets.get(&source.secret_ref).cloned(),
                    repository: source.repository.clone(),
                    event_filter: source.event_filter.clone(),
                };
                (published.id, published)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hooks::types::{HookEventKind, HookProvider};

    fn listener() -> ListenerState {
        ListenerState {
            server_running: true,
            endpoint_configured: true,
            listener_bound: true,
        }
    }

    fn new_source() -> NewHookSource {
        NewHookSource {
            display_name: "source".into(),
            provider: HookProvider::GitHub,
            repository: "owner/repo".into(),
            event_filter: HookEventFilter {
                kinds: vec![HookEventKind::PullRequestOpened],
            },
            enabled: true,
            secret_ref: "shared".into(),
        }
    }

    fn edit_source() -> EditHookSource {
        let source = new_source();
        EditHookSource {
            display_name: source.display_name,
            provider: source.provider,
            repository: source.repository,
            event_filter: source.event_filter,
            secret_ref: source.secret_ref,
        }
    }

    #[tokio::test]
    async fn discovery_requires_loaded_inventory() {
        let dir = tempfile::tempdir().unwrap();
        let store = HooksStore::open(dir.path()).await.unwrap();
        let mut registry = HooksSourceRegistry::new(store);
        assert!(matches!(registry.discovery(listener()), HookDiscovery::Unavailable));
        assert!(matches!(registry.list_sources(), Err(HooksError::Store)));
        registry.load().await.unwrap();
        assert_eq!(
            registry.discovery(listener()),
            HookDiscovery::Available { sources: vec![] }
        );
    }

    #[tokio::test]
    async fn committed_changes_advance_versions_and_fence_secrets() {
        let dir = tempfile::tempdir().unwrap();
        let store = HooksStore::open(dir.path()).await.unwrap();
        let mut registry = HooksSourceRegistry::new(store);
        registry.load().await.unwrap();

        let source = registry.create_source(new_source()).await.unwrap();
        let second = registry.create_source(new_source()).await.unwrap();
        assert_eq!(source.version, 1);
        assert_eq!(second.version, 1);
        assert!(matches!(
            registry
                .supply_secret("shared".into(), Zeroizing::new(String::new()))
                .await,
            Err(HooksError::InvalidSourceSettings { .. })
        ));
        assert_eq!(registry.source(source.id).unwrap().version, 1);
        assert_eq!(
            registry
                .store
                .get_source(source.id.0)
                .await
                .unwrap()
                .unwrap()
                .version,
            1
        );

        assert_eq!(
            registry
                .edit_source(source.id, edit_source())
                .await
                .unwrap()
                .version,
            2
        );
        assert_eq!(
            registry
                .set_source_enabled(source.id, true)
                .await
                .unwrap()
                .version,
            3
        );
        assert_eq!(
            registry
                .set_source_enabled(source.id, false)
                .await
                .unwrap()
                .version,
            4
        );
        registry
            .set_endpoint(&HookEndpoint {
                address: "127.0.0.1:0".into(),
            })
            .await
            .unwrap();
        assert_eq!(registry.source(source.id).unwrap().version, 4);
        registry
            .supply_secret("shared".into(), Zeroizing::new("first".into()))
            .await
            .unwrap();
        assert_eq!(registry.source(source.id).unwrap().version, 5);
        assert_eq!(registry.source(second.id).unwrap().version, 2);
        let first_generation = registry.published_sources(listener())[&source.id].secret_generation;
        assert_eq!(
            registry
                .set_source_enabled(source.id, true)
                .await
                .unwrap()
                .version,
            6
        );
        assert!(matches!(
            registry.lookup(source.id, listener()).unwrap(),
            HookLookup::Found {
                available: true,
                version: 6
            }
        ));

        registry.remove_secret("shared").await.unwrap();
        assert_eq!(registry.source(source.id).unwrap().version, 7);
        assert_eq!(registry.source(second.id).unwrap().version, 3);
        let removed = registry.published_sources(listener());
        let removed_generation = removed[&source.id].secret_generation;
        assert_ne!(first_generation, removed_generation);
        assert!(!removed[&source.id].available);
        assert!(removed[&source.id].secret.is_none());
        registry
            .supply_secret("shared".into(), Zeroizing::new("second".into()))
            .await
            .unwrap();
        let replaced = registry.published_sources(listener());
        assert_eq!(replaced[&source.id].version, 8);
        assert!(replaced[&source.id].available);
        assert_ne!(replaced[&source.id].secret_generation, first_generation);
        assert_ne!(replaced[&source.id].secret_generation, removed_generation);
        assert_eq!(registry.source(second.id).unwrap().version, 4);
    }
}
