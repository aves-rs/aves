use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use rmapi::kind::Document;
use rmapi::platform::native::{NativeBody, NativePlatform};
use rmapi::{
    BodyKind, Client, ClientFiles, ClientOptions, ConnectCode, Destination, DeviceToken, DocumentBody, DocumentOptions,
    ItemId, ItemKind, Parent, RegisterOptions,
};
use zeroize::Zeroizing;

use super::super::{CompletionState, DevicePlugin, PairedAccount, PluginError, ReturnError, UploadError};
use super::RemarkableClient;
use super::returns;
use crate::reading::types::{DeviceItem, DeviceItemKind, DeviceKey, RemoteDocumentId};

const UPLOAD_LIMIT: usize = 64 * 1024 * 1024;

pub(in crate::reading::plugins) struct Plugin;

fn client(token: &str) -> Result<RemarkableClient, PluginError> {
    let token = DeviceToken::parse(token).map_err(|_| PluginError)?;
    Ok(Client::new(
        NativePlatform::default(),
        &token,
        &ClientOptions::default(),
    ))
}

// A folder path is absolute from the account root; a single component matches its name.
fn folder_matches(parent: Parent, configured: &str, folders: &HashMap<ItemId, (String, Parent, bool)>) -> bool {
    let Parent::Folder(mut id) = parent else {
        return false;
    };
    let mut names = Vec::new();
    let mut seen = HashSet::new();
    loop {
        if !seen.insert(id) {
            return false;
        }
        let Some((name, next, deleted)) = folders.get(&id) else {
            return false;
        };
        if *deleted {
            return false;
        }
        names.push(name.as_str());
        match next {
            Parent::Root => break,
            Parent::Trash => return false,
            Parent::Folder(next) => id = *next,
        }
    }
    let configured = configured.trim_matches('/');
    if configured.is_empty() {
        return false;
    }
    if !configured.contains('/') {
        return names[0] == configured;
    }
    names.reverse();
    names.join("/") == configured
}

fn missing(deleted: Option<bool>, parent: Parent) -> bool {
    deleted == Some(true) || parent == Parent::Trash
}

fn tag_matches(configured: Option<&str>, tags: impl Iterator<Item = impl AsRef<str>>) -> bool {
    configured.is_some_and(|wanted| !wanted.is_empty() && tags.into_iter().any(|tag| tag.as_ref() == wanted))
}

fn completion_state(folder: bool, tag: bool) -> CompletionState {
    if folder || tag {
        CompletionState::Complete
    } else {
        CompletionState::Pending
    }
}

struct ListedEntry {
    id: ItemId,
    name: String,
    parent: Parent,
    kind: ItemKind,
    deleted: bool,
}

fn visible_items(entries: Vec<ListedEntry>) -> Vec<DeviceItem> {
    let index: HashMap<_, _> = entries.iter().map(|entry| (entry.id, entry)).collect();
    entries
        .iter()
        .filter_map(|entry| {
            let kind = match entry.kind {
                ItemKind::Document => DeviceItemKind::Document,
                ItemKind::Folder => DeviceItemKind::Folder,
                _ => return None,
            };
            if entry.deleted {
                return None;
            }
            let mut seen = HashSet::from([entry.id]);
            let mut current = entry.parent;
            let mut cyclic = false;
            loop {
                match current {
                    Parent::Root => break,
                    Parent::Trash => return None,
                    Parent::Folder(id) => {
                        if !seen.insert(id) {
                            cyclic = true;
                            break;
                        }
                        let Some(ancestor) = index.get(&id) else {
                            break;
                        };
                        if ancestor.deleted || ancestor.parent == Parent::Trash {
                            return None;
                        }
                        current = ancestor.parent;
                    }
                }
            }
            let parent = match entry.parent {
                Parent::Folder(id)
                    if !cyclic
                        && index
                            .get(&id)
                            .is_some_and(|parent| parent.kind == ItemKind::Folder && !parent.deleted) =>
                {
                    Some(RemoteDocumentId(id.to_string()))
                }
                _ => None,
            };
            Some(DeviceItem {
                id: RemoteDocumentId(entry.id.to_string()),
                name: entry.name.clone(),
                parent,
                kind,
            })
        })
        .collect()
}

#[async_trait]
impl DevicePlugin for Plugin {
    fn device(&self) -> DeviceKey {
        DeviceKey("remarkable".into())
    }

    async fn pair(&self, code: &str) -> Result<PairedAccount, PluginError> {
        let code = ConnectCode::parse(code).map_err(|_| PluginError)?;
        let token = DeviceToken::register(
            &NativePlatform::default(),
            code,
            &ClientOptions::default(),
            &RegisterOptions::default(),
        )
        .await
        .map_err(|_| PluginError)?;
        let identity = token.account().as_str().to_owned();
        Ok(PairedAccount {
            token: Zeroizing::new(token.into_inner()),
            identity,
        })
    }

    fn identity(&self, token: &str) -> Result<String, PluginError> {
        Ok(DeviceToken::parse(token)
            .map_err(|_| PluginError)?
            .account()
            .as_str()
            .to_owned())
    }

    async fn upload(&self, token: &str, name: &str, body: Vec<u8>) -> Result<RemoteDocumentId, UploadError> {
        if body.len() > UPLOAD_LIMIT {
            return Err(UploadError::NotStarted);
        }
        let client = client(token).map_err(|_| UploadError::NotStarted)?;
        client
            .list_refs()
            .await
            .map_err(|_| UploadError::NotStarted)?;
        let bytes = NativeBody::from_bytes(body);
        let document = client
            .create_document(
                name,
                DocumentBody::Given {
                    body: &bytes,
                    kind: BodyKind::Pdf,
                },
                Destination::Root,
                &DocumentOptions::default(),
            )
            .await
            .map_err(|_| UploadError::Unknown)?;
        Ok(RemoteDocumentId(document.id().to_string()))
    }

    async fn list(&self, token: &str) -> Result<Vec<DeviceItem>, PluginError> {
        let listing = client(token)?.list_items().await.map_err(|_| PluginError)?;
        let unreadable = listing.unreadable().len();
        if unreadable > 0 {
            tracing::warn!(count = unreadable, "device items could not be read");
        }
        let entries = listing
            .items()
            .iter()
            .map(|item| {
                let metadata = item.metadata();
                ListedEntry {
                    id: item.item().id(),
                    name: metadata.name().to_owned(),
                    parent: metadata.parent(),
                    kind: metadata.kind(),
                    deleted: metadata.deleted() == Some(true),
                }
            })
            .collect();
        Ok(visible_items(entries))
    }

    async fn completion(
        &self,
        token: &str,
        id: &RemoteDocumentId,
        folder: Option<&str>,
        tag: Option<&str>,
    ) -> Result<CompletionState, PluginError> {
        let id = ItemId::parse(&id.0).map_err(|_| PluginError)?;
        let client = client(token)?;
        let refs: HashMap<_, _> = client
            .list_refs()
            .await
            .map_err(|_| PluginError)?
            .map(|item| (item.id(), item))
            .collect();
        let Some(&item) = refs.get(&id) else {
            return Ok(CompletionState::Missing);
        };
        let metadata = client.metadata(item).await.map_err(|_| PluginError)?;
        if missing(metadata.deleted(), metadata.parent()) {
            return Ok(CompletionState::Missing);
        }
        if metadata.kind() != ItemKind::Document {
            return Err(PluginError);
        }
        let mut parent = metadata.parent();
        let mut folders = HashMap::new();
        while let Parent::Folder(id) = parent {
            if folders.contains_key(&id) {
                return Err(PluginError);
            }
            let ancestor = *refs.get(&id).ok_or(PluginError)?;
            let metadata = client.metadata(ancestor).await.map_err(|_| PluginError)?;
            if missing(metadata.deleted(), metadata.parent()) {
                return Ok(CompletionState::Missing);
            }
            if metadata.kind() != ItemKind::Folder {
                return Err(PluginError);
            }
            parent = metadata.parent();
            folders.insert(id, (metadata.name().to_owned(), parent, false));
        }
        let folder_done = folder.is_some_and(|folder| folder_matches(metadata.parent(), folder, &folders));
        if folder_done {
            return Ok(completion_state(true, false));
        }
        let Some(tag) = tag else {
            return Ok(completion_state(false, false));
        };
        let document = client
            .check_kind::<Document>(item)
            .await
            .map_err(|_| PluginError)?;
        let content = client.content(document).await.map_err(|_| PluginError)?;
        Ok(completion_state(
            false,
            tag_matches(Some(tag), content.tags().into_iter().flat_map(|tags| tags.names())),
        ))
    }

    async fn return_document(&self, token: &str, id: &RemoteDocumentId) -> Result<Vec<u8>, ReturnError> {
        let client = client(token).map_err(|_| ReturnError::Unavailable)?;
        returns::return_document(&client, id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn listed(id: ItemId, parent: Parent, kind: ItemKind) -> ListedEntry {
        ListedEntry {
            id,
            name: "item".into(),
            parent,
            kind,
            deleted: false,
        }
    }

    #[test]
    fn trashed_item_is_omitted() {
        let a = id("00000000-0000-0000-0000-000000000001");
        assert!(visible_items(vec![listed(a, Parent::Trash, ItemKind::Document)]).is_empty());
    }

    #[test]
    fn item_inside_trashed_folder_is_omitted() {
        let a = id("00000000-0000-0000-0000-000000000001");
        let b = id("00000000-0000-0000-0000-000000000002");
        assert!(
            visible_items(vec![
                listed(a, Parent::Trash, ItemKind::Folder),
                listed(b, Parent::Folder(a), ItemKind::Document)
            ])
            .is_empty()
        );
    }

    #[test]
    fn nested_item_keeps_parent() {
        let a = id("00000000-0000-0000-0000-000000000001");
        let b = id("00000000-0000-0000-0000-000000000002");
        let items = visible_items(vec![
            listed(a, Parent::Root, ItemKind::Folder),
            listed(b, Parent::Folder(a), ItemKind::Document),
        ]);
        assert_eq!(items[1].parent, Some(RemoteDocumentId(a.to_string())));
    }

    #[test]
    fn unreadable_parent_leaves_item_at_root() {
        let a = id("00000000-0000-0000-0000-000000000001");
        let b = id("00000000-0000-0000-0000-000000000002");
        let items = visible_items(vec![listed(b, Parent::Folder(a), ItemKind::Document)]);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].parent, None);
    }

    fn id(value: &str) -> ItemId {
        ItemId::parse(value).unwrap()
    }
    fn folders() -> (ItemId, HashMap<ItemId, (String, Parent, bool)>) {
        let a = id("00000000-0000-0000-0000-000000000001");
        let b = id("00000000-0000-0000-0000-000000000002");
        (
            b,
            HashMap::from([
                (a, ("Reading".into(), Parent::Root, false)),
                (b, ("Done".into(), Parent::Folder(a), false)),
            ]),
        )
    }
    #[test]
    fn folder_name_matches() {
        let (id, folders) = folders();
        assert!(folder_matches(Parent::Folder(id), "Done", &folders));
    }
    #[test]
    fn folder_path_matches() {
        let (id, folders) = folders();
        assert!(folder_matches(Parent::Folder(id), "/Reading/Done", &folders));
    }
    #[test]
    fn folder_path_must_match_from_root() {
        let (id, folders) = folders();
        assert!(!folder_matches(Parent::Folder(id), "Other/Done", &folders));
    }
    #[test]
    fn folder_cycle_does_not_match() {
        let id = id("00000000-0000-0000-0000-000000000001");
        let folders = HashMap::from([(id, ("Done".into(), Parent::Folder(id), false))]);
        assert!(!folder_matches(Parent::Folder(id), "Done", &folders));
    }
    #[test]
    fn deleted_ancestor_does_not_match() {
        let (id, mut folders) = folders();
        let ancestor = match folders[&id].1 {
            Parent::Folder(parent) => parent,
            _ => unreachable!(),
        };
        folders.get_mut(&ancestor).unwrap().2 = true;
        assert!(!folder_matches(Parent::Folder(id), "Done", &folders));
    }
    #[test]
    fn tag_alone_matches() {
        assert!(tag_matches(Some("Done"), ["Done"].into_iter()));
    }
    #[test]
    fn folder_alone_completes() {
        assert_eq!(completion_state(true, false), CompletionState::Complete);
    }
    #[test]
    fn tag_alone_completes() {
        assert_eq!(completion_state(false, true), CompletionState::Complete);
    }
    #[test]
    fn tag_is_case_sensitive() {
        assert!(!tag_matches(Some("Done"), ["done"].into_iter()));
    }
    #[test]
    fn absent_tag_does_not_match() {
        assert!(!tag_matches(None, ["Done"].into_iter()));
    }
    #[test]
    fn trash_is_missing() {
        assert!(missing(None, Parent::Trash));
    }
    #[test]
    fn deleted_is_missing() {
        assert!(missing(Some(true), Parent::Root));
    }
    #[test]
    fn active_root_is_not_missing() {
        assert!(!missing(Some(false), Parent::Root));
    }
}
