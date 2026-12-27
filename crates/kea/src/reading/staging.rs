use std::io::Write;
use std::path::{Path, PathBuf};

use uuid::Uuid;

use super::types::{DeliveryId, ReadingError};

const MAX_PDF_BYTES: usize = 128 * 1024 * 1024;

#[derive(Clone)]
pub(super) struct Staging {
    directory: PathBuf,
}

impl Staging {
    pub(super) fn new(data_dir: &Path) -> Self {
        Self {
            directory: data_dir.join("reading-staging"),
        }
    }

    pub(super) async fn put(&self, id: DeliveryId, bytes: &[u8]) -> Result<(), ReadingError> {
        if bytes.len() > MAX_PDF_BYTES {
            return Err(ReadingError::Storage);
        }
        let directory = self.directory.clone();
        let path = self.path(id);
        let bytes = bytes.to_vec();
        tokio::task::spawn_blocking(move || {
            std::fs::create_dir_all(&directory).map_err(|_| ReadingError::Storage)?;
            let temporary = directory.join(Uuid::new_v4().to_string());
            let result = (|| -> std::io::Result<()> {
                let mut file = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&temporary)?;
                file.write_all(&bytes)?;
                file.sync_all()?;
                std::fs::rename(&temporary, path)?;
                #[cfg(unix)]
                std::fs::File::open(&directory)?.sync_all()?;
                Ok(())
            })();
            if result.is_err() {
                let _ = std::fs::remove_file(&temporary);
            }
            result.map_err(|_| ReadingError::Storage)
        })
        .await
        .map_err(|_| ReadingError::Storage)?
    }

    pub(super) async fn get(&self, id: DeliveryId) -> Result<Option<Vec<u8>>, ReadingError> {
        use std::io::Read;
        let path = self.path(id);
        tokio::task::spawn_blocking(move || {
            let file = match std::fs::File::open(path) {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(_) => return Err(ReadingError::Storage),
            };
            let mut bytes = Vec::new();
            file.take(MAX_PDF_BYTES as u64 + 1)
                .read_to_end(&mut bytes)
                .map_err(|_| ReadingError::Storage)?;
            if bytes.len() > MAX_PDF_BYTES {
                return Err(ReadingError::Storage);
            }
            Ok(Some(bytes))
        })
        .await
        .map_err(|_| ReadingError::Storage)?
    }

    pub(super) async fn remove(&self, id: DeliveryId) -> Result<(), ReadingError> {
        let path = self.path(id);
        tokio::task::spawn_blocking(move || match std::fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(_) => Err(ReadingError::Storage),
        })
        .await
        .map_err(|_| ReadingError::Storage)?
    }

    fn path(&self, id: DeliveryId) -> PathBuf {
        self.directory.join(id.0.to_string())
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;
    use uuid::Uuid;

    use super::Staging;
    use crate::reading::types::DeliveryId;

    #[tokio::test]
    async fn staged_bytes_survive_reopening() {
        let directory = tempdir().unwrap();
        let id = DeliveryId(Uuid::new_v4());
        let bytes = b"%PDF-1.7\n\0staged bytes\n%%EOF";
        Staging::new(directory.path()).put(id, bytes).await.unwrap();
        assert_eq!(
            Staging::new(directory.path())
                .get(id)
                .await
                .unwrap()
                .as_deref(),
            Some(bytes.as_slice())
        );
    }

    #[tokio::test]
    async fn missing_delivery_returns_none() {
        let directory = tempdir().unwrap();
        assert!(
            Staging::new(directory.path())
                .get(DeliveryId(Uuid::new_v4()))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn removing_missing_delivery_succeeds() {
        let directory = tempdir().unwrap();
        Staging::new(directory.path())
            .remove(DeliveryId(Uuid::new_v4()))
            .await
            .unwrap();
    }
}
