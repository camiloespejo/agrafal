use crate::error::StoreError;
use crate::traits::StoreFuture;
use std::collections::HashMap;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::sync::atomic::{AtomicU64, Ordering};

/// Compact Claim-Check pointer stored in [`agrafal_engine::Context`] instead of raw bulk bytes.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ArtifactRef {
    pub uri: String,
    pub key: String,
    pub content_type: String,
    pub size_bytes: u64,
    pub checksum_fnv64: String,
}

/// Minimal object-safe artifact store for Claim-Check bulk data payloads
/// (local filesystem for dev/single-node, swappable to S3/MinIO/GCS in production).
pub trait ArtifactStore: Send + Sync + 'static {
    fn put<'a>(
        &'a self,
        key: &'a str,
        content_type: &'a str,
        data: Vec<u8>,
    ) -> StoreFuture<'a, ArtifactRef>;

    fn get<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Option<Vec<u8>>>;

    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, bool>;

    fn exists<'a>(&'a self, key: &'a str) -> StoreFuture<'a, bool>;
}

/// In-memory [`ArtifactStore`] for deterministic unit tests.
#[derive(Clone, Default, Debug)]
pub struct InMemoryArtifactStore {
    blobs: Arc<RwLock<HashMap<String, Vec<u8>>>>,
}

impl InMemoryArtifactStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl ArtifactStore for InMemoryArtifactStore {
    fn put<'a>(
        &'a self,
        key: &'a str,
        content_type: &'a str,
        data: Vec<u8>,
    ) -> StoreFuture<'a, ArtifactRef> {
        let key = key.to_string();
        let content_type = content_type.to_string();
        Box::pin(async move {
            validate_artifact_key(&key)?;
            let size_bytes = data.len() as u64;
            let checksum_fnv64 = fnv1a_64_hex(&data);
            self.blobs
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .insert(key.clone(), data);
            Ok(ArtifactRef {
                uri: format!("mem://{key}"),
                key,
                content_type,
                size_bytes,
                checksum_fnv64,
            })
        })
    }

    fn get<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Option<Vec<u8>>> {
        let key = key.to_string();
        Box::pin(async move {
            validate_artifact_key(&key)?;
            Ok(self
                .blobs
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(&key)
                .cloned())
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, bool> {
        let key = key.to_string();
        Box::pin(async move {
            validate_artifact_key(&key)?;
            Ok(self
                .blobs
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&key)
                .is_some())
        })
    }

    fn exists<'a>(&'a self, key: &'a str) -> StoreFuture<'a, bool> {
        let key = key.to_string();
        Box::pin(async move {
            validate_artifact_key(&key)?;
            Ok(self
                .blobs
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&key))
        })
    }
}

/// Local filesystem [`ArtifactStore`] with path-traversal rejection and atomic temp-file writes.
#[derive(Clone, Debug)]
pub struct LocalArtifactStore {
    root_dir: PathBuf,
}

impl LocalArtifactStore {
    pub fn new(root_dir: impl Into<PathBuf>) -> Self {
        Self {
            root_dir: root_dir.into(),
        }
    }

    pub fn root_dir(&self) -> &Path {
        &self.root_dir
    }

    fn resolve_safe_path(&self, key: &str) -> Result<PathBuf, StoreError> {
        validate_artifact_key(key)?;
        Ok(self.root_dir.join(key))
    }
}

impl ArtifactStore for LocalArtifactStore {
    fn put<'a>(
        &'a self,
        key: &'a str,
        content_type: &'a str,
        data: Vec<u8>,
    ) -> StoreFuture<'a, ArtifactRef> {
        let key_owned = key.to_string();
        let content_type_owned = content_type.to_string();
        let target = self.resolve_safe_path(key);
        Box::pin(async move {
            let path = target?;
            let size_bytes = data.len() as u64;
            let checksum_fnv64 = fnv1a_64_hex(&data);
            let uri = format!("file://{}", path.to_string_lossy());

            tokio::task::spawn_blocking(move || -> Result<(), StoreError> {
                if let Some(parent) = path.parent() {
                    fs::create_dir_all(parent).map_err(map_io_err)?;
                }
                static TMP_SEQ: AtomicU64 = AtomicU64::new(0);
                let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
                let tmp_name = format!(
                    ".{}.tmp.{}.{}",
                    path.file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("artifact"),
                    std::process::id(),
                    seq
                );
                let tmp_path = path.with_file_name(tmp_name);
                fs::write(&tmp_path, &data).map_err(map_io_err)?;
                fs::rename(&tmp_path, &path).map_err(map_io_err)?;
                Ok(())
            })
            .await
            .map_err(|err| StoreError::Backend {
                message: format!("Artifact write task failed: {err}"),
            })??;

            Ok(ArtifactRef {
                uri,
                key: key_owned,
                content_type: content_type_owned,
                size_bytes,
                checksum_fnv64,
            })
        })
    }

    fn get<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Option<Vec<u8>>> {
        let target = self.resolve_safe_path(key);
        Box::pin(async move {
            let path = target?;
            tokio::task::spawn_blocking(move || -> Result<Option<Vec<u8>>, StoreError> {
                match fs::read(&path) {
                    Ok(bytes) => Ok(Some(bytes)),
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
                    Err(err) => Err(map_io_err(err)),
                }
            })
            .await
            .map_err(|err| StoreError::Backend {
                message: format!("Artifact read task failed: {err}"),
            })?
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, bool> {
        let target = self.resolve_safe_path(key);
        Box::pin(async move {
            let path = target?;
            tokio::task::spawn_blocking(move || -> Result<bool, StoreError> {
                match fs::remove_file(&path) {
                    Ok(()) => Ok(true),
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
                    Err(err) => Err(map_io_err(err)),
                }
            })
            .await
            .map_err(|err| StoreError::Backend {
                message: format!("Artifact delete task failed: {err}"),
            })?
        })
    }

    fn exists<'a>(&'a self, key: &'a str) -> StoreFuture<'a, bool> {
        let target = self.resolve_safe_path(key);
        Box::pin(async move {
            let path = target?;
            Ok(path.exists())
        })
    }
}

fn validate_artifact_key(key: &str) -> Result<(), StoreError> {
    if key.trim().is_empty() {
        return Err(StoreError::Backend {
            message: "Artifact key cannot be empty".to_string(),
        });
    }
    let path = Path::new(key);
    for comp in path.components() {
        match comp {
            Component::Normal(_) => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) | Component::CurDir => {
                return Err(StoreError::Backend {
                    message: format!("Invalid artifact key '{key}': path traversal not allowed"),
                });
            }
        }
    }
    Ok(())
}

fn fnv1a_64_hex(bytes: &[u8]) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{hash:016x}")
}

fn map_io_err(err: std::io::Error) -> StoreError {
    StoreError::Backend {
        message: format!("Filesystem artifact error: {err}"),
    }
}
