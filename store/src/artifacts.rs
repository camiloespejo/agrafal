use crate::error::StoreError;
use crate::traits::StoreFuture;
use std::collections::HashMap;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::UNIX_EPOCH;

/// Compact Claim-Check pointer stored in [`agrafal_engine::Context`] instead of raw bulk bytes.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ArtifactRef {
    pub uri: String,
    pub key: String,
    pub content_type: String,
    pub size_bytes: u64,
    pub checksum_fnv64: String,
}

/// Lightweight object listing metadata returned by [`ArtifactStore::list`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ArtifactMeta {
    pub key: String,
    pub uri: String,
    pub size_bytes: u64,
    pub last_modified_ms: Option<u64>,
}

/// Minimal object-safe artifact store for Claim-Check bulk data payloads
/// (local filesystem for dev/single-node, S3/MinIO/R2 via `--features s3`).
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

    /// Lists artifacts whose keys begin with `prefix` (use `""` to list all), sorted by key.
    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ArtifactMeta>>;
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

    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ArtifactMeta>> {
        let prefix = prefix.to_string();
        Box::pin(async move {
            validate_artifact_prefix(&prefix)?;
            let guard = self.blobs.read().unwrap_or_else(|e| e.into_inner());
            let mut items: Vec<ArtifactMeta> = guard
                .iter()
                .filter(|(k, _)| k.starts_with(&prefix))
                .map(|(k, v)| ArtifactMeta {
                    key: k.clone(),
                    uri: format!("mem://{k}"),
                    size_bytes: v.len() as u64,
                    last_modified_ms: None,
                })
                .collect();
            items.sort_by(|a, b| a.key.cmp(&b.key));
            Ok(items)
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

    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ArtifactMeta>> {
        let root = self.root_dir.clone();
        let prefix = prefix.to_string();
        Box::pin(async move {
            validate_artifact_prefix(&prefix)?;
            tokio::task::spawn_blocking(move || -> Result<Vec<ArtifactMeta>, StoreError> {
                if !root.exists() {
                    return Ok(Vec::new());
                }
                let mut out = Vec::new();
                collect_local_files(&root, &root, &prefix, &mut out)?;
                out.sort_by(|a, b| a.key.cmp(&b.key));
                Ok(out)
            })
            .await
            .map_err(|err| StoreError::Backend {
                message: format!("Artifact list task failed: {err}"),
            })?
        })
    }
}

fn collect_local_files(
    root: &Path,
    dir: &Path,
    prefix: &str,
    out: &mut Vec<ArtifactMeta>,
) -> Result<(), StoreError> {
    for entry in fs::read_dir(dir).map_err(map_io_err)? {
        let entry = entry.map_err(map_io_err)?;
        let path = entry.path();
        let meta = entry.metadata().map_err(map_io_err)?;
        if meta.is_dir() {
            collect_local_files(root, &path, prefix, out)?;
        } else if meta.is_file() {
            // Skip in-flight atomic temp files
            if path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with('.') && n.contains(".tmp."))
            {
                continue;
            }
            if let Ok(rel) = path.strip_prefix(root) {
                let key = rel.to_string_lossy().replace('\\', "/");
                if key.starts_with(prefix) {
                    let last_modified_ms = meta
                        .modified()
                        .ok()
                        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                        .and_then(|d| u64::try_from(d.as_millis()).ok());
                    out.push(ArtifactMeta {
                        key,
                        uri: format!("file://{}", path.to_string_lossy()),
                        size_bytes: meta.len(),
                        last_modified_ms,
                    });
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn validate_artifact_key(key: &str) -> Result<(), StoreError> {
    if key.trim().is_empty() {
        return Err(StoreError::Backend {
            message: "Artifact key cannot be empty".to_string(),
        });
    }
    validate_artifact_prefix(key)
}

pub(crate) fn validate_artifact_prefix(prefix: &str) -> Result<(), StoreError> {
    let path = Path::new(prefix);
    for comp in path.components() {
        match comp {
            Component::Normal(_) => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) | Component::CurDir => {
                return Err(StoreError::Backend {
                    message: format!("Invalid artifact path '{prefix}': path traversal not allowed"),
                });
            }
        }
    }
    Ok(())
}

pub(crate) fn fnv1a_64_hex(bytes: &[u8]) -> String {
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
