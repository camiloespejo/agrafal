use crate::artifacts::{
    ArtifactMeta, ArtifactRef, ArtifactStore, fnv1a_64_hex, validate_artifact_key,
    validate_artifact_prefix,
};
use crate::error::StoreError;
use crate::traits::StoreFuture;
use futures_util::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjectPath;
use object_store::{Attribute, Attributes, ObjectStore, PutOptions, PutPayload};
use std::env;
use std::fmt;
use std::sync::Arc;

/// Configuration for [`S3ArtifactStore`] (AWS S3, MinIO, Cloudflare R2, DigitalOcean Spaces).
#[derive(Clone)]
pub struct S3Config {
    pub bucket: String,
    pub prefix: Option<String>,
    pub region: Option<String>,
    pub endpoint: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub allow_http: bool,
}

impl fmt::Debug for S3Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Config")
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("region", &self.region)
            .field("endpoint", &self.endpoint)
            .field("access_key_id", &self.access_key_id)
            .field(
                "secret_access_key",
                &self.secret_access_key.as_ref().map(|_| "[REDACTED]"),
            )
            .field("allow_http", &self.allow_http)
            .finish()
    }
}

impl S3Config {
    /// Creates a new `S3Config` targeting `bucket` (inheriting standard AWS env/IAM credentials).
    pub fn new(bucket: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
            prefix: None,
            region: None,
            endpoint: None,
            access_key_id: None,
            secret_access_key: None,
            allow_http: false,
        }
    }

    /// Loads `S3Config` from environment variables:
    /// `AGRAFAL_S3_BUCKET` (or `S3_BUCKET`), `AGRAFAL_S3_PREFIX`, `AWS_REGION`,
    /// `AWS_ENDPOINT_URL` (or `AWS_ENDPOINT`), `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
    /// and `AGRAFAL_S3_ALLOW_HTTP`.
    pub fn from_env() -> Result<Self, StoreError> {
        let bucket = env::var("AGRAFAL_S3_BUCKET")
            .or_else(|_| env::var("S3_BUCKET"))
            .map_err(|_| StoreError::Backend {
                message: "Missing AGRAFAL_S3_BUCKET (or S3_BUCKET) environment variable"
                    .to_string(),
            })?;
        if bucket.trim().is_empty() {
            return Err(StoreError::Backend {
                message: "AGRAFAL_S3_BUCKET cannot be empty".to_string(),
            });
        }

        let mut cfg = Self::new(bucket);
        if let Ok(prefix) = env::var("AGRAFAL_S3_PREFIX")
            && !prefix.trim().is_empty()
        {
            cfg = cfg.with_prefix(prefix);
        }
        if let Ok(region) = env::var("AWS_REGION")
            && !region.trim().is_empty()
        {
            cfg = cfg.with_region(region);
        }
        if let Ok(endpoint) = env::var("AWS_ENDPOINT_URL").or_else(|_| env::var("AWS_ENDPOINT"))
            && !endpoint.trim().is_empty()
        {
            cfg = cfg.with_endpoint(endpoint);
        }
        if let Ok(key) = env::var("AWS_ACCESS_KEY_ID")
            && !key.trim().is_empty()
        {
            cfg.access_key_id = Some(key);
        }
        if let Ok(secret) = env::var("AWS_SECRET_ACCESS_KEY")
            && !secret.trim().is_empty()
        {
            cfg.secret_access_key = Some(secret);
        }
        if let Ok(allow) = env::var("AGRAFAL_S3_ALLOW_HTTP")
            && matches!(allow.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes")
        {
            cfg.allow_http = true;
        }

        Ok(cfg)
    }

    /// Sets an optional key prefix (folder) applied transparently to all operations.
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        let trimmed = prefix.into().trim_matches('/').to_string();
        self.prefix = (!trimmed.is_empty()).then_some(trimmed);
        self
    }

    pub fn with_region(mut self, region: impl Into<String>) -> Self {
        self.region = Some(region.into());
        self
    }

    /// Sets a custom S3-compatible endpoint (e.g. `http://127.0.0.1:9000` for MinIO or R2 URL).
    pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        let ep = endpoint.into();
        if ep.starts_with("http://") {
            self.allow_http = true;
        }
        self.endpoint = Some(ep);
        self
    }

    pub fn with_credentials(
        mut self,
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
    ) -> Self {
        self.access_key_id = Some(access_key_id.into());
        self.secret_access_key = Some(secret_access_key.into());
        self
    }

    pub fn with_allow_http(mut self, allow_http: bool) -> Self {
        self.allow_http = allow_http;
        self
    }
}

/// S3-compatible [`ArtifactStore`] backed by Apache's `object_store` crate.
#[derive(Clone)]
pub struct S3ArtifactStore {
    bucket: String,
    prefix: Option<String>,
    inner: Arc<dyn ObjectStore>,
}

impl fmt::Debug for S3ArtifactStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3ArtifactStore")
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .finish()
    }
}

impl S3ArtifactStore {
    /// Builds an `S3ArtifactStore` from an [`S3Config`], falling back to standard AWS env/IAM.
    pub fn new(config: S3Config) -> Result<Self, StoreError> {
        if config.bucket.trim().is_empty() {
            return Err(StoreError::Backend {
                message: "S3 bucket name cannot be empty".to_string(),
            });
        }
        if let Some(ref p) = config.prefix {
            validate_artifact_prefix(p)?;
        }

        let mut builder = AmazonS3Builder::from_env().with_bucket_name(&config.bucket);
        if let Some(ref region) = config.region {
            builder = builder.with_region(region);
        }
        if let Some(ref endpoint) = config.endpoint {
            builder = builder.with_endpoint(endpoint);
        }
        if let Some(ref key_id) = config.access_key_id {
            builder = builder.with_access_key_id(key_id);
        }
        if let Some(ref secret) = config.secret_access_key {
            builder = builder.with_secret_access_key(secret);
        }
        if config.allow_http {
            builder = builder.with_allow_http(true);
        }

        let store = builder.build().map_err(map_object_store_err)?;
        Ok(Self {
            bucket: config.bucket,
            prefix: config.prefix,
            inner: Arc::new(store),
        })
    }

    /// Builds an `S3ArtifactStore` directly from environment variables (`S3Config::from_env()`).
    pub fn from_env() -> Result<Self, StoreError> {
        Self::new(S3Config::from_env()?)
    }

    /// Wraps any `object_store::ObjectStore` (useful for custom configurations or in-memory tests).
    pub fn from_object_store(
        bucket: impl Into<String>,
        prefix: Option<String>,
        store: Arc<dyn ObjectStore>,
    ) -> Self {
        let normalized_prefix = prefix
            .map(|p| p.trim_matches('/').to_string())
            .filter(|p| !p.is_empty());
        Self {
            bucket: bucket.into(),
            prefix: normalized_prefix,
            inner: store,
        }
    }

    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    pub fn prefix(&self) -> Option<&str> {
        self.prefix.as_deref()
    }

    /// Convenience helper that fetches an S3 object and decodes it as UTF-8 text.
    pub async fn get_string(&self, key: &str) -> Result<Option<String>, StoreError> {
        match self.get(key).await? {
            Some(bytes) => String::from_utf8(bytes)
                .map(Some)
                .map_err(|err| StoreError::Serialization {
                    message: format!("S3 object '{key}' is not valid UTF-8: {err}"),
                }),
            None => Ok(None),
        }
    }

    fn full_key(&self, key: &str) -> String {
        match &self.prefix {
            Some(base) if key.is_empty() => base.clone(),
            Some(base) => format!("{base}/{key}"),
            None => key.to_string(),
        }
    }

    fn strip_prefix(&self, full_key: &str) -> String {
        match &self.prefix {
            Some(base) => full_key
                .strip_prefix(&format!("{base}/"))
                .unwrap_or(full_key)
                .to_string(),
            None => full_key.to_string(),
        }
    }

    fn s3_uri(&self, full_key: &str) -> String {
        format!("s3://{}/{full_key}", self.bucket)
    }
}

impl ArtifactStore for S3ArtifactStore {
    fn put<'a>(
        &'a self,
        key: &'a str,
        content_type: &'a str,
        data: Vec<u8>,
    ) -> StoreFuture<'a, ArtifactRef> {
        let key_owned = key.to_string();
        let content_type_owned = content_type.to_string();
        Box::pin(async move {
            validate_artifact_key(&key_owned)?;
            let full = self.full_key(&key_owned);
            let path = ObjectPath::from(full.as_str());
            let size_bytes = data.len() as u64;
            let checksum_fnv64 = fnv1a_64_hex(&data);

            let mut attrs = Attributes::new();
            attrs.insert(Attribute::ContentType, content_type_owned.clone().into());
            let opts = PutOptions::from(attrs);

            self.inner
                .put_opts(&path, PutPayload::from(data), opts)
                .await
                .map_err(map_object_store_err)?;

            Ok(ArtifactRef {
                uri: self.s3_uri(&full),
                key: key_owned,
                content_type: content_type_owned,
                size_bytes,
                checksum_fnv64,
            })
        })
    }

    fn get<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Option<Vec<u8>>> {
        let key_owned = key.to_string();
        Box::pin(async move {
            validate_artifact_key(&key_owned)?;
            let full = self.full_key(&key_owned);
            let path = ObjectPath::from(full.as_str());

            match self.inner.get(&path).await {
                Ok(result) => {
                    let bytes = result.bytes().await.map_err(map_object_store_err)?;
                    Ok(Some(bytes.to_vec()))
                }
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(err) => Err(map_object_store_err(err)),
            }
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, bool> {
        let key_owned = key.to_string();
        Box::pin(async move {
            validate_artifact_key(&key_owned)?;
            let full = self.full_key(&key_owned);
            let path = ObjectPath::from(full.as_str());

            match self.inner.head(&path).await {
                Ok(_) => {}
                Err(object_store::Error::NotFound { .. }) => return Ok(false),
                Err(err) => return Err(map_object_store_err(err)),
            }

            match self.inner.delete(&path).await {
                Ok(()) => Ok(true),
                Err(object_store::Error::NotFound { .. }) => Ok(false),
                Err(err) => Err(map_object_store_err(err)),
            }
        })
    }

    fn exists<'a>(&'a self, key: &'a str) -> StoreFuture<'a, bool> {
        let key_owned = key.to_string();
        Box::pin(async move {
            validate_artifact_key(&key_owned)?;
            let full = self.full_key(&key_owned);
            let path = ObjectPath::from(full.as_str());

            match self.inner.head(&path).await {
                Ok(_) => Ok(true),
                Err(object_store::Error::NotFound { .. }) => Ok(false),
                Err(err) => Err(map_object_store_err(err)),
            }
        })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ArtifactMeta>> {
        let prefix_owned = prefix.to_string();
        Box::pin(async move {
            validate_artifact_prefix(&prefix_owned)?;
            let dir_prefix = if prefix_owned.is_empty() || prefix_owned.ends_with('/') {
                prefix_owned.trim_end_matches('/')
            } else {
                prefix_owned
                    .rsplit_once('/')
                    .map(|(parent, _)| parent)
                    .unwrap_or("")
            };
            let full_dir_prefix = self.full_key(dir_prefix);
            let obj_prefix = (!full_dir_prefix.is_empty()).then(|| ObjectPath::from(full_dir_prefix));

            let metas: Vec<_> = self
                .inner
                .list(obj_prefix.as_ref())
                .try_collect()
                .await
                .map_err(map_object_store_err)?;

            let mut out: Vec<ArtifactMeta> = metas
                .into_iter()
                .filter_map(|m| {
                    let full_str = m.location.to_string();
                    let rel_key = self.strip_prefix(&full_str);
                    if !rel_key.starts_with(&prefix_owned) {
                        return None;
                    }
                    let last_modified_ms = u64::try_from(m.last_modified.timestamp_millis()).ok();
                    Some(ArtifactMeta {
                        key: rel_key,
                        uri: self.s3_uri(&full_str),
                        size_bytes: m.size,
                        last_modified_ms,
                    })
                })
                .collect();
            out.sort_by(|a, b| a.key.cmp(&b.key));
            Ok(out)
        })
    }
}

fn map_object_store_err(err: object_store::Error) -> StoreError {
    StoreError::Backend {
        message: format!("S3 object store error: {err}"),
    }
}
