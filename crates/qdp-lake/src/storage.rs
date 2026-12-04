//! Pooled `object_store` registry and the thin `iceberg::io::Storage` adapter over it.
//!
//! iceberg-rust reaches every byte through this adapter, so the process keeps exactly one I/O stack
//! (`object_store`) and one client per `scheme://authority`.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use iceberg::io::{
    FileIO, FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage,
    StorageConfig, StorageFactory,
};
use iceberg::{Error, ErrorKind};
use object_store::buffered::BufWriter;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, ObjectStoreScheme};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use url::Url;

use crate::LakeError;

static SHARED: LazyLock<ObjectStoreRegistry> = LazyLock::new(ObjectStoreRegistry::default);

/// Caches one `ObjectStore` client per `scheme://authority`; clones share the same pool.
#[derive(Debug, Clone, Default)]
pub struct ObjectStoreRegistry {
    stores: Arc<Mutex<HashMap<String, Arc<dyn ObjectStore>>>>,
}

impl ObjectStoreRegistry {
    /// Process-wide pool used by the committer and `write_data_file`.
    pub fn shared() -> Self {
        SHARED.clone()
    }

    /// Resolves a `file://`, `gs://` or `s3://` URI; cloud credentials come from process env vars.
    pub fn resolve(&self, uri: &str) -> Result<(Arc<dyn ObjectStore>, Path), LakeError> {
        let url = Url::parse(uri)?;
        let (_, path) = ObjectStoreScheme::parse(&url).map_err(object_store::Error::from)?;
        let key = store_key(&url);
        let mut stores = self.stores.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(store) = stores.get(&key) {
            return Ok((store.clone(), path));
        }
        let opts = std::env::vars().map(|(k, v)| (k.to_ascii_lowercase(), v));
        let store: Arc<dyn ObjectStore> = object_store::parse_url_opts(&url, opts)?.0.into();
        stores.insert(key, store.clone());
        Ok((store, path))
    }

    /// Pins a pre-built client (e.g. a custom-endpoint S3 client) for every URI sharing `base`'s
    /// `scheme://authority`; any path in `base` is ignored, keys normalise exactly like `resolve`.
    pub fn register(&self, base: &str, store: Arc<dyn ObjectStore>) -> Result<(), LakeError> {
        let key = store_key(&Url::parse(base)?);
        let mut stores = self.stores.lock().unwrap_or_else(PoisonError::into_inner);
        stores.insert(key, store);
        Ok(())
    }

    /// Number of distinct pooled clients.
    pub fn store_count(&self) -> usize {
        self.stores
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// An iceberg `FileIO` whose every read and write goes through this pool.
    pub fn file_io(&self) -> FileIO {
        let factory = ObjectStoreStorageFactory {
            registry: self.clone(),
        };
        FileIOBuilder::new(Arc::new(factory)).build()
    }
}

fn store_key(url: &Url) -> String {
    format!("{}://{}", url.scheme(), url.authority())
}

/// iceberg's delete contract: removing an absent object is a no-op.
fn ignore_not_found(r: object_store::Result<()>) -> iceberg::Result<()> {
    match r {
        Err(object_store::Error::NotFound { .. }) => Ok(()),
        other => other.map_err(io_err),
    }
}

fn io_err(e: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::new(ErrorKind::Unexpected, "object_store I/O failed").with_source(e)
}

fn resolve(
    registry: &ObjectStoreRegistry,
    uri: &str,
) -> iceberg::Result<(Arc<dyn ObjectStore>, Path)> {
    registry.resolve(uri).map_err(io_err)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ObjectStoreStorageFactory {
    #[serde(skip, default = "ObjectStoreRegistry::shared")]
    registry: ObjectStoreRegistry,
}

#[typetag::serde(name = "qdp-object-store")]
impl StorageFactory for ObjectStoreStorageFactory {
    fn build(&self, _config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        Ok(Arc::new(ObjectStoreStorage {
            registry: self.registry.clone(),
        }))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ObjectStoreStorage {
    #[serde(skip, default = "ObjectStoreRegistry::shared")]
    registry: ObjectStoreRegistry,
}

#[async_trait]
#[typetag::serde(name = "qdp-object-store")]
impl Storage for ObjectStoreStorage {
    async fn exists(&self, path: &str) -> iceberg::Result<bool> {
        let (store, p) = resolve(&self.registry, path)?;
        match store.head(&p).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(io_err(e)),
        }
    }

    async fn metadata(&self, path: &str) -> iceberg::Result<FileMetadata> {
        let (store, p) = resolve(&self.registry, path)?;
        let size = store.head(&p).await.map_err(io_err)?.size;
        Ok(FileMetadata { size })
    }

    async fn read(&self, path: &str) -> iceberg::Result<Bytes> {
        let (store, p) = resolve(&self.registry, path)?;
        store
            .get(&p)
            .await
            .map_err(io_err)?
            .bytes()
            .await
            .map_err(io_err)
    }

    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn FileRead>> {
        let (store, path) = resolve(&self.registry, path)?;
        Ok(Box::new(RangeReader { store, path }))
    }

    async fn write(&self, path: &str, bs: Bytes) -> iceberg::Result<()> {
        let (store, p) = resolve(&self.registry, path)?;
        store.put(&p, bs.into()).await.map_err(io_err)?;
        Ok(())
    }

    async fn writer(&self, path: &str) -> iceberg::Result<Box<dyn FileWrite>> {
        let (store, p) = resolve(&self.registry, path)?;
        Ok(Box::new(StreamWriter {
            // 10 MiB parts (above S3's 5 MiB minimum) with at most 2 uploads in flight.
            inner: BufWriter::with_capacity(store, p, 10 << 20).with_max_concurrency(2),
            written: 0,
        }))
    }

    async fn delete(&self, path: &str) -> iceberg::Result<()> {
        let (store, p) = resolve(&self.registry, path)?;
        ignore_not_found(store.delete(&p).await)
    }

    async fn delete_prefix(&self, path: &str) -> iceberg::Result<()> {
        let (store, p) = resolve(&self.registry, path)?;
        let locations = store.list(Some(&p)).map(|m| m.map(|m| m.location)).boxed();
        let mut deleted = store.delete_stream(locations);
        while let Some(r) = deleted.next().await {
            ignore_not_found(r.map(drop))?;
        }
        Ok(())
    }

    async fn delete_stream(&self, mut paths: BoxStream<'static, String>) -> iceberg::Result<()> {
        while let Some(path) = paths.next().await {
            self.delete(&path).await?;
        }
        Ok(())
    }

    fn new_input(&self, path: &str) -> iceberg::Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_owned()))
    }

    fn new_output(&self, path: &str) -> iceberg::Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_owned()))
    }
}

struct RangeReader {
    store: Arc<dyn ObjectStore>,
    path: Path,
}

#[async_trait]
impl FileRead for RangeReader {
    async fn read(&self, range: Range<u64>) -> iceberg::Result<Bytes> {
        self.store
            .get_range(&self.path, range)
            .await
            .map_err(io_err)
    }
}

/// Streams through `object_store`'s buffered multipart writer.
struct StreamWriter {
    inner: BufWriter,
    written: u64,
}

#[async_trait]
impl FileWrite for StreamWriter {
    async fn write(&mut self, bs: Bytes) -> iceberg::Result<()> {
        self.written += bs.len() as u64;
        self.inner.put(bs).await.map_err(io_err)
    }

    async fn close(&mut self) -> iceberg::Result<FileMetadata> {
        self.inner.shutdown().await.map_err(io_err)?;
        Ok(FileMetadata { size: self.written })
    }
}
