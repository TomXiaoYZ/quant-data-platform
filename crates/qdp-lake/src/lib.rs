//! Apache Iceberg v2 single-writer lakehouse committer and catalog.

pub mod committer;
pub mod error;
pub mod manifest;
pub mod metadata;
pub mod parquet_io;

pub use committer::{
    CommitOp, CommittedSnapshot, LakeCommitter, PartitionPredicate, SqlLakeCommitter, WriterRole,
};
pub use error::LakeError;
pub use metadata::{
    DataFileMeta, IcebergType, PartitionField, PartitionSpec, SchemaField, Snapshot, SnapshotRef,
    TableMetadata, TableSchema, Value,
};
pub use parquet_io::{ParquetWriteOptions, arrow_schema, write_data_file};

use bytes::Bytes;
use object_store::{ObjectStore, path::Path};
use url::Url;

/// Resolves `file://`, `gs://` or `s3://` URIs; cloud credentials come from process env vars.
pub(crate) fn store_for(uri: &str) -> Result<(Box<dyn ObjectStore>, Path), LakeError> {
    let url = Url::parse(uri)?;
    let opts = std::env::vars().map(|(k, v)| (k.to_ascii_lowercase(), v));
    Ok(object_store::parse_url_opts(&url, opts)?)
}

pub(crate) async fn put(uri: &str, bytes: Vec<u8>) -> Result<(), LakeError> {
    let (store, path) = store_for(uri)?;
    store.put(&path, Bytes::from(bytes).into()).await?;
    Ok(())
}

pub(crate) async fn get(uri: &str) -> Result<Bytes, LakeError> {
    let (store, path) = store_for(uri)?;
    Ok(store.get(&path).await?.bytes().await?)
}
