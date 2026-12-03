//! 只读 SQL Iceberg 目录（[`IcebergSqlCatalog`]）与单一 `object_store` 存储解析器。

use std::collections::{BTreeSet, HashMap};
use std::ops::Range;
use std::str::FromStr;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use iceberg::io::{
    FileIO, FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage,
    StorageConfig, StorageFactory,
};
use iceberg::spec::TableMetadata;
use iceberg::table::Table;
use iceberg::{
    Catalog, Error as IcebergError, ErrorKind, Namespace, NamespaceIdent, Result as R, Runtime,
    TableCommit, TableCreation, TableIdent,
};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, ObjectStoreScheme};
use qdp_core::LicenseClass;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::{AccessClass, CatalogError, CatalogStore, with_backend};

type Props = HashMap<String, String>;

static SHARED_RESOLVER: LazyLock<ObjectStoreResolver> = LazyLock::new(ObjectStoreResolver::default);

// 仅当 `catalog_name` 与 `table_name` 均不含 `.` 时，`catalog.namespace.table` 构成严格双射，防止
// `(qdp, reference, us.cal)` 冒用 `(qdp, reference.us, cal)` 的所有权；无规范记录且单段跨目录唯一时兼容旧两段 FQN。
const OWNER_JOIN: &str = "FROM iceberg_tables t \
    LEFT JOIN catalog_table_owners o_full \
      ON t.catalog_name NOT LIKE '%.%' \
     AND t.table_name NOT LIKE '%.%' \
     AND o_full.table_fqn = t.catalog_name || '.' || t.table_namespace || '.' || t.table_name \
    LEFT JOIN catalog_table_owners o_short \
      ON o_full.table_fqn IS NULL \
     AND t.catalog_name NOT LIKE '%.%' \
     AND t.table_namespace NOT LIKE '%.%' \
     AND t.table_name NOT LIKE '%.%' \
     AND o_short.table_fqn = t.table_namespace || '.' || t.table_name \
     AND NOT EXISTS ( \
         SELECT 1 FROM iceberg_tables t2 \
         WHERE t2.catalog_name <> t.catalog_name \
           AND t2.table_namespace = t.table_namespace \
           AND t2.table_name = t.table_name \
     )";

/// 按 `scheme://authority` 复用的只读 `object_store` 注册表，全仓保持单一对象存储栈。
#[derive(Debug, Clone, Default)]
pub struct ObjectStoreResolver {
    stores: Arc<Mutex<HashMap<String, Arc<dyn ObjectStore>>>>,
}

impl ObjectStoreResolver {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn shared() -> Self {
        SHARED_RESOLVER.clone()
    }

    pub fn register(&self, base: &str, store: Arc<dyn ObjectStore>) -> Result<(), CatalogError> {
        let url = Url::parse(base).map_err(|e| CatalogError::Storage(e.to_string()))?;
        let key = format!("{}://{}", url.scheme(), url.authority());
        self.stores
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, store);
        Ok(())
    }

    /// 解析 `file://` / `s3://` / `gs://` 或已注册 URI；在 `Url::parse` 规范化前先拦截原始与百分号编码的 `..` 遍历段。
    pub fn resolve(&self, uri: &str) -> Result<(Arc<dyn ObjectStore>, ObjectPath), CatalogError> {
        if has_parent_traversal(uri) {
            return Err(CatalogError::Storage(
                "metadata location contains parent traversal segment".into(),
            ));
        }
        let url = Url::parse(uri).map_err(|e| CatalogError::Storage(e.to_string()))?;
        if url
            .path_segments()
            .is_some_and(|mut s| s.any(|p| p == ".."))
        {
            return Err(CatalogError::Storage(
                "metadata location contains parent traversal segment".into(),
            ));
        }
        let (_, path) = ObjectStoreScheme::parse(&url)
            .map_err(|e| CatalogError::Storage(object_store::Error::from(e).to_string()))?;
        let key = format!("{}://{}", url.scheme(), url.authority());
        let mut stores = self.stores.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(store) = stores.get(&key) {
            return Ok((store.clone(), path));
        }
        let opts = std::env::vars().map(|(k, v)| (k.to_ascii_lowercase(), v));
        let (store, _) = object_store::parse_url_opts(&url, opts)
            .map_err(|e| CatalogError::Storage(e.to_string()))?;
        let store: Arc<dyn ObjectStore> = store.into();
        stores.insert(key, store.clone());
        Ok((store, path))
    }

    pub async fn read_bytes(&self, uri: &str) -> Result<Bytes, CatalogError> {
        let (store, path) = self.resolve(uri)?;
        let obj = store
            .get(&path)
            .await
            .map_err(|e| CatalogError::Storage(e.to_string()))?;
        obj.bytes()
            .await
            .map_err(|e| CatalogError::Storage(e.to_string()))
    }

    pub fn file_io(&self) -> FileIO {
        FileIOBuilder::new(Arc::new(RoFactory {
            resolver: self.clone(),
        }))
        .build()
    }
}

fn has_parent_traversal(uri: &str) -> bool {
    let without_qf = uri.split(['?', '#']).next().unwrap_or(uri);
    let raw_path = if let Some((_, rest)) = without_qf.split_once("://") {
        rest.find(['/', '\\']).map_or("", |i| &rest[i..])
    } else if let Some((_, rest)) = without_qf.split_once(':') {
        rest
    } else {
        without_qf
    };
    let contains_dotdot = |s: &str| s.split(['/', '\\']).any(|seg| seg == "..");
    if contains_dotdot(raw_path) {
        return true;
    }
    let decoded = percent_decode_lossy(raw_path);
    contains_dotdot(&decoded)
}

pub(crate) fn percent_decode_lossy(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn io_err(e: impl std::fmt::Display) -> IcebergError {
    IcebergError::new(ErrorKind::Unexpected, e.to_string())
}

fn ro<T>(op: &str) -> R<T> {
    Err(IcebergError::new(
        ErrorKind::FeatureUnsupported,
        format!("qdp-catalog is read-only ({op})"),
    ))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RoFactory {
    #[serde(skip, default = "ObjectStoreResolver::shared")]
    resolver: ObjectStoreResolver,
}

#[typetag::serde(name = "qdp-catalog-ro-object-store")]
impl StorageFactory for RoFactory {
    fn build(&self, _: &StorageConfig) -> R<Arc<dyn Storage>> {
        Ok(Arc::new(RoStorage {
            resolver: self.resolver.clone(),
        }))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RoStorage {
    #[serde(skip, default = "ObjectStoreResolver::shared")]
    resolver: ObjectStoreResolver,
}

#[async_trait]
#[typetag::serde(name = "qdp-catalog-ro-object-store")]
impl Storage for RoStorage {
    async fn exists(&self, path: &str) -> R<bool> {
        let (store, p) = self.resolver.resolve(path).map_err(io_err)?;
        match store.head(&p).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(io_err(e)),
        }
    }
    async fn metadata(&self, path: &str) -> R<FileMetadata> {
        let (store, p) = self.resolver.resolve(path).map_err(io_err)?;
        Ok(FileMetadata {
            size: store.head(&p).await.map_err(io_err)?.size,
        })
    }
    async fn read(&self, path: &str) -> R<Bytes> {
        self.resolver.read_bytes(path).await.map_err(io_err)
    }
    async fn reader(&self, path: &str) -> R<Box<dyn FileRead>> {
        let (store, path) = self.resolver.resolve(path).map_err(io_err)?;
        Ok(Box::new(RangeReader { store, path }))
    }
    fn new_input(&self, path: &str) -> R<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_owned()))
    }
    async fn write(&self, _: &str, _: Bytes) -> R<()> {
        ro("write")
    }
    async fn writer(&self, _: &str) -> R<Box<dyn FileWrite>> {
        ro("writer")
    }
    async fn delete(&self, _: &str) -> R<()> {
        ro("delete")
    }
    async fn delete_prefix(&self, _: &str) -> R<()> {
        ro("delete_prefix")
    }
    async fn delete_stream(&self, _: BoxStream<'static, String>) -> R<()> {
        ro("delete_stream")
    }
    fn new_output(&self, _: &str) -> R<OutputFile> {
        ro("new_output")
    }
}

struct RangeReader {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
}

#[async_trait]
impl FileRead for RangeReader {
    async fn read(&self, range: Range<u64>) -> R<Bytes> {
        self.store
            .get_range(&self.path, range)
            .await
            .map_err(io_err)
    }
}

/// [`IcebergSqlCatalog`] 的表访问策略。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CatalogAccessMode {
    /// 默认保守模式（fail-closed）：仅暴露与加载 `open` 表，拒绝 `metered`、`protected` 与无主表。
    #[default]
    OpenOnly,
    /// 平台内部受信任引擎（如 `qdp-query`）：允许加载全部已登记表，由上层网关执行策略与回执。
    InternalTrusted,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CatalogTableEntry {
    pub metadata_location: Option<String>,
    pub access_class: Option<AccessClass>,
    pub export_allowed: bool,
}

/// 基于 `iceberg_tables` / `iceberg_namespace_properties` / `catalog_table_owners` 的只读目录。
#[derive(Debug, Clone)]
pub struct IcebergSqlCatalog {
    store: CatalogStore,
    catalog_name: String,
    resolver: ObjectStoreResolver,
    access_mode: CatalogAccessMode,
}

impl IcebergSqlCatalog {
    pub fn new(
        store: CatalogStore,
        catalog_name: impl Into<String>,
        resolver: ObjectStoreResolver,
    ) -> Self {
        Self {
            store,
            catalog_name: catalog_name.into(),
            resolver,
            access_mode: CatalogAccessMode::OpenOnly,
        }
    }

    pub fn with_access_mode(mut self, access_mode: CatalogAccessMode) -> Self {
        self.access_mode = access_mode;
        self
    }

    pub fn catalog_name(&self) -> &str {
        &self.catalog_name
    }

    pub(crate) async fn sql_list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Option<Vec<NamespaceIdent>>, CatalogError> {
        let rows: Vec<(String,)> = with_backend!(&self.store, |pool| {
            sqlx::query_as(
                "SELECT DISTINCT ns FROM ( \
                     SELECT table_namespace AS ns FROM iceberg_tables WHERE catalog_name = $1 \
                     UNION \
                     SELECT namespace AS ns FROM iceberg_namespace_properties WHERE catalog_name = $1 \
                 ) AS all_ns ORDER BY ns ASC",
            )
            .bind(&self.catalog_name)
            .fetch_all(pool)
            .await?
        });
        let all: Vec<Vec<String>> = rows
            .into_iter()
            .filter_map(|(ns,)| {
                let p: Vec<String> = ns
                    .split('.')
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .collect();
                (!p.is_empty()).then_some(p)
            })
            .collect();
        let mut out = BTreeSet::new();
        match parent {
            None => {
                for parts in all {
                    out.insert(NamespaceIdent::new(parts[0].clone()));
                }
                Ok(Some(out.into_iter().collect()))
            }
            Some(p_ident) => {
                let p = p_ident.as_ref();
                let mut found = false;
                for parts in all {
                    if parts.len() >= p.len() && parts[..p.len()] == p[..] {
                        found = true;
                        if parts.len() > p.len() {
                            out.insert(
                                NamespaceIdent::from_vec(parts[..=p.len()].to_vec())
                                    .map_err(|e| CatalogError::Decode(e.to_string()))?,
                            );
                        }
                    }
                }
                Ok(found.then(|| out.into_iter().collect()))
            }
        }
    }

    pub(crate) async fn sql_namespace_exists(
        &self,
        ns: &NamespaceIdent,
    ) -> Result<bool, CatalogError> {
        let key = ns.as_ref().join(".");
        let prefix = format!("{key}.");
        let len = i32::try_from(prefix.chars().count())
            .map_err(|_| CatalogError::InvalidArgument("namespace too long".into()))?;
        let exists: Option<(i32,)> = with_backend!(&self.store, |pool| {
            sqlx::query_as(
                "SELECT 1 FROM iceberg_tables \
                 WHERE catalog_name = $1 AND (table_namespace = $2 OR SUBSTR(table_namespace, 1, $3) = $4) \
                 UNION \
                 SELECT 1 FROM iceberg_namespace_properties \
                 WHERE catalog_name = $1 AND (namespace = $2 OR SUBSTR(namespace, 1, $3) = $4) \
                 LIMIT 1",
            )
            .bind(&self.catalog_name)
            .bind(&key)
            .bind(len)
            .bind(&prefix)
            .fetch_optional(pool)
            .await?
        });
        Ok(exists.is_some())
    }

    pub(crate) async fn sql_get_namespace(
        &self,
        ns: &NamespaceIdent,
    ) -> Result<Option<Props>, CatalogError> {
        let key = ns.as_ref().join(".");
        let rows: Vec<(String, Option<String>)> = with_backend!(&self.store, |pool| {
            sqlx::query_as(
                "SELECT property_key, property_value FROM iceberg_namespace_properties \
                 WHERE catalog_name = $1 AND namespace = $2 ORDER BY property_key ASC",
            )
            .bind(&self.catalog_name)
            .bind(&key)
            .fetch_all(pool)
            .await?
        });
        if rows.is_empty() && !self.sql_namespace_exists(ns).await? {
            return Ok(None);
        }
        Ok(Some(
            rows.into_iter()
                .filter_map(|(k, v)| v.map(|v| (k, v)))
                .collect(),
        ))
    }

    pub(crate) async fn sql_list_tables(
        &self,
        ns: &NamespaceIdent,
    ) -> Result<Option<Vec<(TableIdent, Option<AccessClass>)>>, CatalogError> {
        if !self.sql_namespace_exists(ns).await? {
            return Ok(None);
        }
        let key = ns.as_ref().join(".");
        let sql = format!(
            "SELECT t.table_name, COALESCE(o_full.access_class, o_short.access_class) \
             {OWNER_JOIN} WHERE t.catalog_name = $1 AND t.table_namespace = $2 \
             AND t.metadata_location IS NOT NULL AND TRIM(t.metadata_location) <> '' \
             AND (t.iceberg_type IS NULL OR UPPER(t.iceberg_type) = 'TABLE') \
             ORDER BY t.table_name ASC"
        );
        let rows: Vec<(String, Option<String>)> = with_backend!(&self.store, |pool| {
            sqlx::query_as(&sql)
                .bind(&self.catalog_name)
                .bind(&key)
                .fetch_all(pool)
                .await?
        });
        rows.into_iter()
            .map(|(name, cls)| {
                let access = cls.as_deref().map(AccessClass::from_str).transpose()?;
                Ok((TableIdent::new(ns.clone(), name), access))
            })
            .collect::<Result<Vec<_>, CatalogError>>()
            .map(Some)
    }

    pub(crate) async fn sql_lookup_table(
        &self,
        table: &TableIdent,
    ) -> Result<Option<CatalogTableEntry>, CatalogError> {
        let ns_key = table.namespace().as_ref().join(".");
        let sql = format!(
            "SELECT t.metadata_location, \
                    COALESCE(o_full.access_class, o_short.access_class), \
                    COALESCE(o_full.license_class, o_short.license_class), \
                    CASE WHEN EXISTS ( \
                        SELECT 1 FROM lineage_edges le \
                        JOIN connector_registry cr ON cr.connector_id = le.src_id \
                        WHERE le.src_kind = 'connector' \
                          AND le.dst_kind = 'table' \
                          AND (le.dst_id = COALESCE(o_full.table_fqn, o_short.table_fqn) \
                               OR le.dst_id = t.catalog_name || '.' || t.table_namespace || '.' || t.table_name) \
                          AND cr.export_allowed = FALSE \
                    ) THEN 1 ELSE 0 END \
             {OWNER_JOIN} WHERE t.catalog_name = $1 AND t.table_namespace = $2 \
             AND t.table_name = $3 AND (t.iceberg_type IS NULL OR UPPER(t.iceberg_type) = 'TABLE')"
        );
        type LookupRow = (Option<String>, Option<String>, Option<String>, i32);
        let row: Option<LookupRow> = with_backend!(&self.store, |pool| {
            sqlx::query_as(&sql)
                .bind(&self.catalog_name)
                .bind(&ns_key)
                .bind(table.name())
                .fetch_optional(pool)
                .await?
        });
        let Some((metadata_location, cls, lic, connector_blocked)) = row else {
            return Ok(None);
        };
        let metadata_location = metadata_location.filter(|loc| !loc.trim().is_empty());
        let access_class = cls.as_deref().map(AccessClass::from_str).transpose()?;
        let license_class = lic
            .as_deref()
            .map(LicenseClass::from_str)
            .transpose()
            .map_err(|e| CatalogError::Decode(e.to_string()))?;
        let export_allowed =
            license_class.is_some_and(|l| l.export_allowed()) && connector_blocked == 0;
        Ok(Some(CatalogTableEntry {
            metadata_location,
            access_class,
            export_allowed,
        }))
    }

    pub(crate) async fn read_table_metadata(
        &self,
        loc: &str,
    ) -> Result<TableMetadata, CatalogError> {
        let bytes = self.resolver.read_bytes(loc).await?;
        serde_json::from_slice(&bytes)
            .map_err(|e| CatalogError::Decode(format!("invalid iceberg metadata json: {e}")))
    }
}

#[async_trait]
impl Catalog for IcebergSqlCatalog {
    async fn list_namespaces(&self, parent: Option<&NamespaceIdent>) -> R<Vec<NamespaceIdent>> {
        self.sql_list_namespaces(parent)
            .await
            .map_err(io_err)?
            .ok_or_else(|| IcebergError::new(ErrorKind::NamespaceNotFound, "namespace not found"))
    }
    async fn get_namespace(&self, ns: &NamespaceIdent) -> R<Namespace> {
        let props = self
            .sql_get_namespace(ns)
            .await
            .map_err(io_err)?
            .ok_or_else(|| IcebergError::new(ErrorKind::NamespaceNotFound, ns.to_string()))?;
        Ok(Namespace::with_properties(ns.clone(), props))
    }
    async fn namespace_exists(&self, ns: &NamespaceIdent) -> R<bool> {
        self.sql_namespace_exists(ns).await.map_err(io_err)
    }
    async fn list_tables(&self, ns: &NamespaceIdent) -> R<Vec<TableIdent>> {
        let rows = self
            .sql_list_tables(ns)
            .await
            .map_err(io_err)?
            .ok_or_else(|| IcebergError::new(ErrorKind::NamespaceNotFound, ns.to_string()))?;
        Ok(rows
            .into_iter()
            .filter(|(_, c)| {
                self.access_mode == CatalogAccessMode::InternalTrusted
                    || *c == Some(AccessClass::Open)
            })
            .map(|(ident, _)| ident)
            .collect())
    }
    async fn load_table(&self, table: &TableIdent) -> R<Table> {
        let entry = self
            .sql_lookup_table(table)
            .await
            .map_err(io_err)?
            .ok_or_else(|| IcebergError::new(ErrorKind::TableNotFound, table.to_string()))?;
        if self.access_mode == CatalogAccessMode::OpenOnly
            && entry.access_class != Some(AccessClass::Open)
        {
            return Err(IcebergError::new(
                ErrorKind::PreconditionFailed,
                format!("table `{table}` requires Arrow Flight SQL gateway access"),
            ));
        }
        let Some(metadata_location) = entry.metadata_location else {
            return Err(IcebergError::new(
                ErrorKind::DataInvalid,
                format!("table `{table}` has no metadata location"),
            ));
        };
        let metadata = self
            .read_table_metadata(&metadata_location)
            .await
            .map_err(io_err)?;
        Table::builder()
            .file_io(self.resolver.file_io())
            .metadata_location(metadata_location)
            .metadata(metadata)
            .identifier(table.clone())
            .readonly(true)
            .runtime(Runtime::try_current()?)
            .build()
    }
    async fn table_exists(&self, table: &TableIdent) -> R<bool> {
        let Some(entry) = self.sql_lookup_table(table).await.map_err(io_err)? else {
            return Ok(false);
        };
        Ok(entry.metadata_location.is_some()
            && (self.access_mode == CatalogAccessMode::InternalTrusted
                || entry.access_class == Some(AccessClass::Open)))
    }
    async fn create_namespace(&self, _: &NamespaceIdent, _: Props) -> R<Namespace> {
        ro("create_namespace")
    }
    async fn update_namespace(&self, _: &NamespaceIdent, _: Props) -> R<()> {
        ro("update_namespace")
    }
    async fn drop_namespace(&self, _: &NamespaceIdent) -> R<()> {
        ro("drop_namespace")
    }
    async fn create_table(&self, _: &NamespaceIdent, _: TableCreation) -> R<Table> {
        ro("create_table")
    }
    async fn drop_table(&self, _: &TableIdent) -> R<()> {
        ro("drop_table")
    }
    async fn purge_table(&self, _: &TableIdent) -> R<()> {
        ro("purge_table")
    }
    async fn rename_table(&self, _: &TableIdent, _: &TableIdent) -> R<()> {
        ro("rename_table")
    }
    async fn register_table(&self, _: &TableIdent, _: String) -> R<Table> {
        ro("register_table")
    }
    async fn update_table(&self, _: TableCommit) -> R<Table> {
        ro("update_table")
    }
}
