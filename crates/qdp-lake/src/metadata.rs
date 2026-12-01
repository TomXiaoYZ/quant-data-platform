//! Iceberg format v2 table metadata (`v{N}-{uuid}.metadata.json`) and value model.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Primitive Iceberg types supported by the M0 lake tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IcebergType {
    Boolean,
    Int,
    Long,
    Double,
    Date,
    String,
    /// UTC timestamp with microsecond precision.
    Timestamptz,
}

/// Identity partition values carried in manifests; `date` sources use `Int` (days since 1970-01-01).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(untagged)]
pub enum Value {
    Int(i32),
    Long(i64),
    String(String),
}

/// Avro `int`/`date` decode through `visit_i32` and `long` through `visit_i64`, so the width survives.
impl<'de> Deserialize<'de> for Value {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl serde::de::Visitor<'_> for V {
            type Value = Value;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an int, long or string partition value")
            }
            fn visit_i32<E>(self, v: i32) -> Result<Value, E> {
                Ok(Value::Int(v))
            }
            fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
                Ok(Value::Long(v))
            }
            fn visit_str<E>(self, v: &str) -> Result<Value, E> {
                Ok(Value::String(v.to_owned()))
            }
        }
        d.deserialize_any(V)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SchemaField {
    pub id: i32,
    pub name: String,
    pub required: bool,
    #[serde(rename = "type")]
    pub ty: IcebergType,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct TableSchema {
    #[serde(rename = "type")]
    pub kind: String,
    pub schema_id: i32,
    pub fields: Vec<SchemaField>,
}

impl TableSchema {
    /// Assigns stable field ids `1..=n` in declaration order.
    pub fn new(fields: &[(&str, IcebergType, bool)]) -> Self {
        let fields = (1..)
            .zip(fields)
            .map(|(id, (name, ty, required))| SchemaField {
                id,
                name: (*name).to_owned(),
                required: *required,
                ty: *ty,
            })
            .collect();
        Self {
            kind: "struct".to_owned(),
            schema_id: 0,
            fields,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct PartitionField {
    pub name: String,
    pub transform: String,
    pub source_id: i32,
    pub field_id: i32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct PartitionSpec {
    pub spec_id: i32,
    pub fields: Vec<PartitionField>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct Snapshot {
    pub snapshot_id: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_snapshot_id: Option<i64>,
    pub sequence_number: i64,
    pub timestamp_ms: i64,
    pub manifest_list: String,
    pub summary: BTreeMap<String, String>,
    pub schema_id: i32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct SnapshotRef {
    pub snapshot_id: i64,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_ref_age_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct SnapshotLogEntry {
    pub timestamp_ms: i64,
    pub snapshot_id: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct MetadataLogEntry {
    pub timestamp_ms: i64,
    pub metadata_file: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct TableMetadata {
    pub format_version: u8,
    pub table_uuid: String,
    pub location: String,
    pub last_sequence_number: i64,
    pub last_updated_ms: i64,
    pub last_column_id: i32,
    pub current_schema_id: i32,
    pub schemas: Vec<TableSchema>,
    pub default_spec_id: i32,
    pub partition_specs: Vec<PartitionSpec>,
    pub last_partition_id: i32,
    pub default_sort_order_id: i32,
    pub sort_orders: Vec<serde_json::Value>,
    pub properties: BTreeMap<String, String>,
    pub current_snapshot_id: Option<i64>,
    pub snapshots: Vec<Snapshot>,
    pub snapshot_log: Vec<SnapshotLogEntry>,
    pub metadata_log: Vec<MetadataLogEntry>,
    pub refs: BTreeMap<String, SnapshotRef>,
}

impl TableMetadata {
    /// Fresh v2 metadata with identity partitions on `partition_cols` and no snapshot.
    pub fn new(
        location: String,
        schema: TableSchema,
        partition_cols: &[&str],
        properties: BTreeMap<String, String>,
    ) -> Self {
        let fields: Vec<PartitionField> = (1000..)
            .zip(partition_cols)
            .filter_map(|(field_id, col)| {
                let source = schema.fields.iter().find(|f| f.name == *col)?;
                Some(PartitionField {
                    name: source.name.clone(),
                    transform: "identity".to_owned(),
                    source_id: source.id,
                    field_id,
                })
            })
            .collect();
        Self {
            format_version: 2,
            table_uuid: uuid::Uuid::new_v4().to_string(),
            location,
            last_sequence_number: 0,
            last_updated_ms: now_ms(),
            last_column_id: schema.fields.iter().map(|f| f.id).max().unwrap_or(0),
            current_schema_id: schema.schema_id,
            last_partition_id: fields.last().map_or(999, |f| f.field_id),
            schemas: vec![schema],
            default_spec_id: 0,
            partition_specs: vec![PartitionSpec { spec_id: 0, fields }],
            default_sort_order_id: 0,
            sort_orders: vec![serde_json::json!({"order-id": 0, "fields": []})],
            properties,
            current_snapshot_id: None,
            snapshots: Vec::new(),
            snapshot_log: Vec::new(),
            metadata_log: Vec::new(),
            refs: BTreeMap::new(),
        }
    }

    pub fn current_schema(&self) -> &TableSchema {
        let id = self.current_schema_id;
        self.schemas
            .iter()
            .find(|s| s.schema_id == id)
            .unwrap_or(&self.schemas[0])
    }

    pub fn default_spec(&self) -> &PartitionSpec {
        let id = self.default_spec_id;
        self.partition_specs
            .iter()
            .find(|s| s.spec_id == id)
            .unwrap_or(&self.partition_specs[0])
    }

    pub fn snapshot(&self, snapshot_id: i64) -> Option<&Snapshot> {
        self.snapshots.iter().find(|s| s.snapshot_id == snapshot_id)
    }

    pub fn current_snapshot(&self) -> Option<&Snapshot> {
        self.current_snapshot_id.and_then(|id| self.snapshot(id))
    }

    /// Partition field names paired with their source column types.
    pub fn partition_types(&self) -> Vec<(String, IcebergType)> {
        let schema = self.current_schema();
        self.default_spec()
            .fields
            .iter()
            .filter_map(|p| {
                let source = schema.fields.iter().find(|f| f.id == p.source_id)?;
                Some((p.name.clone(), source.ty))
            })
            .collect()
    }

    /// Points `main` and `current-snapshot-id` at `snapshot_id` and logs the switch.
    pub fn set_main(&mut self, snapshot_id: i64) {
        self.current_snapshot_id = Some(snapshot_id);
        self.refs.insert(
            "main".to_owned(),
            SnapshotRef {
                snapshot_id,
                kind: "branch".to_owned(),
                max_ref_age_ms: None,
            },
        );
        self.snapshot_log.push(SnapshotLogEntry {
            timestamp_ms: self.last_updated_ms,
            snapshot_id,
        });
    }
}

/// One Parquet data file registered (or to be registered) in a manifest's `data_file` record.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DataFileMeta {
    pub file_path: String,
    pub file_size_in_bytes: i64,
    pub record_count: i64,
    pub partition: BTreeMap<String, Value>,
}

pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}
