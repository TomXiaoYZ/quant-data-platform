//! Iceberg v2 Avro manifests (`manifest-*.avro`) and manifest lists (`manifest-list-*.avro`).

use apache_avro::{Reader, Schema, Writer, from_value, to_value};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::metadata::{DataFileMeta, IcebergType, TableMetadata};
use crate::{LakeError, get, put};

pub const STATUS_EXISTING: i32 = 0;
pub const STATUS_ADDED: i32 = 1;
pub const STATUS_DELETED: i32 = 2;

/// One `manifest_entry` row; snapshot id and sequence numbers are always written explicitly.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManifestEntry {
    pub status: i32,
    pub snapshot_id: i64,
    pub sequence_number: i64,
    pub file_sequence_number: i64,
    #[serde(rename = "data_file")]
    pub file: DataFileMeta,
}

/// One `manifest_file` row of a manifest list.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ManifestFile {
    pub manifest_path: String,
    pub manifest_length: i64,
    pub partition_spec_id: i32,
    pub sequence_number: i64,
    pub min_sequence_number: i64,
    pub added_snapshot_id: i64,
    pub added_files_count: i32,
    pub existing_files_count: i32,
    pub deleted_files_count: i32,
    pub added_rows_count: i64,
    pub existing_rows_count: i64,
    pub deleted_rows_count: i64,
}

const MANIFEST_LIST_SCHEMA: &str = r#"{"type":"record","name":"manifest_file","fields":[
{"name":"manifest_path","type":"string","field-id":500},
{"name":"manifest_length","type":"long","field-id":501},
{"name":"partition_spec_id","type":"int","field-id":502},
{"name":"content","type":"int","default":0,"field-id":517},
{"name":"sequence_number","type":"long","field-id":515},
{"name":"min_sequence_number","type":"long","field-id":516},
{"name":"added_snapshot_id","type":"long","field-id":503},
{"name":"added_files_count","type":"int","field-id":504},
{"name":"existing_files_count","type":"int","field-id":505},
{"name":"deleted_files_count","type":"int","field-id":506},
{"name":"added_rows_count","type":"long","field-id":512},
{"name":"existing_rows_count","type":"long","field-id":513},
{"name":"deleted_rows_count","type":"long","field-id":514}]}"#;

fn manifest_schema(table: &TableMetadata) -> Result<String, LakeError> {
    let parts: Vec<String> = (table.default_spec().fields.iter())
        .zip(table.partition_types())
        .map(|(pf, (name, ty))| {
            let avro_ty = match ty {
                IcebergType::Int => r#""int""#,
                IcebergType::Long => r#""long""#,
                IcebergType::Date => r#"{"type":"int","logicalType":"date"}"#,
                IcebergType::String => r#""string""#,
                _ => return Err(LakeError::UnsupportedPartitionType(name)),
            };
            let id = pf.field_id;
            Ok(format!(
                r#"{{"name":"{name}","type":["null",{avro_ty}],"default":null,"field-id":{id}}}"#
            ))
        })
        .collect::<Result<_, _>>()?;
    Ok(format!(
        r#"{{"type":"record","name":"manifest_entry","fields":[
{{"name":"status","type":"int","field-id":0}},
{{"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1}},
{{"name":"sequence_number","type":["null","long"],"default":null,"field-id":3}},
{{"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4}},
{{"name":"data_file","type":{{"type":"record","name":"r2","fields":[
{{"name":"content","type":"int","default":0,"field-id":134}},
{{"name":"file_path","type":"string","field-id":100}},
{{"name":"file_format","type":"string","default":"PARQUET","field-id":101}},
{{"name":"partition","type":{{"type":"record","name":"r102","fields":[{}]}},"field-id":102}},
{{"name":"record_count","type":"long","field-id":103}},
{{"name":"file_size_in_bytes","type":"long","field-id":104}}]}},"field-id":2}}]}}"#,
        parts.join(",")
    ))
}

/// Serializes `rows` through schema resolution (which fills field defaults) and returns the file length.
async fn write_avro<T: Serialize>(
    uri: &str,
    schema: &str,
    metadata: &[(&str, String)],
    rows: &[T],
) -> Result<i64, LakeError> {
    let schema = Schema::parse_str(schema)?;
    let mut writer = Writer::new(&schema, Vec::new());
    for (key, value) in metadata {
        writer.add_user_metadata((*key).to_owned(), value)?;
    }
    for row in rows {
        writer.append(to_value(row)?.resolve(&schema)?)?;
    }
    let bytes = writer.into_inner()?;
    let len = bytes.len() as i64;
    put(uri, bytes).await?;
    Ok(len)
}

async fn read_avro<T: DeserializeOwned>(uri: &str) -> Result<Vec<T>, LakeError> {
    let bytes = get(uri).await?;
    Reader::new(&bytes[..])?
        .map(|row| Ok(from_value(&row?)?))
        .collect()
}

/// Writes a data manifest for the table's default spec and summarizes it for the manifest list.
pub async fn write_manifest(
    table: &TableMetadata,
    snapshot_id: i64,
    sequence_number: i64,
    entries: &[ManifestEntry],
) -> Result<ManifestFile, LakeError> {
    let spec = table.default_spec();
    let mut mf = ManifestFile {
        manifest_path: format!(
            "{}/metadata/manifest-{}.avro",
            table.location,
            uuid::Uuid::new_v4()
        ),
        partition_spec_id: spec.spec_id,
        sequence_number,
        // Spec field 516: minimum over live (non-DELETED) entries, 0 when none are live.
        min_sequence_number: (entries.iter().filter(|e| e.status != STATUS_DELETED))
            .map(|e| e.sequence_number)
            .min()
            .unwrap_or(0),
        added_snapshot_id: snapshot_id,
        ..ManifestFile::default()
    };
    for e in entries {
        let (files, rows) = match e.status {
            STATUS_ADDED => (&mut mf.added_files_count, &mut mf.added_rows_count),
            STATUS_DELETED => (&mut mf.deleted_files_count, &mut mf.deleted_rows_count),
            _ => (&mut mf.existing_files_count, &mut mf.existing_rows_count),
        };
        *files += 1;
        *rows += e.file.record_count;
    }
    let metadata = [
        ("schema", serde_json::to_string(table.current_schema())?),
        ("schema-id", table.current_schema_id.to_string()),
        ("partition-spec", serde_json::to_string(&spec.fields)?),
        ("partition-spec-id", spec.spec_id.to_string()),
        ("format-version", "2".to_owned()),
        ("content", "data".to_owned()),
    ];
    let schema = manifest_schema(table)?;
    mf.manifest_length = write_avro(&mf.manifest_path, &schema, &metadata, entries).await?;
    Ok(mf)
}

pub async fn read_manifest(mf: &ManifestFile) -> Result<Vec<ManifestEntry>, LakeError> {
    read_avro(&mf.manifest_path).await
}

/// Writes `manifest-list-{uuid}.avro` and returns its URI.
pub async fn write_manifest_list(
    table: &TableMetadata,
    snapshot_id: i64,
    parent_snapshot_id: Option<i64>,
    sequence_number: i64,
    manifests: &[ManifestFile],
) -> Result<String, LakeError> {
    let uri = format!(
        "{}/metadata/manifest-list-{}.avro",
        table.location,
        uuid::Uuid::new_v4()
    );
    let parent = parent_snapshot_id.map_or("null".to_owned(), |p| p.to_string());
    let metadata = [
        ("snapshot-id", snapshot_id.to_string()),
        ("parent-snapshot-id", parent),
        ("sequence-number", sequence_number.to_string()),
        ("format-version", "2".to_owned()),
    ];
    write_avro(&uri, MANIFEST_LIST_SCHEMA, &metadata, manifests).await?;
    Ok(uri)
}

pub async fn read_manifest_list(uri: &str) -> Result<Vec<ManifestFile>, LakeError> {
    read_avro(uri).await
}
