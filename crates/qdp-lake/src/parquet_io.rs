//! Parquet data-file writer: ZSTD(3), `PARQUET:field_id` bound to Iceberg ids, per-column stats switch.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, Scalar, TimestampMicrosecondArray};
use arrow::compute::kernels::cmp::eq;
use arrow::datatypes::{
    DataType, Date32Type, Field, Int32Type, Int64Type, Schema, SchemaRef, TimeUnit,
    TimestampMicrosecondType,
};
use arrow::temporal_conversions::date32_to_datetime;
use parquet::arrow::AsyncArrowWriter;
use parquet::arrow::async_writer::ParquetObjectWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;

use crate::metadata::{DataFileMeta, IcebergType, TableMetadata, TableSchema, Value};
use crate::{LakeError, store_for};

/// Per-file write switches.
#[derive(Debug, Clone, Default)]
pub struct ParquetWriteOptions {
    /// Large text / JSON columns whose min/max statistics and dictionary encoding are disabled.
    pub no_stats_columns: Vec<String>,
    /// `(event_time, available_at)` columns asserted as `available_at >= event_time` before writing.
    pub bitemporal: Option<(String, String)>,
}

/// Arrow schema whose fields carry `PARQUET:field_id` equal to the Iceberg field id.
pub fn arrow_schema(schema: &TableSchema) -> SchemaRef {
    let fields: Vec<Field> = schema
        .fields
        .iter()
        .map(|f| {
            let dt = match f.ty {
                IcebergType::Boolean => DataType::Boolean,
                IcebergType::Int => DataType::Int32,
                IcebergType::Long => DataType::Int64,
                IcebergType::Double => DataType::Float64,
                IcebergType::Date => DataType::Date32,
                IcebergType::String => DataType::Utf8,
                IcebergType::Timestamptz => {
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
                }
            };
            let md = HashMap::from([("PARQUET:field_id".to_owned(), f.id.to_string())]);
            Field::new(&f.name, dt, !f.required).with_metadata(md)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

/// Writes one single-partition batch under `{location}/data/` and returns its manifest metadata.
pub async fn write_data_file(
    table: &TableMetadata,
    batch: &RecordBatch,
    opts: &ParquetWriteOptions,
) -> Result<DataFileMeta, LakeError> {
    if batch.num_rows() == 0 {
        return Err(LakeError::InvalidBatch("empty batch".to_owned()));
    }
    if let Some((event_col, avail_col)) = &opts.bitemporal {
        let (event, avail) = (ts_column(batch, event_col)?, ts_column(batch, avail_col)?);
        let bad = |i| event.is_null(i) || avail.is_null(i) || avail.value(i) < event.value(i);
        if let Some(row) = (0..batch.num_rows()).find(|&i| bad(i)) {
            return Err(LakeError::TemporalViolation { row });
        }
    }
    // Rebind by column name so every field id and type is pinned regardless of input order.
    let schema = arrow_schema(table.current_schema());
    let columns = (schema.fields().iter())
        .map(|f| batch_column(batch, f.name()).cloned())
        .collect::<Result<_, _>>()?;
    let batch = RecordBatch::try_new(schema.clone(), columns)?;

    let mut partition = BTreeMap::new();
    let mut dirs = Vec::new();
    for (name, ty) in table.partition_types() {
        let col = batch_column(&batch, &name)?;
        let same = eq(col, &Scalar::new(col.slice(0, 1)))?;
        if col.null_count() > 0 || same.true_count() != col.len() {
            let msg = format!("partition column `{name}` must hold one non-null value");
            return Err(LakeError::InvalidBatch(msg));
        }
        let (value, label) = match ty {
            IcebergType::Int => {
                let v = col.as_primitive::<Int32Type>().value(0);
                (Value::Int(v), v.to_string())
            }
            IcebergType::Date => {
                let v = col.as_primitive::<Date32Type>().value(0);
                let label = date32_to_datetime(v).map_or(v.to_string(), |d| d.date().to_string());
                (Value::Int(v), label)
            }
            IcebergType::String => {
                let v = col.as_string::<i32>().value(0).to_owned();
                (Value::String(v.clone()), v)
            }
            IcebergType::Long => {
                let v = col.as_primitive::<Int64Type>().value(0);
                (Value::Long(v), v.to_string())
            }
            _ => return Err(LakeError::UnsupportedPartitionType(name)),
        };
        dirs.push(format!("{name}={label}"));
        partition.insert(name, value);
    }
    dirs.push(format!("{}.parquet", uuid::Uuid::new_v4()));
    let file_path = format!("{}/data/{}", table.location, dirs.join("/"));

    let mut props =
        WriterProperties::builder().set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?));
    for col in &opts.no_stats_columns {
        let path = ColumnPath::from(col.as_str());
        props = props
            .set_column_statistics_enabled(path.clone(), EnabledStatistics::None)
            .set_column_dictionary_enabled(path, false);
    }
    let (store, path) = store_for(&file_path)?;
    let store: Arc<dyn object_store::ObjectStore> = Arc::from(store);
    let sink = ParquetObjectWriter::new(store.clone(), path.clone());
    let mut writer = AsyncArrowWriter::try_new(sink, schema, Some(props.build()))?;
    writer.write(&batch).await?;
    writer.close().await?;
    // Size comes from the object store itself, i.e. the bytes that actually landed.
    let size = store.head(&path).await?.size;
    Ok(DataFileMeta {
        file_path,
        file_size_in_bytes: size as i64,
        record_count: batch.num_rows() as i64,
        partition,
    })
}

fn batch_column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a ArrayRef, LakeError> {
    let idx = batch.schema().index_of(name)?;
    Ok(batch.column(idx))
}

fn ts_column<'a>(
    batch: &'a RecordBatch,
    name: &str,
) -> Result<&'a TimestampMicrosecondArray, LakeError> {
    (batch_column(batch, name)?.as_primitive_opt::<TimestampMicrosecondType>())
        .ok_or_else(|| LakeError::InvalidBatch(format!("`{name}` is not a timestamptz column")))
}
