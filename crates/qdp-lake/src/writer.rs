//! Streaming, partition-aware, size-rolling Parquet writer on iceberg-rust's writer stack.
//!
//! Each output file carries PageIndex, optional bloom filters and sorting-column metadata; its `DataFile`
//! carries per-column sizes, value / null / NaN counts and lower / upper bounds (fields 108–128).

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Decimal128Type, Field, SchemaRef, TimestampMicrosecondType};
use futures::{Stream, StreamExt};
use iceberg::arrow::{RecordBatchPartitionSplitter, schema_to_arrow_schema};
use iceberg::spec::{
    DataFile, DataFileFormat, Datum, PartitionKey, PartitionSpecRef, PrimitiveLiteral,
    TableMetadata,
};
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::{RollingFileWriter, RollingFileWriterBuilder};
use parquet::arrow::ArrowSchemaConverter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::SortingColumn;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;

use crate::{LakeError, ObjectStoreRegistry};

/// Iceberg's default `write.metadata.metrics.default = truncate(16)` for string bounds.
const BOUND_CHARS: usize = 16;
/// Row-group ceilings; whichever is hit first closes the group.
const MAX_ROW_GROUP_ROWS: usize = 65_536;
const MAX_ROW_GROUP_BYTES: usize = 64 << 20;

type Rolling =
    RollingFileWriter<ParquetWriterBuilder, DefaultLocationGenerator, DefaultFileNameGenerator>;
type RollingBuilder = RollingFileWriterBuilder<
    ParquetWriterBuilder,
    DefaultLocationGenerator,
    DefaultFileNameGenerator,
>;

/// Write switches shared by every file of one writer.
#[derive(Debug, Clone)]
pub struct ParquetWriteOptions {
    /// Large text / JSON columns whose statistics (hence bounds) and dictionary encoding are disabled.
    pub no_stats_columns: Vec<String>,
    /// `(event_time, available_at)` columns asserted non-null with `available_at >= event_time`.
    pub bitemporal: Option<(String, String)>,
    /// A file rolls over once its written plus buffered bytes exceed this size.
    pub target_file_size_bytes: usize,
    /// Columns that get a Parquet split-block bloom filter.
    pub bloom_filter_columns: Vec<String>,
    /// Ascending sort key recorded in each row group's `sorting_columns` (the caller supplies sorted input).
    pub sort_columns: Vec<String>,
}

impl Default for ParquetWriteOptions {
    fn default() -> Self {
        Self {
            no_stats_columns: Vec::new(),
            bitemporal: None,
            target_file_size_bytes: 128 << 20,
            bloom_filter_columns: Vec::new(),
            sort_columns: Vec::new(),
        }
    }
}

/// Arrow schema of an Iceberg schema; every field carries `PARQUET:field_id`.
pub fn arrow_schema(schema: &iceberg::spec::Schema) -> Result<SchemaRef, LakeError> {
    Ok(Arc::new(schema_to_arrow_schema(schema)?))
}

/// Routes each row of a batch stream to its partition and rolls files at `target_file_size_bytes`.
pub struct RollingPartitionedWriter {
    arrow: SchemaRef,
    spec: PartitionSpecRef,
    splitter: Option<RecordBatchPartitionSplitter>,
    builder: RollingBuilder,
    bitemporal: Option<(String, String)>,
    open: HashMap<String, (Option<PartitionKey>, Rolling)>,
}

impl RollingPartitionedWriter {
    /// Writes under the table's data location for its current schema and default partition spec.
    pub fn try_new(
        registry: &ObjectStoreRegistry,
        table: &TableMetadata,
        opts: &ParquetWriteOptions,
    ) -> Result<Self, LakeError> {
        Self::try_new_with_sorting(registry, table, opts, None)
    }

    pub(crate) fn try_new_with_sorting(
        registry: &ObjectStoreRegistry,
        table: &TableMetadata,
        opts: &ParquetWriteOptions,
        sorting: Option<Vec<(String, bool, bool)>>,
    ) -> Result<Self, LakeError> {
        let schema = table.current_schema().clone();
        let arrow = arrow_schema(&schema)?;
        let spec = table.default_partition_spec().clone();
        let splitter = (!spec.is_unpartitioned())
            .then(|| {
                RecordBatchPartitionSplitter::try_new_with_computed_values(
                    schema.clone(),
                    spec.clone(),
                )
            })
            .transpose()?;
        let parquet = ParquetWriterBuilder::new(writer_properties(&arrow, opts, sorting)?, schema);
        let prefix = uuid::Uuid::new_v4().to_string();
        let builder = RollingFileWriterBuilder::new(
            parquet,
            opts.target_file_size_bytes,
            registry.file_io(),
            DefaultLocationGenerator::new(table)?,
            DefaultFileNameGenerator::new(prefix, None, DataFileFormat::Parquet),
        );
        Ok(Self {
            arrow,
            spec,
            splitter,
            builder,
            bitemporal: opts.bitemporal.clone(),
            open: HashMap::new(),
        })
    }

    /// Validates, rebinds by column name and splits one batch into per-partition slices.
    fn split(
        &self,
        batch: &RecordBatch,
    ) -> Result<Vec<(Option<PartitionKey>, RecordBatch)>, LakeError> {
        if let Some((event_col, avail_col)) = &self.bitemporal {
            check_bitemporal(batch, event_col, avail_col)?;
        }
        let batch = rebind(batch, &self.arrow)?;
        Ok(match &self.splitter {
            None => vec![(None, batch)],
            Some(s) => (s.split(&batch)?.into_iter())
                .map(|(key, part)| (Some(key), part))
                .collect(),
        })
    }

    async fn write_parts(
        &mut self,
        parts: Vec<(Option<PartitionKey>, RecordBatch)>,
    ) -> Result<(), LakeError> {
        for (key, part) in parts {
            let path = key.as_ref().map(PartitionKey::to_path).unwrap_or_default();
            let builder = &self.builder;
            let (key, writer) = self
                .open
                .entry(path)
                .or_insert_with(|| (key, builder.build()));
            writer.write(key, &part).await?;
        }
        Ok(())
    }

    /// Writes one batch; empty batches are no-ops.
    pub async fn write(&mut self, batch: &RecordBatch) -> Result<(), LakeError> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let parts = self.split(batch)?;
        self.write_parts(parts).await
    }

    /// Drains a `RecordBatchStream`-like stream, failing on its first error.
    pub async fn write_stream<S, E>(&mut self, stream: S) -> Result<(), LakeError>
    where
        S: Stream<Item = Result<RecordBatch, E>>,
        LakeError: From<E>,
    {
        let mut stream = std::pin::pin!(stream);
        while let Some(batch) = stream.next().await {
            self.write(&batch?).await?;
        }
        Ok(())
    }

    /// Closes every open file and returns their `DataFile`s ready for a commit.
    pub async fn close(self) -> Result<Vec<DataFile>, LakeError> {
        let mut files = Vec::new();
        for (_, (key, writer)) in self.open {
            for mut b in writer.close().await? {
                let raw = b
                    .build()
                    .map_err(|e| LakeError::InvalidBatch(e.to_string()))?;
                let (lower, upper) = truncate_bounds(&raw);
                b.lower_bounds(lower)
                    .upper_bounds(upper)
                    .partition_spec_id(self.spec.spec_id());
                if let Some(key) = &key {
                    b.partition(key.data().clone());
                }
                files.push(
                    b.build()
                        .map_err(|e| LakeError::InvalidBatch(e.to_string()))?,
                );
            }
        }
        Ok(files)
    }
}

/// Writes one single-partition batch as exactly one file through the process-wide store pool.
pub async fn write_data_file(
    table: &TableMetadata,
    batch: &RecordBatch,
    opts: &ParquetWriteOptions,
) -> Result<DataFile, LakeError> {
    if batch.num_rows() == 0 {
        return Err(LakeError::InvalidBatch("empty batch".to_owned()));
    }
    let opts = ParquetWriteOptions {
        target_file_size_bytes: usize::MAX,
        ..opts.clone()
    };
    let mut writer =
        RollingPartitionedWriter::try_new(&ObjectStoreRegistry::shared(), table, &opts)?;
    let parts = writer.split(batch)?;
    if parts.len() != 1 {
        let msg = format!("batch spans {} partitions, expected one", parts.len());
        return Err(LakeError::InvalidBatch(msg));
    }
    writer.write_parts(parts).await?;
    Ok(writer.close().await?.remove(0))
}

fn writer_properties(
    arrow: &SchemaRef,
    opts: &ParquetWriteOptions,
    sorting_override: Option<Vec<(String, bool, bool)>>,
) -> Result<WriterProperties, LakeError> {
    let mut props = WriterProperties::builder()
        // Bounded row groups cap the in-flight encoder / dictionary / page-index memory per file
        // (parquet-rs defaults to 1 Mi rows, which held up to ~550 MiB RSS on a 2 GiB partition).
        .set_max_row_group_row_count(Some(MAX_ROW_GROUP_ROWS))
        .set_max_row_group_bytes(Some(MAX_ROW_GROUP_BYTES))
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_statistics_enabled(EnabledStatistics::Page)
        // Exact min/max: iceberg drops inexact bounds, qdp truncates strings itself afterwards.
        .set_statistics_truncate_length(None);
    // Dotted names address nested leaves (`book.venue`), matching `sort_columns`.
    let leaf = |col: &String| ColumnPath::new(col.split('.').map(str::to_owned).collect());
    for col in &opts.no_stats_columns {
        let path = leaf(col);
        props = props
            .set_column_statistics_enabled(path.clone(), EnabledStatistics::None)
            .set_column_dictionary_enabled(path, false);
    }
    for col in &opts.bloom_filter_columns {
        props = props.set_column_bloom_filter_enabled(leaf(col), true);
    }
    let sort_specs: Vec<(String, bool, bool)> = sorting_override.unwrap_or_else(|| {
        opts.sort_columns
            .iter()
            .map(|c| (c.clone(), false, true))
            .collect()
    });
    if !sort_specs.is_empty() {
        let descr = ArrowSchemaConverter::new().convert(arrow)?;
        let leaves: Vec<String> = descr.columns().iter().map(|c| c.path().string()).collect();
        let sorting = sort_specs
            .iter()
            .map(|(name, descending, nulls_first)| {
                let idx = leaves.iter().position(|l| l == name).ok_or_else(|| {
                    LakeError::InvalidBatch(format!("sort column `{name}` is not a leaf column"))
                })?;
                Ok(SortingColumn {
                    column_idx: idx as i32,
                    descending: *descending,
                    nulls_first: *nulls_first,
                })
            })
            .collect::<Result<Vec<_>, LakeError>>()?;
        props = props.set_sorting_columns(Some(sorting));
    }
    Ok(props.build())
}

/// Write boundary: both columns are microsecond timestamps, non-null, and `available_at >= event_time`.
fn check_bitemporal(
    batch: &RecordBatch,
    event_col: &str,
    avail_col: &str,
) -> Result<(), LakeError> {
    let ts = |name: &str| {
        let idx = batch.schema().index_of(name)?;
        (batch
            .column(idx)
            .as_primitive_opt::<TimestampMicrosecondType>()
            .cloned())
        .ok_or_else(|| LakeError::InvalidBatch(format!("`{name}` is not a timestamp(us) column")))
    };
    let (event, avail) = (ts(event_col)?, ts(avail_col)?);
    let bad = |i| event.is_null(i) || avail.is_null(i) || avail.value(i) < event.value(i);
    match (0..batch.num_rows()).find(|&i| bad(i)) {
        Some(row) => Err(LakeError::TemporalViolation { row }),
        None => Ok(()),
    }
}

/// Binds columns by name onto the table schema so field ids never depend on input order.
fn rebind(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch, LakeError> {
    let columns = (target.fields().iter())
        .map(|field| {
            let idx = batch.schema().index_of(field.name()).map_err(|_| {
                LakeError::InvalidBatch(format!("missing column `{}`", field.name()))
            })?;
            conform(field, batch.column(idx))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(RecordBatch::try_new(target.clone(), columns)?)
}

/// Write boundary: Decimal128 precision / scale must match the table and every value must fit.
pub(crate) fn conform(field: &Field, col: &ArrayRef) -> Result<ArrayRef, LakeError> {
    let (want, got) = (field.data_type(), col.data_type());
    match (want, got) {
        (DataType::Decimal128(p, s), DataType::Decimal128(gp, gs)) => {
            if (p, s) != (gp, gs) {
                let msg = format!(
                    "`{}` is decimal({gp},{gs}), table expects ({p},{s})",
                    field.name()
                );
                return Err(LakeError::InvalidDecimal(msg));
            }
            (col.as_primitive::<Decimal128Type>()
                .validate_decimal_precision(*p))
            .map_err(|e| LakeError::InvalidDecimal(format!("`{}`: {e}", field.name())))?;
            Ok(col.clone())
        }
        _ if want == got => Ok(col.clone()),
        (DataType::Timestamp(u, Some(_)), DataType::Timestamp(gu, Some(_))) if u == gu => {
            Ok(cast(col, want)?)
        }
        _ if want.equals_datatype(got) => Ok(cast(col, want)?),
        _ => Err(LakeError::InvalidBatch(format!(
            "`{}` is {got}, table expects {want}",
            field.name()
        ))),
    }
}

/// Truncates string bounds to 16 characters; an upper bound whose prefix cannot be incremented is dropped.
fn truncate_bounds(file: &DataFile) -> (HashMap<i32, Datum>, HashMap<i32, Datum>) {
    let text = |d: &Datum| match d.literal() {
        PrimitiveLiteral::String(s) if s.chars().count() > BOUND_CHARS => Some(s.clone()),
        _ => None,
    };
    let lower = (file.lower_bounds().iter())
        .map(|(id, d)| match text(d) {
            Some(s) => (
                *id,
                Datum::string(s.chars().take(BOUND_CHARS).collect::<String>()),
            ),
            None => (*id, d.clone()),
        })
        .collect();
    let upper = (file.upper_bounds().iter())
        .filter_map(|(id, d)| match text(d) {
            Some(s) => increment_prefix(&s).map(|s| (*id, Datum::string(s))),
            None => Some((*id, d.clone())),
        })
        .collect();
    (lower, upper)
}

/// Smallest 16-character-or-shorter string greater than every string with this prefix.
fn increment_prefix(s: &str) -> Option<String> {
    let mut chars: Vec<char> = s.chars().take(BOUND_CHARS).collect();
    while let Some(last) = chars.pop() {
        if let Some(next) = (last as u32 + 1..=0x10FFFF).find_map(char::from_u32) {
            chars.push(next);
            return Some(chars.into_iter().collect());
        }
    }
    None
}
