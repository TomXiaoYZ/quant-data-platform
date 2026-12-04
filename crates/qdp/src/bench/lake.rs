//! Lake-plane scenarios: S1 commit envelope, S2 read amplification, S3 concurrent writers and
//! S5 rolling-writer memory, all through `SqlLakeCommitter` + `qdp-query` on `file://`.

use super::fixture::{Db, Lake, append, bars, engine, file_size, i64s, query, write_opts};
use super::{BenchResult, Check, MIB, Outcome, Params, RssSampler, percentile};
use qdp_lake::iceberg::spec::{Literal, MAIN_BRANCH};
use qdp_lake::{
    CommitOp, ExpireSnapshotsOptions, LakeCommitter, LakeError, ObjectStoreRegistry,
    OverwriteValidation, ParquetWriteOptions, PartitionPredicate, RewriteManifestsOptions,
    RollingPartitionedWriter, WriterRole, write_data_file,
};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::time::Instant;

/// 2016-01-04 (a Monday) in days since the Unix epoch.
const D0: i32 = 16_804;

/// The first `n` weekday sessions from [`D0`] (NYSE-like cadence, no third-party calendar data).
fn sessions(n: usize) -> Vec<i32> {
    let weekday = |d: &i32| !matches!((d + 4) % 7, 0 | 6);
    (D0..).filter(weekday).take(n).collect()
}

fn iso(day: i32) -> String {
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap_or_default();
    (epoch + chrono::Duration::days(i64::from(day))).to_string()
}

/// S1: `s1_commits` single-file appends with periodic expire + manifest rewrite.
pub(crate) async fn s1_commit_envelope(p: &Params, db: &Db) -> BenchResult<Outcome> {
    let lake = Lake::new(db, "s1", "silver.bench_s1").await?;
    let (mut lat, mut max_meta, mut final_meta) = (Vec::new(), 0u64, 0u64);
    let mut maint_ms = Vec::new();
    for i in 0..p.s1_commits {
        let (_, meta) = lake.meta().await?;
        let b = bars(D0 + (i % 250) as i32, "S1", i as i64 * 4, 4, i as u64)?;
        let op = append(vec![lake.write(&meta, &b).await?]);
        let t = Instant::now();
        let snap = lake.c.commit(WriterRole::Worker, lake.fqn, op).await?;
        lat.push(t.elapsed().as_secs_f64() * 1e3);
        final_meta = file_size(&snap.metadata_location)?;
        max_meta = max_meta.max(final_meta);
        if (i + 1) % p.s1_maintain_every == 0 {
            let t = Instant::now();
            let m = lake.c.maintainer();
            let exp = ExpireSnapshotsOptions {
                max_snapshot_age_ms: 0,
                min_snapshots_to_keep: 32,
                previous_versions_max: Some(32),
                ..Default::default()
            };
            let (r, rw) = (WriterRole::Maintainer, RewriteManifestsOptions::default());
            m.expire_snapshots(r, lake.fqn, &exp).await?;
            m.rewrite_manifests(r, lake.fqn, &rw).await?;
            maint_ms.push(t.elapsed().as_secs_f64() * 1e3);
            let (loc, _) = lake.meta().await?;
            final_meta = file_size(&loc)?;
            max_meta = max_meta.max(final_meta);
        }
    }
    let (_, meta) = lake.meta().await?;
    let (n, mx) = (lat.len(), max_meta as f64);
    let [p50, p95, p99] = [50.0, 95.0, 99.0].map(|q| percentile(&mut lat, q));
    Ok(Outcome {
        checks: vec![
            Check::new("metadata_json_max_bytes", mx, "<", 1_048_576.0, "bytes"),
            Check::new("commit_p95_ms", p95, "<", 1_000.0, "ms"),
            Check::new("commits", n as f64, "==", p.s1_commits as f64, "count"),
        ],
        details: json!({
            "commits": n, "maintain_every": p.s1_maintain_every,
            "commit_ms": {"p50": p50, "p95": p95, "p99": p99, "max": lat.last()},
            "maintenance_runs": maint_ms.len(),
            "maintenance_p95_ms": percentile(&mut maint_ms, 95.0),
            "metadata_json_final_bytes": final_meta,
            "snapshots_retained": meta.snapshots().count(),
            "metadata_log_entries": meta.metadata_log().len(),
        }),
    })
}

/// S2: 10y of daily multi-symbol 1m-bar files sorted by `(symbol, event_time)`, committed monthly
/// and then maintained (`expire_snapshots`); single-symbol single-day read amplification.
pub(crate) async fn s2_read_amplification(p: &Params, db: &Db) -> BenchResult<Outcome> {
    let lake = Lake::new(db, "s2", "silver.bench_s2").await?;
    let days = sessions(p.s2_sessions);
    let mut syms: Vec<String> = (0..super::S2_SYMBOLS).map(|s| format!("SYM{s}")).collect();
    syms.sort();
    let opts = ParquetWriteOptions {
        sort_columns: vec!["symbol".into(), "event_time".into()],
        ..write_opts()
    };
    let (mut id, mut files_total, mut bytes_total) = (0i64, 0usize, 0u64);
    for month in days.chunks(21) {
        let (_, meta) = lake.meta().await?;
        let mut files = Vec::new();
        for &d in month {
            let mut parts = Vec::new();
            for (si, s) in syms.iter().enumerate() {
                parts.push(bars(d, s, id, 390, (d as u64) << 8 | si as u64)?);
                id += 390;
            }
            let b = arrow::compute::concat_batches(&parts[0].schema(), &parts)?;
            let f = write_data_file(&meta, &b, &opts).await?;
            bytes_total += f.file_size_in_bytes();
            files.push(f);
        }
        files_total += files.len();
        lake.commit(append(files)).await?;
    }
    let exp = ExpireSnapshotsOptions {
        max_snapshot_age_ms: 0,
        min_snapshots_to_keep: 8,
        previous_versions_max: Some(8),
        ..Default::default()
    };
    let r = WriterRole::Maintainer;
    let expired = lake
        .c
        .maintainer()
        .expire_snapshots(r, lake.fqn, &exp)
        .await?;
    let (meta_loc, _) = lake.meta().await?;
    let target = iso(days[days.len() / 2]);
    let eng = engine(db, "s2")?;
    let sql = |s: &str| {
        format!("SELECT id, close FROM t WHERE partition_date = DATE '{target}' AND symbol = '{s}'")
    };
    // Cold: a fresh engine, so metadata.json + manifest list + manifests + data are all charged.
    // Warm: table metadata is L1-resident as in the long-lived service; another symbol.
    let mut runs = Vec::new();
    for sym in ["SYM0", syms.last().map_or("SYM0", String::as_str)] {
        let b = eng.metrics_snapshot();
        let bs = query(&eng, &lake, &sql(sym)).await?;
        let rows: usize = bs.iter().map(|b| b.num_rows()).sum();
        runs.push((rows, eng.metrics_snapshot().delta_since(&b)));
    }
    let amp = |d: &qdp_query::QueryMetricsSnapshot| {
        d.object_store_bytes_read as f64 / (d.kept_bytes.max(1)) as f64
    };
    let ((cold_rows, cold), (rows, warm)) = (&runs[0], &runs[1]);
    let dump = |d: &qdp_query::QueryMetricsSnapshot| {
        json!({"amplification_x": amp(d), "bytes_read": d.object_store_bytes_read,
            "kept_bytes": d.kept_bytes, "reads": d.object_store_reads, "l1_hits": d.l1_hits,
            "manifests_kept": d.manifests_kept, "manifests_pruned": d.manifests_pruned,
            "data_files_kept": d.data_files_kept, "data_files_pruned": d.data_files_pruned})
    };
    let f = |v: u64| v as f64;
    Ok(Outcome {
        checks: vec![
            Check::new("read_amplification_cold_x", amp(cold), "<=", 3.0, "x"),
            Check::new(
                "manifests_kept_cold",
                f(cold.manifests_kept),
                "==",
                1.0,
                "manifests",
            ),
            Check::new(
                "manifests_kept_warm",
                f(warm.manifests_kept),
                "==",
                1.0,
                "manifests",
            ),
            Check::new(
                "data_files_kept_cold",
                f(cold.data_files_kept),
                "==",
                1.0,
                "files",
            ),
            Check::new(
                "data_files_kept_warm",
                f(warm.data_files_kept),
                "==",
                1.0,
                "files",
            ),
            Check::new("rows_returned_cold", *cold_rows as f64, "==", 390.0, "rows"),
            Check::new("rows_returned_warm", *rows as f64, "==", 390.0, "rows"),
        ],
        details: json!({
            "sessions": days.len(), "symbols": syms.len(), "data_files": files_total,
            "data_bytes": bytes_total, "commits": days.len().div_ceil(21), "target_day": target,
            "rows_per_file": 390 * syms.len(), "sort_columns": opts.sort_columns,
            "expired_snapshots": expired.expired_snapshot_ids.len(),
            "retained_snapshots": expired.retained_snapshot_count,
            "metadata_json_bytes": file_size(&meta_loc)?,
            "cold": dump(cold), "warm": dump(warm),
        }),
    })
}

fn overwrite(day: i32, since: Option<i64>, f: qdp_lake::iceberg::spec::DataFile) -> CommitOp {
    let m = BTreeMap::from([("partition_date".to_owned(), Literal::date(day))]);
    CommitOp::OverwritePartitions {
        branch: MAIN_BRANCH.into(),
        partition_filter: PartitionPredicate { any_of: vec![m] },
        validation: OverwriteValidation::Since(since),
        replacement_files: vec![f],
        properties_patch: BTreeMap::new(),
    }
}

/// S3: per round, an `OverwritePartitions(Since(s0))` writer and a `FastAppend` writer race on
/// the same partition (even rounds concurrently, odd rounds append-first to force the conflict).
pub(crate) async fn s3_concurrent_writers(p: &Params, db: &Db) -> BenchResult<Outcome> {
    let lake = Lake::new(db, "s3", "silver.bench_s3").await?;
    let (mut expected, mut acked) = (BTreeSet::new(), 0usize);
    let (mut explicit, mut both_ok, mut errors) = (0usize, 0usize, Vec::new());
    let ids = |base: i64| (base..base + 64).collect::<Vec<_>>();
    for r in 0..p.s3_rounds {
        let (day, base) = (D0 + r as i32, r as i64 * 1_000_000);
        let (_, meta) = lake.meta().await?;
        let seed = r as u64 * 3;
        let a = bars(day, "S3", base, 64, seed + 1)?;
        let a = lake.write(&meta, &a).await?;
        let s0 = lake.commit(append(vec![a])).await?;
        let (_, meta) = lake.meta().await?;
        let b = bars(day, "S3", base + 1_000, 64, seed + 2)?;
        let c = bars(day, "S3", base + 2_000, 64, seed + 3)?;
        let (b, c) = (lake.write(&meta, &b).await?, lake.write(&meta, &c).await?);
        let (ow, ap) = (overwrite(day, s0, b), append(vec![c]));
        let (w, fqn) = (WriterRole::Worker, lake.fqn);
        let (ro, ra) = if r % 2 == 0 {
            tokio::join!(lake.c.commit(w, fqn, ow), lake.c.commit(w, fqn, ap))
        } else {
            let ra = lake.c.commit(w, fqn, ap).await;
            (lake.c.commit(w, fqn, ow).await, ra)
        };
        expected.extend(ids(if ro.is_ok() { base + 1_000 } else { base }));
        if ra.is_ok() {
            expected.extend(ids(base + 2_000));
        }
        both_ok += usize::from(ro.is_ok() && ra.is_ok());
        for res in [ro, ra] {
            match res {
                Ok(_) => acked += 1,
                Err(LakeError::SemanticConflict(_) | LakeError::CommitConflict(_)) => explicit += 1,
                Err(e) => errors.push(e.to_string()),
            }
        }
    }
    let eng = engine(db, "s3")?;
    let got = i64s(&query(&eng, &lake, "SELECT id FROM t").await?, 0)?;
    let actual: BTreeSet<i64> = got.iter().copied().collect();
    let lost = expected.difference(&actual).count();
    let extra = actual.difference(&expected).count() + (got.len() - actual.len());
    // Silent conflicts would surface as acknowledged rows that vanished or resurrected rows.
    let silent = usize::from(lost > 0) + usize::from(extra > 0) + errors.len();
    let ratio = explicit as f64 / (explicit + silent).max(1) as f64;
    Ok(Outcome {
        checks: vec![
            Check::new("rows_lost", lost as f64, "==", 0.0, "rows"),
            Check::new("explicit_conflict_ratio", ratio, ">=", 1.0, "ratio"),
            Check::new("explicit_conflicts", explicit as f64, ">=", 1.0, "count"),
            Check::new("unexpected_rows", extra as f64, "==", 0.0, "rows"),
        ],
        details: json!({
            "rounds": p.s3_rounds, "commits_acknowledged": acked,
            "rounds_both_committed": both_ok, "explicit_conflicts": explicit,
            "non_conflict_errors": errors, "rows_expected": expected.len(), "rows_read": got.len(),
        }),
    })
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let p = e.path();
        if p.is_dir() {
            walk(&p, out);
        } else {
            out.push(p);
        }
    }
}

/// S5: `s5_bytes` of Arrow input through one `RollingPartitionedWriter` into a single partition.
pub(crate) async fn s5_rolling_writer_rss(p: &Params, db: &Db) -> BenchResult<Outcome> {
    const N: usize = 65_536;
    let lake = Lake::new(db, "s5", "silver.bench_s5").await?;
    let (_, meta) = lake.meta().await?;
    let sampler = RssSampler::start();
    let baseline = sampler.baseline;
    let reg = ObjectStoreRegistry::shared();
    let mut w = RollingPartitionedWriter::try_new(&reg, &meta, &write_opts())?;
    let (mut input, mut rows, mut i) = (0u64, 0u64, 0u64);
    let t = Instant::now();
    while input < p.s5_bytes {
        let b = bars(D0, "S5", (i as usize * N) as i64, N, i + 1)?;
        input += b.get_array_memory_size() as u64;
        rows += b.num_rows() as u64;
        w.write(&b).await?;
        i += 1;
    }
    let files = w.close().await?;
    let write_s = t.elapsed().as_secs_f64();
    let peak = sampler.finish();
    let written: u64 = files.iter().map(|f| f.file_size_in_bytes()).sum();
    let counted: u64 = files.iter().map(|f| f.record_count()).sum();
    let parts = files.iter().map(|f| format!("{:?}", f.partition()));
    let partitions = parts.collect::<HashSet<_>>().len() as f64;
    let referenced: HashSet<String> = files.iter().map(|f| f.file_path().to_owned()).collect();
    lake.commit(append(files)).await?;
    let data_dir = format!("{}/data", meta.location());
    let mut on_disk = Vec::new();
    walk(
        Path::new(data_dir.trim_start_matches("file://")),
        &mut on_disk,
    );
    let leftover = (on_disk.iter())
        .filter(|f| !referenced.contains(&format!("file://{}", f.display())))
        .count();
    let delta = peak.saturating_sub(baseline) as f64 / MIB;
    let total = peak as f64 / MIB;
    let (leftover, lost) = (leftover as f64, rows.abs_diff(counted) as f64);
    Ok(Outcome {
        checks: vec![
            Check::new("peak_rss_delta_mib", delta, "<", 512.0, "MiB"),
            Check::new("peak_rss_total_mib", total, "<", 512.0, "MiB"),
            Check::new("leftover_staging_files", leftover, "==", 0.0, "files"),
            Check::new("rows_lost", lost, "==", 0.0, "rows"),
            Check::new("partitions_written", partitions, "==", 1.0, "count"),
        ],
        details: json!({
            "arrow_input_bytes": input, "parquet_bytes": written, "rows": rows,
            "data_files": referenced.len(), "write_seconds": write_s,
            "input_mib_per_s": input as f64 / MIB / write_s.max(1e-9),
            "baseline_rss_mib": baseline as f64 / MIB,
            "target_file_size_bytes": write_opts().target_file_size_bytes,
        }),
    })
}
