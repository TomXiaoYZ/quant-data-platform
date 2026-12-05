//! Operations-plane scenarios: S4 `qdp-scheduler` lease backfill scaling and S8 `qdp-quality`
//! freshness MTTD, both against the real catalog-backed stores.

use super::fixture::{Db, Lake, append, bars};
use super::{BenchResult, Check, Outcome, Params};
use chrono::NaiveDate;
use qdp_core::TimestampUs;
use qdp_quality::{HealthAlert, HealthMonitor, HealthPolicy};
use qdp_scheduler::{
    AssetDag, DagNodeSpec, MarketCalendar, PartitionContext, PartitionOutcome, PartitionWorker,
    SchedulerStore, WorkerConfig,
};
use serde_json::json;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const DAG: &str = "bench-backfill";

/// S4: back-fill `s4_partitions` NYSE sessions with N = 1 / 4 / 16 lease workers.
pub(crate) async fn s4_scheduler_backfill(p: &Params, db: &Db) -> BenchResult<Outcome> {
    let (cat, _) = db.catalog("s4").await?;
    let store = SchedulerStore::from_pool(cat.pool().clone());
    store.init_schema().await?;
    let start = NaiveDate::from_ymd_opt(2015, 1, 2).ok_or("date")?;
    let end = NaiveDate::from_ymd_opt(2035, 12, 31).ok_or("date")?;
    let nyse = MarketCalendar::nyse_daily();
    let windows = nyse.expand_windows(start, end)?;
    let last = windows
        .get(p.s4_partitions - 1)
        .ok_or("calendar too short")?;
    let last = last.session_date;
    let node = DagNodeSpec::new("daily", nyse).with_max_attempts(6);
    let dag = AssetDag::new(DAG, vec![node])?;
    let now = TimestampUs::from_datetime_utc(chrono::Utc::now());
    store.register_dag(&dag, now).await?;
    let (mut rows, mut dup_total, mut lost_total, mut tps) = (Vec::new(), 0i64, 0i64, Vec::new());
    for n in [1usize, 4, 16] {
        let run = format!("bf-n{n}");
        let plan = dag.plan_run(&run, start, last)?;
        let planned = plan.partitions.len() as i64;
        store.register_run(&plan, now).await?;
        let execs: Arc<Mutex<HashMap<String, usize>>> = Arc::default();
        let (t, mut handles, mut stats) = (Instant::now(), Vec::new(), Vec::new());
        for w in 0..n {
            let mut cfg = WorkerConfig::new(format!("n{n}-w{w}"));
            cfg.claim_batch_size = 1;
            cfg.lease_ttl = Duration::from_secs(10);
            cfg.heartbeat_interval = Duration::from_secs(2);
            cfg.poll_interval = Duration::from_millis(5);
            let worker = PartitionWorker::try_new(store.clone(), cfg)?;
            stats.push(Arc::clone(worker.stats()));
            let (execs, work, run) = (execs.clone(), super::S4_WORK, run.clone());
            handles.push(tokio::spawn(async move {
                let h = move |ctx: PartitionContext| {
                    let execs = execs.clone();
                    async move {
                        tokio::time::sleep(work).await;
                        if let Ok(mut m) = execs.lock() {
                            *m.entry(ctx.partition_key.clone()).or_default() += 1;
                        }
                        Ok(PartitionOutcome {
                            checkpoint: Some(json!({"done": ctx.partition_key})),
                            output_snapshot_id: Some(ctx.lease_epoch),
                            rows_written: Some(390),
                        })
                    }
                };
                worker.run_until_complete(DAG, &run, h).await
            }));
        }
        for h in handles {
            h.await??;
        }
        let secs = t.elapsed().as_secs_f64();
        let counts = store.run_status_counts(DAG, &run).await?;
        let acked: usize = stats.iter().map(|s| s.snapshot().succeeded).sum();
        let ex = execs.lock().map_err(|_| "poisoned")?;
        // Re-executions and ack/commit drift are each non-negative, so neither can mask the other.
        let exec_dups: i64 = ex.values().map(|&c| (c as i64 - 1).max(0)).sum();
        let dup = exec_dups + (acked as i64).abs_diff(counts.succeeded) as i64;
        let lost = planned - counts.succeeded;
        dup_total += dup;
        lost_total += lost;
        tps.push(planned as f64 / secs);
        rows.push(json!({"workers": n, "partitions": planned, "seconds": secs,
            "partitions_per_s": planned as f64 / secs,
            "partitions_per_min": planned as f64 * 60.0 / secs, "succeeded": counts.succeeded,
            "dead_letter": counts.dead_letter, "duplicate_commits": dup}));
    }
    let steps = tps.windows(2).map(|w| w[1] / w[0]);
    let step = steps.fold(f64::INFINITY, f64::min);
    let (dup, lost) = (dup_total as f64, lost_total as f64);
    Ok(Outcome {
        checks: vec![
            Check::new("duplicate_commits", dup, "==", 0.0, "commits"),
            Check::new("partitions_lost", lost, "==", 0.0, "partitions"),
            Check::new("min_throughput_step_ratio", step, ">", 1.0, "ratio"),
        ],
        details: json!({
            "partitions": p.s4_partitions, "work_ms": super::S4_WORK.as_millis() as u64,
            "runs": rows, "scheduler_backend": cat.backend_name(),
        }),
    })
}

/// S8: per trial a healthy commit, then the feed stops; the monitor evaluates on a
/// `cycle = SLA / 2` grid with a trial-specific phase. MTTD counts from the SLA crossing.
pub(crate) async fn s8_staleness_mttd(p: &Params, db: &Db) -> BenchResult<Outcome> {
    let lake = Lake::new(db, "s8", "silver.bench_s8").await?;
    let monitor = HealthMonitor::new(lake.store.clone(), Some(lake.c.file_io().clone()));
    let sla = Duration::from_secs(3_600);
    let policy = HealthPolicy::new(lake.fqn, sla);
    let (sla_us, cycle) = (sla.as_micros() as i64, sla.as_micros() as i64 / 2);
    let (mut mttd, mut detected, mut false_pos, mut evals) = (Vec::new(), 0i64, 0usize, 0usize);
    for k in 0..p.s8_trials {
        let (_, meta) = lake.meta().await?;
        let b = bars(16_804 + k as i32, "S8", k * 390, 390, k as u64 + 1)?;
        let f = lake.write(&meta, &b).await?;
        // Taken before the commit: the catalog stamps `committed_at >= t_last`, so measuring
        // from `t_last + SLA` can only over-state MTTD and never hides a false positive.
        let t_last = chrono::Utc::now().timestamp_micros();
        lake.commit(append(vec![f])).await?;
        let (_, meta) = lake.meta().await?;
        let onset = t_last + sla_us;
        let phase = cycle * k / p.s8_trials.max(1);
        for j in 0..8 {
            let at = t_last + phase + j * cycle;
            evals += 1;
            let alerts = monitor.evaluate(&policy, at, Some(&meta)).await?;
            let breach = |a: &HealthAlert| matches!(a, HealthAlert::FreshnessBreach { .. });
            let stale = alerts.iter().any(breach);
            if stale && at <= onset {
                false_pos += 1;
            }
            if stale && at > onset {
                mttd.push((at - onset) as f64 / cycle as f64);
                detected += 1;
                break;
            }
        }
    }
    let max = mttd.iter().copied().fold(0.0, f64::max);
    let mean = mttd.iter().sum::<f64>() / mttd.len().max(1) as f64;
    // An undetected trial makes the headline infinite rather than hiding behind the max.
    let worst = [max, f64::INFINITY][usize::from(detected != p.s8_trials)];
    let (ratio, fp) = (detected as f64 / p.s8_trials as f64, false_pos as f64);
    Ok(Outcome {
        checks: vec![
            Check::new("mttd_max_cycles", worst, "<=", 2.0, "cycles"),
            Check::new("detection_ratio", ratio, ">=", 1.0, "ratio"),
            Check::new("false_positives", fp, "==", 0.0, "alerts"),
        ],
        details: json!({
            "trials": p.s8_trials, "sla_s": sla.as_secs(), "cycle_s": cycle / 1_000_000,
            "mttd_mean_cycles": mean, "evaluations": evals,
        }),
    })
}
