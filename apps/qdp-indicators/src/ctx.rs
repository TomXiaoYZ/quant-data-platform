//! Per-bar point-in-time contexts: every bar sees facts available no later than its `available_at`.

use std::collections::BTreeMap;

use qdp_core::{AsOfCtx, ClosedBar, InstrumentId, TimestampUs};

/// Builds the [`AsOfCtx`] a bar is folded under; shared read-only across backfill threads.
pub trait CtxProvider: Sync {
    fn ctx_for<'a>(&'a self, bar: &ClosedBar) -> Box<dyn AsOfCtx + 'a>;
}

/// Context with no external facts, cut off at the bar's `available_at`.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoAsOf;

impl CtxProvider for NoAsOf {
    fn ctx_for<'a>(&'a self, bar: &ClosedBar) -> Box<dyn AsOfCtx + 'a> {
        Box::new(SeriesView {
            series: None,
            cutoff: bar.available_at,
        })
    }
}

/// In-memory float timelines keyed by `(source, field)`; each bar reads the latest point whose
/// timestamp is `<= bar.available_at` (equal timestamps: the later insert wins).
#[derive(Debug, Clone, Default)]
pub struct AsOfSeries {
    f64s: BTreeMap<String, BTreeMap<String, Vec<(TimestampUs, f64)>>>,
}

impl AsOfSeries {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert_f64(&mut self, source: &str, field: &str, ts: TimestampUs, value: f64) {
        let line = self
            .f64s
            .entry(source.to_owned())
            .or_default()
            .entry(field.to_owned())
            .or_default();
        let at = line.partition_point(|(t, _)| *t <= ts);
        line.insert(at, (ts, value));
    }
}

impl CtxProvider for AsOfSeries {
    fn ctx_for<'a>(&'a self, bar: &ClosedBar) -> Box<dyn AsOfCtx + 'a> {
        Box::new(SeriesView {
            series: Some(self),
            cutoff: bar.available_at,
        })
    }
}

struct SeriesView<'a> {
    series: Option<&'a AsOfSeries>,
    cutoff: TimestampUs,
}

impl AsOfCtx for SeriesView<'_> {
    fn cutoff_time(&self) -> TimestampUs {
        self.cutoff
    }

    fn get_asof_f64(&self, source: &str, field: &str) -> Option<f64> {
        let line = self.series?.f64s.get(source)?.get(field)?;
        let visible = line.partition_point(|(t, _)| *t <= self.cutoff);
        line[..visible].last().map(|(_, v)| *v)
    }

    fn get_asof_str(&self, _source: &str, _field: &str) -> Option<&str> {
        None
    }

    fn is_in_pit_universe(&self, _universe_id: &str, _inst: InstrumentId) -> bool {
        false
    }
}
