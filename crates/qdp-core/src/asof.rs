use std::collections::BTreeMap;

use crate::{InstrumentId, TimestampUs};

/// Read-only point-in-time context that hides any fact with `available_at > cutoff_time`.
pub trait AsOfCtx: Send + Sync {
    fn cutoff_time(&self) -> TimestampUs;
    fn get_asof_f64(&self, source: &str, field: &str) -> Option<f64>;
    fn get_asof_str(&self, source: &str, field: &str) -> Option<&str>;
    fn is_in_pit_universe(&self, universe_id: &str, inst: InstrumentId) -> bool;
}

/// Time-ordered facts; equal timestamps keep insertion order so the later insert wins.
#[derive(Debug, Clone)]
struct Timeline<V>(Vec<(TimestampUs, V)>);

impl<V> Default for Timeline<V> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<V> Timeline<V> {
    fn insert(&mut self, ts: TimestampUs, val: V) {
        let at = self.0.partition_point(|(t, _)| *t <= ts);
        self.0.insert(at, (ts, val));
    }

    fn latest(&self, cutoff: TimestampUs) -> Option<&V> {
        let visible = self.0.partition_point(|(t, _)| *t <= cutoff);
        self.0[..visible].last().map(|(_, v)| v)
    }
}

/// Outer key is owned once at insert time; lookups borrow `&str` and allocate nothing.
type Series<K, V> = BTreeMap<String, BTreeMap<K, Timeline<V>>>;

fn push<K: Ord, V>(map: &mut Series<K, V>, outer: &str, inner: K, ts: TimestampUs, val: V) {
    map.entry(outer.to_owned())
        .or_default()
        .entry(inner)
        .or_default()
        .insert(ts, val);
}

/// Deterministic in-memory [`AsOfCtx`] reference implementation for tests and examples.
///
/// Inserts binary-search their slot and queries binary-search the cutoff, so out-of-order
/// inserts are fine; production reads go through lake-backed contexts instead.
#[derive(Debug, Clone, Default)]
pub struct InMemoryAsOfCtx {
    cutoff_time: TimestampUs,
    f64s: Series<String, f64>,
    strs: Series<String, String>,
    univ: Series<InstrumentId, bool>,
}

impl InMemoryAsOfCtx {
    pub fn new(cutoff_time: TimestampUs) -> Self {
        Self {
            cutoff_time,
            ..Self::default()
        }
    }

    pub fn insert_f64(&mut self, src: &str, field: &str, ts: TimestampUs, val: f64) {
        push(&mut self.f64s, src, field.to_owned(), ts, val);
    }

    pub fn insert_str(&mut self, src: &str, field: &str, ts: TimestampUs, val: &str) {
        push(&mut self.strs, src, field.to_owned(), ts, val.to_owned());
    }

    pub fn set_universe_member(&mut self, uid: &str, inst: InstrumentId, ts: TimestampUs, m: bool) {
        push(&mut self.univ, uid, inst, ts, m);
    }
}

impl AsOfCtx for InMemoryAsOfCtx {
    fn cutoff_time(&self) -> TimestampUs {
        self.cutoff_time
    }

    fn get_asof_f64(&self, source: &str, field: &str) -> Option<f64> {
        self.f64s
            .get(source)?
            .get(field)?
            .latest(self.cutoff_time)
            .copied()
    }

    fn get_asof_str(&self, source: &str, field: &str) -> Option<&str> {
        self.strs
            .get(source)?
            .get(field)?
            .latest(self.cutoff_time)
            .map(String::as_str)
    }

    fn is_in_pit_universe(&self, universe_id: &str, inst: InstrumentId) -> bool {
        self.univ
            .get(universe_id)
            .and_then(|members| members.get(&inst))
            .and_then(|timeline| timeline.latest(self.cutoff_time))
            .is_some_and(|member| *member)
    }
}
