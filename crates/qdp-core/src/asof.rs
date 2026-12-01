use std::collections::BTreeMap;

use crate::{InstrumentId, TimestampUs};

/// Read-only point-in-time context that hides any fact with `available_at > cutoff_time`.
pub trait AsOfCtx: Send + Sync {
    fn cutoff_time(&self) -> TimestampUs;
    fn get_asof_f64(&self, source: &str, field: &str) -> Option<f64>;
    fn get_asof_str(&self, source: &str, field: &str) -> Option<&str>;
    fn is_in_pit_universe(&self, universe_id: &str, inst: InstrumentId) -> bool;
}

type Series<K, V> = BTreeMap<K, Vec<(TimestampUs, V)>>;

fn push<K: Ord, V>(map: &mut Series<K, V>, key: K, ts: TimestampUs, val: V) {
    let entries = map.entry(key).or_default();
    entries.push((ts, val));
    entries.sort_by_key(|(t, _)| *t);
}

fn latest<'a, K: Ord, V>(map: &'a Series<K, V>, key: &K, cutoff: TimestampUs) -> Option<&'a V> {
    map.get(key)?
        .iter()
        .rev()
        .find(|(t, _)| *t <= cutoff)
        .map(|(_, v)| v)
}

/// Deterministic in-memory [`AsOfCtx`] reference implementation.
#[derive(Debug, Clone, Default)]
pub struct InMemoryAsOfCtx {
    cutoff_time: TimestampUs,
    f64s: Series<(String, String), f64>,
    strs: Series<(String, String), String>,
    univ: Series<(String, InstrumentId), bool>,
}

impl InMemoryAsOfCtx {
    pub fn new(cutoff_time: TimestampUs) -> Self {
        Self {
            cutoff_time,
            ..Self::default()
        }
    }

    pub fn insert_f64(&mut self, src: &str, field: &str, ts: TimestampUs, val: f64) {
        push(&mut self.f64s, (src.into(), field.into()), ts, val);
    }

    pub fn insert_str(&mut self, src: &str, field: &str, ts: TimestampUs, val: &str) {
        push(&mut self.strs, (src.into(), field.into()), ts, val.into());
    }

    pub fn set_universe_member(&mut self, uid: &str, inst: InstrumentId, ts: TimestampUs, m: bool) {
        push(&mut self.univ, (uid.into(), inst), ts, m);
    }
}

impl AsOfCtx for InMemoryAsOfCtx {
    fn cutoff_time(&self) -> TimestampUs {
        self.cutoff_time
    }

    fn get_asof_f64(&self, source: &str, field: &str) -> Option<f64> {
        let key = (source.into(), field.into());
        latest(&self.f64s, &key, self.cutoff_time).copied()
    }

    fn get_asof_str(&self, source: &str, field: &str) -> Option<&str> {
        let key = (source.into(), field.into());
        latest(&self.strs, &key, self.cutoff_time).map(String::as_str)
    }

    fn is_in_pit_universe(&self, universe_id: &str, inst: InstrumentId) -> bool {
        let key = (universe_id.into(), inst);
        latest(&self.univ, &key, self.cutoff_time)
            .copied()
            .unwrap_or(false)
    }
}
