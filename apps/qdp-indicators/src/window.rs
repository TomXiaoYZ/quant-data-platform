//! Bounded-window building blocks. Window statistics are re-reduced from the ring buffer on every
//! bar instead of carried as running sums: the serialized ring *is* the whole state, so a
//! checkpoint resume and an uninterrupted run reduce the same elements in the same order.

use std::collections::{BTreeMap, VecDeque};

use serde::{Deserialize, Serialize};

use crate::kernel::IndicatorError;
use crate::value::FieldKind;

/// Fixed-capacity FIFO of the latest `cap` observations, oldest first.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Ring<T> {
    buf: VecDeque<T>,
}

impl<T: Copy> Ring<T> {
    /// Appends `value`, evicting the oldest entries beyond `cap`; a zero-capacity ring stays empty.
    pub fn push(&mut self, value: T, cap: usize) {
        if cap == 0 {
            self.buf.clear();
            return;
        }
        while self.buf.len() >= cap {
            self.buf.pop_front();
        }
        self.buf.push_back(value);
    }

    pub fn is_full(&self, cap: usize) -> bool {
        self.buf.len() >= cap
    }

    pub fn iter(&self) -> impl Iterator<Item = T> + '_ {
        self.buf.iter().copied()
    }

    pub fn len(&self) -> usize {
        self.buf.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }
}

/// Count, mean and sum of squared deviations from one Welford pass. Values are shifted by the
/// oldest element first, which keeps `1e9 + 1e-3`-style offsets free of cancellation.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Moments {
    pub n: usize,
    pub mean: f64,
    pub m2: f64,
}

pub fn moments(values: impl IntoIterator<Item = f64>) -> Option<Moments> {
    let mut it = values.into_iter();
    let shift = it.next()?;
    let (mut n, mut mean, mut m2) = (1usize, 0.0f64, 0.0f64);
    for x in it {
        n += 1;
        let d = (x - shift) - mean;
        mean += d / n as f64;
        m2 += d * ((x - shift) - mean);
    }
    Some(Moments {
        n,
        mean: shift + mean,
        m2,
    })
}

/// Mean of a full ring, `None` while it is filling.
pub fn full_mean(ring: &Ring<f64>, cap: usize) -> Option<f64> {
    ring.is_full(cap)
        .then(|| moments(ring.iter()))
        .flatten()
        .map(|m| m.mean)
}

/// Pairwise co-moments `(n, m2x, m2y, cxy)` from one shifted Welford pass.
pub fn co_moments(pairs: impl IntoIterator<Item = (f64, f64)>) -> Option<(usize, f64, f64, f64)> {
    let mut it = pairs.into_iter();
    let (sx, sy) = it.next()?;
    let (mut n, mut mx, mut my, mut m2x, mut m2y, mut cxy) = (1usize, 0.0, 0.0, 0.0, 0.0, 0.0);
    for (x, y) in it {
        n += 1;
        let (x, y) = (x - sx, y - sy);
        let dx = x - mx;
        let dy = y - my;
        mx += dx / n as f64;
        my += dy / n as f64;
        m2x += dx * (x - mx);
        m2y += dy * (y - my);
        cxy += dx * (y - my);
    }
    Some((n, m2x, m2y, cxy))
}

/// Exponential smoother seeded with the simple mean of its first `period` inputs; `None` until then.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Smoother {
    seen: usize,
    seed_sum: f64,
    value: Option<f64>,
}

impl Smoother {
    pub fn step(&mut self, x: f64, period: usize, alpha: f64) -> Option<f64> {
        self.value = match self.value {
            Some(v) => Some(v + alpha * (x - v)),
            None => {
                self.seen += 1;
                self.seed_sum += x;
                (self.seen >= period).then(|| self.seed_sum / period as f64)
            }
        };
        self.value
    }
}

/// Validates a window length at construction time.
pub fn check_period(
    indicator: &'static str,
    period: usize,
    min: usize,
) -> Result<usize, IndicatorError> {
    if period < min {
        let reason = format!("period must be >= {min}, got {period}");
        return Err(IndicatorError::InvalidParam { indicator, reason });
    }
    Ok(period)
}

pub fn params<const N: usize>(kv: [(&str, String); N]) -> BTreeMap<String, String> {
    kv.into_iter().map(|(k, v)| (k.to_owned(), v)).collect()
}

pub fn outputs<const N: usize>(kv: [(&str, FieldKind); N]) -> BTreeMap<String, FieldKind> {
    kv.into_iter().map(|(k, v)| (k.to_owned(), v)).collect()
}
