//! Checkpoint-resume equivalence proof: a run cut at `t1` and `t2`, with the state serialized to
//! bytes and restored from scratch at each cut, must emit the same canonical bytes as one
//! uninterrupted run, bar for bar, and end on the same checkpoint bytes.

use qdp_core::ClosedBar;

use crate::ctx::CtxProvider;
use crate::kernel::{DynIndicator, DynState, IndicatorError};

/// Shortest series the proof accepts.
pub const MIN_EQUIVALENCE_BARS: usize = 1_000;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum EquivalenceError {
    #[error("need at least {min} bars, got {got}")]
    TooShort { min: usize, got: usize },
    #[error("no split pairs given")]
    NoSplits,
    #[error("split ({t1}, {t2}) must satisfy 1 <= t1 < t2 < {n}")]
    BadSplit { t1: usize, t2: usize, n: usize },
    #[error("{indicator}: split ({t1}, {t2}) diverged from the single pass at bar {index}")]
    OutputDiverged {
        indicator: String,
        t1: usize,
        t2: usize,
        index: usize,
    },
    #[error("{indicator}: split ({t1}, {t2}) checkpoint bytes diverged ({what})")]
    CheckpointDiverged {
        indicator: String,
        t1: usize,
        t2: usize,
        what: &'static str,
    },
    #[error(transparent)]
    Indicator(#[from] IndicatorError),
}

/// `count` deterministic pseudo-random pairs `1 <= t1 < t2 < n` (SplitMix64 from `seed`).
/// Returns nothing when `n < 3`, where no such pair exists.
pub fn random_split_pairs(n: usize, count: usize, seed: u64) -> Vec<(usize, usize)> {
    if n < 3 {
        return Vec::new();
    }
    let mut s = seed;
    let mut next = |bound: usize| {
        s = s.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = s;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((z ^ (z >> 31)) % bound as u64) as usize
    };
    (0..count)
        .map(|_| {
            let t1 = 1 + next(n - 2);
            let t2 = t1 + 1 + next(n - 1 - t1);
            (t1, t2)
        })
        .collect()
}

fn fold_range(
    ind: &dyn DynIndicator,
    state: &mut DynState,
    bars: &[ClosedBar],
    ctx: &dyn CtxProvider,
    out: &mut Vec<Vec<u8>>,
) -> Result<(), IndicatorError> {
    for bar in bars {
        let view = ctx.ctx_for(bar);
        out.push(ind.update(state, bar, view.as_ref())?.canonical_bytes());
    }
    Ok(())
}

/// Serializes `state`, restores it from the bytes alone and checks the restored state re-encodes
/// to the same bytes.
fn round_trip(
    ind: &dyn DynIndicator,
    state: &DynState,
) -> Result<(DynState, bool), IndicatorError> {
    let bytes = ind.dump_state(state)?;
    let restored = ind.load_state(&bytes)?;
    let stable = ind.dump_state(&restored)? == bytes;
    Ok((restored, stable))
}

/// Non-panicking form of [`assert_checkpoint_equivalence`]; returns the number of bar outputs
/// compared across all splits.
pub fn check_checkpoint_equivalence(
    ind: &dyn DynIndicator,
    bars: &[ClosedBar],
    ctx: &dyn CtxProvider,
    splits: &[(usize, usize)],
) -> Result<usize, EquivalenceError> {
    let n = bars.len();
    if n < MIN_EQUIVALENCE_BARS {
        let min = MIN_EQUIVALENCE_BARS;
        return Err(EquivalenceError::TooShort { min, got: n });
    }
    if splits.is_empty() {
        return Err(EquivalenceError::NoSplits);
    }
    if let Some(&(t1, t2)) = splits.iter().find(|(a, b)| !(1 <= *a && a < b && *b < n)) {
        return Err(EquivalenceError::BadSplit { t1, t2, n });
    }
    let indicator = ind.spec().name().to_owned();
    let mut reference = Vec::with_capacity(n);
    let mut state = ind.init_state();
    fold_range(ind, &mut state, bars, ctx, &mut reference)?;
    let reference_end = ind.dump_state(&state)?;

    let mut compared = 0;
    for &(t1, t2) in splits {
        let diverged = |what| EquivalenceError::CheckpointDiverged {
            indicator: indicator.clone(),
            t1,
            t2,
            what,
        };
        let mut outputs = Vec::with_capacity(n);
        let mut state = ind.init_state();
        fold_range(ind, &mut state, &bars[..t1], ctx, &mut outputs)?;
        let (mut state, stable) = round_trip(ind, &state)?;
        if !stable {
            return Err(diverged("re-encode at t1"));
        }
        fold_range(ind, &mut state, &bars[t1..t2], ctx, &mut outputs)?;
        let (mut state, stable) = round_trip(ind, &state)?;
        if !stable {
            return Err(diverged("re-encode at t2"));
        }
        fold_range(ind, &mut state, &bars[t2..], ctx, &mut outputs)?;
        if let Some(index) = (0..n).find(|&i| outputs[i] != reference[i]) {
            let indicator = indicator.clone();
            return Err(EquivalenceError::OutputDiverged {
                indicator,
                t1,
                t2,
                index,
            });
        }
        if ind.dump_state(&state)? != reference_end {
            return Err(diverged("final state"));
        }
        compared += n;
    }
    Ok(compared)
}

/// CI gate every registered indicator must pass: panics with the first divergence found.
pub fn assert_checkpoint_equivalence(
    ind: &dyn DynIndicator,
    bars: &[ClosedBar],
    ctx: &dyn CtxProvider,
    splits: &[(usize, usize)],
) {
    if let Err(e) = check_checkpoint_equivalence(ind, bars, ctx, splits) {
        panic!("checkpoint equivalence failed: {e}");
    }
}
