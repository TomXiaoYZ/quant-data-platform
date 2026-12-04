//! The single `fold` contract, its object-safe erasure, checkpoint bytes and the registry.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;

use qdp_core::{AsOfCtx, ClosedBar, InstrumentId, TimestampUs};
use serde::Serialize;
use serde::de::DeserializeOwned;
use sha2::{Digest, Sha256};

use crate::value::{IndicatorOutput, IndicatorSpecMeta, hex};

/// Typed failures at the crate's external boundaries; runtime math never errors (it emits `Null`).
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum IndicatorError {
    #[error("invalid parameter for {indicator}: {reason}")]
    InvalidParam {
        indicator: &'static str,
        reason: String,
    },
    #[error("corrupt checkpoint: {0}")]
    CorruptCheckpoint(String),
    #[error("checkpoint spec hash {found} does not match indicator spec hash {expected}")]
    SpecMismatch { expected: String, found: String },
    #[error("state belongs to a different indicator than {expected}")]
    StateMismatch { expected: String },
    #[error("state encoding failed: {0}")]
    Encode(String),
    #[error("no registered indicator with spec hash {0}")]
    UnknownSpec(String),
    #[error("bars of instrument {instrument:?} repeat open_time {open_time:?}")]
    NonMonotonicBars {
        instrument: InstrumentId,
        open_time: TimestampUs,
    },
    #[error("field {field} emitted a value that does not match its declared kind")]
    OutputKindMismatch { field: String },
    #[error("arrow export failed: {0}")]
    Arrow(String),
}

/// The one execution truth: historical backfill folds `update` over each instrument's bars in
/// `open_time` order; live and paper runs load a checkpointed `State` and call the same `update`.
pub trait Indicator: Send + Sync {
    /// Must carry everything the recursion needs, so a serialize/deserialize round trip of the
    /// state resumes bit-identically.
    type State: Serialize + DeserializeOwned + Clone + Send + Sync;

    fn spec(&self) -> &IndicatorSpecMeta;
    fn init_state(&self) -> Self::State;

    /// Undefined math (warmup, zero denominators, missing references) yields `FieldValue::Null`.
    fn update(
        &self,
        state: &mut Self::State,
        bar: &ClosedBar,
        ctx: &dyn AsOfCtx,
    ) -> IndicatorOutput;
}

/// Type-erased indicator state; only the [`DynIndicator`] that created it can advance it.
pub struct DynState {
    owner: [u8; 32],
    inner: Box<dyn Any + Send + Sync>,
}

impl std::fmt::Debug for DynState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynState")
            .field("owner", &hex(&self.owner))
            .finish_non_exhaustive()
    }
}

/// Object-safe view of an [`Indicator`] so heterogeneous indicators can be composed at runtime.
pub trait DynIndicator: Send + Sync {
    fn spec(&self) -> &IndicatorSpecMeta;
    fn init_state(&self) -> DynState;
    fn update(
        &self,
        state: &mut DynState,
        bar: &ClosedBar,
        ctx: &dyn AsOfCtx,
    ) -> Result<IndicatorOutput, IndicatorError>;
    /// Checkpoint bytes: magic, spec hash, payload SHA-256, CBOR-encoded state.
    fn dump_state(&self, state: &DynState) -> Result<Vec<u8>, IndicatorError>;
    /// Rejects truncated or tampered bytes and checkpoints written by a different spec.
    fn load_state(&self, bytes: &[u8]) -> Result<DynState, IndicatorError>;
}

const MAGIC: &[u8; 8] = b"QDPICKP1";
const HEADER_LEN: usize = 8 + 32 + 32;

/// Spec hash recorded in a checkpoint header, without decoding the payload.
pub fn checkpoint_spec_hash(bytes: &[u8]) -> Result<String, IndicatorError> {
    match bytes.get(..HEADER_LEN) {
        Some(head) if &head[..8] == MAGIC => Ok(hex(&head[8..40])),
        Some(_) => Err(IndicatorError::CorruptCheckpoint("bad magic".into())),
        None => Err(IndicatorError::CorruptCheckpoint("truncated header".into())),
    }
}

/// Encodes `state` as a checkpoint for `spec`.
pub fn encode_checkpoint<S: Serialize>(
    spec: &IndicatorSpecMeta,
    state: &S,
) -> Result<Vec<u8>, IndicatorError> {
    let mut payload = Vec::new();
    ciborium::into_writer(state, &mut payload)
        .map_err(|e| IndicatorError::Encode(e.to_string()))?;
    let mut out = Vec::with_capacity(HEADER_LEN + payload.len());
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(spec.spec_hash_bytes());
    out.extend_from_slice(&Sha256::digest(&payload));
    out.extend_from_slice(&payload);
    Ok(out)
}

/// Decodes a checkpoint written by [`encode_checkpoint`] for the same `spec`.
pub fn decode_checkpoint<S: DeserializeOwned>(
    spec: &IndicatorSpecMeta,
    bytes: &[u8],
) -> Result<S, IndicatorError> {
    let found = checkpoint_spec_hash(bytes)?;
    if found != spec.spec_hash() {
        let expected = spec.spec_hash();
        return Err(IndicatorError::SpecMismatch { expected, found });
    }
    let (sum, payload) = bytes[40..].split_at(32);
    if Sha256::digest(payload).as_slice() != sum {
        return Err(IndicatorError::CorruptCheckpoint("payload checksum".into()));
    }
    ciborium::from_reader(payload).map_err(|e| IndicatorError::CorruptCheckpoint(e.to_string()))
}

/// Adapter from a static [`Indicator`] to [`DynIndicator`]; build one with [`erase`].
struct Erased<I>(I);

/// Wraps a static indicator for dynamic composition and registries.
pub fn erase<I: Indicator + 'static>(indicator: I) -> Arc<dyn DynIndicator> {
    Arc::new(Erased(indicator))
}

impl<I: Indicator + 'static> Erased<I> {
    fn state<'a>(&self, state: &'a DynState) -> Result<&'a I::State, IndicatorError> {
        state.inner.downcast_ref().ok_or_else(|| self.mismatch())
    }

    fn mismatch(&self) -> IndicatorError {
        let expected = self.0.spec().spec_hash();
        IndicatorError::StateMismatch { expected }
    }

    fn wrap(&self, state: I::State) -> DynState {
        let owner = *self.0.spec().spec_hash_bytes();
        let inner = Box::new(state);
        DynState { owner, inner }
    }
}

impl<I: Indicator + 'static> DynIndicator for Erased<I> {
    fn spec(&self) -> &IndicatorSpecMeta {
        self.0.spec()
    }

    fn init_state(&self) -> DynState {
        self.wrap(self.0.init_state())
    }

    fn update(
        &self,
        state: &mut DynState,
        bar: &ClosedBar,
        ctx: &dyn AsOfCtx,
    ) -> Result<IndicatorOutput, IndicatorError> {
        if &state.owner != self.0.spec().spec_hash_bytes() {
            return Err(self.mismatch());
        }
        let inner = state.inner.downcast_mut().ok_or_else(|| self.mismatch())?;
        Ok(self.0.update(inner, bar, ctx))
    }

    fn dump_state(&self, state: &DynState) -> Result<Vec<u8>, IndicatorError> {
        if &state.owner != self.0.spec().spec_hash_bytes() {
            return Err(self.mismatch());
        }
        encode_checkpoint(self.0.spec(), self.state(state)?)
    }

    fn load_state(&self, bytes: &[u8]) -> Result<DynState, IndicatorError> {
        let state = decode_checkpoint::<I::State>(self.0.spec(), bytes)?;
        Ok(self.wrap(state))
    }
}

/// Spec-hash keyed catalogue of dynamic indicators; checkpoints name their own indicator.
#[derive(Default, Clone)]
pub struct IndicatorRegistry {
    entries: BTreeMap<String, Arc<dyn DynIndicator>>,
}

impl IndicatorRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers `indicator` under its spec hash (re-registering the same spec replaces it).
    pub fn register(&mut self, indicator: Arc<dyn DynIndicator>) -> String {
        let hash = indicator.spec().spec_hash();
        self.entries.insert(hash.clone(), indicator);
        hash
    }

    pub fn get(&self, spec_hash: &str) -> Option<&Arc<dyn DynIndicator>> {
        self.entries.get(spec_hash)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Registered indicators in spec-hash order.
    pub fn iter(&self) -> impl Iterator<Item = &Arc<dyn DynIndicator>> {
        self.entries.values()
    }

    /// Checkpoint bytes for `state` via the indicator registered under `spec_hash`.
    pub fn dump_state(&self, spec_hash: &str, state: &DynState) -> Result<Vec<u8>, IndicatorError> {
        self.lookup(spec_hash)?.dump_state(state)
    }

    /// Restores a checkpoint, resolving the indicator from the spec hash in its header.
    pub fn load_state(
        &self,
        bytes: &[u8],
    ) -> Result<(Arc<dyn DynIndicator>, DynState), IndicatorError> {
        let indicator = self.lookup(&checkpoint_spec_hash(bytes)?)?;
        let state = indicator.load_state(bytes)?;
        Ok((Arc::clone(indicator), state))
    }

    fn lookup(&self, spec_hash: &str) -> Result<&Arc<dyn DynIndicator>, IndicatorError> {
        self.get(spec_hash)
            .ok_or_else(|| IndicatorError::UnknownSpec(spec_hash.to_owned()))
    }
}
