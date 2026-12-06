//! Deterministic `TargetPortfolio`, multi-sleeve netting, `Strategy`, `DynStrategy`, checkpoints.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;

use qdp_core::{InstrumentId, TimestampUs};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{DecisionCtx, StrategyError as SE, canonical_finite_f64 as cf64, write_len_str};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetUnits {
    Quantity,
    Weight,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionPreference {
    Maker,
    Taker,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct StopLossHint {
    pub trigger_mark_price: f64,
    pub is_long_stop_below: bool,
    pub reduce_only: bool,
}

impl StopLossHint {
    pub fn new(px: f64, below: bool, reduce_only: bool) -> Result<Self, SE> {
        let px = cf64(px, "stop_loss.trigger_mark_price")?;
        if px <= 0.0 {
            return Err(SE::InvalidParameter {
                param: "stop_loss",
                reason: "must be > 0".into(),
            });
        }
        Ok(Self {
            trigger_mark_price: px,
            is_long_stop_below: below,
            reduce_only,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SleeveTargetSpec {
    pub target_value: f64,
    pub units: TargetUnits,
    pub execution: ExecutionPreference,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct InstrumentTarget {
    pub sleeves: BTreeMap<String, SleeveTargetSpec>,
    pub stop_loss: Option<StopLossHint>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TargetPortfolio {
    pub decision_time: TimestampUs,
    pub targets: BTreeMap<InstrumentId, InstrumentTarget>,
}

impl TargetPortfolio {
    pub fn new(decision_time: TimestampUs) -> Self {
        Self {
            decision_time,
            targets: BTreeMap::new(),
        }
    }
    fn set(
        &mut self,
        i: InstrumentId,
        id: String,
        val: f64,
        u: TargetUnits,
        e: ExecutionPreference,
    ) -> Result<(), SE> {
        if id.trim().is_empty() {
            return Err(SE::InvalidParameter {
                param: "sleeve_id",
                reason: "empty".into(),
            });
        }
        let target_value = cf64(val, "sleeve.target_value")?;
        self.targets.entry(i).or_default().sleeves.insert(
            id,
            SleeveTargetSpec {
                target_value,
                units: u,
                execution: e,
            },
        );
        Ok(())
    }
    pub fn set_sleeve_qty(
        &mut self,
        i: InstrumentId,
        id: impl Into<String>,
        q: f64,
        e: ExecutionPreference,
    ) -> Result<(), SE> {
        self.set(i, id.into(), q, TargetUnits::Quantity, e)
    }
    pub fn set_sleeve_weight(
        &mut self,
        i: InstrumentId,
        id: impl Into<String>,
        w: f64,
        e: ExecutionPreference,
    ) -> Result<(), SE> {
        self.set(i, id.into(), w, TargetUnits::Weight, e)
    }
    pub fn set_stop_loss(&mut self, i: InstrumentId, s: StopLossHint) -> Result<(), SE> {
        let sl = StopLossHint::new(s.trigger_mark_price, s.is_long_stop_below, s.reduce_only)?;
        self.targets.entry(i).or_default().stop_loss = Some(sl);
        Ok(())
    }
    pub fn net_quantity(&self, i: InstrumentId, mp: f64, cs: f64, eq: f64) -> Result<f64, SE> {
        let Some(e) = self.targets.get(&i) else {
            return Ok(0.0);
        };
        let (mp, cs, eq) = (cf64(mp, "mark")?, cf64(cs, "cs")?, cf64(eq, "eq")?);
        let mut tot = 0.0_f64;
        for s in e.sleeves.values() {
            let v = cf64(s.target_value, "sleeve.val")?;
            tot += match s.units {
                TargetUnits::Quantity => v,
                TargetUnits::Weight if mp > 0.0 && cs > 0.0 => (v * eq) / (mp * cs),
                TargetUnits::Weight => {
                    return Err(SE::InvalidParameter {
                        param: "mark/cs",
                        reason: "> 0".into(),
                    });
                }
            };
        }
        cf64(tot, "net_quantity")
    }
    pub fn is_any_taker(&self, i: InstrumentId) -> bool {
        self.targets.get(&i).is_some_and(|t| {
            t.sleeves
                .values()
                .any(|s| s.execution == ExecutionPreference::Taker)
        })
    }
    pub fn stop_loss(&self, i: InstrumentId) -> Option<StopLossHint> {
        self.targets.get(&i).and_then(|t| t.stop_loss)
    }
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, SE> {
        let mut o = Vec::with_capacity(64 + self.targets.len() * 48);
        write_len_str(&mut o, "qdp-target-portfolio/v1");
        o.extend_from_slice(&self.decision_time.as_micros().to_be_bytes());
        o.extend_from_slice(&(self.targets.len() as u64).to_be_bytes());
        for (&inst, e) in &self.targets {
            o.extend_from_slice(&inst.as_i64().to_be_bytes());
            o.extend_from_slice(&(e.sleeves.len() as u64).to_be_bytes());
            for (k, s) in &e.sleeves {
                write_len_str(&mut o, k);
                o.extend_from_slice(&cf64(s.target_value, "sleeve.val")?.to_bits().to_be_bytes());
                o.extend_from_slice(&[
                    if s.units == TargetUnits::Quantity {
                        1
                    } else {
                        2
                    },
                    if s.execution == ExecutionPreference::Maker {
                        1
                    } else {
                        2
                    },
                ]);
            }
            match e.stop_loss {
                None => o.push(0),
                Some(s) => {
                    o.push(1);
                    o.extend_from_slice(
                        &cf64(s.trigger_mark_price, "stop.px")?
                            .to_bits()
                            .to_be_bytes(),
                    );
                    o.extend_from_slice(&[u8::from(s.is_long_stop_below), u8::from(s.reduce_only)]);
                }
            }
        }
        Ok(o)
    }
    pub fn canonical_sha256(&self) -> Result<String, SE> {
        Ok(hex::encode(Sha256::digest(self.canonical_bytes()?)))
    }
}

#[derive(Deserialize)]
struct RawStrategySpec {
    strategy_id: String,
    version: u32,
    instruments: Vec<InstrumentId>,
    indicator_specs: Vec<String>,
    params: BTreeMap<String, String>,
    spec_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawStrategySpec")]
pub struct StrategySpec {
    strategy_id: String,
    version: u32,
    instruments: Vec<InstrumentId>,
    indicator_specs: Vec<String>,
    params: BTreeMap<String, String>,
    spec_hash: String,
}

impl TryFrom<RawStrategySpec> for StrategySpec {
    type Error = SE;
    fn try_from(raw: RawStrategySpec) -> Result<Self, Self::Error> {
        let computed = Self::new(
            raw.strategy_id,
            raw.version,
            raw.instruments,
            raw.indicator_specs,
            raw.params,
        );
        if raw.spec_hash != computed.spec_hash {
            return Err(SE::SpecMismatch {
                expected: computed.spec_hash,
                found: raw.spec_hash,
            });
        }
        Ok(computed)
    }
}

impl StrategySpec {
    pub fn new(
        id: impl Into<String>,
        version: u32,
        mut insts: Vec<InstrumentId>,
        mut inds: Vec<String>,
        params: BTreeMap<String, String>,
    ) -> Self {
        let strategy_id = id.into();
        insts.sort();
        insts.dedup();
        inds.sort();
        inds.dedup();
        let mut b = Vec::new();
        write_len_str(&mut b, "qdp-strategy-spec/v1");
        write_len_str(&mut b, &strategy_id);
        b.extend_from_slice(&version.to_be_bytes());
        b.extend_from_slice(&(insts.len() as u64).to_be_bytes());
        insts
            .iter()
            .for_each(|i| b.extend_from_slice(&i.as_i64().to_be_bytes()));
        b.extend_from_slice(&(inds.len() as u64).to_be_bytes());
        inds.iter().for_each(|s| write_len_str(&mut b, s));
        b.extend_from_slice(&(params.len() as u64).to_be_bytes());
        params.iter().for_each(|(k, v)| {
            write_len_str(&mut b, k);
            write_len_str(&mut b, v);
        });
        Self {
            strategy_id,
            version,
            instruments: insts,
            indicator_specs: inds,
            params,
            spec_hash: hex::encode(Sha256::digest(&b)),
        }
    }
    pub fn strategy_id(&self) -> &str {
        &self.strategy_id
    }
    pub fn version(&self) -> u32 {
        self.version
    }
    pub fn instruments(&self) -> &[InstrumentId] {
        &self.instruments
    }
    pub fn indicator_specs(&self) -> &[String] {
        &self.indicator_specs
    }
    pub fn params(&self) -> &BTreeMap<String, String> {
        &self.params
    }
    pub fn spec_hash(&self) -> &str {
        &self.spec_hash
    }
    pub fn spec_hash_bytes(&self) -> [u8; 32] {
        let mut out = [0u8; 32];
        if let Ok(r) = hex::decode(&self.spec_hash)
            && r.len() == 32
        {
            out.copy_from_slice(&r);
        }
        out
    }
}

pub trait Strategy: Send + Sync {
    type State: Serialize + DeserializeOwned + Clone + Send + Sync;
    fn spec(&self) -> &StrategySpec;
    fn init_state(&self) -> Self::State;
    fn on_bar(&self, state: &mut Self::State, ctx: &dyn DecisionCtx) -> TargetPortfolio;
}

const MAGIC: &[u8; 8] = b"QDPSCKP1";

pub fn strategy_checkpoint_spec_hash(bytes: &[u8]) -> Result<String, SE> {
    match bytes.get(..72) {
        Some(h) if &h[..8] == MAGIC => Ok(hex::encode(&h[8..40])),
        Some(_) => Err(SE::CorruptCheckpoint("bad magic".into())),
        None => Err(SE::CorruptCheckpoint("truncated header".into())),
    }
}

pub fn encode_strategy_checkpoint<S: Serialize>(
    spec: &StrategySpec,
    st: &S,
) -> Result<Vec<u8>, SE> {
    let mut p = Vec::new();
    ciborium::into_writer(st, &mut p).map_err(|e| SE::Encode(e.to_string()))?;
    let mut o = Vec::with_capacity(72 + p.len());
    o.extend_from_slice(MAGIC);
    o.extend_from_slice(&spec.spec_hash_bytes());
    o.extend_from_slice(&Sha256::digest(&p));
    o.extend_from_slice(&p);
    Ok(o)
}

pub fn decode_strategy_checkpoint<S: DeserializeOwned>(
    spec: &StrategySpec,
    bytes: &[u8],
) -> Result<S, SE> {
    let found = strategy_checkpoint_spec_hash(bytes)?;
    if found != spec.spec_hash() {
        return Err(SE::SpecMismatch {
            expected: spec.spec_hash().into(),
            found,
        });
    }
    let (sum, p) = bytes[40..].split_at(32);
    if Sha256::digest(p).as_slice() != sum {
        return Err(SE::CorruptCheckpoint("checksum".into()));
    }
    ciborium::from_reader(p).map_err(|e| SE::CorruptCheckpoint(e.to_string()))
}

pub struct DynStrategyState {
    owner: [u8; 32],
    inner: Box<dyn Any + Send + Sync>,
}

pub trait DynStrategy: Send + Sync {
    fn spec(&self) -> &StrategySpec;
    fn init_state(&self) -> DynStrategyState;
    fn on_bar(
        &self,
        st: &mut DynStrategyState,
        ctx: &dyn DecisionCtx,
    ) -> Result<TargetPortfolio, SE>;
    fn dump_state(&self, st: &DynStrategyState) -> Result<Vec<u8>, SE>;
    fn load_state(&self, bytes: &[u8]) -> Result<DynStrategyState, SE>;
}

struct Erased<S>(S);
pub fn erase_strategy<S: Strategy + 'static>(s: S) -> Arc<dyn DynStrategy> {
    Arc::new(Erased(s))
}

impl<S: Strategy + 'static> Erased<S> {
    fn mis(&self) -> SE {
        SE::StateMismatch {
            expected: self.0.spec().spec_hash().into(),
        }
    }
    fn wrap(&self, st: S::State) -> DynStrategyState {
        DynStrategyState {
            owner: self.0.spec().spec_hash_bytes(),
            inner: Box::new(st),
        }
    }
}

impl<S: Strategy + 'static> DynStrategy for Erased<S> {
    fn spec(&self) -> &StrategySpec {
        self.0.spec()
    }
    fn init_state(&self) -> DynStrategyState {
        self.wrap(self.0.init_state())
    }
    fn on_bar(
        &self,
        st: &mut DynStrategyState,
        ctx: &dyn DecisionCtx,
    ) -> Result<TargetPortfolio, SE> {
        if st.owner != self.0.spec().spec_hash_bytes() {
            return Err(self.mis());
        }
        Ok(self
            .0
            .on_bar(st.inner.downcast_mut().ok_or_else(|| self.mis())?, ctx))
    }
    fn dump_state(&self, st: &DynStrategyState) -> Result<Vec<u8>, SE> {
        if st.owner != self.0.spec().spec_hash_bytes() {
            return Err(self.mis());
        }
        encode_strategy_checkpoint(
            self.0.spec(),
            st.inner
                .downcast_ref::<S::State>()
                .ok_or_else(|| self.mis())?,
        )
    }
    fn load_state(&self, bytes: &[u8]) -> Result<DynStrategyState, SE> {
        Ok(self.wrap(decode_strategy_checkpoint::<S::State>(
            self.0.spec(),
            bytes,
        )?))
    }
}
