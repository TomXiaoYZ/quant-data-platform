//! Metadata registry for PIT universes, `AsOf` disclosure tables, and resample calendars.

use std::collections::BTreeMap;

use qdp_catalog::TableOwner;
use qdp_indicators::FieldKind;

use crate::error::{CompileError, DiagnosticCode as Dc, Span};

const DISCLOSE: &str = "available_at filed_at published_at disclosed_at announced_at ingested_at";
const PERIOD: &str = "period_end fiscal_period_end report_date quarter_end year_end as_of_period effective_date effective_from";

pub fn validate_disclosure_time_col(col: &str, sp: Span) -> Result<(), CompileError> {
    let l = col.trim().to_ascii_lowercase();
    let bad = PERIOD.split(' ').any(|w| w == l) || l.contains("period_end");
    Dc::AsOf.req(!bad, sp, "period-end col")?;
    let ok = DISCLOSE.split(' ').any(|w| w == l);
    Dc::AsOf.req(ok, sp, "bad disclosure col")
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PitUniverseMeta {
    pub universe_id: String,
    pub effective_from_col: String,
    pub effective_to_col: String,
    pub available_at_col: String,
}
impl PitUniverseMeta {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            universe_id: id.into(),
            effective_from_col: "effective_from".into(),
            effective_to_col: "effective_to".into(),
            available_at_col: "available_at".into(),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AsOfTableMeta {
    pub table_fqn: String,
    pub pit_time_col: String,
    pub fields: BTreeMap<String, FieldKind>,
}
impl AsOfTableMeta {
    pub fn new(fqn: impl Into<String>, col: impl Into<String>) -> Self {
        Self {
            table_fqn: fqn.into(),
            pit_time_col: col.into(),
            fields: BTreeMap::new(),
        }
    }
    pub fn with_field(mut self, f: impl Into<String>, k: FieldKind) -> Self {
        self.fields.insert(f.into(), k);
        self
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ResampleFreq {
    Min5,
    Min15,
    Hour1,
    Hour4,
    Day1,
    Week1,
    Month1,
}
impl ResampleFreq {
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s.trim() {
            "5m" | "5M" => Self::Min5,
            "15m" | "15M" => Self::Min15,
            "1h" | "1H" => Self::Hour1,
            "4h" | "4H" => Self::Hour4,
            "1d" | "1D" => Self::Day1,
            "1w" | "1W" => Self::Week1,
            "1mo" | "1MO" | "1M" => Self::Month1,
            _ => return None,
        })
    }
    pub(crate) const fn step_us(self) -> i64 {
        match self {
            Self::Min5 => 300_000_000,
            Self::Min15 => 900_000_000,
            Self::Hour1 => 3_600_000_000,
            Self::Hour4 => 14_400_000_000,
            _ => 0,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ResampleCalendar {
    Xnys,
    UsFedFiling,
    Crypto24x7,
}
impl ResampleCalendar {
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s.trim().to_ascii_uppercase().as_str() {
            "XNYS" => Self::Xnys,
            "US_FED_FILING" => Self::UsFedFiling,
            "CRYPTO_24X7" => Self::Crypto24x7,
            _ => return None,
        })
    }
}
#[derive(Debug, Clone, Default)]
pub struct CausalCatalog {
    universes: BTreeMap<String, PitUniverseMeta>,
    asof_tables: BTreeMap<String, AsOfTableMeta>,
}
impl CausalCatalog {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn register_pit_universe(&mut self, m: PitUniverseMeta) -> Result<(), CompileError> {
        let cols = [&m.universe_id, &m.effective_from_col, &m.effective_to_col];
        let ok = cols.iter().all(|s| !s.trim().is_empty());
        Dc::CrossSection.req(ok, Span::default(), "empty PitUniverse")?;
        validate_disclosure_time_col(&m.available_at_col, Span::default())?;
        self.universes.insert(m.universe_id.clone(), m);
        Ok(())
    }
    pub fn register_asof_table(&mut self, m: AsOfTableMeta) -> Result<(), CompileError> {
        Dc::AsOf.req(!m.table_fqn.trim().is_empty(), Span::default(), "empty fqn")?;
        validate_disclosure_time_col(&m.pit_time_col, Span::default())?;
        Dc::AsOf.req(!m.fields.is_empty(), Span::default(), "empty asof fields")?;
        let ok = m
            .fields
            .values()
            .all(|k| matches!(k, FieldKind::F64 | FieldKind::Bool | FieldKind::Tag));
        Dc::AsOf.req(ok, Span::default(), "asof kind must be F64, Bool or Tag")?;
        self.asof_tables.insert(m.table_fqn.clone(), m);
        Ok(())
    }
    pub fn register_table_owner_with_fields(
        &mut self,
        o: &TableOwner,
        fields: impl IntoIterator<Item = (String, FieldKind)>,
    ) -> Result<(), CompileError> {
        let mut m = AsOfTableMeta::new(o.table_fqn.clone(), o.pit_time_col.clone());
        m.fields.extend(fields);
        self.register_asof_table(m)
    }
    pub fn register_table_owner_unchecked(&mut self, o: &TableOwner) {
        let m = AsOfTableMeta::new(o.table_fqn.clone(), o.pit_time_col.clone());
        self.asof_tables.insert(o.table_fqn.clone(), m);
    }
    pub fn pit_universe(&self, id: &str) -> Option<&PitUniverseMeta> {
        self.universes.get(id)
    }
    pub fn asof_table(&self, fqn: &str) -> Option<&AsOfTableMeta> {
        self.asof_tables.get(fqn)
    }
}
