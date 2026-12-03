use std::fmt;
use std::sync::Arc;

use chrono::{Duration, NaiveDate, NaiveDateTime, TimeZone, Utc};
use qdp_core::{
    Crypto24x7Calendar, SessionKind, TimestampUs, TradingCalendar, UsFedFilingCalendar,
    XnysCalendar,
};
use serde::{Deserialize, Serialize};

use crate::SchedulerError;

pub const MAX_PARTITION_EXPANSION: usize = 100_000;
pub const DEFAULT_NYSE_LAG_SECS: i64 = 20 * 60;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionWindow {
    pub partition_key: String,
    pub session_date: NaiveDate,
    pub window_start: TimestampUs,
    pub window_end: TimestampUs,
    pub ready_at: TimestampUs,
    pub session_kind: SessionKind,
}

pub trait PartitionCalendar: Send + Sync + fmt::Debug {
    fn calendar_id(&self) -> &str;
    fn expand_windows(
        &self,
        start: NaiveDate,
        end: NaiveDate,
    ) -> Result<Vec<PartitionWindow>, SchedulerError>;
    fn lookback_keys(
        &self,
        target_key: &str,
        count: usize,
        include_current: bool,
    ) -> Result<Vec<String>, SchedulerError>;
}

#[derive(Debug, Clone)]
pub enum MarketCalendar {
    UsEquityNyse { lag_secs: i64 },
    Crypto24x7Daily { lag_secs: i64 },
    Crypto24x7Hourly { lag_secs: i64 },
    UsFedFiling { lag_secs: i64 },
    Custom(Arc<dyn PartitionCalendar>),
}

impl Default for MarketCalendar {
    fn default() -> Self {
        Self::nyse_daily()
    }
}

impl MarketCalendar {
    pub fn nyse_daily() -> Self {
        Self::UsEquityNyse {
            lag_secs: DEFAULT_NYSE_LAG_SECS,
        }
    }
    pub fn crypto_daily() -> Self {
        Self::Crypto24x7Daily { lag_secs: 0 }
    }
    pub fn crypto_hourly() -> Self {
        Self::Crypto24x7Hourly { lag_secs: 0 }
    }
    pub fn us_fed_filing() -> Self {
        Self::UsFedFiling { lag_secs: 0 }
    }

    pub fn calendar_id(&self) -> &str {
        match self {
            Self::UsEquityNyse { .. } => "XNYS",
            Self::Crypto24x7Daily { .. } => "CRYPTO_24X7",
            Self::Crypto24x7Hourly { .. } => "CRYPTO_24X7_1H",
            Self::UsFedFiling { .. } => "US_FED_FILING",
            Self::Custom(cal) => cal.calendar_id(),
        }
    }

    pub fn expand_windows(
        &self,
        start: NaiveDate,
        end: NaiveDate,
    ) -> Result<Vec<PartitionWindow>, SchedulerError> {
        if start > end {
            return Err(range_err(start, end, "start date must be <= end date"));
        }
        match self {
            Self::UsEquityNyse { lag_secs } => expand_daily(&XnysCalendar, start, end, *lag_secs),
            Self::Crypto24x7Daily { lag_secs } => {
                expand_daily(&Crypto24x7Calendar, start, end, *lag_secs)
            }
            Self::UsFedFiling { lag_secs } => {
                expand_daily(&UsFedFilingCalendar, start, end, *lag_secs)
            }
            Self::Crypto24x7Hourly { lag_secs } => expand_hourly(start, end, *lag_secs),
            Self::Custom(cal) => cal.expand_windows(start, end),
        }
    }

    pub fn lookback_keys(
        &self,
        target_key: &str,
        count: usize,
        include_current: bool,
    ) -> Result<Vec<String>, SchedulerError> {
        if count == 0 {
            return Err(SchedulerError::InvalidLeaseConfig(
                "lookback count must be >= 1".to_owned(),
            ));
        }
        match self {
            Self::UsEquityNyse { .. } => {
                daily_lookback(&XnysCalendar, target_key, count, include_current)
            }
            Self::Crypto24x7Daily { .. } => {
                daily_lookback(&Crypto24x7Calendar, target_key, count, include_current)
            }
            Self::UsFedFiling { .. } => {
                daily_lookback(&UsFedFilingCalendar, target_key, count, include_current)
            }
            Self::Crypto24x7Hourly { .. } => hourly_lookback(target_key, count, include_current),
            Self::Custom(cal) => cal.lookback_keys(target_key, count, include_current),
        }
    }
}

fn range_err(start: NaiveDate, end: NaiveDate, msg: impl Into<String>) -> SchedulerError {
    SchedulerError::InvalidCalendarRange {
        start,
        end,
        reason: msg.into(),
    }
}

fn expand_daily<C: TradingCalendar>(
    cal: &C,
    start: NaiveDate,
    end: NaiveDate,
    lag_secs: i64,
) -> Result<Vec<PartitionWindow>, SchedulerError> {
    let span = (end - start).num_days() + 1;
    if span as usize > MAX_PARTITION_EXPANSION * 2 {
        return Err(range_err(
            start,
            end,
            format!("date span {span} exceeds bound"),
        ));
    }
    let mut windows = Vec::new();
    let mut cur = start;
    while cur <= end {
        if let Some((open, close, kind)) = cal.session_bounds(cur) {
            if windows.len() >= MAX_PARTITION_EXPANSION {
                return Err(range_err(
                    start,
                    end,
                    format!("partition count exceeds {MAX_PARTITION_EXPANSION}"),
                ));
            }
            let ready_at = close
                .checked_add_secs(lag_secs)
                .ok_or_else(|| range_err(start, end, "ready_at overflow"))?;
            windows.push(PartitionWindow {
                partition_key: cur.format("%Y-%m-%d").to_string(),
                session_date: cur,
                window_start: open,
                window_end: close,
                ready_at,
                session_kind: kind,
            });
        }
        let Some(next) = cur.succ_opt() else { break };
        cur = next;
    }
    Ok(windows)
}

fn expand_hourly(
    start: NaiveDate,
    end: NaiveDate,
    lag_secs: i64,
) -> Result<Vec<PartitionWindow>, SchedulerError> {
    let total_hours = ((end - start).num_days() + 1).saturating_mul(24);
    if total_hours as usize > MAX_PARTITION_EXPANSION {
        return Err(range_err(
            start,
            end,
            format!("hourly count {total_hours} exceeds {MAX_PARTITION_EXPANSION}"),
        ));
    }
    let mut windows = Vec::with_capacity(total_hours as usize);
    let mut cur = start;
    while cur <= end {
        for hour in 0..24_u32 {
            let start_naive = cur
                .and_hms_opt(hour, 0, 0)
                .ok_or_else(|| range_err(start, end, format!("bad hour {hour}")))?;
            let start_utc = Utc.from_utc_datetime(&start_naive);
            let close_ts = TimestampUs::from_datetime_utc(start_utc + Duration::hours(1));
            let ready_at = close_ts
                .checked_add_secs(lag_secs)
                .ok_or_else(|| range_err(start, end, "ready_at overflow"))?;
            windows.push(PartitionWindow {
                partition_key: format!("{}T{hour:02}", cur.format("%Y-%m-%d")),
                session_date: cur,
                window_start: TimestampUs::from_datetime_utc(start_utc),
                window_end: close_ts,
                ready_at,
                session_kind: SessionKind::RegularClose,
            });
        }
        let Some(next) = cur.succ_opt() else { break };
        cur = next;
    }
    Ok(windows)
}

fn daily_lookback<C: TradingCalendar>(
    cal: &C,
    target_key: &str,
    count: usize,
    include_current: bool,
) -> Result<Vec<String>, SchedulerError> {
    let date = NaiveDate::parse_from_str(target_key, "%Y-%m-%d").map_err(|_| {
        SchedulerError::InvalidPartitionKey {
            calendar_id: cal.calendar_id().to_owned(),
            key: target_key.to_owned(),
        }
    })?;
    let mut dates = if include_current && cal.is_session(date) {
        let mut prev = cal.prev_sessions(date, count - 1);
        prev.push(date);
        prev
    } else {
        cal.prev_sessions(date, count)
    };
    dates.sort();
    Ok(dates
        .into_iter()
        .map(|d| d.format("%Y-%m-%d").to_string())
        .collect())
}

fn hourly_lookback(
    target_key: &str,
    count: usize,
    include_current: bool,
) -> Result<Vec<String>, SchedulerError> {
    let base = NaiveDateTime::parse_from_str(target_key, "%Y-%m-%dT%H").map_err(|_| {
        SchedulerError::InvalidPartitionKey {
            calendar_id: "CRYPTO_24X7_1H".to_owned(),
            key: target_key.to_owned(),
        }
    })?;
    let offset = i64::from(!include_current);
    Ok((0..count)
        .rev()
        .map(|i| {
            (base - Duration::hours(offset + i as i64))
                .format("%Y-%m-%dT%H")
                .to_string()
        })
        .collect())
}
