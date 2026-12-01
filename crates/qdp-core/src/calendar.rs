use chrono::{Datelike, Duration, NaiveDate, TimeZone, Utc, Weekday};
use chrono_tz::America::New_York;
use serde::{Deserialize, Serialize};

use crate::TimestampUs;

const DAILY_AVAILABILITY_LAG_SECS: i64 = 20 * 60;

/// Trading session closing schedule classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SessionKind {
    RegularClose,
    EarlyClose,
}

/// Financial market or regulatory filing calendar.
pub trait TradingCalendar: Send + Sync {
    fn calendar_id(&self) -> &'static str;
    fn is_session(&self, date: NaiveDate) -> bool;
    fn session_bounds(&self, date: NaiveDate) -> Option<(TimestampUs, TimestampUs, SessionKind)>;
    /// Returns the `count` most recent sessions strictly before `date`, oldest first.
    fn prev_sessions(&self, mut date: NaiveDate, count: usize) -> Vec<NaiveDate> {
        let mut out = Vec::with_capacity(count);
        while out.len() < count {
            let Some(prev) = date.pred_opt() else { break };
            date = prev;
            if self.is_session(date) {
                out.push(date);
            }
        }
        out.reverse();
        out
    }
}

fn is_weekend(d: NaiveDate) -> bool {
    matches!(d.weekday(), Weekday::Sat | Weekday::Sun)
}

fn obs(y: i32, m: u32, day: u32) -> Option<NaiveDate> {
    let d = NaiveDate::from_ymd_opt(y, m, day)?;
    Some(match d.weekday() {
        Weekday::Sat => d - Duration::days(1),
        Weekday::Sun => d + Duration::days(1),
        _ => d,
    })
}

fn nth_wd(y: i32, m: u32, wd: Weekday, n: u32) -> Option<NaiveDate> {
    let first = NaiveDate::from_ymd_opt(y, m, 1)?;
    let off = (wd.num_days_from_monday() + 7 - first.weekday().num_days_from_monday()) % 7;
    NaiveDate::from_ymd_opt(y, m, 1 + off + 7 * (n - 1))
}

fn last_mon_may(y: i32) -> Option<NaiveDate> {
    let last = NaiveDate::from_ymd_opt(y, 5, 31)?;
    Some(last - Duration::days(i64::from(last.weekday().num_days_from_monday())))
}

fn good_friday(y: i32) -> Option<NaiveDate> {
    let (a, b, c) = (y % 19, y / 100, y % 100);
    let (d, e, f) = (b / 4, b % 4, (b + 8) / 25);
    let h = (19 * a + b - d - (b - f + 1) / 3 + 15) % 30;
    let l = (32 + 2 * e + 2 * (c / 4) - h - (c % 4)) % 7;
    let m = (a + 11 * h + 22 * l) / 451;
    let mo = u32::try_from((h + l - 7 * m + 114) / 31).ok()?;
    let day = u32::try_from(((h + l - 7 * m + 114) % 31) + 1).ok()?;
    Some(NaiveDate::from_ymd_opt(y, mo, day)? - Duration::days(2))
}

fn is_common_us_holiday(d: NaiveDate) -> bool {
    let y = d.year();
    [
        nth_wd(y, 1, Weekday::Mon, 3),
        nth_wd(y, 2, Weekday::Mon, 3),
        last_mon_may(y),
        obs(y, 7, 4),
        nth_wd(y, 9, Weekday::Mon, 1),
        nth_wd(y, 11, Weekday::Thu, 4),
        obs(y, 12, 25),
    ]
    .contains(&Some(d))
}

fn et_ts(d: NaiveDate, h: u32, m: u32) -> Option<TimestampUs> {
    let dt = New_York
        .from_local_datetime(&d.and_hms_opt(h, m, 0)?)
        .single()?;
    Some(dt.with_timezone(&Utc).into())
}

/// New York Stock Exchange (XNYS) trading calendar covering 2000–2035 holidays and early closes.
#[derive(Debug, Clone, Copy, Default)]
pub struct XnysCalendar;

impl XnysCalendar {
    fn is_holiday(d: NaiveDate) -> bool {
        let y = d.year();
        let special = matches!(
            (y, d.month(), d.day()),
            (2001, 9, 11..=14)
                | (2004, 6, 11)
                | (2007, 1, 2)
                | (2012, 10, 29..=30)
                | (2018, 12, 5)
                | (2025, 1, 9)
        );
        // NYSE Rule 7.2: Saturday New Year's Day is NOT observed on prior Dec 31.
        let ny = NaiveDate::from_ymd_opt(y, 1, 1).map(|x| {
            if x.weekday() == Weekday::Sun {
                x + Duration::days(1)
            } else {
                x
            }
        });
        let juneteenth = (y >= 2022).then(|| obs(y, 6, 19)).flatten();
        special || is_common_us_holiday(d) || [ny, good_friday(y), juneteenth].contains(&Some(d))
    }

    fn is_early_close(d: NaiveDate) -> bool {
        let bf = nth_wd(d.year(), 11, Weekday::Thu, 4).map(|t| t + Duration::days(1));
        bf == Some(d) || matches!((d.month(), d.day()), (7, 3) | (12, 24))
    }

    /// Legal daily bar availability timestamp: `session_close + 20m` (16:20 ET or 13:20 ET).
    pub fn daily_bar_available_at(&self, date: NaiveDate) -> Option<TimestampUs> {
        self.session_bounds(date)?
            .1
            .checked_add_secs(DAILY_AVAILABILITY_LAG_SECS)
    }
}

impl TradingCalendar for XnysCalendar {
    fn calendar_id(&self) -> &'static str {
        "XNYS"
    }
    fn is_session(&self, date: NaiveDate) -> bool {
        !is_weekend(date) && !Self::is_holiday(date)
    }
    fn session_bounds(&self, date: NaiveDate) -> Option<(TimestampUs, TimestampUs, SessionKind)> {
        self.is_session(date).then_some(())?;
        let (h, kind) = if Self::is_early_close(date) {
            (13, SessionKind::EarlyClose)
        } else {
            (16, SessionKind::RegularClose)
        };
        Some((et_ts(date, 9, 30)?, et_ts(date, h, 0)?, kind))
    }
}

/// US Federal regulatory filing calendar (SEC EDGAR / OPM holidays, excluding Inauguration Day).
#[derive(Debug, Clone, Copy, Default)]
pub struct UsFedFilingCalendar;

impl UsFedFilingCalendar {
    fn is_holiday(d: NaiveDate) -> bool {
        let y = d.year();
        let j19 = (y >= 2021).then(|| obs(y, 6, 19)).flatten();
        let col = nth_wd(y, 10, Weekday::Mon, 2);
        is_common_us_holiday(d)
            || [obs(y, 1, 1), obs(y + 1, 1, 1), j19, col, obs(y, 11, 11)].contains(&Some(d))
    }
}

impl TradingCalendar for UsFedFilingCalendar {
    fn calendar_id(&self) -> &'static str {
        "US_FED_FILING"
    }
    fn is_session(&self, date: NaiveDate) -> bool {
        !is_weekend(date) && !Self::is_holiday(date)
    }
    fn session_bounds(&self, date: NaiveDate) -> Option<(TimestampUs, TimestampUs, SessionKind)> {
        self.is_session(date).then_some(())?;
        Some((
            et_ts(date, 6, 0)?,
            et_ts(date, 17, 30)?,
            SessionKind::RegularClose,
        ))
    }
}

/// Continuous 24x7 UTC crypto trading calendar.
#[derive(Debug, Clone, Copy, Default)]
pub struct Crypto24x7Calendar;

impl TradingCalendar for Crypto24x7Calendar {
    fn calendar_id(&self) -> &'static str {
        "CRYPTO_24X7"
    }
    fn is_session(&self, _date: NaiveDate) -> bool {
        true
    }
    fn session_bounds(&self, date: NaiveDate) -> Option<(TimestampUs, TimestampUs, SessionKind)> {
        let s = Utc.from_utc_datetime(&date.and_hms_opt(0, 0, 0)?);
        let e = Utc.from_utc_datetime(&(date + Duration::days(1)).and_hms_opt(0, 0, 0)?);
        Some((s.into(), e.into(), SessionKind::RegularClose))
    }
}
