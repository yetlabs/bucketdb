//! Timestamps and intervals: date_trunc, extract, and adding one to the other. Both
//! are text in SQLite: a timestamp as types::ts_text writes it, an interval as
//! Postgres prints it (`1 year 2 mons 3 days 04:05:06`).

use crate::funcs::raise;
use crate::types::{parse_ts, parse_tstz, ts_text};
use chrono::{Datelike, Duration, Months, NaiveDateTime, Timelike};
use rusqlite::{Result, types::Value};
use std::fmt;

const SECOND: i64 = 1_000_000;
const DAY: i64 = 86_400 * SECOND;

/// A timestamp's text, whatever its offset, in UTC.
///
/// # Errors
///
/// 22007 when s is not one.
pub fn timestamp(s: &str) -> Result<NaiveDateTime> {
    parse_tstz(s)
        .or_else(|| parse_ts(s))
        .ok_or_else(|| raise("22007", format!("invalid input syntax for type timestamp: {s:?}")))
}

/// As Postgres keeps an interval: months and days are not a number of seconds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Interval {
    months: i64,
    days: i64,
    us: i64,
}

impl Interval {
    /// `1 day 02:30:00`, `-3 months`, `1.5 hours`, `2 days ago`.
    ///
    /// # Errors
    ///
    /// 22007 when s is not one.
    pub fn parse(s: &str) -> Result<Interval> {
        Interval::read(s).ok_or_else(|| raise("22007", format!("invalid input syntax for type interval: {s:?}")))
    }

    fn read(s: &str) -> Option<Interval> {
        // "1day" is "1 day".
        let mut spaced = String::new();
        let mut last = ' ';
        for c in s.trim().to_ascii_lowercase().chars() {
            if last.is_ascii_digit() && c.is_ascii_alphabetic() {
                spaced.push(' ');
            }
            spaced.push(c);
            last = c;
        }
        let mut words = spaced.split_whitespace().peekable();
        words.peek()?;
        let mut iv = Interval::default();
        while let Some(w) = words.next() {
            if w == "ago" {
                iv = iv.times(-1.0);
            } else if w.contains(':') {
                iv.us += clock(w)?;
            } else {
                let n: f64 = w.parse().ok()?;
                iv = iv.plus(Interval::of(n, words.next().unwrap_or("second"))?);
            }
        }
        Some(iv)
    }

    fn of(n: f64, unit: &str) -> Option<Interval> {
        let us = |per: i64| Interval {
            us: (n * per as f64).round() as i64,
            ..Interval::default()
        };
        // A part of a month is days, of 30; a part of a day, time.
        let days = |n: f64| Interval {
            days: n.trunc() as i64,
            us: (n.fract() * DAY as f64).round() as i64,
            ..Interval::default()
        };
        let months = |n: f64| Interval {
            months: n.trunc() as i64,
            ..days((n.fract() * 30.0 * 1e6).round() / 1e6)
        };
        Some(match unit.trim_end_matches(',') {
            "microsecond" | "microseconds" | "us" => us(1),
            "millisecond" | "milliseconds" | "ms" => us(1000),
            "second" | "seconds" | "sec" | "secs" | "s" => us(SECOND),
            "minute" | "minutes" | "min" | "mins" | "m" => us(60 * SECOND),
            "hour" | "hours" | "hr" | "hrs" | "h" => us(3600 * SECOND),
            "day" | "days" | "d" => days(n),
            "week" | "weeks" | "w" => days(n * 7.0),
            "month" | "months" | "mon" | "mons" => months(n),
            "year" | "years" | "yr" | "yrs" | "y" => months(n * 12.0),
            "decade" | "decades" => months(n * 120.0),
            "century" | "centuries" => months(n * 1200.0),
            _ => return None,
        })
    }

    pub fn plus(self, o: Interval) -> Interval {
        Interval {
            months: self.months + o.months,
            days: self.days + o.days,
            us: self.us + o.us,
        }
    }

    pub fn times(self, n: f64) -> Interval {
        let days = self.days as f64 * n;
        let m = Interval::of(self.months as f64 * n, "months").unwrap_or_default();
        m.plus(Interval {
            months: 0,
            days: days.trunc() as i64,
            us: (self.us as f64 * n + days.fract() * DAY as f64).round() as i64,
        })
    }

    /// Between two timestamps: days and time, as `a - b` gives it.
    pub fn between(a: NaiveDateTime, b: NaiveDateTime) -> Interval {
        let us = (a - b).num_microseconds().unwrap_or(0);
        Interval {
            months: 0,
            days: us / DAY,
            us: us % DAY,
        }
    }

    pub fn whole_days(self) -> i64 {
        self.days
    }

    pub fn after(self, t: NaiveDateTime) -> Option<NaiveDateTime> {
        let m = Months::new(u32::try_from(self.months.unsigned_abs()).ok()?);
        let t = if self.months < 0 {
            t.checked_sub_months(m)?
        } else {
            t.checked_add_months(m)?
        };
        t.checked_add_signed(Duration::try_days(self.days)?)?
            .checked_add_signed(Duration::microseconds(self.us))
    }

    fn seconds(self) -> f64 {
        // As extract(epoch) counts them: a year of 365.25 days, a month of 30.
        let days = (self.months / 12) as f64 * 365.25 + (self.months % 12) as f64 * 30.0 + self.days as f64;
        days * 86_400.0 + self.us as f64 / SECOND as f64
    }
}

/// `[-]HH:MM[:SS[.ffffff]]` in microseconds.
fn clock(w: &str) -> Option<i64> {
    let (sign, body) = match w.strip_prefix('-') {
        Some(b) => (-1, b),
        None => (1, w.strip_prefix('+').unwrap_or(w)),
    };
    let mut parts = body.split(':');
    let h: i64 = parts.next()?.parse().ok()?;
    let m: i64 = parts.next()?.parse().ok()?;
    let s: f64 = parts.next().map_or(Some(0.0), |s| s.parse().ok())?;
    if parts.next().is_some() {
        return None;
    }
    Some(sign * ((h * 3600 + m * 60) * SECOND + (s * SECOND as f64).round() as i64))
}

impl fmt::Display for Interval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut sep = "";
        for (n, one, many) in [
            (self.months / 12, "year", "years"),
            (self.months % 12, "mon", "mons"),
            (self.days, "day", "days"),
        ] {
            if n != 0 {
                write!(f, "{sep}{n} {}", if n == 1 { one } else { many })?;
                sep = " ";
            }
        }
        if self.us != 0 || sep.is_empty() {
            let us = self.us.unsigned_abs();
            let s = us / SECOND as u64;
            let sign = if self.us < 0 { "-" } else { "" };
            write!(f, "{sep}{sign}{:02}:{:02}:{:02}", s / 3600, s / 60 % 60, s % 60)?;
            let frac = format!("{:06}", us % SECOND as u64);
            let frac = frac.trim_end_matches('0');
            if !frac.is_empty() {
                write!(f, ".{frac}")?;
            }
        }
        Ok(())
    }
}

/// a + sign * b, a being a timestamp or another interval.
///
/// # Errors
///
/// 22007 when either is malformed, 22008 when the result is out of range.
pub fn add(a: &str, b: &str, sign: i64) -> Result<String> {
    let b = Interval::parse(b)?.times(sign as f64);
    match timestamp(a) {
        Ok(t) => b
            .after(t)
            .map(ts_text)
            .ok_or_else(|| raise("22008", "timestamp out of range")),
        Err(e) => Interval::read(a).map(|a| a.plus(b).to_string()).ok_or(e),
    }
}

/// date_trunc(field, t).
///
/// # Errors
///
/// 22023 on an unknown field.
pub fn trunc(field: &str, t: NaiveDateTime) -> Result<NaiveDateTime> {
    let field = field.to_ascii_lowercase();
    let day = t.date();
    let first = |y: i32, m: u32| chrono::NaiveDate::from_ymd_opt(y, m, 1).unwrap_or(day);
    let us = i64::from(t.num_seconds_from_midnight()) * SECOND + i64::from(t.nanosecond() / 1000);
    let to = |unit: i64| Duration::microseconds(us - us % unit);
    let (day, time) = match field.trim_end_matches('s') {
        "microsecond" => (day, to(1)),
        "millisecond" => (day, to(1000)),
        "second" => (day, to(SECOND)),
        "minute" => (day, to(60 * SECOND)),
        "hour" => (day, to(3600 * SECOND)),
        "day" => (day, Duration::zero()),
        "week" => (
            day - Duration::days(i64::from(day.weekday().num_days_from_monday())),
            Duration::zero(),
        ),
        "month" => (first(day.year(), day.month()), Duration::zero()),
        "quarter" => (first(day.year(), day.month0() / 3 * 3 + 1), Duration::zero()),
        "year" => (first(day.year(), 1), Duration::zero()),
        "decade" => (first(day.year().div_euclid(10) * 10, 1), Duration::zero()),
        "century" => (first((day.year() - 1).div_euclid(100) * 100 + 1, 1), Duration::zero()),
        _ => {
            return Err(raise(
                "22023",
                format!("unit {field:?} not recognized for type timestamp"),
            ));
        }
    };
    Ok(day.and_hms_opt(0, 0, 0).unwrap_or(t) + time)
}

/// extract(field from v), of a timestamp or an interval.
///
/// # Errors
///
/// 22007 when v is neither, 22023 on an unknown field.
pub fn extract(field: &str, v: &str) -> Result<Value> {
    let field = field.to_ascii_lowercase();
    let unknown = || raise("22023", format!("unit {field:?} not recognized"));
    let n = match timestamp(v) {
        Ok(t) => {
            let secs = f64::from(t.second()) + f64::from(t.nanosecond() / 1000) / 1e6;
            match field.as_str() {
                "epoch" => t.and_utc().timestamp_micros() as f64 / 1e6,
                "century" => f64::from((t.year() - 1).div_euclid(100) + 1),
                "decade" => f64::from(t.year().div_euclid(10)),
                "year" => f64::from(t.year()),
                "isoyear" => f64::from(t.iso_week().year()),
                "quarter" => f64::from(t.month0() / 3 + 1),
                "month" => f64::from(t.month()),
                "week" => f64::from(t.iso_week().week()),
                "day" => f64::from(t.day()),
                "dow" => f64::from(t.weekday().num_days_from_sunday()),
                "isodow" => f64::from(t.weekday().number_from_monday()),
                "doy" => f64::from(t.ordinal()),
                "hour" => f64::from(t.hour()),
                "minute" => f64::from(t.minute()),
                "second" => secs,
                "millisecond" | "milliseconds" => secs * 1e3,
                "microsecond" | "microseconds" => secs * 1e6,
                "timezone" => 0.0,
                _ => return Err(unknown()),
            }
        }
        Err(e) => {
            let iv = Interval::read(v).ok_or(e)?;
            match field.as_str() {
                "epoch" => iv.seconds(),
                "year" => (iv.months / 12) as f64,
                "month" => (iv.months % 12) as f64,
                "day" => iv.days as f64,
                "hour" => (iv.us / (3600 * SECOND)) as f64,
                "minute" => (iv.us / (60 * SECOND) % 60) as f64,
                "second" => (iv.us % (60 * SECOND)) as f64 / 1e6,
                _ => return Err(unknown()),
            }
        }
    };
    Ok(if n.fract() == 0.0 && n.abs() < 9e15 {
        Value::Integer(n as i64)
    } else {
        Value::Real(n)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intervals() {
        for (s, want) in [
            ("1 day", "1 day"),
            ("1 year 2 months 3 days 04:05:06.5", "1 year 2 mons 3 days 04:05:06.5"),
            ("90 minutes", "01:30:00"),
            ("1.5 days", "1 day 12:00:00"),
            ("2 weeks ago", "-14 days"),
            ("0", "00:00:00"),
            ("30days", "30 days"),
        ] {
            assert_eq!(Interval::parse(s).unwrap().to_string(), want, "{s}");
        }
        assert!(Interval::parse("soon").is_err());
        assert!(Interval::parse("").is_err());
    }

    #[test]
    fn arithmetic() {
        assert_eq!(add("2026-01-31 10:00:00", "1 month", 1).unwrap(), "2026-02-28 10:00:00");
        assert_eq!(
            add("2026-01-01 00:00:00.5", "1 hour", -1).unwrap(),
            "2025-12-31 23:00:00.5"
        );
        assert_eq!(add("1 day", "02:00:00", 1).unwrap(), "1 day 02:00:00");
        let t = timestamp("2026-11-18 13:45:59.123456").unwrap();
        for (f, want) in [
            ("hour", "2026-11-18 13:00:00"),
            ("day", "2026-11-18 00:00:00"),
            ("week", "2026-11-16 00:00:00"),
            ("quarter", "2026-10-01 00:00:00"),
            ("milliseconds", "2026-11-18 13:45:59.123"),
        ] {
            assert_eq!(ts_text(trunc(f, t).unwrap()), want, "{f}");
        }
        assert_eq!(extract("dow", "2026-11-18").unwrap(), Value::Integer(3));
        assert_eq!(extract("epoch", "1 day 01:00:00").unwrap(), Value::Integer(90_000));
        assert_eq!(extract("epoch", "1970-01-01 00:00:01.5").unwrap(), Value::Real(1.5));
    }
}
