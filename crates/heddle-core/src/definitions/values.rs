//! Durations, sizes and schedules as written in workflow files.

use std::str::FromStr;
use std::time::Duration;

use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Tz;
use serde_json::Value;

use super::model::Schedule;

/// Parse `10s`, `5m`, `2h`, `1d`, or a plain integer of seconds.
pub fn parse_duration(value: &Value) -> Result<Duration, String> {
    match value {
        Value::Number(n) => n
            .as_u64()
            .map(Duration::from_secs)
            .ok_or_else(|| format!("`{n}` is not a whole number of seconds")),
        Value::String(s) => parse_duration_str(s),
        other => Err(format!(
            "`{other}` is not a duration; write 10s, 5m, 2h, 1d or a number of seconds"
        )),
    }
}

fn parse_duration_str(s: &str) -> Result<Duration, String> {
    let t = s.trim();
    let bad = || format!("`{s}` is not a duration; write 10s, 5m, 2h, 1d or a number of seconds");
    if let Ok(secs) = t.parse::<u64>() {
        return Ok(Duration::from_secs(secs));
    }
    let split = t.find(|c: char| !c.is_ascii_digit()).ok_or_else(bad)?;
    let (num, unit) = t.split_at(split);
    let n: u64 = num.parse().map_err(|_| bad())?;
    let mult = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86_400,
        _ => return Err(bad()),
    };
    n.checked_mul(mult).map(Duration::from_secs).ok_or_else(bad)
}

/// Format a duration the way files write it: the largest exact unit.
pub fn format_duration(d: Duration) -> String {
    let s = d.as_secs();
    match s {
        0 => "0s".into(),
        s if s % 86_400 == 0 => format!("{}d", s / 86_400),
        s if s % 3600 == 0 => format!("{}h", s / 3600),
        s if s % 60 == 0 => format!("{}m", s / 60),
        s => format!("{s}s"),
    }
}

/// Parse a size: `512`, `1KiB`, `4MiB`, `1GiB`.
pub fn parse_size(s: &str) -> Result<u64, String> {
    let t = s.trim();
    let bad = || format!("`{s}` is not a size; write a number of bytes or 64KiB, 4MiB, 1GiB");
    let split = t.find(|c: char| !c.is_ascii_digit()).unwrap_or(t.len());
    let (num, unit) = t.split_at(split);
    let n: u64 = num.parse().map_err(|_| bad())?;
    let mult = match unit {
        "" | "B" => 1,
        "KiB" => 1 << 10,
        "MiB" => 1 << 20,
        "GiB" => 1 << 30,
        _ => return Err(bad()),
    };
    n.checked_mul(mult).ok_or_else(bad)
}

/// Parse a `schedule` value in timezone `tz`, relative to `now`.
///
/// Returns the schedule and, for a one-shot in the past, a warning.
pub fn parse_schedule(
    value: &Value,
    tz: Tz,
    now: DateTime<Utc>,
) -> Result<(Schedule, Option<String>), String> {
    match value {
        Value::String(s) if s.trim() == "manual" => Ok((Schedule::Manual, None)),
        Value::String(s) => {
            let expr = s.trim();
            if expr.split_whitespace().count() != 7 {
                return Err(format!(
                    "cron `{expr}` must have 7 fields: sec min hour day-of-month month day-of-week year"
                ));
            }
            let schedule = cron::Schedule::from_str(expr)
                .map_err(|e| format!("cron `{expr}` does not parse: {e}"))?;
            if schedule.after(&now.with_timezone(&tz)).next().is_none() {
                return Err(format!("cron `{expr}` has no upcoming slot"));
            }
            Ok((Schedule::Cron(expr.to_string()), None))
        }
        Value::Object(map) if map.len() == 1 => {
            let (key, v) = map.iter().next().expect("one entry");
            match key.as_str() {
                "every" => parse_every(v).map(|d| (Schedule::Every(d), None)),
                "daily_at" => parse_daily_at(v).map(|(hour, minute)| {
                    (Schedule::DailyAt { hour, minute }, None)
                }),
                "hourly_at" => match v.as_u64() {
                    Some(m) if m < 60 => Ok((Schedule::HourlyAt { minute: m as u32 }, None)),
                    _ => Err(format!("hourly_at `{v}` must be a minute from 0 to 59")),
                },
                "once" => parse_once(v, tz).map(|at| {
                    let warning = (at <= now).then(|| {
                        format!("once `{}` is in the past, so the workflow never runs on its own", at.to_rfc3339())
                    });
                    (Schedule::Once(at), warning)
                }),
                other => Err(format!(
                    "unknown schedule form `{other}`; expected every, daily_at, hourly_at or once"
                )),
            }
        }
        other => Err(format!(
            "`{other}` is not a schedule; write a 7-field cron string, manual, or one of \
             {{every: ..}}, {{daily_at: \"HH:MM\"}}, {{hourly_at: M}}, {{once: \"YYYY-MM-DDTHH:MM:SS\"}}"
        )),
    }
}

/// An interval must divide its unit evenly, because it becomes a `*/n` cron
/// field, which restarts at every unit boundary.
fn parse_every(v: &Value) -> Result<Duration, String> {
    let d = parse_duration(v)?;
    let s = d.as_secs();
    let ok = match s {
        0 => false,
        1..=59 => 60 % s == 0,
        60..=3599 => s % 60 == 0 && 60 % (s / 60) == 0,
        3600..=86_399 => s % 3600 == 0 && 24 % (s / 3600) == 0,
        86_400 => true,
        _ => false,
    };
    if ok {
        Ok(d)
    } else {
        Err(format!(
            "every `{}` must divide its unit evenly (for example 15s, 10m, 6h, 1d); \
             otherwise the generated cron would not mean what it says",
            format_duration(d)
        ))
    }
}

fn parse_daily_at(v: &Value) -> Result<(u32, u32), String> {
    let s = v
        .as_str()
        .ok_or_else(|| format!("daily_at `{v}` must be a string \"HH:MM\""))?;
    let (h, m) = s
        .split_once(':')
        .ok_or_else(|| format!("daily_at `{s}` must be \"HH:MM\""))?;
    match (h.parse::<u32>(), m.parse::<u32>()) {
        (Ok(h), Ok(m)) if h < 24 && m < 60 && m.to_string().len() <= 2 => Ok((h, m)),
        _ => Err(format!(
            "daily_at `{s}` must be \"HH:MM\" with HH 00-23 and MM 00-59"
        )),
    }
}

fn parse_once(v: &Value, tz: Tz) -> Result<DateTime<Utc>, String> {
    let s = v
        .as_str()
        .ok_or_else(|| format!("once `{v}` must be a date-time string"))?;
    if let Ok(at) = DateTime::parse_from_rfc3339(s) {
        return Ok(at.with_timezone(&Utc));
    }
    let naive = NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S")
        .or_else(|_| NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S"))
        .map_err(|_| {
            format!("once `{s}` must be YYYY-MM-DDTHH:MM:SS (workflow timezone) or RFC 3339")
        })?;
    tz.from_local_datetime(&naive)
        .single()
        .map(|t| t.with_timezone(&Utc))
        .ok_or_else(|| format!("once `{s}` does not exist or is ambiguous in {}", tz.name()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 3, 12, 0, 0).unwrap()
    }

    #[test]
    fn durations() {
        for (v, secs) in [
            (json!("10s"), 10),
            (json!("5m"), 300),
            (json!("2h"), 7200),
            (json!("1d"), 86_400),
            (json!(42), 42),
            (json!("42"), 42),
        ] {
            assert_eq!(
                parse_duration(&v).unwrap(),
                Duration::from_secs(secs),
                "{v}"
            );
        }
        for v in [
            json!("5 minutes"),
            json!("1w"),
            json!(-1),
            json!(1.5),
            json!("m"),
        ] {
            assert!(parse_duration(&v).is_err(), "{v}");
        }
        assert_eq!(format_duration(Duration::from_secs(5400)), "90m");
    }

    #[test]
    fn sizes() {
        assert_eq!(parse_size("64KiB").unwrap(), 65_536);
        assert_eq!(parse_size("1MiB").unwrap(), 1 << 20);
        assert_eq!(parse_size("512").unwrap(), 512);
        assert!(parse_size("1MB").is_err());
    }

    #[test]
    fn schedule_forms() {
        let tz = chrono_tz::Europe::Athens;
        let cases = [
            (
                json!("0 30 2 * * * *"),
                Schedule::Cron("0 30 2 * * * *".into()),
            ),
            (json!("manual"), Schedule::Manual),
            (
                json!({"every": "10m"}),
                Schedule::Every(Duration::from_secs(600)),
            ),
            (
                json!({"daily_at": "02:30"}),
                Schedule::DailyAt {
                    hour: 2,
                    minute: 30,
                },
            ),
            (json!({"hourly_at": 15}), Schedule::HourlyAt { minute: 15 }),
        ];
        for (v, expected) in cases {
            assert_eq!(parse_schedule(&v, tz, now()).unwrap().0, expected, "{v}");
        }
    }

    #[test]
    fn once_is_read_in_the_workflow_timezone() {
        let tz = chrono_tz::Europe::Athens;
        let (s, warning) =
            parse_schedule(&json!({"once": "2026-12-24T09:00:00"}), tz, now()).unwrap();
        assert_eq!(
            s,
            Schedule::Once(Utc.with_ymd_and_hms(2026, 12, 24, 7, 0, 0).unwrap())
        );
        assert!(warning.is_none());
        let (_, warning) =
            parse_schedule(&json!({"once": "2020-01-01T00:00:00Z"}), tz, now()).unwrap();
        assert!(warning.unwrap().contains("in the past"));
    }

    #[test]
    fn bad_schedules() {
        let tz = chrono_tz::UTC;
        for v in [
            json!("* * * * *"),
            json!("not a cron at all ok x"),
            json!("0 0 0 1 1 * 2020"),
            json!({"every": "7h"}),
            json!({"every": "45s"}),
            json!({"every": "2d"}),
            json!({"daily_at": "25:00"}),
            json!({"hourly_at": 60}),
            json!({"weekly": 1}),
            json!({"every": "1m", "daily_at": "01:00"}),
            json!(5),
        ] {
            assert!(parse_schedule(&v, tz, now()).is_err(), "{v}");
        }
    }
}
