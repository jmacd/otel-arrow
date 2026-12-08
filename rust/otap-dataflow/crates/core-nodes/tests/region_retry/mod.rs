// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Reference fold for one five-minute window of aligned `requests` delta sums.
//! A new revision carries the *difference since the preceding revision*, not
//! the revised total. The two proposed end flags are symbolic, not OTLP bits.

use super::MINUTE;
use std::collections::{BTreeMap, BTreeSet};

#[cfg(feature = "durable-buffer")]
mod wal;

const START: u64 = 300;
const END: u64 = START + 5 * MINUTE;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Reading {
    delta: Option<i64>,
    end_of_revisions: bool,
    end_of_series: bool,
}

#[derive(Clone, Copy)]
struct Report<'a> {
    writer: &'a str,
    service: &'a str,
    end: u64,
    revision: i64,
    reading: Reading,
}

fn point<'a>(writer: &'a str, service: &'a str, end: u64, revision: i64, delta: i64) -> Report<'a> {
    Report {
        writer,
        service,
        end,
        revision,
        reading: Reading {
            delta: Some(delta),
            ..Reading::default()
        },
    }
}

#[derive(Debug, PartialEq, Eq)]
struct ResultAtCut {
    value: Option<i64>,
    // Each gap represents UNCERTAIN | NO_RECORDED_VALUE on that input interval.
    // A numeric aggregate has a recorded value even when there are gaps.
    gaps: BTreeSet<(String, u64)>,
}

#[derive(Default)]
struct Region {
    // In this profile scope, instrument, unit, epoch and one-minute width are fixed.
    // Key by (writer, service) before grouping; within a series use (end, revision).
    series: BTreeMap<(String, String), BTreeMap<(u64, i64), Reading>>,
    sealed: bool,
    late: usize,
}

impl Region {
    fn observe(&mut self, p: Report<'_>) -> Result<(), &'static str> {
        if !(START < p.end && p.end <= END && p.end.is_multiple_of(MINUTE))
            || p.revision < 0
            || p.reading.delta.is_some_and(|n| n < 0)
        {
            return Err("outside the fixture's aligned delta counter profile");
        }
        let series = (p.writer.to_owned(), p.service.to_owned());
        let key = (p.end, p.revision);
        if let Some(history) = self.series.get(&series) {
            if let Some(old) = history.get(&key) {
                return if *old == p.reading {
                    Ok(())
                } else {
                    Err("conflicting point revision")
                };
            }
            for (&(end, revision), old) in history {
                if (old.end_of_series && end < p.end) || (p.reading.end_of_series && p.end < end) {
                    return Err("measurement after series end");
                }
                if end == p.end
                    && ((old.end_of_revisions && revision < p.revision)
                        || (p.reading.end_of_revisions && p.revision < revision))
                {
                    return Err("revision after final revision");
                }
            }
        }
        if self.sealed {
            self.late += 1;
            return Ok(());
        }
        let _ = self
            .series
            .entry(series)
            .or_default()
            .insert(key, p.reading);
        Ok(())
    }

    fn read(&self, service: &str, through: u64) -> ResultAtCut {
        assert!((START..=END).contains(&through) && through.is_multiple_of(MINUTE));
        let mut value: Option<i64> = None;
        let mut gaps = BTreeSet::new();
        for ((writer, group), history) in &self.series {
            if group != service {
                continue;
            }
            let mut active = false;
            for i in 1..=(through - START) / MINUTE {
                let end = START + i * MINUTE;
                let mut reports = history.range((end, i64::MIN)..=(end, i64::MAX)).peekable();
                if reports.peek().is_none() {
                    if active {
                        let _ = gaps.insert((writer.clone(), end));
                    }
                    continue;
                }
                active = true;
                for (_, reading) in reports {
                    if let Some(delta) = reading.delta {
                        value = Some(
                            value
                                .unwrap_or(0)
                                .checked_add(delta)
                                .expect("fixture sum overflow"),
                        );
                    }
                    if reading.end_of_series {
                        active = false;
                    }
                }
            }
        }
        ResultAtCut { value, gaps }
    }
}

/// Scenario: East arrives first, then west's earlier interval, a lost-ACK retry, and a later correction for that same point.
/// Guarantees: Only distinct contributions count (5, 12, 12, 14); stale retries, conflicting copies and a post-cutoff change cannot rewrite the recorded result.
#[test]
fn ordinary_point_revisions_do_not_double_count() -> Result<(), &'static str> {
    let mut region = Region::default();
    let west = point("west", "api", START + MINUTE, 17, 7);
    region.observe(point("east", "api", START + 3 * MINUTE, 17, 5))?;
    assert_eq!(region.read("api", END).value, Some(5));
    region.observe(west)?;
    let first = region.read("api", END);
    assert_eq!(first.value, Some(12));
    region.observe(west)?;
    assert_eq!(region.read("api", END), first);
    let correction = point("west", "api", west.end, 93, 2);
    region.observe(correction)?;
    region.observe(west)?;
    assert_eq!(
        region.observe(point("west", "api", west.end, 17, 8)),
        Err("conflicting point revision")
    );
    region.sealed = true;
    region.observe(correction)?;
    region.observe(point("east", "api", END, 94, 1))?;
    assert_eq!(region.late, 1);
    assert_eq!(region.read("api", END).value, Some(14));
    Ok(())
}

/// Scenario: One writer had two active services; its last db point ended the series, while its last api point only ended revisions of that minute.
/// Guarantees: Only api acquires a gap. A late measured zero fills it without changing the prior sum; flags, service and writer all participate in reconciliation.
#[test]
fn silence_applies_to_each_previously_active_series() -> Result<(), &'static str> {
    let mut region = Region::default();
    let end = END - MINUTE;
    let mut api = point("west", "api", end, 8, 7);
    api.reading.end_of_revisions = true;
    region.observe(api)?;
    let mut db = point("west", "db", end, 8, 7);
    db.reading.end_of_series = true;
    region.observe(db)?;
    region.observe(point("east", "api", END, 8, 5))?;
    assert_eq!(
        region.read("api", END),
        ResultAtCut {
            value: Some(12),
            gaps: BTreeSet::from([("west".into(), END)])
        }
    );
    assert_eq!(
        region.read("db", END),
        ResultAtCut {
            value: Some(7),
            gaps: BTreeSet::new()
        }
    );
    assert!(region.observe(point("west", "api", end, 9, 2)).is_err());
    assert!(region.observe(point("west", "db", END, 9, 1)).is_err());
    let mut last_db = point("west", "db", end, 9, 2);
    last_db.reading.end_of_revisions = true;
    last_db.reading.end_of_series = true;
    region.observe(last_db)?;
    assert_eq!(region.read("db", END).value, Some(9));
    region.observe(point("west", "api", END, 12, 0))?;
    assert_eq!(
        region.read("api", END),
        ResultAtCut {
            value: Some(12),
            gaps: BTreeSet::new()
        }
    );
    assert_eq!(region.read("idle", END).value, None);
    region.observe(point("west", "idle", END, 12, 0))?;
    assert_eq!(region.read("idle", END).value, Some(0));
    Ok(())
}

/// Scenario: West and east send identical values and revision numbers; west then ends its epoch without reporting a value.
/// Guarantees: Both writers' sevens survive, only east remains expected, and replaying the no-value marker neither resets the count nor ends east.
#[test]
fn writer_end_without_a_value_preserves_both_contributions() -> Result<(), &'static str> {
    let mut region = Region::default();
    let west = point("west", "api", END - 2 * MINUTE, 17, 7);
    region.observe(west)?;
    region.observe(Report {
        writer: "east",
        ..west
    })?;
    let end = Report {
        end: END - MINUTE,
        reading: Reading {
            delta: None,
            end_of_series: true,
            end_of_revisions: true,
        },
        ..west
    };
    region.observe(end)?;
    region.observe(end)?;
    assert_eq!(
        region.read("api", END),
        ResultAtCut {
            value: Some(14),
            gaps: BTreeSet::from([("east".into(), END - MINUTE), ("east".into(), END)])
        }
    );
    Ok(())
}
