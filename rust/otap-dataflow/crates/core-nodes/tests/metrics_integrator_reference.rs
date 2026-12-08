// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! In-memory oracle for one fixed rule: sum integer `requests` by `service`.
//! Times are UTC seconds; this first slice uses nonoverlapping intervals
//! contained in a minute. It does not approximate straddling intervals.
//! Each seal recomputes from its accepted input, independently of any node.

use std::collections::BTreeMap;

#[path = "region_retry/mod.rs"]
mod region_retry;

const MINUTE: u64 = 60;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Temporality {
    Delta,
    Cumulative,
}

#[derive(Clone, Copy)]
struct Observation<'a> {
    writer: &'a str,
    service: &'a str,
    temporality: Temporality,
    start: Option<u64>,
    end: u64,
    value: i64,
}

/// A reader's (start, end] and value, in fixture seconds.
#[derive(Debug, PartialEq, Eq)]
struct Point(u64, u64, i64);

#[derive(Default)]
struct Totals {
    minute: Option<i64>,
    cumulative: i64,
}

struct Snapshot<'a> {
    epoch_start: u64,
    end: u64,
    services: BTreeMap<&'a str, Totals>,
}

impl Snapshot<'_> {
    fn read(&self, service: &str, temporality: Temporality) -> Option<Point> {
        let totals = self.services.get(service)?;
        let (start, value) = match temporality {
            Temporality::Delta => (self.end - MINUTE, totals.minute?),
            Temporality::Cumulative => (self.epoch_start, totals.cumulative),
        };
        Some(Point(start, self.end, value))
    }
}

struct CounterOracle<'a> {
    epoch_start: u64,
    sealed_through: Option<u64>,
    observations: Vec<Observation<'a>>,
}

impl<'a> CounterOracle<'a> {
    fn new(epoch_start: u64) -> Self {
        assert!(epoch_start.is_multiple_of(MINUTE));
        Self {
            epoch_start,
            sealed_through: None,
            observations: Vec::new(),
        }
    }

    fn observe(&mut self, observation: Observation<'a>) -> Result<(), &'static str> {
        if self
            .sealed_through
            .is_some_and(|end| observation.end <= end)
        {
            return Err("observation at or before the sealed boundary");
        }
        if observation.end < self.epoch_start {
            return Err("observation before the fixture's output epoch");
        }
        if observation.value < 0 || observation.start.is_some_and(|s| s > observation.end) {
            return Err("invalid monotonic counter observation");
        }
        self.observations.push(observation);
        Ok(())
    }

    fn seal(&mut self, end: u64) -> Result<Snapshot<'a>, &'static str> {
        let minute_start = self.sealed_through.unwrap_or(self.epoch_start);
        if end.checked_sub(MINUTE) != Some(minute_start) {
            return Err("seal must advance by one minute");
        }

        let mut streams = BTreeMap::<_, Vec<_>>::new();
        for obs in self.observations.iter().filter(|obs| obs.end <= end) {
            streams
                .entry((obs.writer, obs.service, obs.temporality))
                .or_default()
                .push(obs);
        }
        let mut services = BTreeMap::<_, Totals>::new();
        for ((_, service, temporality), mut stream) in streams {
            stream.sort_unstable_by_key(|obs| obs.end);
            let mut previous: Option<&Observation<'_>> = None;
            let mut input_start = None;
            for obs in stream {
                if previous.is_some_and(|p| p.end == obs.end) {
                    return Err("ambiguous counter observations at the same endpoint");
                }
                let change = match temporality {
                    Temporality::Delta => {
                        let start = obs.start.ok_or("delta needs interval coverage")?;
                        if start == obs.end || previous.is_some_and(|p| p.end > start) {
                            return Err("empty or overlapping delta interval");
                        }
                        Some((start, obs.value))
                    }
                    Temporality::Cumulative => {
                        if obs.start == Some(obs.end) {
                            input_start = Some(obs.end);
                            None
                        } else if let Some(start) = obs.start.filter(|&s| Some(s) != input_start) {
                            if previous.is_some_and(|p| p.end > start) {
                                return Err("overlapping cumulative epochs");
                            }
                            input_start = Some(start);
                            Some((start, obs.value))
                        } else if let Some(p) = previous.filter(|p| p.value <= obs.value) {
                            Some((p.end, obs.value - p.value))
                        } else if obs.start.is_none() {
                            // First unknown start, or a discontinuity with no known zero.
                            input_start = Some(obs.end);
                            None
                        } else {
                            return Err("counter decreased within a known epoch");
                        }
                    }
                };
                previous = Some(obs);
                let Some((start, increment)) = change else {
                    continue;
                };
                if start < self.epoch_start || start / MINUTE != (obs.end - 1) / MINUTE {
                    return Err("fixture contribution crosses a pane boundary");
                }
                let totals = services.entry(service).or_default();
                totals.cumulative = totals
                    .cumulative
                    .checked_add(increment)
                    .ok_or("sum overflow")?;
                if obs.end > minute_start {
                    totals.minute = Some(totals.minute.unwrap_or(0) + increment);
                }
            }
        }
        self.sealed_through = Some(end);
        Ok(Snapshot {
            epoch_start: self.epoch_start,
            end,
            services,
        })
    }
}

/// Scenario: Two writers contribute to two minute panes; an observation for minute two arrives early.
/// Guarantees: Reads are isolated at each seal, with deltas 7 and 2 and cumulative values 7 and 9.
#[test]
fn two_readers_share_sealed_counts() -> Result<(), &'static str> {
    use Temporality::{Cumulative, Delta};
    let mut oracle = CounterOracle::new(60);
    let west = Observation {
        writer: "west",
        service: "api",
        temporality: Delta,
        start: Some(110),
        end: 120,
        value: 3,
    };
    oracle.observe(Observation {
        start: Some(120),
        end: 130,
        value: 2,
        ..west
    })?;
    oracle.observe(west)?;
    oracle.observe(Observation {
        writer: "east",
        value: 4,
        ..west
    })?;
    oracle.observe(Observation {
        service: "db",
        value: 11,
        ..west
    })?;
    let first = oracle.seal(120)?;
    let second = oracle.seal(180)?;
    for _ in 0..2 {
        assert_eq!(second.read("api", Cumulative), Some(Point(60, 180, 9)));
        assert_eq!(first.read("api", Delta), Some(Point(60, 120, 7)));
        assert_eq!(second.read("api", Delta), Some(Point(120, 180, 2)));
        assert_eq!(first.read("api", Cumulative), Some(Point(60, 120, 7)));
    }
    assert_eq!(second.read("db", Delta), None);
    assert_eq!(second.read("db", Cumulative), Some(Point(60, 180, 11)));
    assert!(oracle.observe(west).is_err());
    Ok(())
}

/// Scenario: Interleaved unknown-start counters share a service with an independent delta writer.
/// Guarantees: Each baseline is differenced before projection and a known-zero restart counts in full.
#[test]
fn resolve_contributors_before_grouping() -> Result<(), &'static str> {
    use Temporality::{Cumulative, Delta};
    let mut oracle = CounterOracle::new(60);
    let west = Observation {
        writer: "west",
        service: "api",
        temporality: Cumulative,
        start: None,
        end: 60,
        value: 900,
    };
    let east = Observation {
        writer: "east",
        start: Some(60),
        value: 10,
        ..west
    };
    oracle.observe(Observation {
        end: 120,
        value: 907,
        ..west
    })?;
    oracle.observe(east)?;
    oracle.observe(west)?;
    oracle.observe(Observation {
        end: 120,
        value: 13,
        ..east
    })?;
    oracle.observe(Observation {
        writer: "south",
        temporality: Delta,
        start: Some(110),
        end: 120,
        value: 5,
        ..west
    })?;
    oracle.observe(Observation {
        service: "other",
        ..west
    })?;
    let first = oracle.seal(120)?;
    assert_eq!(first.read("api", Delta), Some(Point(60, 120, 15)));
    assert_eq!(first.read("other", Cumulative), None);

    oracle.observe(Observation {
        start: Some(120),
        end: 140,
        value: 2,
        ..west
    })?;
    let second = oracle.seal(180)?;
    assert_eq!(second.read("api", Delta), Some(Point(120, 180, 2)));
    assert_eq!(second.read("api", Cumulative), Some(Point(60, 180, 17)));
    Ok(())
}
