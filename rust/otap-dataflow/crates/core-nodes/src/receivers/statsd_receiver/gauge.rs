// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{MAX_SERIES, Named, Rejection, StatsdIngress, parse};
use std::borrow::Cow;
use std::{collections::BTreeMap, net::IpAddr};

/// Exact wire names explicitly mapped to OTLP gauges and their units.
/// An empty mapping leaves the receiver in its counter-only profile.
#[derive(Default, serde::Deserialize)]
#[serde(try_from = "BTreeMap<String, String>")]
pub struct GaugeUnits(pub(super) BTreeMap<String, String>);

impl TryFrom<BTreeMap<String, String>> for GaugeUnits {
    type Error = &'static str;

    fn try_from(units: BTreeMap<String, String>) -> Result<Self, Self::Error> {
        if units.len() > MAX_SERIES {
            return Err("gauge_units exceeds 1024 metric names");
        }
        for (name, unit) in &units {
            if name.len() > 128 || !parse::valid_name(name) {
                return Err("invalid StatsD name in gauge_units");
            }
            if unit.is_empty() || unit.len() > 63 || !unit.bytes().all(|b| b.is_ascii_graphic()) {
                return Err("gauge_units requires a 1-63 byte printable ASCII unit without spaces");
            }
        }
        Ok(Self(units))
    }
}

#[derive(Clone, Copy)]
pub(super) struct Sample {
    pub(super) value: f64,
    pub(super) time: u64,
}

#[derive(Default)]
pub(super) struct Levels {
    senders: BTreeMap<IpAddr, Named<Sample>>,
    count: usize,
}

impl StatsdIngress {
    pub(super) fn observe_gauge(
        &mut self,
        peer: IpAddr,
        name: &str,
        tags: Cow<'_, str>,
        values: &str,
        received: u64,
        end: u64,
    ) -> Result<(), Rejection> {
        let old = self
            .levels
            .senders
            .get_mut(&peer)
            .and_then(|m| m.get_mut(name))
            .and_then(|t| t.get_mut(tags.as_ref()));
        // Receipt order wins within a cell, even on a wall-clock step. Do not
        // carry a later cell's level backwards into an older open cell.
        if old.as_ref().is_some_and(|p| end < p.time) {
            return Err(Rejection::Invalid);
        }
        let value = apply(values, old.as_ref().map(|p| p.value))?;
        if old.is_none() && self.levels.count == MAX_SERIES {
            return Err(Rejection::Limit);
        }
        let sample = Sample {
            value,
            time: received,
        };
        // The old cell owns its observation even if this series changes in another open cell.
        self.cells.entry(end).or_default().put(
            peer,
            name,
            Cow::Borrowed(&tags),
            |s| &mut s.gauges,
            |_| Ok(sample),
        )?;
        if let Some(old) = old {
            *old = sample;
        } else {
            let _ = self
                .levels
                .senders
                .entry(peer)
                .or_default()
                .entry(name.into())
                .or_default()
                .insert(tags.into(), sample);
            self.levels.count += 1;
        }
        Ok(())
    }
}

fn apply(values: &str, mut level: Option<f64>) -> Result<f64, Rejection> {
    let mut observed = false;
    for (i, field) in values.split(':').enumerate() {
        if i == 32 {
            return Err(Rejection::Limit);
        }
        if field.is_empty() {
            continue;
        }
        let n: f64 = field.parse().map_err(|_| Rejection::Invalid)?;
        if !n.is_finite() {
            return Err(Rejection::Invalid);
        }
        let next = if field.starts_with(['+', '-']) {
            level.ok_or(Rejection::UnknownGaugeBase)? + n
        } else {
            n
        };
        if !next.is_finite() {
            return Err(Rejection::Invalid);
        }
        level = Some(next);
        observed = true;
    }
    level.filter(|_| observed).ok_or(Rejection::Invalid)
}
