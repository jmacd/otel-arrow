// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Five aligned edge minutes. A revision on this delta feed is an increment,
//! not a replacement total. No remote commit or writer roster is required.

use super::counter_pane::{
    GROUP_KEY, MAX_LABEL, MAX_SERVICES, MAX_SOURCE_CELLS, METRIC, MINUTE, metric_records,
};
use super::{CounterCheckpoint, JournalError};
use otel_arrow_dfe_pdata::{otap::Metrics, views::otap::OtapMetricsView};
use otel_arrow_dfe_pdata_views::views::{
    common::{AnyValueView, AttributeView, InstrumentationScopeView},
    metrics::{
        AggregationTemporality, DataView, MetricView, MetricsView, NumberDataPointView,
        ResourceMetricsView, ScopeMetricsView, SumView, Value,
    },
    resource::ResourceView,
};
use std::{collections::BTreeMap, sync::Arc};

mod admission;
mod store;
pub(super) use admission::Admission;
pub(super) const PERIOD: u64 = 5 * MINUTE;
const SLOTS: u8 = 5;
const MAX_SERIES: usize = MAX_SERVICES;
type Key = (String, String); // (spatial, service)

#[derive(Debug, PartialEq, Eq)]
struct Series {
    first: u8,
    changes: BTreeMap<(u8, i64), Option<i64>>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct RegionalState {
    series: BTreeMap<Key, Series>,
    revisions: usize,
}

impl RegionalState {
    pub fn next(previous: Option<&Self>) -> Self {
        Self {
            series: previous
                .into_iter()
                .flat_map(|p| p.series.keys())
                .map(|k| {
                    (
                        k.clone(),
                        Series {
                            first: 0,
                            changes: BTreeMap::new(),
                        },
                    )
                })
                .collect(),
            revisions: 0,
        }
    }

    fn add(
        &mut self,
        key: Key,
        slot: u8,
        rev: i64,
        delta: Option<i64>,
    ) -> Result<(), JournalError> {
        if self.series.len() == MAX_SERIES && !self.series.contains_key(&key) {
            return Err(JournalError::Invalid(
                "regional writer/service capacity exceeded",
            ));
        }
        let s = self.series.entry(key).or_insert_with(|| Series {
            first: slot,
            changes: BTreeMap::new(),
        });
        if let Some(old) = s.changes.get(&(slot, rev)) {
            return if *old == delta {
                Ok(())
            } else {
                Err(JournalError::Invalid("conflicting regional point revision"))
            };
        }
        if self.revisions == MAX_SOURCE_CELLS {
            return Err(JournalError::Invalid(
                "regional point revision capacity exceeded",
            ));
        }
        s.first = s.first.min(slot);
        let _ = s.changes.insert((slot, rev), delta);
        self.revisions += 1;
        Ok(())
    }

    pub fn totals(&self) -> Result<BTreeMap<String, i64>, JournalError> {
        let mut totals = BTreeMap::<String, i64>::new();
        for ((_, service), series) in &self.series {
            let mut observed = series.changes.values().flatten().peekable();
            if observed.peek().is_some() {
                let total = totals.entry(service.clone()).or_default();
                *total = observed
                    .try_fold(*total, |n, d| n.checked_add(*d))
                    .ok_or(JournalError::Invalid("regional requests sum overflow"))?;
            }
        }

        Ok(totals)
    }

    fn lookup(&self, key: &Key, slot: u8, rev: i64) -> Option<Option<i64>> {
        self.series.get(key)?.changes.get(&(slot, rev)).copied()
    }

    pub fn gap_masks(&self) -> impl Iterator<Item = (&str, &str, u8)> {
        self.series.iter().filter_map(|((writer, service), s)| {
            let mask = (s.first..SLOTS)
                .filter(|&i| s.changes.range((i, 0)..=(i, i64::MAX)).next().is_none())
                .fold(0, |mask, i| mask | (1 << i));
            (mask != 0).then_some((writer.as_str(), service.as_str(), mask))
        })
    }

    pub fn check_carry(&self, previous: Option<&Self>) -> Result<(), JournalError> {
        if previous.is_some_and(|p| p.series.keys().any(|k| !self.series.contains_key(k)))
            || self.series.iter().any(|(key, s)| {
                if previous.is_some_and(|p| p.series.contains_key(key)) {
                    s.first != 0
                } else {
                    s.changes.keys().next().map(|k| k.0) != Some(s.first)
                }
            })
        {
            return Err(JournalError::Invalid(
                "discontinuous regional series coverage",
            ));
        }
        Ok(())
    }

    pub fn observe(
        &mut self,
        metrics: Metrics,
        epoch: u64,
        start: u64,
        new_input: bool,
        history: &[Arc<CounterCheckpoint>],
        late: &mut u64,
    ) -> Result<bool, JournalError> {
        let mut future = false;
        visit(metrics, epoch, |key, t, rev, delta| {
            if t >= start + PERIOD {
                future = true;
            } else if t >= start {
                self.add(key, ((t - start) / MINUTE) as u8, rev, delta)?;
            } else if new_input {
                let old = retained(history, &key, t, rev);
                match old {
                    Some(value) if value == delta => (),
                    Some(_) => {
                        return Err(JournalError::Invalid("conflicting regional point revision"));
                    }
                    None => {
                        *late = late
                            .checked_add(1)
                            .ok_or(JournalError::Invalid("late point count overflow"))?
                    }
                }
            }
            Ok(())
        })?;
        Ok(future)
    }
}

pub(super) fn gaps<'a>(
    start: u64,
    masks: impl Iterator<Item = (&'a str, &'a str, u8)>,
) -> impl Iterator<Item = (&'a str, &'a str, u64)> {
    masks.flat_map(move |(writer, service, mask)| {
        (0..SLOTS)
            .filter(move |i| mask & (1 << i) != 0)
            .map(move |i| (writer, service, start + (1 + u64::from(i)) * MINUTE))
    })
}

fn retained(
    history: &[Arc<CounterCheckpoint>],
    key: &Key,
    start: u64,
    rev: i64,
) -> Option<Option<i64>> {
    history
        .iter()
        .find(|h| (h.boundary - PERIOD..h.boundary).contains(&start))?
        .regional
        .as_ref()?
        .lookup(key, ((start % PERIOD) / MINUTE) as u8, rev)
}

fn text(bytes: &[u8], limit: usize) -> Result<String, JournalError> {
    if bytes.is_empty() || bytes.len() > limit {
        return Err(JournalError::Invalid("empty or oversized regional label"));
    }
    Ok(std::str::from_utf8(bytes)
        .map_err(|_| JournalError::Invalid("invalid regional label text"))?
        .to_owned())
}

fn visit(
    metrics: Metrics,
    epoch: u64,
    mut visit: impl FnMut(Key, u64, i64, Option<i64>) -> Result<(), JournalError>,
) -> Result<(), JournalError> {
    let records = metric_records(metrics)?;
    let view = OtapMetricsView::try_from(&records)?;
    let mut remaining = MAX_SOURCE_CELLS;
    for resource in view.resources() {
        for scope in resource.scopes() {
            let Some(instrumentation) = scope.scope() else {
                continue;
            };
            if instrumentation.name() != Some(b"metrics_integrator".as_slice()) {
                continue;
            }
            for metric in scope.metrics() {
                if metric.name() != METRIC.as_bytes() {
                    continue;
                }
                if metric.unit() != b"1"
                    || !scope.schema_url().is_empty()
                    || resource.schema_url().is_some_and(|s| !s.is_empty())
                    || resource.resource().is_some_and(|r| {
                        r.attributes().next().is_some() || r.dropped_attributes_count() != 0
                    })
                    || instrumentation.version().is_some_and(|s| !s.is_empty())
                    || instrumentation.attributes().next().is_some()
                    || instrumentation.dropped_attributes_count() != 0
                {
                    return Err(JournalError::Invalid(
                        "unsupported regional requests descriptor or identity",
                    ));
                }
                let data = metric
                    .data()
                    .ok_or(JournalError::Invalid("missing regional requests data"))?;
                let sum = data
                    .as_sum()
                    .filter(|s| {
                        s.is_monotonic()
                            && s.aggregation_temporality() == AggregationTemporality::Delta
                    })
                    .ok_or(JournalError::Invalid(
                        "regional requests require a monotonic delta sum",
                    ))?;
                for p in sum.data_points() {
                    remaining = remaining.checked_sub(1).ok_or(JournalError::Invalid(
                        "too many regional points in one input batch",
                    ))?;
                    let start = p.start_time_unix_nano();
                    let end = p.time_unix_nano();
                    if start < epoch
                        || !start.is_multiple_of(MINUTE)
                        || end.checked_sub(start) != Some(MINUTE)
                        || end > i64::MAX as u64
                    {
                        return Err(JournalError::Invalid(
                            "expected a one-minute UTC edge point at or after the epoch",
                        ));
                    }
                    let delta = match p.flags().into_inner() {
                        0 => match p.value() {
                            Some(Value::Integer(n)) if n >= 0 => Some(n),
                            _ => {
                                return Err(JournalError::Invalid(
                                    "expected nonnegative integer edge delta",
                                ));
                            }
                        },
                        1 => None,
                        _ => return Err(JournalError::Invalid("unsupported edge point flags")),
                    };
                    let (mut writer, mut service, mut revision) = (None, None, None);
                    for attr in p.attributes() {
                        let value = attr
                            .value()
                            .ok_or(JournalError::Invalid("missing edge attribute value"))?;
                        match attr.key() {
                            b"__spatial" if writer.is_none() => {
                                let id = text(
                                    value.as_string().ok_or(JournalError::Invalid(
                                        "expected string __spatial",
                                    ))?,
                                    64,
                                )?;
                                super::checkpoint::check_spatial_id(&id)?;
                                writer = Some(id);
                            }
                            b"__temporal" if revision.is_none() => {
                                revision = Some(value.as_int64().filter(|r| *r >= 0).ok_or(
                                    JournalError::Invalid("expected nonnegative int64 __temporal"),
                                )?)
                            }
                            key if key == GROUP_KEY.as_bytes() && service.is_none() => {
                                service = Some(text(
                                    value
                                        .as_string()
                                        .ok_or(JournalError::Invalid("expected string service"))?,
                                    MAX_LABEL,
                                )?)
                            }
                            _ => {
                                return Err(JournalError::Invalid(
                                    "unexpected or repeated regional point dimension",
                                ));
                            }
                        }
                    }
                    visit(
                        (
                            writer.ok_or(JournalError::Invalid("missing __spatial"))?,
                            service.ok_or(JournalError::Invalid("missing service"))?,
                        ),
                        start,
                        revision.ok_or(JournalError::Invalid("missing __temporal"))?,
                        delta,
                    )?;
                }
            }
        }
    }
    Ok(())
}
