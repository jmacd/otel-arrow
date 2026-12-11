// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::super::counter_pane::{MAX_LABEL, MAX_SERVICES, MAX_SOURCE_CELLS, metric_records};
use super::super::{InputOrdinal, ReceiptClock};
use super::{CounterContributor, CounterEvidence, JournalError, Sample, inactivity::Receipts};
use otel_arrow_dfe_pdata::{otap::Metrics, views::otap::OtapMetricsView};
use otel_arrow_dfe_pdata_views::views::{
    common::{AnyValueView, AttributeView, InstrumentationScopeView},
    metrics::{
        AggregationTemporality, DataView, MetricView, MetricsView, NumberDataPointView,
        ResourceMetricsView, ScopeMetricsView, SumView, Value,
    },
    resource::ResourceView,
};
use std::collections::BTreeMap;

#[derive(Default)]
struct Series {
    samples: Vec<Sample>,
    receipts: Option<Box<Receipts>>,
}

pub(super) struct Ledger {
    name: String,
    unit: String,
    points: usize,
    remaining_repartition_rows: usize,
    series: BTreeMap<CounterContributor, Series>,
}

fn text(bytes: &[u8]) -> Result<&str, JournalError> {
    if bytes.len() > MAX_LABEL {
        return Err(JournalError::Invalid("counter identity text too long"));
    }
    std::str::from_utf8(bytes).map_err(|_| JournalError::Invalid("counter identity is not UTF-8"))
}

fn string_value(attr: &impl AttributeView) -> Result<String, JournalError> {
    let value = attr
        .value()
        .ok_or(JournalError::Invalid("missing counter attribute value"))?;
    Ok(text(
        value
            .as_string()
            .ok_or(JournalError::Invalid("expected string counter attribute"))?,
    )?
    .to_owned())
}

fn writer(r: impl ResourceView) -> Result<(String, String), JournalError> {
    let mut job = None;
    let mut instance = None;
    for attr in r.attributes() {
        let field = match attr.key() {
            b"service.name" => &mut job,
            b"service.instance.id" => &mut instance,
            _ => continue,
        };
        let v = string_value(&attr)?;
        if v.is_empty() || field.replace(v).is_some() {
            return Err(JournalError::Invalid(
                "empty or duplicate designated counter attribute",
            ));
        }
    }
    job.zip(instance).ok_or(JournalError::Invalid(
        "counter needs service.name and service.instance.id",
    ))
}

fn labels(
    attrs: impl Iterator<Item = impl AttributeView>,
) -> Result<Vec<(String, String)>, JournalError> {
    const MAX_LABELS: usize = 32;
    let mut labels = Vec::new();
    for attr in attrs {
        if labels.len() == MAX_LABELS || attr.key().is_empty() {
            return Err(JournalError::Invalid(
                "empty counter label key or too many labels",
            ));
        }
        labels.push((text(attr.key())?.to_owned(), string_value(&attr)?));
    }
    labels.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    if labels.windows(2).any(|p| p[0].0 == p[1].0) {
        return Err(JournalError::Invalid("duplicate counter label"));
    }
    Ok(labels)
}

impl Ledger {
    pub(super) fn new(name: &str, unit: &str) -> Result<Self, JournalError> {
        if name.is_empty() || name.len() > MAX_LABEL || unit.len() > MAX_LABEL {
            return Err(JournalError::Invalid("invalid cumulative counter selector"));
        }
        Ok(Self {
            name: name.into(),
            unit: unit.into(),
            points: 0,
            remaining_repartition_rows: 64 * MAX_SOURCE_CELLS,
            series: BTreeMap::new(),
        })
    }

    pub(super) fn observe(&mut self, metrics: Metrics) -> Result<(), JournalError> {
        let records = metric_records(metrics)?;
        let view = OtapMetricsView::try_from(&records)?;
        for resource in view.resources() {
            let mut identity = None;
            for scope in resource.scopes() {
                for metric in scope.metrics() {
                    if metric.name() != self.name.as_bytes()
                        || metric.unit() != self.unit.as_bytes()
                    {
                        continue;
                    }
                    let data = metric
                        .data()
                        .ok_or(JournalError::Invalid("missing selected counter data"))?;
                    let Some(sum) = data.as_sum().filter(|sum| {
                        sum.is_monotonic()
                            && sum.aggregation_temporality() == AggregationTemporality::Cumulative
                    }) else {
                        continue;
                    };
                    let instrumentation = scope.scope();
                    if !scope.schema_url().is_empty()
                        || resource.schema_url().is_some_and(|s| !s.is_empty())
                        || instrumentation.as_ref().is_some_and(|s| {
                            s.attributes().next().is_some() || s.dropped_attributes_count() != 0
                        })
                    {
                        return Err(JournalError::Invalid(
                            "unsupported cumulative counter scope or schema",
                        ));
                    }
                    let scope_name = text(
                        instrumentation
                            .as_ref()
                            .and_then(|s| s.name())
                            .unwrap_or_default(),
                    )?;
                    let version = text(
                        instrumentation
                            .as_ref()
                            .and_then(|s| s.version())
                            .unwrap_or_default(),
                    )?;
                    for point in sum.data_points() {
                        if self.points == MAX_SOURCE_CELLS {
                            return Err(JournalError::Invalid(
                                "cumulative observation capacity exceeded",
                            ));
                        }
                        let start = point.start_time_unix_nano();
                        let end = point.time_unix_nano();
                        if end == 0 || end > i64::MAX as u64 || start > end {
                            return Err(JournalError::Invalid(
                                "invalid cumulative counter timestamps",
                            ));
                        }
                        let value = match point.flags().into_inner() {
                            0 => Some(match point.value() {
                                Some(v @ Value::Integer(n)) if n >= 0 => v,
                                Some(v @ Value::Double(n)) if n.is_finite() && n >= 0.0 => v,
                                _ => {
                                    return Err(JournalError::Invalid(
                                        "expected finite nonnegative cumulative reading",
                                    ));
                                }
                            }),
                            1 => None,
                            _ => {
                                return Err(JournalError::Invalid(
                                    "unsupported cumulative counter flags",
                                ));
                            }
                        };
                        if identity.is_none() {
                            identity = Some(writer(resource.resource().ok_or(
                                JournalError::Invalid("missing cumulative counter resource"),
                            )?)?);
                        }
                        let (job, instance) = identity.as_ref().expect("resolved above");
                        let key = CounterContributor {
                            job: job.clone(),
                            instance: instance.clone(),
                            scope: (scope_name.into(), version.into()),
                            labels: labels(point.attributes())?,
                        };
                        if self.series.len() == MAX_SERVICES && !self.series.contains_key(&key) {
                            return Err(JournalError::Invalid(
                                "cumulative contributor capacity exceeded",
                            ));
                        }
                        let series = self.series.entry(key).or_default();
                        let sample = Sample {
                            start: (start != 0).then_some(start),
                            end,
                            value,
                        };
                        series.samples.push(sample);
                        self.points += 1;
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) fn advance_receipts(
        &mut self,
        clock: ReceiptClock,
        ordinal: InputOrdinal,
        cutoff: bool,
    ) -> Result<(), JournalError> {
        for series in self.series.values_mut() {
            series
                .receipts
                .get_or_insert_with(Default::default)
                .advance(
                    clock,
                    ordinal,
                    cutoff,
                    &series.samples,
                    &mut self.remaining_repartition_rows,
                )?;
        }
        Ok(())
    }

    pub(super) fn finish(
        self,
    ) -> Result<BTreeMap<CounterContributor, Vec<CounterEvidence>>, JournalError> {
        self.series
            .into_iter()
            .map(|(k, s)| {
                let gaps_after = s
                    .receipts
                    .iter()
                    .flat_map(|r| &r.history)
                    .filter(|gap| gap.next_valued_receipt.is_some())
                    .map(|gap| gap.last_measurement_unix_nano)
                    .collect();
                let mut evidence = super::resolve(s.samples, &gaps_after)?;
                if let Some(receipts) = s.receipts {
                    evidence.extend(
                        receipts
                            .history
                            .into_iter()
                            .map(CounterEvidence::Inactivity),
                    );
                }
                Ok((k, evidence))
            })
            .collect()
    }
}
