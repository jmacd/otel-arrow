// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::super::counter_pane::{MAX_LABEL, MAX_SERVICES, MAX_SOURCE_CELLS, metric_records};
use super::super::{InputOrdinal, ReceiptClock};
use super::{
    CounterContributor, CounterEvidence, CounterTimeout, JournalError, Sample,
    carry::{Carry, Continuing, Reading},
    inactivity::Receipts,
};
use otel_arrow_dfe_pdata::{otap::Metrics, views::otap::OtapMetricsView};
use otel_arrow_dfe_pdata_views::views::{
    common::{AnyValueView, AttributeView, InstrumentationScopeView},
    metrics::{
        AggregationTemporality, DataView, MetricView, MetricsView, NumberDataPointView,
        ResourceMetricsView, ScopeMetricsView, SumView, Value,
    },
    resource::ResourceView,
};
use std::collections::{BTreeMap, BTreeSet};

pub(super) const MAX_LABELS: usize = 32;

#[derive(Default)]
struct Series {
    samples: Vec<Sample>,
    receipts: Option<Box<Receipts>>,
}

impl Series {
    fn resolve(self) -> Result<ResolvedSeries, JournalError> {
        Ok(ResolvedSeries {
            epochs: super::partition_from(
                self.samples,
                self.receipts.as_ref().and_then(|r| r.inferred_start),
            )?,
            history: self.receipts.map(|r| r.history).unwrap_or_default(),
        })
    }
}

struct ResolvedSeries {
    epochs: BTreeMap<u64, super::Epoch>,
    history: Vec<CounterTimeout>,
}

impl ResolvedSeries {
    fn visit(
        self,
        mut emit: impl FnMut(CounterEvidence) -> Result<(), JournalError>,
    ) -> Result<(), JournalError> {
        let gaps_after = self
            .history
            .iter()
            .filter(|gap| gap.next_valued_receipt.is_some())
            .map(|gap| gap.last_measurement_unix_nano)
            .collect();
        super::visit_partition(self.epochs, &gaps_after, &mut emit)?;
        for gap in self.history {
            emit(CounterEvidence::Inactivity(gap))?;
        }
        Ok(())
    }
}

pub(super) struct Ledger {
    name: String,
    unit: String,
    points: usize,
    remaining_repartition_rows: usize,
    series: BTreeMap<CounterContributor, Series>,
    closed_through: u64,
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
    pub(super) fn after(&mut self, boundary: u64) {
        self.closed_through = boundary;
    }

    pub(super) fn seed(&mut self, base: &Carry) -> Result<(), JournalError> {
        base.validate()?;
        self.after(base.boundary);
        for writer in &base.writers {
            let mut samples = Vec::with_capacity(2);
            if let Some(anchor) = &writer.anchor {
                samples.push(anchor.sample());
            }
            samples.push(writer.last.sample());
            let receipts = Receipts::from_predecessor(
                &samples,
                writer.receipt,
                InputOrdinal(writer.ordinal),
                writer.inferred_reset,
            );
            self.points += samples.len();
            let _ = self.series.insert(
                writer.key.clone(),
                Series {
                    samples,
                    receipts: Some(Box::new(receipts)),
                },
            );
        }
        Ok(())
    }

    pub(super) fn continuing(self, boundary: u64) -> Result<Vec<Continuing>, JournalError> {
        let mut writers = Vec::new();
        for (key, series) in self.series {
            if series.samples.iter().any(|s| s.end > boundary) {
                return Err(JournalError::Invalid(
                    "future observations still depend on the service prefix",
                ));
            }
            let receipts = series
                .receipts
                .ok_or(JournalError::Invalid("missing service receipt state"))?;
            let Some((receipt, ordinal)) = receipts.active_receipt() else {
                continue;
            };
            let mut epochs = super::partition_from(series.samples, receipts.inferred_start)?;
            let (epoch, group) = epochs
                .pop_last()
                .ok_or(JournalError::Invalid("missing active service epoch"))?;
            let last = *group
                .samples
                .last()
                .ok_or(JournalError::Invalid("empty active service epoch"))?;
            let anchor = if last.start.is_none() && last.end > epoch {
                let s = group
                    .samples
                    .iter()
                    .find(|s| s.value.is_some() && (s.end == epoch || s.start == Some(epoch)))
                    .ok_or(JournalError::Invalid("missing service epoch anchor"))?;
                Some(Reading::of(*s)?)
            } else {
                None
            };
            writers.push(Continuing {
                key,
                receipt,
                ordinal: ordinal.0,
                anchor,
                last: Reading::of(last)?,
                inferred_reset: group.inferred_reset && last.start.is_none(),
            });
        }
        Ok(writers)
    }

    pub(super) fn into_usage(self) -> (usize, BTreeSet<CounterContributor>, u64) {
        let mut max_end = 0;
        let keys = self
            .series
            .into_iter()
            .map(|(key, series)| {
                for sample in series.samples {
                    max_end = max_end.max(sample.end);
                }
                key
            })
            .collect();
        (self.points, keys, max_end)
    }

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
            closed_through: 0,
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
                        if end <= self.closed_through {
                            return Err(JournalError::Invalid(
                                "measurement at or before reclaimed service cutoff",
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
                let mut evidence = Vec::new();
                s.resolve()?.visit(|e| {
                    evidence.push(e);
                    Ok(())
                })?;
                Ok((k, evidence))
            })
            .collect()
    }

    pub(super) fn visit_timeout_history(
        self,
        mut visit: impl FnMut(CounterContributor, Vec<CounterTimeout>),
    ) -> Result<(), JournalError> {
        for (key, s) in self.series {
            // A marker-only view still rejects contradictory measurements, without
            // allocating values or interval rows that will never reach the reader.
            super::visit_intervals(s.samples, &BTreeSet::new(), |_| Ok(()))?;
            if let Some(receipts) = s.receipts
                && !receipts.history.is_empty()
            {
                visit(key, receipts.history);
            }
        }
        Ok(())
    }

    pub(super) fn group_by_service(
        self,
        opening_cut: InputOrdinal,
        closing_cut: InputOrdinal,
        start_unix_nano: u64,
        end_unix_nano: u64,
    ) -> Result<super::ServiceCounterWindow, JournalError> {
        let mut window = super::ServiceCounterWindow {
            name: self.name,
            unit: self.unit,
            opening_cut,
            closing_cut,
            start_unix_nano,
            end_unix_nano,
            services: BTreeMap::new(),
        };
        for (key, series) in self.series {
            let resolved = series.resolve()?;
            let mut writer = super::service::WriterWindow::new(
                start_unix_nano,
                end_unix_nano,
                &resolved.epochs,
                &resolved.history,
            );
            resolved.visit(|e| writer.observe(e))?;
            window.merge(key.job, writer.finish())?;
        }
        Ok(window)
    }
}
