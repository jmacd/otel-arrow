// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use otel_arrow_dfe_pdata::otap::{Metrics, OtapArrowRecords, OtapBatchStore};
use otel_arrow_dfe_pdata::proto::opentelemetry::arrow::v1::ArrowPayloadType;
use otel_arrow_dfe_pdata::views::otap::OtapMetricsView;
use otel_arrow_dfe_pdata_views::views::common::{
    AnyValueView, AttributeView, InstrumentationScopeView,
};
use otel_arrow_dfe_pdata_views::views::metrics::{
    AggregationTemporality, DataView, MetricView, MetricsView, NumberDataPointView,
    ResourceMetricsView, ScopeMetricsView, SumView, Value,
};
use otel_arrow_dfe_pdata_views::views::resource::ResourceView;

use super::JournalError;

const CELL: u64 = 10_000_000_000;
pub(super) const MINUTE: u64 = 6 * CELL;
pub(super) const METRIC: &str = "requests";
pub(super) const GROUP_KEY: &str = "service";
pub(super) const MAX_SERVICES: usize = 256;
pub(super) const MAX_LABEL: usize = 128;
pub(super) const MAX_SOURCE_CELLS: usize = 4096;
const MAX_BATCH_ROWS: usize = 65_536;

/// Fixed service-counter plans. The default consumes StatsD ten-second cells.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CounterRule {
    /// Aggregate StatsD sender cells into a minute.
    #[default]
    RequestsByService,
    /// Aggregate versioned one-minute edge deltas into five minutes.
    RegionalRequestsByService,
}

impl CounterRule {
    pub(super) const fn period(self) -> u64 {
        match self {
            Self::RequestsByService => MINUTE,
            Self::RegionalRequestsByService => super::regional::PERIOD,
        }
    }

    pub(super) fn check_epoch(self, start: u64) -> Result<(), JournalError> {
        if start == 0
            || !start.is_multiple_of(self.period())
            || start > i64::MAX as u64 - self.period()
        {
            return Err(JournalError::Invalid(
                "expected a positive UTC epoch aligned to the counter period in the timestamp range",
            ));
        }
        Ok(())
    }
}

fn label(
    attrs: impl Iterator<Item = impl AttributeView>,
    key: &[u8],
    allow_others: bool,
) -> Result<String, JournalError> {
    let mut label = None;
    for attr in attrs {
        if attr.key() != key {
            if allow_others {
                continue;
            }
            return Err(JournalError::Invalid(
                "fixed counter expects only the service point attribute",
            ));
        }
        let value = attr
            .value()
            .ok_or(JournalError::Invalid("missing label value"))?;
        let bytes = value
            .as_string()
            .ok_or(JournalError::Invalid("expected string label"))?;
        if label.is_some() || bytes.is_empty() || bytes.len() > MAX_LABEL {
            return Err(JournalError::Invalid(
                "duplicate, empty or oversized counter label",
            ));
        }
        label = Some(
            std::str::from_utf8(bytes)
                .map_err(|_| JournalError::Invalid("invalid label text"))?
                .to_owned(),
        );
    }
    label.ok_or(JournalError::Invalid("missing writer or service label"))
}

#[derive(Default)]
pub(super) struct CounterPane {
    seen: BTreeSet<(String, String, u64)>,
    pub(super) totals: BTreeMap<String, i64>,
    pub(super) late_points: u64,
}

impl CounterPane {
    /// Returns true if this bundle must be revisited for a later pane.
    pub(super) fn observe(
        &mut self,
        metrics: Metrics,
        epoch: u64,
        pane_start: u64,
        newly_admitted: bool,
    ) -> Result<bool, JournalError> {
        let mut future = false;
        let mut late = 0u64;
        visit_cells(
            metrics,
            epoch,
            |start| {
                if start >= pane_start + MINUTE {
                    future = true;
                    false
                } else if start < pane_start {
                    late += u64::from(newly_admitted);
                    false
                } else {
                    true
                }
            },
            |writer, service, start, value| self.add(writer, service, start, value),
        )?;
        self.late_points = self
            .late_points
            .checked_add(late)
            .ok_or(JournalError::Invalid("late point count overflow"))?;
        Ok(future)
    }

    fn add(
        &mut self,
        writer: &str,
        service: String,
        start: u64,
        value: i64,
    ) -> Result<(), JournalError> {
        if self.seen.len() == MAX_SOURCE_CELLS
            || self.totals.len() == MAX_SERVICES && !self.totals.contains_key(&service)
        {
            return Err(JournalError::Invalid(
                "fixed counter pane capacity exceeded",
            ));
        }
        if !self
            .seen
            .insert((writer.to_owned(), service.clone(), start))
        {
            return Err(JournalError::Invalid("duplicate sender/service cell"));
        }
        let total = self.totals.entry(service).or_default();
        *total = total
            .checked_add(value)
            .ok_or(JournalError::Invalid("requests sum overflow"))?;
        Ok(())
    }
}

/// Check per-batch invariants, including future cells. The shallow copy
/// allows decoding transport IDs without changing the tables admitted to WAL.
pub(super) fn validate_input(metrics: &Metrics, epoch: u64) -> Result<(), JournalError> {
    super::require_metric_table(metrics)?;
    let mut panes = BTreeMap::<u64, CounterPane>::new();
    let mut remaining = MAX_SOURCE_CELLS;
    visit_cells(
        metrics.clone(),
        epoch,
        |_| true,
        |writer, service, start, value| {
            remaining = remaining.checked_sub(1).ok_or(JournalError::Invalid(
                "too many selected counter cells in one input batch",
            ))?;
            panes
                .entry(start / MINUTE)
                .or_default()
                .add(writer, service, start, value)
        },
    )
}

pub(super) fn metric_records(metrics: Metrics) -> Result<OtapArrowRecords, JournalError> {
    let rows = Metrics::allowed_payload_types()
        .iter()
        .filter_map(|&p| metrics.get(p))
        .fold(0usize, |n, b| n.saturating_add(b.num_rows()));
    if rows > MAX_BATCH_ROWS {
        return Err(JournalError::Invalid(
            "counter bundle exceeds view index limit",
        ));
    }
    if metrics.get(ArrowPayloadType::MultivariateMetrics).is_some() {
        return Err(JournalError::Invalid(
            "fixed counter requires univariate metrics",
        ));
    }
    let mut records: OtapArrowRecords = metrics.into();
    records.decode_transport_optimized_ids()?;
    Ok(records)
}

fn visit_cells(
    metrics: Metrics,
    epoch: u64,
    mut include: impl FnMut(u64) -> bool,
    mut visit: impl FnMut(&str, String, u64, i64) -> Result<(), JournalError>,
) -> Result<(), JournalError> {
    let records = metric_records(metrics)?;
    let view = OtapMetricsView::try_from(&records)?;
    for resource in view.resources() {
        let mut writer = None;
        for scope in resource.scopes() {
            let Some(instrumentation) = scope.scope() else {
                continue;
            };
            if instrumentation.name() != Some(b"statsd".as_slice()) {
                continue;
            }
            for metric in scope.metrics() {
                if metric.name() != METRIC.as_bytes() {
                    continue;
                }
                if metric.unit() != b"1"
                    || instrumentation.version().is_some_and(|s| !s.is_empty())
                    || instrumentation.attributes().next().is_some()
                    || !scope.schema_url().is_empty()
                {
                    return Err(JournalError::Invalid(
                        "unsupported fixed counter descriptor or scope",
                    ));
                }
                let data = metric
                    .data()
                    .ok_or(JournalError::Invalid("missing requests data"))?;
                let sum = data
                    .as_sum()
                    .filter(|s| {
                        s.is_monotonic()
                            && s.aggregation_temporality() == AggregationTemporality::Delta
                    })
                    .ok_or(JournalError::Invalid(
                        "expected monotonic delta requests sum",
                    ))?;
                for point in sum.data_points() {
                    let start = point.start_time_unix_nano();
                    let end = point.time_unix_nano();
                    if !start.is_multiple_of(CELL)
                        || end.checked_sub(start) != Some(CELL)
                        || end > i64::MAX as u64
                        || start < epoch
                    {
                        return Err(JournalError::Invalid(
                            "expected a ten-second UTC cell at or after the epoch",
                        ));
                    }
                    if !include(start) {
                        continue;
                    }
                    let Some(Value::Integer(value)) = point.value() else {
                        return Err(JournalError::Invalid("expected integer count"));
                    };
                    if value < 0 || point.flags().into_inner() != 0 {
                        return Err(JournalError::Invalid("negative or flagged count"));
                    }
                    if writer.is_none() {
                        let r = resource
                            .resource()
                            .ok_or(JournalError::Invalid("missing counter resource"))?;
                        writer = Some(label(r.attributes(), b"network.peer.address", true)?);
                    }
                    let service = label(point.attributes(), GROUP_KEY.as_bytes(), false)?;
                    visit(
                        writer.as_deref().expect("writer resolved"),
                        service,
                        start,
                        value,
                    )?;
                }
            }
        }
    }
    Ok(())
}
