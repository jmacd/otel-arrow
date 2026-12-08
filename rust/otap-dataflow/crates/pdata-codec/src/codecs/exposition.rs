// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Encode one bounded, already grouped scalar snapshot. No reader state or
//! accumulation belongs in a text encoder.

use crate::{
    CodecError, CodecMetadata, CodecOperation, CodecRegistration, EncodeOutput, EncodePolicy,
    PdataEncoder, PdataEncoding,
};
use bytes::Bytes;
use otel_arrow_dfe_config::SignalType;
use otel_arrow_dfe_pdata::{
    OtapArrowRecords,
    arrow::{
        array::PrimitiveArray,
        datatypes::{ArrowPrimitiveType, UInt16Type, UInt32Type},
    },
    proto::opentelemetry::arrow::v1::ArrowPayloadType,
    schema::consts::ID,
    views::otap::OtapMetricsView,
};
use otel_arrow_dfe_pdata_views::views::{
    common::{AnyValueView, AttributeView},
    metrics::{
        AggregationTemporality, DataView, GaugeView, MetricView, MetricsView, NumberDataPointView,
        ResourceMetricsView, ScopeMetricsView, SumView, Value,
    },
};
use std::{
    collections::HashSet,
    fmt::{self, Write},
};

/// Prometheus text exposition version 0.0.4.
pub const PROMETHEUS_TEXT_ENCODING: PdataEncoding = PdataEncoding::new("prometheus-text-0.0.4");
/// OpenMetrics text exposition version 1.0.0.
pub const OPENMETRICS_TEXT_ENCODING: PdataEncoding = PdataEncoding::new("openmetrics-text-1.0.0");
const MAX_BYTES: usize = 1 << 20;
const MAX_ROWS: usize = 8192;
const MAX_LABELS: usize = 32;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Format {
    Prometheus,
    OpenMetrics,
}

impl Format {
    const fn encoding(self) -> PdataEncoding {
        match self {
            Self::Prometheus => PROMETHEUS_TEXT_ENCODING,
            Self::OpenMetrics => OPENMETRICS_TEXT_ENCODING,
        }
    }
}

static PROM_META: CodecMetadata =
    CodecMetadata::new(PROMETHEUS_TEXT_ENCODING, &[SignalType::Metrics])
        .with_format_version("0.0.4");
static OPEN_META: CodecMetadata =
    CodecMetadata::new(OPENMETRICS_TEXT_ENCODING, &[SignalType::Metrics])
        .with_format_version("1.0.0");

crate::register_pdata_codec!(
    PROM_ENCODER,
    CodecRegistration::new(&PROM_META)
        .with_implementation("otel.prometheus_text")
        .with_default_for_encoding()
        .with_encoder(|p| Ok(Box::new(Encoder::new(Format::Prometheus, p))))
);
crate::register_pdata_codec!(
    OPEN_ENCODER,
    CodecRegistration::new(&OPEN_META)
        .with_implementation("otel.openmetrics_text")
        .with_default_for_encoding()
        .with_encoder(|p| Ok(Box::new(Encoder::new(Format::OpenMetrics, p))))
);

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("{0}")]
    Invalid(&'static str),
    #[error(transparent)]
    Pdata(#[from] otel_arrow_dfe_pdata::error::Error),
    #[error(transparent)]
    Utf8(#[from] std::str::Utf8Error),
    #[error(transparent)]
    Full(#[from] fmt::Error),
}
use Error::Invalid;
type Result<T> = std::result::Result<T, Error>;

struct Encoder {
    format: Format,
    limit: usize,
}

impl Encoder {
    fn new(format: Format, policy: EncodePolicy) -> Self {
        Self {
            format,
            limit: policy
                .max_encoded_size
                .map_or(MAX_BYTES, |n| n.get().min(MAX_BYTES)),
        }
    }

    fn body(&self, records: &mut OtapArrowRecords) -> std::result::Result<Bytes, CodecError> {
        let mut out = Body {
            text: String::new(),
            limit: self.limit,
            attempted: 0,
        };
        match render(self.format, records, &mut out) {
            Ok(()) => Ok(Bytes::from(out.text)),
            Err(Error::Full(_)) => Err(CodecError::EncodedSizeLimitExceeded {
                encoding: self.format.encoding(),
                limit: self.limit,
                actual: out.attempted,
            }),
            Err(e) => Err(CodecError::operation(
                &self.format.encoding(),
                CodecOperation::Encode,
                e,
            )),
        }
    }
}

impl PdataEncoder for Encoder {
    fn encode(&mut self, mut records: OtapArrowRecords) -> std::result::Result<Bytes, CodecError> {
        self.body(&mut records)
    }
    fn prepare_encode<'a>(
        &'a mut self,
        records: &mut OtapArrowRecords,
    ) -> std::result::Result<EncodeOutput<'a>, CodecError> {
        self.body(records).map(EncodeOutput::bytes)
    }
}

struct Body {
    text: String,
    limit: usize,
    attempted: usize,
}
impl Write for Body {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.attempted = self.text.len().saturating_add(s.len());
        if self.attempted > self.limit {
            return Err(fmt::Error);
        }
        self.text.push_str(s);
        Ok(())
    }
}

fn text(bytes: &[u8], max: usize) -> Result<&str> {
    if bytes.len() > max {
        return Err(Invalid("text field exceeds snapshot limit"));
    }
    let s = std::str::from_utf8(bytes)?;
    if bytes
        .iter()
        .any(|&b| b.is_ascii_control() && !matches!(b, b'\n' | b'\t'))
    {
        return Err(Invalid("unsupported control character in text field"));
    }
    Ok(s)
}

fn escaped(out: &mut impl Write, value: &str, quoted: bool) -> fmt::Result {
    let mut start = 0;
    for (i, b) in value.bytes().enumerate() {
        let escape = match b {
            b'\\' => "\\\\",
            b'\n' => "\\n",
            b'"' if quoted => "\\\"",
            _ => continue,
        };
        out.write_str(&value[start..i])?;
        out.write_str(escape)?;
        start = i + 1;
    }
    out.write_str(&value[start..])
}

fn identifier(s: &str) -> bool {
    !s.is_empty()
        && !s.as_bytes()[0].is_ascii_digit()
        && !s.starts_with("__")
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn take_row(left: &mut usize) -> Result<()> {
    *left = left
        .checked_sub(1)
        .ok_or(Invalid("repeated OTAP row reference"))?;
    Ok(())
}

// A repeated parent can visit one child twice and mask an orphan in the row count.
fn check_parent_ids<T>(records: &OtapArrowRecords, kind: ArrowPayloadType) -> Result<()>
where
    T: ArrowPrimitiveType,
    T::Native: Ord,
{
    let Some(column) = records.get(kind).and_then(|batch| batch.column_by_name(ID)) else {
        return Ok(()); // A point without an ID has no child rows.
    };
    let ids = column
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or(Invalid("invalid parent ID column"))?;
    if !ids.iter().flatten().is_sorted_by(|a, b| a < b) {
        let mut keys: Vec<_> = ids.iter().flatten().collect();
        keys.sort_unstable();
        if keys.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(Invalid("repeated snapshot parent ID"));
        }
    }
    Ok(())
}

fn render(format: Format, records: &mut OtapArrowRecords, out: &mut Body) -> Result<()> {
    if !matches!(records, OtapArrowRecords::Metrics(_)) {
        return Err(Invalid("expected metrics"));
    }
    let (mut metrics, mut points, mut attrs) = (0, 0, 0);
    for &kind in records.allowed_payload_types() {
        let n = records.get(kind).map_or(0, |batch| batch.num_rows());
        if n == 0 {
            continue;
        }
        match kind {
            ArrowPayloadType::UnivariateMetrics => metrics = n,
            ArrowPayloadType::NumberDataPoints => points = n,
            ArrowPayloadType::NumberDpAttrs => attrs = n,
            _ => {
                return Err(Invalid(
                    "expected projected scalar metrics and point labels only",
                ));
            }
        }
    }
    if metrics.saturating_add(points).saturating_add(attrs) > MAX_ROWS {
        return Err(Invalid("snapshot exceeds view row limit"));
    }
    records.decode_transport_optimized_ids()?;
    if metrics > 1 && points != 0 {
        check_parent_ids::<UInt16Type>(records, ArrowPayloadType::UnivariateMetrics)?;
    }
    if points > 1 && attrs != 0 {
        check_parent_ids::<UInt32Type>(records, ArrowPayloadType::NumberDataPoints)?;
    }
    let view = OtapMetricsView::try_from(&*records)?;
    let mut resources = view.resources();
    let mut names = HashSet::new();
    if let Some(resource) = resources.next() {
        if resources.next().is_some() {
            return Err(Invalid("expected one projected resource"));
        }
        let mut scopes = resource.scopes();
        if let Some(scope) = scopes.next() {
            if scopes.next().is_some() {
                return Err(Invalid("expected one projected scope"));
            }
            for metric in scope.metrics() {
                take_row(&mut metrics)?;
                render_metric(format, metric, &mut names, out, &mut points, &mut attrs)?;
            }
        }
    }
    if (metrics, points, attrs) != (0, 0, 0) {
        return Err(Invalid("unreferenced snapshot rows"));
    }
    if format == Format::OpenMetrics {
        out.write_str("# EOF\n")?;
    }
    Ok(())
}

fn render_metric(
    format: Format,
    metric: impl MetricView,
    names: &mut HashSet<String>,
    out: &mut Body,
    points: &mut usize,
    attrs: &mut usize,
) -> Result<()> {
    if !matches!(metric.unit(), b"" | b"1") {
        return Err(Invalid("only dimensionless scalar snapshots are supported"));
    }
    let data = metric.data().ok_or(Invalid("missing metric data"))?;
    let sum = data.as_sum();
    let gauge = data.as_gauge();
    if sum
        .as_ref()
        .is_some_and(|s| s.aggregation_temporality() != AggregationTemporality::Cumulative)
    {
        return Err(Invalid("a scrape requires a cumulative sum"));
    }
    let counter = sum.as_ref().is_some_and(|s| s.is_monotonic());
    let name = text(metric.name(), 256)?.replace(['.', '-'], "_");
    let family = if counter {
        name.strip_suffix("_total").unwrap_or(&name)
    } else {
        &name
    };
    if !identifier(family) || !names.insert(family.to_owned()) {
        return Err(Invalid("invalid or colliding metric family name"));
    }
    let sample = if counter {
        let total = format!("{family}_total");
        if !names.insert(total.clone()) || !names.insert(format!("{family}_created")) {
            return Err(Invalid("colliding counter sample name"));
        }
        total
    } else {
        family.to_owned()
    };
    let meta = if format == Format::OpenMetrics {
        family
    } else {
        &sample
    };
    if !metric.description().is_empty() {
        write!(out, "# HELP {meta} ")?;
        escaped(out, text(metric.description(), 4096)?, false)?;
        out.write_char('\n')?;
    }
    writeln!(
        out,
        "# TYPE {meta} {}",
        if counter { "counter" } else { "gauge" }
    )?;
    let mut family = Family {
        format,
        sample: &sample,
        counter,
        seen: HashSet::new(),
        identity_bytes: 0,
    };
    if let Some(sum) = sum {
        for point in sum.data_points() {
            family.point(point, out, points, attrs)?;
        }
    } else if let Some(gauge) = gauge {
        for point in gauge.data_points() {
            family.point(point, out, points, attrs)?;
        }
    } else {
        return Err(Invalid("unsupported metric kind"));
    }
    Ok(())
}

struct Family<'a> {
    format: Format,
    sample: &'a str,
    counter: bool,
    seen: HashSet<String>,
    identity_bytes: usize,
}

impl Family<'_> {
    fn point(
        &mut self,
        point: impl NumberDataPointView,
        out: &mut Body,
        points: &mut usize,
        attrs: &mut usize,
    ) -> Result<()> {
        take_row(points)?;
        let flags = point.flags();
        let absent = flags.no_recorded_value();
        if flags.into_inner() & !1 != 0 {
            return Err(Invalid("unknown data point flags"));
        }
        let mut labels = Vec::new();
        for attr in point.attributes() {
            take_row(attrs)?;
            if labels.len() == MAX_LABELS {
                return Err(Invalid("too many labels on one series"));
            }
            labels.push(attr);
        }
        labels.sort_unstable_by(|a, b| a.key().cmp(b.key()));
        let mut identity = String::new();
        for (i, attr) in labels.iter().enumerate() {
            let key = text(attr.key(), 256)?;
            if !identifier(key) || i > 0 && labels[i - 1].key() == attr.key() {
                return Err(Invalid("invalid or duplicate label name"));
            }
            let val = attr.value().ok_or(Invalid("missing label value"))?;
            let val = text(
                val.as_string().ok_or(Invalid("expected a string label"))?,
                1024,
            )?;
            // In Prometheus, a label with an empty value equals an absent label.
            if val.is_empty() {
                continue;
            }
            identity.push(if identity.is_empty() { '{' } else { ',' });
            write!(identity, "{key}=\"")?;
            escaped(&mut identity, val, true)?;
            identity.push('"');
        }
        if !identity.is_empty() {
            identity.push('}');
        }
        // Absent series also claim their identity, but consume no output bytes.
        self.identity_bytes += identity.len();
        if self.identity_bytes > MAX_BYTES {
            return Err(Invalid("series identity budget exceeded"));
        }
        if !absent {
            out.write_str(self.sample)?;
            out.write_str(&identity)?;
        }
        if !self.seen.insert(identity) {
            return Err(Invalid("duplicate exported series"));
        }
        if absent {
            return Ok(());
        }
        match point.value().ok_or(Invalid("missing sample value"))? {
            Value::Integer(n) if !self.counter || n >= 0 => write!(out, " {n}")?,
            Value::Double(n) if !self.counter || n >= 0.0 => {
                if n == f64::INFINITY {
                    out.write_str(" +Inf")?;
                } else if n == f64::NEG_INFINITY {
                    out.write_str(" -Inf")?;
                } else if n.is_nan() {
                    out.write_str(" NaN")?;
                } else {
                    write!(out, " {n}")?;
                }
            }
            _ => return Err(Invalid("invalid counter value")),
        }
        let ns = point.time_unix_nano();
        if ns == 0 || ns > i64::MAX as u64 {
            return Err(Invalid("expected a positive sample timestamp"));
        }
        match self.format {
            Format::Prometheus => writeln!(out, " {}", ns / 1_000_000)?,
            Format::OpenMetrics if ns.is_multiple_of(1_000_000_000) => {
                writeln!(out, " {}", ns / 1_000_000_000)?
            }
            Format::OpenMetrics => {
                writeln!(out, " {}.{:09}", ns / 1_000_000_000, ns % 1_000_000_000)?
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
