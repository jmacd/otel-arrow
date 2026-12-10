// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Encode delta counters and agreed absolute gauges without state across batches.

use super::scalar_text::{Body, Error::Invalid, Result, decode_ids, take_row};
use super::statsd_profile::{GaugeUnits, valid_name};
use crate::{
    CodecError, CodecMetadata, CodecRegistration, EncodeOutput, EncodePolicy, PdataEncoder,
    PdataEncoding, PreparedCodecFactory, ResolvedCodec,
};
use bytes::Bytes;
use otel_arrow_dfe_config::{SignalType, codecs::CodecConfiguration};
use otel_arrow_dfe_pdata::{
    OtapArrowRecords, proto::opentelemetry::arrow::v1::ArrowPayloadType,
    views::otap::OtapMetricsView,
};
use otel_arrow_dfe_pdata_views::views::{
    common::{AnyValueView, AttributeView, InstrumentationScopeView},
    metrics::{
        AggregationTemporality, DataView, GaugeView, MetricView, MetricsView, NumberDataPointView,
        ResourceMetricsView, ScopeMetricsView, SumView, Value,
    },
    resource::ResourceView,
};
use serde::Deserialize;
use std::{
    borrow::Cow,
    collections::HashMap,
    fmt::{Arguments, Write},
    net::IpAddr,
    sync::Arc,
};

/// Plain StatsD metric datagram.
pub const STATSD_ENCODING: PdataEncoding = PdataEncoding::new("statsd");
/// DogStatsD v1.1 metric datagram with keyed tags.
pub const DOGSTATSD_V11_ENCODING: PdataEncoding = PdataEncoding::new("dogstatsd-v1.1");
const MAX_DATAGRAM: usize = 8192;
const MAX_LINES: usize = 64;
const MAX_TAGS: usize = 8;

static PLAIN: CodecMetadata = CodecMetadata::new(STATSD_ENCODING, &[SignalType::Metrics]);
static DOG: CodecMetadata =
    CodecMetadata::new(DOGSTATSD_V11_ENCODING, &[SignalType::Metrics]).with_format_version("1.1");
crate::register_pdata_codec!(
    STATSD_CODEC,
    CodecRegistration::new(&PLAIN)
        .with_implementation("otel.statsd")
        .with_default_for_encoding()
        .with_preparer(|cfg| prepare(Dialect::Plain, cfg))
        .with_encoder(|p| Ok(Box::new(Encoder::new(Dialect::Plain, p))))
);
crate::register_pdata_codec!(
    DOGSTATSD_CODEC,
    CodecRegistration::new(&DOG)
        .with_implementation("otel.dogstatsd_v11")
        .with_default_for_encoding()
        .with_preparer(|cfg| prepare(Dialect::Dog, cfg))
        .with_encoder(|p| Ok(Box::new(Encoder::new(Dialect::Dog, p))))
);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Dialect {
    Plain,
    Dog,
}

struct Factory {
    dialect: Dialect,
    // An immutable descriptor map shared by output plans with different size limits.
    units: Option<Arc<GaugeUnits>>,
}

fn prepare(
    dialect: Dialect,
    config: &CodecConfiguration,
) -> std::result::Result<Arc<dyn PreparedCodecFactory>, CodecError> {
    if config.options.keys().any(|key| key != "gauge_units") {
        return Err(CodecError::configuration("unknown StatsD codec option"));
    }
    let units = match config.options.get("gauge_units") {
        Some(value) => {
            let units = GaugeUnits::deserialize(value).map_err(|_| {
                CodecError::configuration("invalid StatsD gauge_units; expected a mapping of wire names to explicit unit strings")
            })?;
            Some(Arc::new(units))
        }
        None => None,
    };
    Ok(Arc::new(Factory { dialect, units }))
}

impl PreparedCodecFactory for Factory {
    fn create_encoder(
        &self,
        _: ResolvedCodec,
        policy: EncodePolicy,
    ) -> std::result::Result<Box<dyn PdataEncoder>, CodecError> {
        Ok(Box::new(Encoder {
            units: self.units.clone(),
            ..Encoder::new(self.dialect, policy)
        }))
    }

    fn allows_encoded_forwarding(&self) -> bool {
        self.units.is_none()
    }
}

struct Encoder {
    dialect: Dialect,
    limit: usize,
    units: Option<Arc<GaugeUnits>>,
}

impl Encoder {
    fn new(dialect: Dialect, policy: EncodePolicy) -> Self {
        Self {
            dialect,
            units: None,
            limit: policy
                .max_encoded_size
                .map_or(MAX_DATAGRAM, |s| s.get().min(MAX_DATAGRAM)),
        }
    }

    fn body(&self, records: &mut OtapArrowRecords) -> std::result::Result<Bytes, CodecError> {
        let encoding = match self.dialect {
            Dialect::Plain => STATSD_ENCODING,
            Dialect::Dog => DOGSTATSD_V11_ENCODING,
        };
        Body::encode(encoding, self.limit, |out| render(self, records, out))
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

fn render(encoder: &Encoder, records: &mut OtapArrowRecords, out: &mut Body) -> Result<()> {
    if !matches!(records, OtapArrowRecords::Metrics(_)) {
        return Err(Invalid("expected metrics"));
    }
    let (mut metrics, mut points, mut attrs, mut peer) = (0, 0, 0, 0);
    for &kind in records.allowed_payload_types() {
        let n = records.get(kind).map_or(0, |b| b.num_rows());
        if n == 0 {
            continue;
        }
        match kind {
            ArrowPayloadType::UnivariateMetrics if n <= MAX_LINES => metrics = n,
            ArrowPayloadType::NumberDataPoints if n <= MAX_LINES => points = n,
            ArrowPayloadType::NumberDpAttrs
                if encoder.dialect == Dialect::Dog && n <= MAX_LINES * MAX_TAGS =>
            {
                attrs = n
            }
            ArrowPayloadType::ResourceAttrs if n == 1 => peer = 1,
            ArrowPayloadType::UnivariateMetrics | ArrowPayloadType::NumberDataPoints => {
                return Err(Invalid("StatsD datagram exceeds 64 metrics or 64 points"));
            }
            ArrowPayloadType::NumberDpAttrs if encoder.dialect == Dialect::Plain => {
                return Err(Invalid("plain StatsD cannot represent point attributes"));
            }
            _ => {
                return Err(Invalid(
                    "expected scalar points, up to eight tags per point and at most one ingress peer",
                ));
            }
        }
    }
    decode_ids(records, metrics, points, attrs)?;
    let view = OtapMetricsView::try_from(&*records)?;
    let mut resources = view.resources();
    if let Some(r) = resources.next() {
        if resources.next().is_some() {
            return Err(Invalid("project one resource per StatsD datagram"));
        }
        let mut scopes = r.scopes();
        if let Some(s) = scopes.next() {
            if scopes.next().is_some() {
                return Err(Invalid("project one scope per StatsD datagram"));
            }
            if let Some(resource) = r.resource() {
                for attr in resource.attributes() {
                    take_row(&mut peer)?;
                    if s.scope().is_none_or(|v| v.name() != Some(b"statsd")) || !ingress_peer(&attr)
                    {
                        return Err(Invalid(
                            "only the StatsD ingress peer may be omitted from a datagram",
                        ));
                    }
                }
            }
            let mut packet = Datagram {
                out,
                lines: 0,
                seen: (points > 1).then(HashMap::new),
            };
            for metric in s.metrics() {
                take_row(&mut metrics)?;
                write_metric(encoder, metric, &mut packet, &mut points, &mut attrs)?;
            }
        }
    }
    if (metrics, points, attrs, peer) != (0, 0, 0, 0) {
        return Err(Invalid("unreferenced StatsD input rows"));
    }
    Ok(())
}

fn ingress_peer(attr: &impl AttributeView) -> bool {
    attr.key() == b"network.peer.address"
        && attr.value().is_some_and(|v| {
            v.as_string().is_some_and(|ip| {
                ip.len() <= 45 && str::from_utf8(ip).is_ok_and(|s| s.parse::<IpAddr>().is_ok())
            })
        })
}

fn write_metric(
    encoder: &Encoder,
    metric: impl MetricView,
    packet: &mut Datagram<'_>,
    points: &mut usize,
    attrs: &mut usize,
) -> Result<()> {
    let raw = metric.name();
    if !valid_name(raw) {
        return Err(Invalid("unrepresentable StatsD metric name"));
    }
    let name = str::from_utf8(raw)?;
    let data = metric.data().ok_or(Invalid("missing metric data"))?;
    let gauge_unit = encoder.units.as_ref().and_then(|map| map.get(name));
    if let Some(gauge) = data.as_gauge() {
        let unit = gauge_unit.ok_or(Invalid(
            "StatsD gauge output requires a gauge_units entry for the metric",
        ))?;
        if metric.unit() != unit.as_bytes() {
            return Err(Invalid(
                "StatsD gauge unit differs from the configured wire descriptor",
            ));
        }
        for p in gauge.data_points() {
            take_row(points)?;
            packet.gauge(encoder.dialect, name, p, attrs)?;
        }
        return Ok(());
    }
    if gauge_unit.is_some() {
        return Err(Invalid("mapped StatsD gauge name requires an OTLP Gauge"));
    }
    if !matches!(metric.unit(), b"" | b"1") {
        return Err(Invalid(
            "unmapped StatsD names require dimensionless delta counters",
        ));
    }
    let sum = data
        .as_sum()
        .filter(|s| {
            s.is_monotonic() && s.aggregation_temporality() == AggregationTemporality::Delta
        })
        .ok_or(Invalid(
            "StatsD counter encoding requires a monotonic delta Sum",
        ))?;
    for p in sum.data_points() {
        take_row(points)?;
        let count = match p.value() {
            Some(Value::Integer(n)) if n >= 0 => n,
            // i64::MAX rounds up to 2^63 as a double. The upper endpoint is exclusive.
            Some(Value::Double(n)) if (0.0..i64::MAX as f64).contains(&n) && n.fract() == 0.0 => {
                n as i64
            }
            _ => return Err(Invalid("expected an exact nonnegative i64 increment")),
        };
        let key = wire_key(name, p, attrs)?;
        packet.line(format_args!("{name}:{count}|c{}", &key[name.len()..]))?;
        if let Some(totals) = &mut packet.seen {
            // One receiver cell adds every line for a given name and tag set.
            match totals.get_mut(key.as_ref()) {
                Some(Series::Counter(old)) => {
                    *old = old
                        .checked_add(count)
                        .ok_or(Invalid("StatsD datagram counter total overflows i64"))?
                }
                Some(Series::Gauge) => return Err(Invalid("conflicting StatsD series kinds")),
                None => {
                    let _ = totals.insert(key.into_owned(), Series::Counter(count));
                }
            }
        }
    }
    Ok(())
}

enum Series {
    Counter(i64),
    Gauge,
}

struct Datagram<'a> {
    out: &'a mut Body,
    lines: usize,
    seen: Option<HashMap<String, Series>>,
}

impl Datagram<'_> {
    fn gauge(
        &mut self,
        dialect: Dialect,
        name: &str,
        point: impl NumberDataPointView,
        attrs: &mut usize,
    ) -> Result<()> {
        let value = match point.value() {
            Some(Value::Double(n)) if n.is_finite() => n,
            // Use a wider integer for the round trip: i64::MAX rounds up to 2^63.
            Some(Value::Integer(n)) if (n as f64) as i128 == i128::from(n) => n as f64,
            _ => {
                return Err(Invalid(
                    "expected a gauge level exactly representable as finite binary64",
                ));
            }
        };
        let key = wire_key(name, point, attrs)?;
        let tags = &key[name.len()..];
        let mut number = ryu::Buffer::new();
        let text = if value == 0.0 {
            "0"
        } else {
            number.format_finite(value)
        };
        if value < 0.0 && dialect == Dialect::Dog {
            self.line(format_args!("{name}:0:{text}|g{tags}"))?;
        } else {
            if value < 0.0 {
                self.line(format_args!("{name}:0|g{tags}"))?;
            }
            self.line(format_args!("{name}:{text}|g{tags}"))?;
        }
        if let Some(seen) = &mut self.seen
            && seen.insert(key.into_owned(), Series::Gauge).is_some()
        {
            return Err(Invalid(
                "project one absolute gauge observation per wire series per batch",
            ));
        }
        Ok(())
    }

    fn line(&mut self, text: Arguments<'_>) -> Result<()> {
        if self.lines == MAX_LINES {
            return Err(Invalid("StatsD datagram exceeds 64 wire lines"));
        }
        if self.lines != 0 {
            self.out.write_char('\n')?;
        }
        let start = self.out.len();
        self.out.write_fmt(text)?;
        if self.out.len() - start > 1024 {
            return Err(Invalid("StatsD line exceeds 1024 bytes"));
        }
        self.lines += 1;
        Ok(())
    }
}

fn wire_key<'a>(
    name: &'a str,
    point: impl NumberDataPointView,
    attrs: &mut usize,
) -> Result<Cow<'a, str>> {
    if point.flags().into_inner() != 0 {
        return Err(Invalid("StatsD cannot carry data point flags"));
    }
    let mut tags = Vec::new();
    for attr in point.attributes() {
        take_row(attrs)?;
        let key = attr.key();
        if tags.len() == MAX_TAGS
            || key.is_empty()
            || key.len() > 126
            || !key
                .iter()
                .all(|b| b.is_ascii_graphic() && !matches!(b, b',' | b'|' | b':'))
        {
            return Err(Invalid(
                "unrepresentable DogStatsD tag key or too many tags",
            ));
        }
        tags.push(attr);
    }
    tags.sort_unstable_by(|a, b| a.key().cmp(b.key()));
    let mut result = Cow::Borrowed(name);
    for (i, attr) in tags.iter().enumerate() {
        let k = attr.key();
        if i > 0 && tags[i - 1].key() == k {
            return Err(Invalid("duplicate DogStatsD tag key"));
        }
        let value = attr.value().ok_or(Invalid("missing DogStatsD tag value"))?;
        let val = value
            .as_string()
            .ok_or(Invalid("expected string DogStatsD tag"))?;
        if val.is_empty()
            || val.len() > 128 - k.len() - 1
            || !val
                .iter()
                .all(|b| b.is_ascii_graphic() && !matches!(b, b',' | b'|'))
        {
            return Err(Invalid("unrepresentable DogStatsD tag value"));
        }
        let text = result.to_mut();
        text.push_str(if i == 0 { "|#" } else { "," });
        text.push_str(str::from_utf8(k)?);
        text.push(':');
        text.push_str(str::from_utf8(val)?);
    }
    Ok(result)
}

#[cfg(test)]
mod tests;
