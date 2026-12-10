// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! One complete counter datagram per nonempty batch; no sampling or accumulation across calls.

use super::scalar_text::{Body, Error::Invalid, Result, decode_ids, take_row};
use crate::{
    CodecError, CodecMetadata, CodecRegistration, EncodeOutput, EncodePolicy, PdataEncoder,
    PdataEncoding,
};
use bytes::Bytes;
use otel_arrow_dfe_config::SignalType;
use otel_arrow_dfe_pdata::{
    OtapArrowRecords, proto::opentelemetry::arrow::v1::ArrowPayloadType,
    views::otap::OtapMetricsView,
};
use otel_arrow_dfe_pdata_views::views::{
    common::{AnyValueView, AttributeView, InstrumentationScopeView},
    metrics::{
        AggregationTemporality, DataView, MetricView, MetricsView, NumberDataPointView,
        ResourceMetricsView, ScopeMetricsView, SumView, Value,
    },
    resource::ResourceView,
};
use std::{borrow::Cow, collections::HashMap, fmt::Write, net::IpAddr};

/// Plain StatsD counter datagram.
pub const STATSD_ENCODING: PdataEncoding = PdataEncoding::new("statsd");
/// DogStatsD v1.1 counter datagram with keyed tags.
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
        .with_encoder(|p| Ok(Box::new(Encoder::new(Dialect::Plain, p))))
);
crate::register_pdata_codec!(
    DOGSTATSD_CODEC,
    CodecRegistration::new(&DOG)
        .with_implementation("otel.dogstatsd_v11")
        .with_default_for_encoding()
        .with_encoder(|p| Ok(Box::new(Encoder::new(Dialect::Dog, p))))
);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Dialect {
    Plain,
    Dog,
}

struct Encoder {
    dialect: Dialect,
    limit: usize,
}

impl Encoder {
    fn new(dialect: Dialect, policy: EncodePolicy) -> Self {
        Self {
            dialect,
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
        Body::encode(encoding, self.limit, |out| {
            render(self.dialect, records, out)
        })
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

fn render(dialect: Dialect, records: &mut OtapArrowRecords, out: &mut Body) -> Result<()> {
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
                if dialect == Dialect::Dog && n <= MAX_LINES * MAX_TAGS =>
            {
                attrs = n
            }
            ArrowPayloadType::ResourceAttrs if n == 1 => peer = 1,
            ArrowPayloadType::UnivariateMetrics | ArrowPayloadType::NumberDataPoints => {
                return Err(Invalid("StatsD datagram exceeds 64 metrics or 64 points"));
            }
            ArrowPayloadType::NumberDpAttrs if dialect == Dialect::Plain => {
                return Err(Invalid("plain StatsD cannot represent point attributes"));
            }
            _ => {
                return Err(Invalid(
                    "expected only counter points, up to eight tags per point and at most one ingress peer",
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
            let mut totals = (points > 1).then(HashMap::new);
            for metric in s.metrics() {
                take_row(&mut metrics)?;
                write_counter(metric, out, &mut points, &mut attrs, &mut totals)?;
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

fn write_counter(
    metric: impl MetricView,
    out: &mut Body,
    points: &mut usize,
    attrs: &mut usize,
    totals: &mut Option<HashMap<String, i64>>,
) -> Result<()> {
    if !matches!(metric.unit(), b"" | b"1") {
        return Err(Invalid("StatsD counters require unit 1"));
    }
    let raw = metric.name();
    if raw.is_empty()
        || raw.len() > 128
        || !raw
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.'))
    {
        return Err(Invalid("unrepresentable StatsD metric name"));
    }
    let name = str::from_utf8(raw)?;
    let data = metric.data().ok_or(Invalid("missing metric data"))?;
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
        if p.flags().into_inner() != 0 {
            return Err(Invalid("StatsD cannot carry data point flags"));
        }
        let count = match p.value() {
            Some(Value::Integer(n)) if n >= 0 => n,
            // i64::MAX rounds up to 2^63 as a double. The upper endpoint is exclusive.
            Some(Value::Double(n)) if (0.0..i64::MAX as f64).contains(&n) && n.fract() == 0.0 => {
                n as i64
            }
            _ => return Err(Invalid("expected an exact nonnegative i64 increment")),
        };
        let key = wire_key(name, p, attrs)?;
        if out.len() != 0 {
            out.write_char('\n')?;
        }
        let start = out.len();
        write!(out, "{name}:{count}|c{}", &key[name.len()..])?;
        if out.len() - start > 1024 {
            return Err(Invalid("StatsD line exceeds 1024 bytes"));
        }
        if let Some(totals) = totals {
            // One receiver cell adds every line for a given name and tag set.
            if let Some(old) = totals.get_mut(key.as_ref()) {
                *old = i64::checked_add(*old, count)
                    .ok_or(Invalid("StatsD datagram counter total overflows i64"))?;
            } else {
                let _ = totals.insert(key.into_owned(), count);
            }
        }
    }
    Ok(())
}

fn wire_key<'a>(
    name: &'a str,
    point: impl NumberDataPointView,
    attrs: &mut usize,
) -> Result<Cow<'a, str>> {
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
