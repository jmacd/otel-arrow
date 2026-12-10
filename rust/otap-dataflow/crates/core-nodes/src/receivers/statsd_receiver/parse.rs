// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{Dialect, GaugeUnits, Rejection};
use smallvec::SmallVec;
use std::borrow::Cow;

pub(super) struct Line<'a> {
    pub name: &'a str,
    pub tags: Cow<'a, str>,
    pub value: Value<'a>,
}

pub(super) enum Value<'a> {
    Counter(i64),
    Gauge(&'a str),
}

const SCALE: u128 = 1_000_000_000;

// Exact decimal arithmetic: a rounded float near i64::MAX can turn a
// non-representable counter into an apparently valid integer.
fn decimal(text: &str) -> Result<u128, Rejection> {
    let (whole, frac) = text.split_once('.').unwrap_or((text, ""));
    if (whole.is_empty() && frac.is_empty())
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !frac.bytes().all(|b| b.is_ascii_digit())
        || frac.len() > 9
    {
        return Err(Rejection::Invalid);
    }
    let whole = if whole.is_empty() {
        0
    } else {
        whole.parse::<u64>().map_err(|_| Rejection::Invalid)?
    };
    let fraction = frac
        .bytes()
        .fold(0u128, |v, b| v * 10 + u128::from(b - b'0'));
    Ok(u128::from(whole) * SCALE + fraction * 10u128.pow(9 - frac.len() as u32))
}

fn weighted(value: &str, rate: u128) -> Result<i64, Rejection> {
    let value = value.strip_prefix('+').unwrap_or(value);
    if rate == SCALE
        && value.as_bytes().first().is_some_and(u8::is_ascii_digit)
        && let Ok(count) = value.parse::<i64>()
    {
        return Ok(count);
    }
    let n = decimal(value)?;
    if !n.is_multiple_of(rate) {
        return Err(Rejection::Invalid);
    }
    i64::try_from(n / rate).map_err(|_| Rejection::Invalid)
}

fn tags(text: &str) -> Result<Cow<'_, str>, Rejection> {
    let mut parts = SmallVec::<[(&str, &str); 8]>::new();
    for tag in text.split(',') {
        if parts.len() == 8 || tag.len() > 128 {
            return Err(Rejection::Limit);
        }
        let (key, value) = tag.split_once(':').ok_or(Rejection::Unsupported)?;
        if key.is_empty() || value.is_empty() || !tag.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(Rejection::Invalid);
        }
        parts.push((key, tag));
    }
    if parts.windows(2).all(|p| p[0].0 < p[1].0) {
        return Ok(Cow::Borrowed(text));
    }
    parts.sort_unstable_by_key(|p| p.0);
    if parts.windows(2).any(|p| p[0].0 == p[1].0) {
        return Err(Rejection::Invalid);
    }
    let mut ordered = String::with_capacity(text.len());
    for (_, tag) in parts {
        if !ordered.is_empty() {
            ordered.push(',');
        }
        ordered.push_str(tag);
    }
    Ok(Cow::Owned(ordered))
}

pub(super) fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.'))
}

pub(super) fn line<'a>(
    dialect: Dialect,
    gauges: &GaugeUnits,
    bytes: &'a [u8],
) -> Result<Line<'a>, Rejection> {
    if bytes.len() > 1024 {
        return Err(Rejection::Limit);
    }
    let line = str::from_utf8(bytes).map_err(|_| Rejection::Invalid)?;
    let mut fields = line.split('|');
    let (name, values) = fields
        .next()
        .and_then(|f| f.split_once(':'))
        .ok_or(Rejection::Invalid)?;
    if name.len() > 128 {
        return Err(Rejection::Limit);
    }
    if !valid_name(name) {
        return Err(Rejection::Invalid);
    }
    let gauge = match (
        fields.next().ok_or(Rejection::Invalid)?,
        gauges.0.contains_key(name),
    ) {
        ("c", false) => false,
        ("g", true) => true,
        _ => return Err(Rejection::Unsupported),
    };
    let mut rate = None;
    let mut labels = None;
    for field in fields {
        if let Some(text) = field.strip_prefix('@') {
            if gauge {
                return Err(Rejection::Unsupported);
            }
            let n = decimal(text)?;
            if rate.is_some() || !(1..=SCALE).contains(&n) {
                return Err(Rejection::Invalid);
            }
            rate = Some(n);
        } else if let Some(text) = field.strip_prefix('#') {
            if dialect == Dialect::Statsd {
                return Err(Rejection::Unsupported);
            }
            if labels.is_some() {
                return Err(Rejection::Invalid);
            }
            labels = Some(tags(text)?);
        } else {
            return Err(Rejection::Unsupported);
        }
    }
    let rate = rate.unwrap_or(SCALE);
    let packed = values.contains(':');
    if dialect == Dialect::Statsd && packed {
        return Err(Rejection::Unsupported);
    }
    let value = if gauge {
        Value::Gauge(values)
    } else if !packed {
        Value::Counter(weighted(values, rate)?)
    } else {
        let mut total: Option<i64> = None;
        for (index, v) in values.split(':').enumerate() {
            if index == 32 {
                return Err(Rejection::Limit);
            }
            if !v.is_empty() {
                total = Some(
                    total
                        .unwrap_or(0)
                        .checked_add(weighted(v, rate)?)
                        .ok_or(Rejection::Invalid)?,
                );
            }
        }
        Value::Counter(total.ok_or(Rejection::Invalid)?)
    };
    Ok(Line {
        name,
        value,
        tags: labels.unwrap_or(Cow::Borrowed("")),
    })
}
