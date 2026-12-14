// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;

use http::{HeaderMap, StatusCode, header};
use smallvec::SmallVec;

use super::{Offer, SnapshotHttpError};

const MAX_ACCEPT_BYTES: usize = 8192;
const MAX_RANGES: usize = 32;
const MAX_PARAMS: usize = 16;

type Param<'a> = (Cow<'a, str>, Cow<'a, str>);

pub(super) struct Media<'a> {
    kind: Cow<'a, str>,
    subtype: Cow<'a, str>,
    params: SmallVec<[Param<'a>; 2]>,
    q: Option<u16>,
}

pub(super) fn offer(name: &str) -> Result<Media<'static>, SnapshotHttpError> {
    if name.len() > MAX_ACCEPT_BYTES {
        return Err(SnapshotHttpError::InvalidRoute("media offer exceeds 8 KiB"));
    }
    let m = Media::parse(name)
        .filter(|m| m.q.is_none() && !m.kind.contains('*') && !m.subtype.contains('*'))
        .ok_or(SnapshotHttpError::InvalidRoute(
            "expected a concrete media type with unique parameters and no weight",
        ))?;
    Ok(Media {
        kind: m.kind.into_owned().into(),
        subtype: m.subtype.into_owned().into(),
        q: None,
        params: m
            .params
            .into_iter()
            .map(|(k, v)| (k.into_owned().into(), v.into_owned().into()))
            .collect(),
    })
}

impl<'a> Media<'a> {
    fn parse(item: &'a str) -> Option<Self> {
        let mut parts = separated(item, ';');
        let (kind, subtype) = trim(parts.next()?).split_once('/')?;
        if !token(kind) || !token(subtype) || (kind == "*" && subtype != "*") {
            return None;
        }
        let mut media = Self {
            kind: kind.into(),
            subtype: subtype.into(),
            params: SmallVec::new(),
            q: None,
        };
        for (i, part) in parts.enumerate() {
            if i >= MAX_PARAMS {
                return None;
            }
            let part = trim(part);
            if part.is_empty() {
                continue;
            }
            let (k, raw) = part.split_once('=')?;
            if !token(k) {
                return None;
            }
            if k.eq_ignore_ascii_case("q") {
                if media.q.is_some() {
                    return None;
                }
                media.q = Some(weight(raw)?);
            } else {
                let v = param_value(raw)?;
                // Accept extensions following the weight do not constrain the offered type.
                if media.q.is_none() {
                    if media
                        .params
                        .iter()
                        .any(|(name, _)| k.eq_ignore_ascii_case(name))
                    {
                        return None;
                    }
                    media.params.push((k.into(), v));
                }
            }
        }
        Some(media)
    }

    fn precedence(&self, offer: &Media<'_>) -> Option<(u8, usize)> {
        let specificity = if self.kind == "*" {
            0
        } else if !self.kind.eq_ignore_ascii_case(&offer.kind) {
            return None;
        } else if self.subtype == "*" {
            1
        } else if self.subtype.eq_ignore_ascii_case(&offer.subtype) {
            2
        } else {
            return None;
        };
        self.params
            .iter()
            .all(|(k, v)| {
                offer.params.iter().any(|(name, value)| {
                    name.eq_ignore_ascii_case(k)
                        && if k.eq_ignore_ascii_case("charset") {
                            v.eq_ignore_ascii_case(value)
                        } else {
                            v == value
                        }
                })
            })
            .then_some((specificity, self.params.len()))
    }

    pub(super) fn same_offer(&self, other: &Media<'_>) -> bool {
        self.params.len() == other.params.len() && self.precedence(other).is_some()
    }
}

fn trim(s: &str) -> &str {
    s.trim_matches([' ', '\t'])
}

// HTTP lists and parameter lists both allow delimiters inside quoted strings.
fn separated(s: &str, delimiter: char) -> impl Iterator<Item = &str> {
    let mut quoted = false;
    let mut escaped = false;
    s.split(move |c| {
        if escaped {
            escaped = false;
        } else if quoted && c == '\\' {
            escaped = true;
        } else if c == '"' {
            quoted = !quoted;
        } else if !quoted && c == delimiter {
            return true;
        }
        false
    })
}

fn token(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&c))
}

fn param_value(s: &str) -> Option<Cow<'_, str>> {
    if token(s) {
        return Some(s.into());
    }
    let inner = s.strip_prefix('"')?.strip_suffix('"')?;
    if !inner
        .bytes()
        .all(|c| c == b'\t' || (b' '..=b'~').contains(&c))
    {
        return None;
    }
    if !inner.contains('\\') {
        return (!inner.contains('"')).then(|| inner.into());
    }
    let mut decoded = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        decoded.push(match c {
            '\\' => chars.next()?,
            '"' => return None,
            _ => c,
        });
    }
    Some(decoded.into())
}

// HTTP qvalues have at most three fractional digits.
fn weight(s: &str) -> Option<u16> {
    let (whole, fraction) = s.split_once('.').unwrap_or((s, ""));
    if fraction.len() > 3 || !fraction.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let fractional: u16 = fraction
        .bytes()
        .zip([100, 10, 1])
        .map(|(c, place)| u16::from(c - b'0') * place)
        .sum();
    match whole {
        "0" => Some(fractional),
        "1" if fractional == 0 => Some(1000),
        _ => None,
    }
}

pub(super) fn select<'a, P>(
    headers: &HeaderMap,
    offers: &'a [Offer<P>],
) -> Result<&'a Offer<P>, StatusCode> {
    if !headers.contains_key(header::ACCEPT) {
        return Ok(&offers[0]);
    }
    let mut ranges = SmallVec::<[Media<'_>; 2]>::new();
    let mut remaining = MAX_ACCEPT_BYTES;
    for (i, field) in headers.get_all(header::ACCEPT).iter().enumerate() {
        remaining = remaining
            .checked_sub(field.as_bytes().len().saturating_add(usize::from(i != 0)))
            .ok_or(StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE)?;
        let line = std::str::from_utf8(field.as_bytes()).map_err(|_| StatusCode::BAD_REQUEST)?;
        for item in separated(line, ',').map(trim).filter(|s| !s.is_empty()) {
            if ranges.len() == MAX_RANGES {
                return Err(StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE);
            }
            ranges.push(Media::parse(item).ok_or(StatusCode::BAD_REQUEST)?);
        }
    }
    let mut best = None;
    let mut best_q = 0;
    for offer in offers {
        let q = ranges
            .iter()
            .filter_map(|r| r.precedence(&offer.media).map(|p| (p, r.q.unwrap_or(1000))))
            .max()
            .map_or(0, |(_, q)| q);
        if q > best_q {
            best = Some(offer);
            best_q = q;
        }
    }
    best.ok_or(StatusCode::NOT_ACCEPTABLE)
}
