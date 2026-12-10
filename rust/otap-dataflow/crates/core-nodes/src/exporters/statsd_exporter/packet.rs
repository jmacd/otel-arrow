// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use crate::receivers::statsd_receiver::MAX_DATAGRAM_BYTES;
use smallvec::SmallVec;
use std::num::NonZeroUsize;

#[derive(Clone, Copy)]
struct GaugeLine<'a> {
    name: &'a [u8],
    value: &'a [u8],
    fields: &'a [u8],
}

impl GaugeLine<'_> {
    fn signed(self) -> bool {
        matches!(self.value.first(), Some(b'-' | b'+'))
    }

    fn resets(self, next: Self) -> bool {
        self.name == next.name
            && self.fields == next.fields
            && (self.value == b"0"
                || str::from_utf8(self.value).is_ok_and(|v| v.parse::<f64>() == Ok(0.0)))
    }
}

fn gauge_line(line: &[u8]) -> Option<GaugeLine<'_>> {
    let mut fields = line.splitn(3, |&b| b == b'|');
    let head = fields.next()?;
    if fields.next()? != b"g" {
        return None;
    }
    let colon = head.iter().position(|&b| b == b':')?;
    Some(GaugeLine {
        name: &head[..colon],
        value: &head[colon + 1..],
        fields: fields.next().unwrap_or_default(),
    })
}

pub(super) fn plan(body: &[u8], limit: NonZeroUsize) -> Result<SmallVec<[&[u8]; 4]>, &'static str> {
    let mut packets = SmallVec::new();
    if body.is_empty() {
        return Ok(packets);
    }
    if body.len() > MAX_DATAGRAM_BYTES {
        return Err("StatsD encoded batch exceeds 8192 bytes");
    }
    let body = body.strip_suffix(b"\n").unwrap_or(body);
    let (mut start, mut offset) = (0, 0);
    let mut lines = body
        .split(|&b| b == b'\n')
        .enumerate()
        .map(|(i, line)| (i, line, gauge_line(line)))
        .peekable();
    while let Some((i, line, gauge)) = lines.next() {
        validate_line(i, line)?;
        if gauge.is_some_and(GaugeLine::signed) {
            return Err("absolute StatsD gauge adjustment requires a preceding reset");
        }
        let mut length = line.len();
        if let Some(&(j, next, Some(adjustment))) = lines.peek()
            && adjustment.signed()
        {
            validate_line(j, next)?;
            if gauge.is_none_or(|reset| !reset.resets(adjustment)) {
                return Err("StatsD gauge reset and adjustment must identify the same series");
            }
            length += 1 + next.len();
            let _ = lines.next();
        }
        if length > limit.get() {
            return Err("StatsD line or gauge reset pair exceeds max_datagram_bytes");
        }
        let end = offset + length;
        if end - start > limit.get() {
            packets.push(&body[start..offset - 1]);
            start = offset;
        }
        offset = end + 1;
    }
    packets.push(&body[start..]);
    Ok(packets)
}

fn validate_line(index: usize, line: &[u8]) -> Result<(), &'static str> {
    if index >= 64 || line.is_empty() {
        return Err("StatsD requires 1 to 64 nonempty metric lines");
    }
    if line.len() > 1024 {
        return Err("StatsD line exceeds 1024 bytes");
    }
    Ok(())
}

/// Scenario: A codec supplies an isolated signed gauge or a reset for a different name or tag set.
/// Guarantees: The planner rejects the entire body; only an adjacent zero for the same series can make a two-line absolute assignment.
#[cfg(test)]
#[test]
fn rejects_unpaired_adjustments() {
    let max = NonZeroUsize::new(64).unwrap();
    for invalid in [
        &b"t:-3|g"[..],
        b"q:0|g\nt:-3|g",
        b"t:1|g\nt:-3|g",
        b"t:0|g|#a:x\nt:-3|g|#a:y",
        b"t:0|c\nt:-3|g",
    ] {
        assert!(plan(invalid, max).is_err());
    }
    let paired = b"t:0.0|g|#a:x\nt:-3|g|#a:x";
    assert_eq!(plan(paired, max).unwrap().as_slice(), [paired.as_slice()]);
}
