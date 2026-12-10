// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use crate::receivers::statsd_receiver::MAX_DATAGRAM_BYTES;
use smallvec::SmallVec;
use std::num::NonZeroUsize;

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
    for (i, line) in body.split(|&b| b == b'\n').enumerate() {
        if i >= 64 || line.is_empty() {
            return Err("StatsD requires 1 to 64 nonempty counter lines");
        }
        if line.len() > limit.get() || line.len() > 1024 {
            return Err("StatsD line exceeds the datagram or line byte limit");
        }
        let end = offset + line.len();
        if end - start > limit.get() {
            packets.push(&body[start..offset - 1]);
            start = offset;
        }
        offset = end + 1;
    }
    packets.push(&body[start..]);
    Ok(packets)
}
