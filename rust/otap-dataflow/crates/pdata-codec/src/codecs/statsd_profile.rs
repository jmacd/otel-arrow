// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Wire descriptors shared by StatsD ingress and output. Units are agreed out of band.

use std::collections::BTreeMap;

/// Exact wire names explicitly mapped to OTLP gauges and their units.
/// An empty mapping selects the counter-only profile.
#[derive(Default, serde::Deserialize)]
#[serde(try_from = "BTreeMap<String, String>")]
pub struct GaugeUnits(BTreeMap<String, String>);

impl GaugeUnits {
    /// The agreed unit for this wire name, if it identifies a gauge.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }
}

impl TryFrom<BTreeMap<String, String>> for GaugeUnits {
    type Error = &'static str;

    fn try_from(units: BTreeMap<String, String>) -> Result<Self, Self::Error> {
        if units.len() > 1024 {
            return Err("gauge_units exceeds 1024 metric names");
        }
        for (name, unit) in &units {
            if !valid_name(name.as_bytes()) {
                return Err("invalid StatsD name in gauge_units");
            }
            if unit.is_empty() || unit.len() > 63 || !unit.bytes().all(|b| b.is_ascii_graphic()) {
                return Err("gauge_units requires a 1-63 byte printable ASCII unit without spaces");
            }
        }
        Ok(Self(units))
    }
}

/// Whether the metric name can be written verbatim in either supported dialect.
#[must_use]
pub fn valid_name(name: &[u8]) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.'))
}
