// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

#[cfg(feature = "prometheus-text")]
pub(crate) mod exposition;
pub(crate) mod otlp;
#[cfg(any(feature = "prometheus-text", feature = "statsd"))]
mod scalar_text;
#[cfg(feature = "statsd")]
pub(crate) mod statsd;
#[cfg(feature = "syslog-cef")]
pub mod syslog;
