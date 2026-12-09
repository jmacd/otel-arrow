// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Node wiring contracts used to validate connection-level topology constraints.

use crate::error::Error;
use crate::node::NodeName;
use otel_arrow_dfe_config::PortName;

/// Per-output fanout rule for a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OutputFanoutRule {
    /// No destination-count limit per output.
    #[default]
    Unrestricted,
    /// The number of destinations per output must be <= this limit.
    AtMostPerOutput(usize),
    /// A string at this JSON pointer names the sole output, with one destination.
    /// When absent the processor is a sink.
    OptionalNamedOutput(&'static str),
}

/// Contract describing wiring constraints for a node type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WiringContract {
    /// Constraint on per-output destination fanout.
    pub output_fanout: OutputFanoutRule,
}

impl WiringContract {
    /// Consumes input without emitting pdata. For a processor this also
    /// declares that an incoming edge alone makes it a connected graph sink.
    pub const TERMINAL: Self = Self::at_most_per_output(0);

    /// Whether this contract forbids all outgoing pdata connections.
    #[must_use]
    pub const fn is_terminal(&self) -> bool {
        matches!(self.output_fanout, OutputFanoutRule::AtMostPerOutput(0))
    }

    pub(crate) const fn permits_sink(&self) -> bool {
        self.is_terminal() || matches!(self.output_fanout, OutputFanoutRule::OptionalNamedOutput(_))
    }

    pub(crate) fn required_output<'a>(&self, config: &'a serde_json::Value) -> Option<&'a str> {
        match self.output_fanout {
            OutputFanoutRule::OptionalNamedOutput(pointer) => config.pointer(pointer)?.as_str(),
            _ => None,
        }
    }

    /// Unrestricted wiring contract (no per-output destination limit).
    pub const UNRESTRICTED: Self = Self {
        output_fanout: OutputFanoutRule::Unrestricted,
    };

    /// Creates an unrestricted wiring contract.
    #[must_use]
    pub const fn unrestricted() -> Self {
        Self::UNRESTRICTED
    }

    /// Creates a contract with a per-output destination cap.
    #[must_use]
    pub const fn at_most_per_output(max: usize) -> Self {
        Self {
            output_fanout: OutputFanoutRule::AtMostPerOutput(max),
        }
    }

    /// Validates a source output against this contract.
    pub fn validate_output_destinations(
        &self,
        node: &NodeName,
        output: &PortName,
        destinations: &[NodeName],
        config: &serde_json::Value,
    ) -> Result<(), Error> {
        let max = match self.output_fanout {
            OutputFanoutRule::Unrestricted => return Ok(()),
            OutputFanoutRule::OptionalNamedOutput(_) => {
                usize::from(self.required_output(config) == Some(output.as_ref()))
            }
            OutputFanoutRule::AtMostPerOutput(max) => max,
        };
        if destinations.len() > max {
            Err(Error::InvalidNodeWiring {
                node: node.clone(),
                output: output.clone(),
                max_destinations: max,
                actual_destinations: destinations.to_vec(),
            })
        } else {
            Ok(())
        }
    }
}
