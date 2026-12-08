// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! The recording entry point lowers a terminal OPL aggregate, not a batch transform.

use super::{Rule, pest::OplPestParser};
use otel_arrow_contrib_data_engine_expressions::{StaticScalarExpression, StringValue};
use otel_arrow_contrib_data_engine_parser_abstractions::parse_standard_string_literal;
use pest::{Parser as _, Span, iterators::Pair};
use std::time::Duration;

/// One operand and its source span, for diagnostics when binding to a recorder.
pub struct Operand<'q, T> {
    /// Decoded literal value.
    pub value: T,
    /// Location in the configured query.
    pub span: Span<'q>,
}

/// Select a named Sum and aggregate over a tumbling period by one point attribute.
pub struct RecordingSum<'q> {
    /// Descriptor name selected by equality.
    pub metric: Operand<'q, String>,
    /// UTC window width and step.
    pub period: Operand<'q, Duration>,
    /// Point attribute retained in the output.
    pub point_attribute: Operand<'q, String>,
}

fn literal(pair: Pair<'_, Rule>) -> Result<Operand<'_, String>, String> {
    let span = pair.as_span();
    let (line, col) = pair.line_col();
    match parse_standard_string_literal(pair).map_err(|e| format!("at {line}:{col}: {e}"))? {
        StaticScalarExpression::String(s) => Ok(Operand {
            value: s.get_value().to_owned(),
            span,
        }),
        _ => unreachable!("string_literal yields a string"),
    }
}

impl<'q> RecordingSum<'q> {
    /// Parse one whole recording query. Periods are positive whole seconds or minutes.
    pub fn parse(query: &'q str) -> Result<Self, String> {
        if query.len() > 4096 {
            return Err("recording query exceeds 4096 bytes".into());
        }

        let mut terms = OplPestParser::parse(Rule::recording_sum, query)
            .map_err(|e| e.to_string())?
            .next()
            .expect("recording_sum is not silent")
            .into_inner()
            .filter(|p| matches!(p.as_rule(), Rule::string_literal | Rule::recording_period));
        let metric = literal(terms.next().expect("recording_sum has a metric selector"))?;
        let period = terms.next().expect("recording_sum has a period");
        let raw = period.as_str();
        let (digits, unit) = raw.split_at(raw.len() - 1);
        let seconds = digits
            .parse::<u64>()
            .ok()
            .filter(|&n| n != 0)
            .and_then(|n| n.checked_mul(if unit == "m" { 60 } else { 1 }))
            .ok_or_else(|| {
                let (line, col) = period.line_col();
                format!("at {line}:{col}: expected a positive period representable in seconds")
            })?;
        Ok(Self {
            metric,
            period: Operand {
                value: Duration::from_secs(seconds),
                span: period.as_span(),
            },
            point_attribute: literal(terms.next().expect("recording_sum has a grouping key"))?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::opl::parser::OplParser;
    use otel_arrow_contrib_data_engine_parser_abstractions::Parser as _;

    /// Scenario: A terminal recording aggregate is parsed as either a durable rule or an ordinary per-batch OPL transform.
    /// Guarantees: Only the recording entry point accepts the aggregate; a transform cannot silently discard the scheduling operator.
    #[test]
    fn aggregate_requires_the_recording_entry_point() {
        let query =
            "sums | where name == 'requests' | aggregate every 1m by point.attributes['service']";
        assert!(RecordingSum::parse(query).is_ok());
        assert!(OplParser::parse(query).is_err());
    }
}
