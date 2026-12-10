// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use otel_arrow_dfe_pdata::proto::opentelemetry::{
    common::v1::{KeyValue, any_value},
    metrics::v1::{AggregationTemporality, metric, number_data_point},
};
use otel_arrow_dfe_pdata::testing::round_trip::decode_metrics;
use std::net::Ipv4Addr;

const PEER: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

mod gauges;

/// Scenario: A StatsD cell is encoded, sent over loopback UDP and admitted by a fresh receiver of the same dialect at a later boundary.
/// Guarantees: Plain and tagged, sampled DogStatsD counts (including zero) survive, while the remote peer and cell time come from the new receipt.
#[cfg(feature = "statsd")]
#[tokio::test]
async fn encoder_round_trips_counter_meaning_over_udp() {
    use otel_arrow_dfe_pdata_codec::{
        CodecService, EncodingPlan,
        builtins::{DOGSTATSD_V11_ENCODING, STATSD_ENCODING},
    };
    use tokio::net::UdpSocket;
    let codecs = CodecService::new().unwrap();
    let listener = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let sender = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let old_peer = IpAddr::from([192, 0, 2, 7]);
    for (dialect, encoding, input, expected) in [
        (
            Dialect::Statsd,
            STATSD_ENCODING,
            &b"requests:9007199254740993|c"[..],
            BTreeMap::from([((PEER.to_string(), vec![]), 9_007_199_254_740_993)]),
        ),
        (
            Dialect::DogStatsdV11,
            DOGSTATSD_V11_ENCODING,
            &b"requests:3:4|c|@0.5|#service:api\nrequests:0|c|#service:idle"[..],
            BTreeMap::from([
                (
                    (PEER.to_string(), vec![("service".into(), "api".into())]),
                    14,
                ),
                (
                    (PEER.to_string(), vec![("service".into(), "idle".into())]),
                    0,
                ),
            ]),
        ),
    ] {
        let mut old = CounterIngress::new(dialect);
        assert_eq!(
            old.observe(old_peer, CELL_NS, input).unwrap().accepted,
            expected.len()
        );
        let mut batch = old.flush_next(CELL_NS).unwrap().unwrap().into();
        let plan = EncodingPlan::resolve(codecs.registry(), &encoding, Default::default()).unwrap();
        let wire = codecs.encode_bytes(&mut batch, &plan).unwrap();
        assert_eq!(
            sender
                .send_to(&wire, listener.local_addr().unwrap())
                .await
                .unwrap(),
            wire.len()
        );
        let mut buf = [0; MAX_DATAGRAM_BYTES + 1];
        let (n, peer) = tokio::time::timeout(
            std::time::Duration::from_secs(60),
            listener.recv_from(&mut buf),
        )
        .await
        .expect("counter datagram on loopback")
        .unwrap();
        assert_eq!(peer, sender.local_addr().unwrap());
        let mut fresh = CounterIngress::new(dialect);
        let end = 3 * CELL_NS;
        assert_eq!(
            fresh.observe(peer.ip(), end, &buf[..n]).unwrap(),
            LineCounts {
                accepted: expected.len(),
                ..Default::default()
            }
        );
        assert_eq!(
            counts_at(fresh.flush_next(end).unwrap().unwrap(), end),
            expected
        );
    }
}

fn text(attr: &KeyValue) -> &str {
    let Some(any_value::Value::StringValue(value)) =
        attr.value.as_ref().and_then(|v| v.value.as_ref())
    else {
        panic!("expected a string attribute");
    };
    value
}

pub(super) fn counts_at(
    batch: Metrics,
    end: u64,
) -> BTreeMap<(String, Vec<(String, String)>), i64> {
    let mut rows = BTreeMap::new();
    for r in decode_metrics(batch.into()).resource_metrics {
        let resource = r.resource.unwrap();
        let [peer] = resource.attributes.as_slice() else {
            panic!("expected one resource attribute")
        };
        assert_eq!(peer.key, "network.peer.address");
        for s in r.scope_metrics {
            assert_eq!(s.scope.unwrap().name, "statsd");
            for m in s.metrics {
                assert_eq!((m.name.as_str(), m.unit.as_str()), ("requests", "1"));
                let Some(metric::Data::Sum(sum)) = m.data else {
                    panic!("expected a sum")
                };
                assert!(sum.is_monotonic);
                assert_eq!(
                    sum.aggregation_temporality,
                    AggregationTemporality::Delta as i32
                );
                for p in sum.data_points {
                    assert_eq!(
                        (p.start_time_unix_nano, p.time_unix_nano),
                        (end - CELL_NS, end)
                    );
                    let Some(number_data_point::Value::AsInt(count)) = p.value else {
                        panic!("expected an integer")
                    };
                    let mut tags: Vec<_> = p
                        .attributes
                        .iter()
                        .map(|a| (a.key.clone(), text(a).to_owned()))
                        .collect();
                    tags.sort();
                    assert!(rows.insert((text(peer).to_owned(), tags), count).is_none());
                }
            }
        }
    }
    rows
}

/// Scenario: Two senders report packed, sampled and zero counts; tag order changes and the next arrival falls one nanosecond past the boundary.
/// Guarantees: Native OTAP distinguishes senders, retains all point tags, combines equivalent series, and uses receipt intervals even when flush is delayed.
#[test]
fn assigns_right_closed_cells_and_preserves_series() {
    let mut ingress = CounterIngress::new(Dialect::DogStatsdV11);
    let end = 2 * CELL_NS;
    let other = IpAddr::from([127, 0, 0, 2]);
    for (peer, at, line) in [
        (
            PEER,
            end - 1,
            &b"requests:3::4|c|@0.5|#zone:x,service:api"[..],
        ),
        (PEER, end, b"requests:0.25|c|#service:api,zone:x|@.25"),
        (other, end, b"requests:0|c|#service:api,zone:x"),
        (PEER, end + 1, b"requests:2|c|#service:api"),
    ] {
        assert_eq!(ingress.observe(peer, at, line).unwrap().accepted, 1);
    }
    assert!(ingress.flush_next(end - 1).unwrap().is_none());
    let first = ingress.flush_next(end + 4 * CELL_NS).unwrap().unwrap();
    let labels = vec![
        ("service".into(), "api".into()),
        ("zone".into(), "x".into()),
    ];
    assert_eq!(
        counts_at(first, end),
        BTreeMap::from([
            ((PEER.to_string(), labels.clone()), 15),
            ((other.to_string(), labels), 0)
        ])
    );
    assert!(matches!(
        ingress.observe(PEER, end, b"requests:1|c"),
        Err(CounterIngressError::Closed)
    ));
    let second = ingress.flush_next(end + 4 * CELL_NS).unwrap().unwrap();
    assert_eq!(
        counts_at(second, end + CELL_NS),
        BTreeMap::from([(
            (PEER.to_string(), vec![("service".into(), "api".into())]),
            2
        )])
    );
    assert!(ingress.flush_next(end + 4 * CELL_NS).unwrap().is_none());
}

/// Scenario: Both grammars receive dialect extensions, non-integral weights, malformed packed tails, and a count at the i64 limit.
/// Guarantees: Refusals apply none of a line, retain exact integers above 2^53, and leave neighboring valid lines and earlier totals intact.
#[test]
fn validates_before_mutating_a_counter() {
    let mut plain = CounterIngress::new(Dialect::Statsd);
    let counts = plain
        .observe(
            PEER,
            CELL_NS,
            b"requests:3:4|c\nrequests:5|c|#service:api\nrequests:10|g\nrequests:3|c|@0.5\r\n",
        )
        .unwrap();
    assert_eq!(
        counts,
        LineCounts {
            accepted: 1,
            unsupported: 3,
            ..Default::default()
        }
    );
    assert_eq!(
        counts_at(plain.flush_next(CELL_NS).unwrap().unwrap(), CELL_NS),
        BTreeMap::from([((PEER.to_string(), vec![]), 6)])
    );

    let mut dog = CounterIngress::new(Dialect::DogStatsdV11);
    for bad in [
        "3:oops",
        "3:NaN",
        ":",
        "1:-1",
        "3:0.5",
        "9223372036854775808",
        "9223372036854775807:1",
    ] {
        assert_eq!(
            dog.observe(PEER, 1, format!("requests:{bad}|c").as_bytes())
                .unwrap()
                .invalid,
            1
        );
    }
    assert!(dog.next_cell_end().is_none());
    let packet = b"requests:10|c|@0\nrequests:1|c|@0.3\nrequests:1|c|#a:x,a:y\nrequests:\xff|c\nrequests:9223372036854775807|c\nrequests:1|c";
    assert_eq!(
        dog.observe(PEER, 1, packet).unwrap(),
        LineCounts {
            accepted: 1,
            invalid: 5,
            ..Default::default()
        }
    );
    let only = dog.flush_next(CELL_NS).unwrap().unwrap();
    assert_eq!(
        counts_at(only, CELL_NS),
        BTreeMap::from([((PEER.to_string(), vec![]), i64::MAX)])
    );
}

/// Scenario: Whole packets, packed lines, active intervals and the number of series each exceed their own limit.
/// Guarantees: An over-limit packet contributes no prefix; at capacity an existing series can still advance, and closing an interval frees space.
#[test]
fn refuses_growth_without_evicting_accepted_counts() {
    let mut ingress = CounterIngress::new(Dialect::DogStatsdV11);
    let mut large = b"n:7|c\n".to_vec();
    large.resize(MAX_DATAGRAM_BYTES + 1, b'x');
    assert!(matches!(
        ingress.observe(PEER, 1, &large),
        Err(CounterIngressError::DatagramTooLarge)
    ));
    assert!(matches!(
        ingress.observe(PEER, 1, &b"n:7|c\n".repeat(MAX_LINES + 1)),
        Err(CounterIngressError::TooManyLines)
    ));
    let packed = format!("n:{}1|c", "1:".repeat(32));
    assert_eq!(
        ingress.observe(PEER, 1, packed.as_bytes()).unwrap().limited,
        1
    );
    assert!(ingress.next_cell_end().is_none());
    for i in 0..MAX_SERIES {
        let line = format!("n:1|c|#id:{i}");
        assert_eq!(
            ingress.observe(PEER, 1, line.as_bytes()).unwrap().accepted,
            1
        );
    }
    assert_eq!(
        ingress
            .observe(PEER, 1, b"n:9|c|#id:new\nn:3|c|#id:0")
            .unwrap(),
        LineCounts {
            accepted: 1,
            limited: 1,
            ..Default::default()
        }
    );
    assert_eq!(
        ingress.cells[&CELL_NS].senders[&PEER].counters["n"]["id:0"],
        4
    );
    assert_eq!(
        ingress
            .observe(PEER, 2 * CELL_NS, b"n:2|c")
            .unwrap()
            .accepted,
        1
    );
    assert_eq!(
        ingress
            .observe(PEER, 3 * CELL_NS, b"n:3|c")
            .unwrap()
            .limited,
        1
    );
    assert!(ingress.flush_next(CELL_NS).unwrap().is_some());
    assert_eq!(
        ingress
            .observe(PEER, 3 * CELL_NS, b"n:3|c")
            .unwrap()
            .accepted,
        1
    );
}
