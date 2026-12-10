// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;

fn input(dialect: Dialect) -> StatsdIngress {
    StatsdIngress::with_gauge_units(
        dialect,
        GaugeUnits::try_from(BTreeMap::from([("level".into(), "Cel".into())])).unwrap(),
    )
}

// This oracle reads the exported metric descriptor and point, not the running level table.
fn gauges(batch: Metrics) -> BTreeMap<(String, String), (u64, f64)> {
    let mut values = BTreeMap::new();
    for r in decode_metrics(batch.into()).resource_metrics {
        let peer = text(&r.resource.unwrap().attributes[0]).to_owned();
        for scope in r.scope_metrics {
            assert_eq!(scope.scope.unwrap().name, "statsd");
            for m in scope.metrics {
                assert_eq!((m.name.as_str(), m.unit.as_str()), ("level", "Cel"));
                let Some(metric::Data::Gauge(g)) = m.data else {
                    panic!("expected a Gauge")
                };
                for p in g.data_points {
                    assert_eq!((p.start_time_unix_nano, p.flags), (0, 0));
                    let Some(number_data_point::Value::AsDouble(n)) = p.value else {
                        panic!("expected gauge level")
                    };
                    let mut tags: Vec<_> = p
                        .attributes
                        .iter()
                        .map(|a| format!("{}:{}", a.key, text(a)))
                        .collect();
                    tags.sort_unstable();
                    assert!(
                        values
                            .insert((peer.clone(), tags.join(",")), (p.time_unix_nano, n))
                            .is_none()
                    );
                }
            }
        }
    }
    values
}

/// Scenario: Two peers and multiple tag sets report gauges across two still-open cells; packed values, same-time lines and reordered tags update one series.
/// Guarantees: Each cell emits only the last observation per writer and tag set at its actual receipt time; later levels never alter a pending cell and idle series emit nothing.
#[test]
fn packed_updates_keep_independent_receipt_time_observations() {
    let mut ingress = input(Dialect::DogStatsdV11);
    let b = IpAddr::from([127, 0, 0, 2]);
    for (peer, at, packet, lines) in [
        (
            PEER,
            1,
            &b"level:10.5::+2:-3|g|#id:a,zone:w\nlevel:30|g|#id:b"[..],
            2,
        ),
        (b, 2, &b"level:100|g|#zone:w,id:a"[..], 1),
        (b, 1, &b"level:+4|g|#zone:w,id:a"[..], 1),
        (
            PEER,
            CELL_NS - 3,
            &b"level:+.5|g|#zone:w,id:a\nlevel:-1|g|#id:a,zone:w"[..],
            2,
        ),
        (PEER, CELL_NS + 2, &b"level:-12|g|#id:a,zone:w"[..], 1),
    ] {
        assert_eq!(ingress.observe(peer, at, packet).unwrap().accepted, lines);
    }
    assert_eq!(
        ingress
            .observe(PEER, CELL_NS, b"level:5|g|#id:a,zone:w")
            .unwrap()
            .invalid,
        1
    );
    let first = gauges(ingress.flush_next(2 * CELL_NS).unwrap().unwrap());
    assert_eq!(
        first,
        BTreeMap::from([
            ((PEER.to_string(), "id:a,zone:w".into()), (CELL_NS - 3, 9.0)),
            ((PEER.to_string(), "id:b".into()), (1, 30.0)),
            ((b.to_string(), "id:a,zone:w".into()), (1, 104.0)),
        ])
    );
    let next = gauges(ingress.flush_next(2 * CELL_NS).unwrap().unwrap());
    assert_eq!(
        next,
        BTreeMap::from([(
            (PEER.to_string(), "id:a,zone:w".into()),
            (CELL_NS + 2, -3.0)
        )])
    );
    assert!(ingress.flush_next(4 * CELL_NS).unwrap().is_none());
    assert_eq!(
        ingress
            .observe(PEER, 4 * CELL_NS + 1, b"level:+1|g|#id:b")
            .unwrap()
            .accepted,
        1
    );
    assert_eq!(
        gauges(ingress.flush_next(5 * CELL_NS).unwrap().unwrap())
            [&(PEER.to_string(), "id:b".into())],
        (4 * CELL_NS + 1, 31.0)
    );
}

/// Scenario: A signed update has no base or follows an invalid packed tail, a sample rate, a descriptor mismatch or overflow.
/// Guarantees: A failed line changes neither the pending observation nor its future baseline, including after restart; independent valid lines still apply.
#[test]
fn rejects_unknown_bases_and_invalid_lines_atomically() {
    let mut g = input(Dialect::DogStatsdV11);
    assert_eq!(
        g.observe(PEER, 1, b"level:+1:20|g")
            .unwrap()
            .unknown_gauge_base,
        1
    );
    assert!(g.next_cell_end().is_none());
    assert_eq!(g.observe(PEER, 2, b"level:5|g|#id:a").unwrap().accepted, 1);
    assert_eq!(
        g.observe(PEER, 3, b"level:+1|g|#id:b")
            .unwrap()
            .unknown_gauge_base,
        1
    );
    assert_eq!(
        g.observe(IpAddr::from([127, 0, 0, 2]), 3, b"level:+1|g|#id:a")
            .unwrap()
            .unknown_gauge_base,
        1
    );
    assert_eq!(g.observe(PEER,4,b"level:2:+3:no|g|#id:a\nlevel:1e308:+1e308|g|#id:a\nlevel::|g|#id:a\nlevel:NaN|g|#id:a\nlevel:1|g|@1\nlevel:1|c\nother:2|g\nlevel:+1|g|#id:a").unwrap(),LineCounts{
        invalid:4, unsupported:3,accepted:1,..Default::default()
    });
    let too_many = format!("level:{}1|g|#id:a", "1:".repeat(32));
    assert_eq!(g.observe(PEER, 5, too_many.as_bytes()).unwrap().limited, 1);
    assert_eq!(
        gauges(g.flush_next(CELL_NS).unwrap().unwrap()),
        BTreeMap::from([((PEER.to_string(), "id:a".into()), (4, 6.0))])
    );
    let mut restarted = input(Dialect::Statsd);
    assert_eq!(
        restarted
            .observe(
                PEER,
                CELL_NS + 1,
                b"level:-1|g\nlevel:1:2|g\nlevel:1|g|#id:a\nlevel:0|g\nlevel:-2.5|g"
            )
            .unwrap(),
        LineCounts {
            unknown_gauge_base: 1,
            unsupported: 2,
            accepted: 2,
            ..Default::default()
        }
    );
    assert_eq!(
        gauges(restarted.flush_next(2 * CELL_NS).unwrap().unwrap()),
        BTreeMap::from([((PEER.to_string(), String::new()), (CELL_NS + 1, -2.5))])
    );
}

/// Scenario: Gauges fill the persistent level table and counters fill a later cell before an existing gauge receives another adjustment.
/// Guarantees: Neither pressure limit evicts a gauge nor advances its level on refusal; the next admitted adjustment uses the last accepted observation.
#[test]
fn capacity_refusals_preserve_established_levels() {
    let mut g = input(Dialect::DogStatsdV11);
    for i in 0..MAX_SERIES {
        assert_eq!(
            g.observe(PEER, 1, format!("level:7|g|#id:{i}").as_bytes())
                .unwrap()
                .accepted,
            1
        );
    }
    let _ = g.flush_next(CELL_NS).unwrap().unwrap();
    assert_eq!(
        g.observe(PEER, CELL_NS + 1, b"level:10|g|#id:new")
            .unwrap()
            .limited,
        1
    );
    assert!(g.next_cell_end().is_none());
    for i in 0..MAX_SERIES {
        assert_eq!(
            g.observe(PEER, CELL_NS + 2, format!("n:1|c|#id:{i}").as_bytes())
                .unwrap()
                .accepted,
            1
        );
    }
    assert_eq!(
        g.observe(PEER, CELL_NS + 3, b"level:+10|g|#id:0")
            .unwrap()
            .limited,
        1
    );
    let _ = g.flush_next(2 * CELL_NS).unwrap().unwrap();
    assert_eq!(
        g.observe(
            PEER,
            2 * CELL_NS + 1,
            b"level:+1|g|#id:0\nlevel:+1|g|#id:new"
        )
        .unwrap(),
        LineCounts {
            accepted: 1,
            unknown_gauge_base: 1,
            ..Default::default()
        }
    );
    assert_eq!(
        gauges(g.flush_next(3 * CELL_NS).unwrap().unwrap()),
        BTreeMap::from([((PEER.to_string(), "id:0".into()), (2 * CELL_NS + 1, 8.0))])
    );
}
