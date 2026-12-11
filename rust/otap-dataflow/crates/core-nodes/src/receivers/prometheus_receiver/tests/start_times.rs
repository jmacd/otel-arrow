// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use arrow::array::{Array, AsArray};
use arrow::datatypes::{Float64Type, TimestampNanosecondType};
use otel_arrow_dfe_pdata::schema::consts::{DOUBLE_VALUE, TIME_UNIX_NANO};
use tokio::io::{AsyncBufReadExt, BufReader};

async fn scrape(
    scraper: &mut TargetScraper,
    listener: &TcpListener,
    body: &str,
) -> Vec<(f64, Option<i64>, i64)> {
    let target = Url::parse(&format!(
        "http://{}/metrics",
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let mut h = build_test_harness(4);
    let serve = async {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = BufReader::new(socket);
        let mut header = String::new();
        loop {
            header.clear();
            assert!(socket.read_line(&mut header).await.unwrap() > 0);
            if header == "\r\n" {
                break;
            }
        }
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/openmetrics-text; version=1.0.0; charset=utf-8\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        socket
            .get_mut()
            .write_all(response.as_bytes())
            .await
            .unwrap();
    };
    let mut telemetry = None;
    let (_, outcome) = tokio::time::timeout(Duration::from_secs(60), async {
        tokio::join!(
            serve,
            scraper.scrape_target(&target, &mut h.ctrl_chan, &h.effect_handler, &mut telemetry)
        )
    })
    .await
    .expect("loopback scrape did not complete");
    assert!(outcome.is_continue());
    let mut rows = Vec::new();
    while let Ok(pdata) = h.out_rx.try_recv() {
        let points = pdata
            .payload_ref()
            .otap_ref()
            .unwrap()
            .get(ArrowPayloadType::NumberDataPoints)
            .unwrap();
        let starts = points
            .column_by_name(START_TIME_UNIX_NANO)
            .map(|a| a.as_primitive::<TimestampNanosecondType>());
        let ends = points
            .column_by_name(TIME_UNIX_NANO)
            .unwrap()
            .as_primitive::<TimestampNanosecondType>();
        let values = points
            .column_by_name(DOUBLE_VALUE)
            .unwrap()
            .as_primitive::<Float64Type>();
        for (i, value) in values.iter().enumerate() {
            rows.push((
                value.unwrap(),
                starts.and_then(|a| a.is_valid(i).then(|| a.value(i))),
                ends.value(i),
            ));
        }
    }
    rows.sort_by(|a, b| a.0.total_cmp(&b.0));
    rows
}

/// Scenario: One counter reports `_created` alongside two without it. Later its value drops and it omits `_created`, while the other series disappear.
/// Guarantees: Whole and chunked scrapes preserve only reported starts and current samples, independently of the measurement timestamp policy.
#[tokio::test]
async fn forwards_only_current_start_evidence() {
    const FIRST: &str = concat!(
        "# TYPE calls counter\n",
        "calls_total{writer=\"a\"} 900 120.0\n",
        "calls_total{writer=\"b\"} 42\n",
        "calls_total{writer=\"c\"} 5 140.0\n",
        "calls_created{writer=\"c\"} 110.0\n",
        "# EOF\n",
    );
    const NEXT: &str = "# TYPE calls counter\ncalls_total{writer=\"c\"} 2 160.0\n# EOF\n";
    const SEC: i64 = 1_000_000_000;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    for limit in [0, 1] {
        for honor in [true, false] {
            let mut scraper = TargetScraper::new(
                &Config {
                    max_data_points_per_batch: limit,
                    honor_timestamps: honor,
                    ..Config::default()
                },
                test_node("prometheus"),
            )
            .unwrap();
            let rows = scrape(&mut scraper, &listener, FIRST).await;
            let [created, untimestamped, unknown] = rows.as_slice() else {
                panic!("expected all three samples: {rows:?}")
            };
            let scrape_ns = untimestamped.2;
            assert!(scrape_ns > 0);
            assert_eq!(
                *created,
                (
                    5.0,
                    Some(110 * SEC),
                    if honor { 140 * SEC } else { scrape_ns }
                )
            );
            assert_eq!(*untimestamped, (42.0, None, scrape_ns));
            assert_eq!(
                *unknown,
                (900.0, None, if honor { 120 * SEC } else { scrape_ns })
            );
            let rows = scrape(&mut scraper, &listener, NEXT).await;
            let [(value, start, end)] = rows.as_slice() else {
                panic!("expected only the reported counter: {rows:?}")
            };
            assert_eq!((*value, *start), (2.0, None));
            if honor {
                assert_eq!(*end, 160 * SEC);
            }
        }
    }
}
