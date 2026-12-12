// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;

/// Scenario: Two writers expire at one delayed clock check. One returns, the other's pull visibility expires, and an exporter loses the batch ACK before restart.
/// Guarantees: Independent pulls do not consume either marker; the whole original decision is retried unchanged, and only its saved ACK selects the next decision.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn pulls_and_retries_share_immutable_decisions() {
    let parent = tempfile::tempdir().unwrap();
    let config = QuiverConfig::builder()
        .data_dir(parent.path().join("input"))
        .build()
        .unwrap();
    let mut journal = InputJournal::create(config.clone(), 42, 256 << 20)
        .await
        .unwrap();
    let first = admit(
        &mut journal,
        100,
        vec![batch("c", "/", 20, 7.0, 0), batch("b", "/", 20, 5.0, 0)],
    )
    .await;
    let decision = admit(&mut journal, 115, vec![cutoff(1000)]).await;
    let original = journal
        .evaluate_counter_timeouts(decision, "calls", "1")
        .await
        .unwrap();
    let ttl = NonZeroU64::new(5).unwrap();
    let first_batch = original.next_batch(None).unwrap().unwrap();
    let markers: Vec<_> = first_batch.markers().collect();
    assert_eq!(
        markers
            .iter()
            .map(|m| m.contributor.instance.as_str())
            .collect::<Vec<_>>(),
        ["b", "c"]
    );
    assert!(markers.iter().all(|m| m.decision == decision
        && m.deadline_unix_nano == 110
        && m.detected_unix_nano == 115));
    for _ in 0..2 {
        assert_eq!(original.visible(ttl).collect::<Vec<_>>(), markers);
    }
    let returned = admit(&mut journal, 116, vec![batch("b", "/", 30, 8.0, 0)]).await;
    let end_visibility = admit(&mut journal, 120, vec![cutoff(2000)]).await;
    let second = admit(&mut journal, 126, vec![cutoff(3000)]).await;
    drop(journal);
    let mut journal = InputJournal::resume(config, 42, 256 << 20).await.unwrap();
    let open = journal
        .evaluate_counter_timeouts(returned, "calls", "1")
        .await
        .unwrap();
    assert_eq!(open.visible(ttl).collect::<Vec<_>>(), [markers[1]]);
    let expired = journal
        .evaluate_counter_timeouts(end_visibility, "calls", "1")
        .await
        .unwrap();
    assert_eq!(expired.visible(ttl).count(), 0);
    let later = journal
        .evaluate_counter_timeouts(second, "calls", "1")
        .await
        .unwrap();
    let retry = later.next_batch(None).unwrap().unwrap();
    assert_eq!(retry.markers().collect::<Vec<_>>(), markers);
    assert_eq!(retry.cursor(), first_batch.cursor());
    let ack: CounterTimeoutCursor =
        serde_json::from_slice(&serde_json::to_vec(&retry.cursor()).unwrap()).unwrap();
    let next = later.next_batch(Some(&ack)).unwrap().unwrap();
    assert_eq!(
        next.markers()
            .map(|m| (m.contributor.instance.as_str(), m.decision))
            .collect::<Vec<_>>(),
        [("b", second)]
    );
    assert!(later.next_batch(Some(&next.cursor())).unwrap().is_none());
    assert_eq!(original.visible(ttl).collect::<Vec<_>>(), markers);

    let older = journal
        .evaluate_counter_timeouts(first, "calls", "1")
        .await
        .unwrap();
    assert!(older.next_batch(Some(&ack)).is_err());
    let other = journal
        .evaluate_counter_timeouts(second, "calls", "s")
        .await
        .unwrap();
    assert!(other.next_batch(Some(&ack)).is_err());
}
