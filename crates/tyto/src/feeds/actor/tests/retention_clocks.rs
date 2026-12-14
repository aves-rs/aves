use std::collections::HashSet;
use std::sync::Arc;

use super::super::super::database::FeedsStore;
use super::super::super::messages::FeedsResponse;
use super::super::super::retention;
use super::super::super::store_feeds::FeedRow;
use super::super::super::store_items::{IngestRequest, NewItem};
use super::super::super::types::{FeedRetention, RetentionPolicy};
use super::support::{MockFetcher, StubFlows, TestClock, actor_for};

const DAY: i64 = 86_400;

async fn setup(retention: FeedRetention) -> (tempfile::TempDir, FeedsStore, TestClock) {
    let dir = tempfile::tempdir().unwrap();
    let store = FeedsStore::open(dir.path()).await.unwrap();
    store
        .insert_feed(&FeedRow {
            id: "12345678-1234-4234-8234-123456789abc".into(),
            url: "https://example.org/feed".into(),
            interval_seconds: 900,
            enabled: true,
            full_text: true,
            markdown: true,
            retention,
            generation: 0,
            initialized: false,
            next_poll_at: None,
            consecutive_failures: 0,
            backoff_until: None,
            last_outcome: None,
            etag: None,
            last_modified: None,
            last_body_digest: None,
            created_at: 0,
            updated_at: 0,
        })
        .await
        .unwrap();
    (dir, store, TestClock::new(100))
}

fn now(clock: &TestClock) -> i64 {
    (clock.clock())()
}

async fn ingest(
    store: &FeedsStore,
    clock: &TestClock,
    body: &str,
    keys: &[&str],
) -> super::super::super::store_items::IngestResult {
    store
        .ingest(&IngestRequest {
            feed_id: "12345678-1234-4234-8234-123456789abc".into(),
            generation: 0,
            raw: body.as_bytes().to_vec(),
            digest: body.into(),
            fetched_at: now(clock),
            baseline: false,
            items: keys
                .iter()
                .map(|key| NewItem {
                    key: (*key).into(),
                    title: None,
                    article_url: None,
                    published_at: None,
                })
                .collect(),
        })
        .await
        .unwrap()
}

async fn sweep(store: &FeedsStore, clock: &TestClock) -> retention::SweepReport {
    retention::sweep(store, now(clock), &HashSet::new())
        .await
        .unwrap()
}

async fn count(store: &FeedsStore, sql: &str) -> i64 {
    let db = store.connection().await.unwrap();
    let mut rows = db.query(sql, ()).await.unwrap();
    rows.next().await.unwrap().unwrap().get(0).unwrap()
}

#[tokio::test]
async fn unread_default_items_are_not_sweep_candidates() {
    let (_dir, store, clock) = setup(FeedRetention::default()).await;
    let keys: Vec<String> = (0..100).map(|n| format!("item-{n}")).collect();
    let refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    ingest(&store, &clock, "many", &refs).await;
    clock.advance(100 * DAY);
    assert!(store.retention_candidates().await.unwrap().is_empty());
    let report = sweep(&store, &clock).await;
    assert_eq!(report.items_purged, 0);
    assert_eq!(count(&store, "SELECT count(*) FROM feed_items").await, 100);
}

#[tokio::test]
async fn set_purge_excludes_enriching_items_without_artifacts() {
    let (_dir, store, clock) = setup(FeedRetention::default()).await;
    let items = ingest(&store, &clock, "many", &["a", "b", "c"])
        .await
        .new_items;
    let db = store.connection().await.unwrap();
    db.execute("DELETE FROM feed_snapshot_refs", ())
        .await
        .unwrap();
    drop(db);
    let skip = HashSet::from([items[1].item_id.clone()]);
    let report = retention::sweep(&store, now(&clock), &skip).await.unwrap();
    assert_eq!(report.items_purged, 2);
    assert!(
        store
            .get_item_detail(&items[1].item_id)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(count(&store, "SELECT count(*) FROM feed_seen_keys").await, 3);
}

async fn edit_retention(store: &FeedsStore, retention: FeedRetention) {
    let mut feed = store
        .get_feed("12345678-1234-4234-8234-123456789abc")
        .await
        .unwrap()
        .unwrap();
    feed.retention = retention;
    store.update_feed_settings(&feed).await.unwrap();
}

#[tokio::test]
async fn default_unread_and_read_transitions_use_first_read_anchor() {
    let (_dir, store, clock) = setup(FeedRetention::default()).await;
    let id = ingest(&store, &clock, "one", &["key"])
        .await
        .new_items
        .remove(0)
        .item_id;
    clock.advance(100 * DAY);
    assert_eq!(sweep(&store, &clock).await.raw_expired, 0);
    let first = now(&clock);
    assert_eq!(store.mark_read(&id, first).await.unwrap().read_at, Some(first));
    clock.advance(20 * DAY);
    assert_eq!(store.mark_read(&id, now(&clock)).await.unwrap().read_at, Some(first));
    store.mark_unread(&id).await.unwrap();
    clock.advance(40 * DAY);
    assert_eq!(sweep(&store, &clock).await.items_purged, 0);
    let second = now(&clock);
    assert_eq!(store.mark_read(&id, second).await.unwrap().read_at, Some(second));
    clock.advance(30 * DAY - 1);
    assert_eq!(sweep(&store, &clock).await.items_purged, 0);
    clock.advance(1);
    assert_eq!(sweep(&store, &clock).await.items_purged, 1);
}

#[tokio::test]
async fn independent_slots_obey_forever_storage_and_read_policies() {
    let policies = [
        RetentionPolicy::Forever,
        RetentionPolicy::AfterStorageDays { days: 1 },
        RetentionPolicy::AfterMarkReadDays { days: 2 },
    ];
    for rotation in 0..3 {
        let (_dir, store, clock) = setup(FeedRetention {
            raw: policies[rotation],
            html: policies[(rotation + 1) % 3],
            markdown: policies[(rotation + 2) % 3],
        })
        .await;
        let id = ingest(&store, &clock, "one", &["key"])
            .await
            .new_items
            .remove(0)
            .item_id;
        store
            .store_enrichment(
                &id,
                "12345678-1234-4234-8234-123456789abc",
                0,
                Some("html"),
                Some("md"),
                now(&clock),
            )
            .await
            .unwrap();
        clock.advance(DAY / 2);
        store.mark_read(&id, now(&clock)).await.unwrap();
        clock.advance(DAY / 2);
        sweep(&store, &clock).await;
        let (item, raw) = store.get_item_detail(&id).await.unwrap().unwrap();
        let present = [raw.is_some(), item.html.is_some(), item.markdown.is_some()];
        for slot in 0..3 {
            assert_eq!(present[slot], policies[(rotation + slot) % 3] != policies[1]);
        }
        clock.advance(2 * DAY);
        sweep(&store, &clock).await;
        let (item, raw) = store.get_item_detail(&id).await.unwrap().unwrap();
        let present = [raw.is_some(), item.html.is_some(), item.markdown.is_some()];
        for slot in 0..3 {
            assert_eq!(
                present[slot],
                policies[(rotation + slot) % 3] == RetentionPolicy::Forever
            );
        }
    }
}

#[tokio::test]
async fn per_reference_clocks_return_newest_surviving_raw() {
    let (_dir, store, clock) = setup(FeedRetention {
        raw: RetentionPolicy::AfterStorageDays { days: 2 },
        ..Default::default()
    })
    .await;
    let id = ingest(&store, &clock, "old", &["key"])
        .await
        .new_items
        .remove(0)
        .item_id;
    clock.advance(DAY);
    ingest(&store, &clock, "new", &["key"]).await;
    clock.advance(DAY);
    assert_eq!(sweep(&store, &clock).await.raw_expired, 1);
    assert_eq!(
        store.get_item_detail(&id).await.unwrap().unwrap().1,
        Some(b"new".to_vec())
    );
    clock.advance(DAY);
    assert_eq!(sweep(&store, &clock).await.items_purged, 1);
}

#[tokio::test]
async fn read_feed_item_uses_later_reference_after_discovery_expiry() {
    let (dir, store, clock) = setup(FeedRetention {
        raw: RetentionPolicy::AfterStorageDays { days: 2 },
        ..Default::default()
    })
    .await;
    let id = ingest(&store, &clock, "old", &["key"])
        .await
        .new_items
        .remove(0)
        .item_id;
    clock.advance(DAY);
    ingest(&store, &clock, "new", &["key"]).await;
    clock.advance(DAY);
    sweep(&store, &clock).await;
    drop(store);
    let mut actor = actor_for(
        &dir,
        Arc::new(MockFetcher::default()),
        Arc::new(StubFlows::default()),
        clock,
    )
    .await;
    let FeedsResponse::Item { item } = actor.read_feed_item(id.parse().unwrap()).await.unwrap() else {
        panic!("expected item")
    };
    assert_eq!(item.raw_xml, Some(b"new".to_vec()));
    assert_eq!(item.summary.read_at, None);
}

#[tokio::test]
async fn shared_snapshot_lives_until_last_reference_and_empty_uses_fetch_clock() {
    let (_dir, store, clock) = setup(FeedRetention {
        raw: RetentionPolicy::AfterMarkReadDays { days: 1 },
        ..Default::default()
    })
    .await;
    let mut items = ingest(&store, &clock, "shared", &["a", "b"])
        .await
        .new_items;
    let a = items.remove(0).item_id;
    let b = items.remove(0).item_id;
    store.mark_read(&a, now(&clock)).await.unwrap();
    clock.advance(DAY);
    sweep(&store, &clock).await;
    assert_eq!(count(&store, "SELECT count(*) FROM feed_snapshots").await, 1);
    store.mark_read(&b, now(&clock)).await.unwrap();
    clock.advance(DAY);
    assert_eq!(sweep(&store, &clock).await.snapshots_deleted, 1);
    ingest(&store, &clock, "empty", &[]).await;
    clock.advance(DAY - 1);
    assert_eq!(sweep(&store, &clock).await.snapshots_deleted, 0);
    clock.advance(1);
    assert_eq!(sweep(&store, &clock).await.snapshots_deleted, 1);
    assert!(ingest(&store, &clock, "empty", &[]).await.unchanged);
    assert_eq!(count(&store, "SELECT count(*) FROM feed_snapshots").await, 0);
}

#[tokio::test]
async fn expired_raw_and_purged_items_never_resurrect_on_poll_or_policy_edit() {
    let (_dir, store, clock) = setup(FeedRetention {
        raw: RetentionPolicy::AfterStorageDays { days: 1 },
        html: RetentionPolicy::Forever,
        markdown: RetentionPolicy::Forever,
    })
    .await;
    let id = ingest(&store, &clock, "one", &["key"])
        .await
        .new_items
        .remove(0)
        .item_id;
    store
        .store_enrichment(
            &id,
            "12345678-1234-4234-8234-123456789abc",
            0,
            Some("keep"),
            None,
            now(&clock),
        )
        .await
        .unwrap();
    clock.advance(DAY);
    sweep(&store, &clock).await;
    assert!(
        store
            .get_item_detail(&id)
            .await
            .unwrap()
            .unwrap()
            .0
            .raw_expired
    );
    edit_retention(
        &store,
        FeedRetention {
            raw: RetentionPolicy::Forever,
            html: RetentionPolicy::Forever,
            markdown: RetentionPolicy::Forever,
        },
    )
    .await;
    store.mark_unread(&id).await.unwrap();
    assert!(ingest(&store, &clock, "one", &["key"]).await.unchanged);
    ingest(&store, &clock, "two", &["key"]).await;
    assert_eq!(count(&store, "SELECT count(*) FROM feed_snapshot_refs").await, 0);
    store.clear_html(&id).await.unwrap();
    sweep(&store, &clock).await;
    assert!(store.get_item_detail(&id).await.unwrap().is_none());
    assert!(
        ingest(&store, &clock, "three", &["key"])
            .await
            .new_items
            .is_empty()
    );
    assert_eq!(count(&store, "SELECT count(*) FROM feed_seen_keys").await, 1);
    assert_eq!(count(&store, "SELECT count(*) FROM feed_items").await, 0);
}

#[tokio::test]
async fn policy_edits_retime_only_surviving_artifacts() {
    let (_dir, store, clock) = setup(FeedRetention {
        raw: RetentionPolicy::Forever,
        html: RetentionPolicy::AfterStorageDays { days: 1 },
        markdown: RetentionPolicy::Forever,
    })
    .await;
    let id = ingest(&store, &clock, "one", &["key"])
        .await
        .new_items
        .remove(0)
        .item_id;
    store
        .store_enrichment(
            &id,
            "12345678-1234-4234-8234-123456789abc",
            0,
            Some("html"),
            Some("md"),
            now(&clock),
        )
        .await
        .unwrap();
    clock.advance(2 * DAY);
    sweep(&store, &clock).await;
    edit_retention(
        &store,
        FeedRetention {
            raw: RetentionPolicy::AfterStorageDays { days: 1 },
            html: RetentionPolicy::Forever,
            markdown: RetentionPolicy::Forever,
        },
    )
    .await;
    sweep(&store, &clock).await;
    let (item, raw) = store.get_item_detail(&id).await.unwrap().unwrap();
    assert!(raw.is_none() && item.html.is_none());
    assert_eq!(item.markdown.as_deref(), Some("md"));
}

#[tokio::test]
async fn disable_preserves_data_and_delete_removes_every_feed_row() {
    let (_dir, store, clock) = setup(FeedRetention::default()).await;
    let id = ingest(&store, &clock, "one", &["key"])
        .await
        .new_items
        .remove(0)
        .item_id;
    store
        .store_enrichment(
            &id,
            "12345678-1234-4234-8234-123456789abc",
            0,
            Some("html"),
            Some("md"),
            now(&clock),
        )
        .await
        .unwrap();
    store
        .set_enabled("12345678-1234-4234-8234-123456789abc", false, None, now(&clock))
        .await
        .unwrap();
    assert!(store.get_item_detail(&id).await.unwrap().is_some());
    for table in [
        "feeds",
        "feed_items",
        "feed_snapshots",
        "feed_snapshot_refs",
        "feed_seen_keys",
    ] {
        assert_eq!(count(&store, &format!("SELECT count(*) FROM {table}")).await, 1);
    }
    assert!(
        store
            .delete_feed("12345678-1234-4234-8234-123456789abc")
            .await
            .unwrap()
    );
    for table in [
        "feeds",
        "feed_items",
        "feed_snapshots",
        "feed_snapshot_refs",
        "feed_seen_keys",
    ] {
        assert_eq!(count(&store, &format!("SELECT count(*) FROM {table}")).await, 0);
    }
}

#[tokio::test]
async fn inflight_skip_defers_purge_and_late_enrichment_is_noop() {
    let (_dir, store, clock) = setup(FeedRetention {
        raw: RetentionPolicy::AfterStorageDays { days: 1 },
        ..Default::default()
    })
    .await;
    let id = ingest(&store, &clock, "one", &["key"])
        .await
        .new_items
        .remove(0)
        .item_id;
    clock.advance(DAY);
    let skip = HashSet::from([id.clone()]);
    assert_eq!(
        retention::sweep(&store, now(&clock), &skip)
            .await
            .unwrap()
            .items_purged,
        0
    );
    assert!(
        store
            .get_item_detail(&id)
            .await
            .unwrap()
            .unwrap()
            .1
            .is_some()
    );
    assert_eq!(sweep(&store, &clock).await.items_purged, 1);
    assert!(
        !store
            .store_enrichment(
                &id,
                "12345678-1234-4234-8234-123456789abc",
                0,
                Some("late"),
                Some("late"),
                now(&clock)
            )
            .await
            .unwrap()
    );
    assert!(store.get_item_detail(&id).await.unwrap().is_none());
}
