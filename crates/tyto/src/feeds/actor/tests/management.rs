use std::sync::Arc;

use aves::flow::{FlowId, FlowTriggerRecord};
use aves::utils::uuid::SpectaUuid;
use serde_json::json;
use uuid::Uuid;

use super::super::super::error::FeedsError;
use super::super::super::fetch::FetchOutcome;
use super::super::super::messages::{FeedsRequest, FeedsRequestPayload as Request, FeedsResponse};
use super::super::super::retention;
use super::super::super::types::{EditFeed, FeedEnrichment, NewFeed};
use super::super::{Actor, InFlightPoll};
use super::support::{MockFetcher, StubFlows, TestClock, actor_for, pump, pump_until_gated, request};

const URL: &str = "https://example.org/feed";
const NEW_URL: &str = "https://example.org/new";
const ARTICLE: &str = "https://example.org/article";

fn body(id: &str) -> Vec<u8> {
    format!("<rss version=\"2.0\"><channel><title>Feed</title><link>https://example.org/</link><description>Feed</description><item><guid>{id}</guid><title>Title</title><link>{ARTICLE}</link></item></channel></rss>").into_bytes()
}

fn fetched(url: &str, body: Vec<u8>) -> Result<FetchOutcome, super::super::super::fetch::FetchError> {
    Ok(FetchOutcome::Fetched {
        body,
        etag: Some("etag".into()),
        last_modified: Some("date".into()),
        final_url: url.parse().unwrap(),
    })
}

fn new_feed(full_text: bool) -> NewFeed {
    NewFeed {
        url: URL.into(),
        interval_seconds: None,
        enabled: None,
        enrichment: FeedEnrichment {
            full_text,
            markdown: false,
        },
        retention: None,
    }
}

fn edit() -> EditFeed {
    EditFeed {
        url: None,
        interval_seconds: None,
        enrichment: None,
        retention: None,
    }
}

async fn create(actor: &mut Actor, full_text: bool) -> SpectaUuid {
    match request(
        actor,
        Request::CreateFeed {
            input: new_feed(full_text),
        },
    )
    .await
    .unwrap()
    {
        FeedsResponse::Feed { feed } => feed.id,
        _ => panic!("expected feed"),
    }
}

async fn items(actor: &mut Actor, id: SpectaUuid, limit: u32) -> Vec<super::super::super::types::FeedItemSummary> {
    match request(
        actor,
        Request::ListFeedItems {
            feed_id: id,
            offset: 0,
            limit,
        },
    )
    .await
    .unwrap()
    {
        FeedsResponse::Items { items } => items,
        _ => panic!("expected items"),
    }
}

async fn detail(actor: &mut Actor, id: SpectaUuid) -> super::super::super::types::FeedItemDetail {
    match request(actor, Request::ReadFeedItem { item_id: id })
        .await
        .unwrap()
    {
        FeedsResponse::Item { item } => item,
        _ => panic!("expected item"),
    }
}

fn trigger(flows: &StubFlows, feed_id: SpectaUuid) {
    flows.set_triggers(vec![FlowTriggerRecord {
        trigger_id: Uuid::new_v4(),
        flow_id: FlowId(Uuid::new_v4()),
        revision: 1,
        adapter_kind: "feeds".into(),
        adapter_config: json!({"feed_id": feed_id.0}),
        state: json!({}),
        enabled: true,
        next_fire_at: None,
        last_fired_at: None,
    }]);
}

async fn start(actor: &mut Actor) {
    request(actor, Request::StartServer).await.unwrap();
    pump(actor).await;
}

async fn restart(actor: &mut Actor, old_epoch: u64) {
    request(actor, Request::StopServer).await.unwrap();
    start(actor).await;
    assert_ne!(actor.epoch, old_epoch);
}

async fn refresh(actor: &mut Actor, id: SpectaUuid) {
    request(actor, Request::RefreshFeed { id }).await.unwrap();
}

#[tokio::test]
async fn management_round_trip_and_validation() {
    let dir = tempfile::tempdir().unwrap();
    let mut actor = actor_for(
        &dir,
        Arc::new(MockFetcher::default()),
        Arc::new(StubFlows::default()),
        TestClock::new(100),
    )
    .await;
    let mut invalid = new_feed(false);
    invalid.url = "http://example.org/feed".into();
    assert!(matches!(
        request(&mut actor, Request::CreateFeed { input: invalid }).await,
        Err(FeedsError::InvalidUrl { .. })
    ));
    let mut invalid = new_feed(false);
    invalid.interval_seconds = Some(59);
    assert!(matches!(
        request(&mut actor, Request::CreateFeed { input: invalid }).await,
        Err(FeedsError::InvalidSettings { .. })
    ));
    let mut invalid = new_feed(false);
    invalid.enrichment.markdown = true;
    assert!(matches!(
        request(&mut actor, Request::CreateFeed { input: invalid }).await,
        Err(FeedsError::InvalidSettings { .. })
    ));
    let id = create(&mut actor, false).await;
    let bad_edit = EditFeed {
        enrichment: Some(FeedEnrichment {
            full_text: false,
            markdown: true,
        }),
        ..edit()
    };
    assert!(matches!(
        request(&mut actor, Request::EditFeed { id, input: bad_edit }).await,
        Err(FeedsError::InvalidSettings { .. })
    ));
    let changed = EditFeed {
        interval_seconds: Some(60),
        ..edit()
    };
    match request(&mut actor, Request::EditFeed { id, input: changed })
        .await
        .unwrap()
    {
        FeedsResponse::Feed { feed } => {
            assert_eq!(feed.id.0, id.0);
            assert_eq!(feed.interval_seconds, 60);
        }
        _ => panic!("expected feed"),
    }
    request(&mut actor, Request::SetFeedEnabled { id, enabled: false })
        .await
        .unwrap();
    match request(&mut actor, Request::ListFeeds).await.unwrap() {
        FeedsResponse::Feeds { feeds } => {
            assert_eq!(feeds.len(), 1);
            assert!(!feeds[0].enabled);
        }
        _ => panic!("expected feeds"),
    }
    request(&mut actor, Request::SetFeedEnabled { id, enabled: true })
        .await
        .unwrap();
    request(&mut actor, Request::DeleteFeed { id })
        .await
        .unwrap();
    match request(&mut actor, Request::ListFeeds).await.unwrap() {
        FeedsResponse::Feeds { feeds } => assert!(feeds.is_empty()),
        _ => panic!("expected feeds"),
    }
}

#[tokio::test]
async fn edit_rejects_inconsistent_merged_stored_settings() {
    let dir = tempfile::tempdir().unwrap();
    let mut actor = actor_for(
        &dir,
        Arc::new(MockFetcher::default()),
        Arc::new(StubFlows::default()),
        TestClock::new(100),
    )
    .await;
    let id = create(&mut actor, false).await;
    // A legacy or corrupt row can be inconsistent even when the edit itself is valid.
    let conn = actor.store().await.unwrap().connection().await.unwrap();
    conn.execute("UPDATE feeds SET markdown = 1 WHERE id = ?1", (id.0.to_string(),))
        .await
        .unwrap();
    assert!(matches!(
        request(
            &mut actor,
            Request::EditFeed {
                id,
                input: EditFeed {
                    interval_seconds: Some(60),
                    ..edit()
                }
            }
        )
        .await,
        Err(FeedsError::InvalidSettings { .. })
    ));
    let row = actor
        .store()
        .await
        .unwrap()
        .get_feed(&id.0.to_string())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.interval_seconds, 900);
}

#[tokio::test]
async fn url_edit_preserves_history_and_fences_old_pipeline() {
    let dir = tempfile::tempdir().unwrap();
    let fetcher = Arc::new(MockFetcher::default());
    let flows = Arc::new(StubFlows::default());
    let mut actor = actor_for(&dir, fetcher.clone(), flows.clone(), TestClock::new(100)).await;
    let id = create(&mut actor, false).await;
    trigger(&flows, id);
    start(&mut actor).await;
    fetcher.push(URL, fetched(URL, body("old")));
    refresh(&mut actor, id).await;
    pump(&mut actor).await;
    let original = items(&mut actor, id, 200).await;
    assert_eq!(original.len(), 1);
    let old = actor
        .store()
        .await
        .unwrap()
        .get_feed(&id.0.to_string())
        .await
        .unwrap()
        .unwrap();
    assert!(old.initialized && old.etag.is_some() && old.last_modified.is_some());
    let (release, entered) = fetcher.push_gated_with_started(URL, fetched(URL, body("stale")));
    let (reply_to, _reply) = tokio::sync::oneshot::channel();
    actor
        .handle_message(FeedsRequest {
            payload: Request::RefreshFeed { id },
            reply_to,
        })
        .await;
    pump_until_gated(&mut actor, entered).await;
    release.send(()).unwrap();
    let stale = actor.fetch_rx.recv().await.unwrap();
    request(
        &mut actor,
        Request::EditFeed {
            id,
            input: EditFeed {
                url: Some(NEW_URL.into()),
                ..edit()
            },
        },
    )
    .await
    .unwrap();
    let updated = actor
        .store()
        .await
        .unwrap()
        .get_feed(&id.0.to_string())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated.generation, old.generation + 1);
    assert!(updated.initialized);
    assert_eq!(updated.interval_seconds, old.interval_seconds);
    assert_eq!(updated.retention, old.retention);
    assert!(updated.etag.is_none() && updated.last_modified.is_none() && updated.last_body_digest.is_none());
    actor.inflight.insert(
        id.0,
        InFlightPoll {
            generation: stale.generation,
            epoch: stale.epoch,
            waiters: vec![],
        },
    );
    actor.handle_fetch_result(stale).await;
    let epoch = actor.epoch;
    actor
        .commit_fetched(
            &old,
            epoch,
            &old.url.parse().unwrap(),
            body("stale-ingest"),
            (None, None),
            100,
        )
        .await
        .unwrap();
    assert_eq!(items(&mut actor, id, 200).await.len(), 1);
    fetcher.push(NEW_URL, fetched(NEW_URL, body("old")));
    refresh(&mut actor, id).await;
    pump(&mut actor).await;
    assert_eq!(items(&mut actor, id, 200).await.len(), 1);
    assert!(flows.checked_calls.lock().unwrap().is_empty());
    fetcher.push(NEW_URL, fetched(NEW_URL, body("new")));
    refresh(&mut actor, id).await;
    pump(&mut actor).await;
    assert_eq!(items(&mut actor, id, 200).await.len(), 2);
    assert_eq!(flows.checked_calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn uninitialized_url_edit_keeps_silent_baseline_and_disable_keeps_data() {
    let dir = tempfile::tempdir().unwrap();
    let fetcher = Arc::new(MockFetcher::default());
    let flows = Arc::new(StubFlows::default());
    let mut actor = actor_for(&dir, fetcher.clone(), flows.clone(), TestClock::new(100)).await;
    let id = create(&mut actor, false).await;
    trigger(&flows, id);
    start(&mut actor).await;
    request(
        &mut actor,
        Request::EditFeed {
            id,
            input: EditFeed {
                url: Some(NEW_URL.into()),
                ..edit()
            },
        },
    )
    .await
    .unwrap();
    fetcher.push(NEW_URL, fetched(NEW_URL, body("baseline")));
    refresh(&mut actor, id).await;
    let before = items(&mut actor, id, 200).await;
    assert_eq!(before.len(), 1);
    assert!(flows.checked_calls.lock().unwrap().is_empty());
    let (release, entered) = fetcher.push_gated_with_started(NEW_URL, fetched(NEW_URL, body("discard")));
    let (reply_to, _reply) = tokio::sync::oneshot::channel();
    actor
        .handle_message(FeedsRequest {
            payload: Request::RefreshFeed { id },
            reply_to,
        })
        .await;
    pump_until_gated(&mut actor, entered).await;
    release.send(()).unwrap();
    let result = actor.fetch_rx.recv().await.unwrap();
    request(&mut actor, Request::SetFeedEnabled { id, enabled: false })
        .await
        .unwrap();
    actor.inflight.insert(
        id.0,
        InFlightPoll {
            generation: result.generation,
            epoch: result.epoch,
            waiters: vec![],
        },
    );
    actor.handle_fetch_result(result).await;
    assert_eq!(items(&mut actor, id, 200).await.len(), 1);
    assert!(detail(&mut actor, before[0].id).await.raw_xml.is_some());
    assert!(flows.checked_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn stop_start_rejects_captured_fetch_by_epoch_even_with_matching_inflight() {
    let dir = tempfile::tempdir().unwrap();
    let fetcher = Arc::new(MockFetcher::default());
    let flows = Arc::new(StubFlows::default());
    let mut actor = actor_for(&dir, fetcher.clone(), flows.clone(), TestClock::new(100)).await;
    let id = create(&mut actor, false).await;
    trigger(&flows, id);
    start(&mut actor).await;
    let (release, entered) = fetcher.push_gated_with_started(URL, fetched(URL, body("old")));
    actor.poll_tick().await;
    pump_until_gated(&mut actor, entered).await;
    release.send(()).unwrap();
    let result = actor.fetch_rx.recv().await.unwrap();
    let epoch = result.epoch;
    let generation = result.generation;
    restart(&mut actor, epoch).await;
    actor.inflight.insert(
        id.0,
        InFlightPoll {
            generation,
            epoch,
            waiters: vec![],
        },
    );
    actor.handle_fetch_result(result).await;
    let row = actor
        .store()
        .await
        .unwrap()
        .get_feed(&id.0.to_string())
        .await
        .unwrap()
        .unwrap();
    assert!(!row.initialized && row.last_outcome.is_none());
    assert!(items(&mut actor, id, 200).await.is_empty());
    assert!(flows.checked_calls.lock().unwrap().is_empty());
}

async fn captured_enrichment_after_restart(baseline: bool, edit_url: bool) {
    let dir = tempfile::tempdir().unwrap();
    let fetcher = Arc::new(MockFetcher::default());
    let flows = Arc::new(StubFlows::default());
    let mut actor = actor_for(&dir, fetcher.clone(), flows.clone(), TestClock::new(100)).await;
    let id = create(&mut actor, true).await;
    trigger(&flows, id);
    start(&mut actor).await;
    if !baseline {
        // Initialize without an article so the first item needs no gated network work.
        let empty = b"<rss version=\"2.0\"><channel><title>Feed</title><link>https://example.org/</link><description>Feed</description></channel></rss>".to_vec();
        fetcher.push(URL, fetched(URL, empty));
        refresh(&mut actor, id).await;
        pump(&mut actor).await;
    }
    let html = format!(
        "<html><head><title>Article</title></head><body><article><h1>Article</h1><p>{}</p></article></body></html>",
        "Meaningful article text with several words. ".repeat(100)
    );
    let (release, entered) = fetcher.push_gated_with_started(ARTICLE, fetched(ARTICLE, html.into_bytes()));
    fetcher.push(URL, fetched(URL, body("item")));
    refresh(&mut actor, id).await;
    pump_until_gated(&mut actor, entered).await;
    release.send(()).unwrap();
    let result = actor.enrich_rx.recv().await.unwrap();
    assert!(result.artifacts.html.is_some(), "fixture must produce an artifact");
    let item_id = result.item_id.clone();
    let epoch = result.epoch;
    let pending = actor.pending_dispatch.remove(&item_id);
    if edit_url {
        request(
            &mut actor,
            Request::EditFeed {
                id,
                input: EditFeed {
                    url: Some(NEW_URL.into()),
                    ..edit()
                },
            },
        )
        .await
        .unwrap();
    } else {
        restart(&mut actor, epoch).await;
    }
    if let Some(pending) = pending {
        actor.pending_dispatch.insert(item_id.clone(), pending);
    }
    actor.enriching.insert(item_id.clone());
    actor.handle_enrichment_result(result).await;
    let item_id = SpectaUuid(Uuid::parse_str(&item_id).unwrap());
    assert!(detail(&mut actor, item_id).await.html.is_none());
    assert!(flows.checked_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn stop_start_fences_baseline_enrichment_by_epoch() {
    captured_enrichment_after_restart(true, false).await;
}

#[tokio::test]
async fn stop_start_fences_nonbaseline_enrichment_and_dispatch_by_epoch() {
    captured_enrichment_after_restart(false, false).await;
}

#[tokio::test]
async fn url_edit_fences_captured_enrichment() {
    captured_enrichment_after_restart(false, true).await;
}

#[tokio::test]
async fn read_anchors_purge_and_delete_preserve_flow_inventory() {
    let dir = tempfile::tempdir().unwrap();
    let fetcher = Arc::new(MockFetcher::default());
    let flows = Arc::new(StubFlows::default());
    let clock = TestClock::new(100);
    let mut actor = actor_for(&dir, fetcher.clone(), flows.clone(), clock.clone()).await;
    let id = create(&mut actor, false).await;
    trigger(&flows, id);
    start(&mut actor).await;
    fetcher.push(URL, fetched(URL, body("item")));
    refresh(&mut actor, id).await;
    let item = items(&mut actor, id, u32::MAX).await.remove(0).id;
    assert_eq!(detail(&mut actor, item).await.summary.read_at, None);
    request(&mut actor, Request::MarkFeedItemRead { item_id: item })
        .await
        .unwrap();
    clock.set(200);
    request(&mut actor, Request::MarkFeedItemRead { item_id: item })
        .await
        .unwrap();
    assert_eq!(detail(&mut actor, item).await.summary.read_at, Some(100));
    request(&mut actor, Request::MarkFeedItemUnread { item_id: item })
        .await
        .unwrap();
    assert_eq!(detail(&mut actor, item).await.summary.read_at, None);
    request(&mut actor, Request::MarkFeedItemRead { item_id: item })
        .await
        .unwrap();
    assert_eq!(detail(&mut actor, item).await.summary.read_at, Some(200));
    retention::sweep(actor.store.as_ref().unwrap(), 200 + 30 * 86_400, &Default::default())
        .await
        .unwrap();
    assert!(matches!(
        request(&mut actor, Request::MarkFeedItemRead { item_id: item }).await,
        Err(FeedsError::ItemPurged)
    ));
    // Populate live owned rows again so deletion exercises cascading cleanup too.
    fetcher.push(URL, fetched(URL, body("second")));
    refresh(&mut actor, id).await;
    assert_eq!(items(&mut actor, id, 200).await.len(), 1);
    let trigger_ids: Vec<_> = flows
        .inventory
        .lock()
        .unwrap()
        .iter()
        .map(|t| t.trigger_id)
        .collect();
    let checked_before = flows.checked_calls.lock().unwrap().len();
    let unchecked_before = flows.unchecked_calls.lock().unwrap().len();
    request(&mut actor, Request::DeleteFeed { id })
        .await
        .unwrap();
    assert_eq!(
        flows
            .inventory
            .lock()
            .unwrap()
            .iter()
            .map(|t| t.trigger_id)
            .collect::<Vec<_>>(),
        trigger_ids
    );
    assert_eq!(flows.checked_calls.lock().unwrap().len(), checked_before);
    assert_eq!(flows.unchecked_calls.lock().unwrap().len(), unchecked_before);
    let conn = actor.store().await.unwrap().connection().await.unwrap();
    for table in [
        "feeds",
        "feed_items",
        "feed_snapshots",
        "feed_snapshot_refs",
        "feed_seen_keys",
    ] {
        let mut rows = conn
            .query(&format!("SELECT COUNT(*) FROM {table}"), ())
            .await
            .unwrap();
        assert_eq!(rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 0, "{table}");
    }
}

#[tokio::test]
async fn item_page_limit_is_clamped_to_200() {
    let dir = tempfile::tempdir().unwrap();
    let fetcher = Arc::new(MockFetcher::default());
    let mut actor = actor_for(
        &dir,
        fetcher.clone(),
        Arc::new(StubFlows::default()),
        TestClock::new(100),
    )
    .await;
    let id = create(&mut actor, false).await;
    start(&mut actor).await;
    let mut xml = String::from(
        "<rss version=\"2.0\"><channel><title>Feed</title><link>https://example.org/</link><description>Feed</description>",
    );
    for n in 0..201 {
        xml.push_str(&format!("<item><guid>item-{n}</guid><title>Item</title></item>"));
    }
    xml.push_str("</channel></rss>");
    fetcher.push(URL, fetched(URL, xml.into_bytes()));
    refresh(&mut actor, id).await;
    assert_eq!(items(&mut actor, id, u32::MAX).await.len(), 200);
    match request(
        &mut actor,
        Request::ListFeedItems {
            feed_id: id,
            offset: 200,
            limit: 200,
        },
    )
    .await
    .unwrap()
    {
        FeedsResponse::Items { items } => assert_eq!(items.len(), 1),
        _ => panic!("expected items"),
    }
}
