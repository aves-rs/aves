use std::collections::HashSet;
use std::sync::Arc;

use aves::utils::uuid::SpectaUuid;
use tempfile::tempdir;
use uuid::Uuid;

use super::super::super::error::FeedsError;
use super::super::super::fetch::{FetchError, FetchOutcome};
use super::super::super::messages::{FeedsRequest, FeedsRequestPayload as Request, FeedsResponse};
use super::super::super::retention;
use super::super::super::types::{EditFeed, FeedEnrichment, FeedRetention, NewFeed, RetentionPolicy};
use super::super::Actor;
use super::support::{
    MockFetcher, StubFlows, TestClock, actor_for, atom_fixture, pump, pump_until_gated, request, rss1_fixture,
    rss2_fixture,
};

const URL: &str = "https://example.org/feed";

#[tokio::test]
async fn redirect_final_url_is_the_parse_base_not_the_configured_url() {
    let dir = tempdir().unwrap();
    let fetcher = Arc::new(MockFetcher::default());
    let mut actor = actor_for(
        &dir,
        fetcher.clone(),
        Arc::new(StubFlows::default()),
        TestClock::new(100),
    )
    .await;
    start(&mut actor).await;
    let id = create(&mut actor, URL, None).await;
    let xml = b"<rss version='2.0'><channel><title>Feed</title><link>https://example.org/</link><description>Feed</description><item><guid isPermaLink='false'>one</guid><link>article</link></item></channel></rss>";
    fetcher.push(URL, fetched("https://other.example/path/feed.xml", xml));
    refresh(&mut actor, id).await.unwrap();
    let feed = actor
        .store()
        .await
        .unwrap()
        .get_feed(&id.0.to_string())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(feed.url, URL);
    assert_eq!(feed.id, id.0.to_string());
    let items = actor
        .store()
        .await
        .unwrap()
        .list_items(&feed.id, 0, 10)
        .await
        .unwrap();
    assert_eq!(
        items[0].article_url.as_deref(),
        Some("https://other.example/path/article")
    );
}

#[tokio::test]
async fn disabling_a_queued_poll_prevents_the_request() {
    let dir = tempdir().unwrap();
    let fetcher = Arc::new(MockFetcher::default());
    let mut actor = actor_for(
        &dir,
        fetcher.clone(),
        Arc::new(StubFlows::default()),
        TestClock::new(100),
    )
    .await;
    start(&mut actor).await;
    let id = create(&mut actor, URL, None).await;
    let permits = actor
        .fetch_slots
        .clone()
        .acquire_many_owned(4)
        .await
        .unwrap();
    let (reply_to, reply) = tokio::sync::oneshot::channel();
    actor
        .handle_message(FeedsRequest {
            payload: Request::RefreshFeed { id },
            reply_to,
        })
        .await;
    request(&mut actor, Request::SetFeedEnabled { id, enabled: false })
        .await
        .unwrap();
    drop(permits);
    pump(&mut actor).await;
    assert!(reply.await.unwrap().is_err());
    assert!(fetcher.requests.lock().unwrap().is_empty());
    let other = "https://example.org/other";
    let other_id = create(&mut actor, other, None).await;
    fetcher.push(other, fetched(other, rss2_fixture()));
    refresh(&mut actor, other_id).await.unwrap();
    assert_eq!(fetcher.requests.lock().unwrap().len(), 1);
}

fn fetched(url: &str, body: &[u8]) -> Result<FetchOutcome, FetchError> {
    Ok(FetchOutcome::Fetched {
        body: body.to_vec(),
        etag: None,
        last_modified: None,
        final_url: url.parse().unwrap(),
    })
}

async fn create(actor: &mut Actor, url: &str, retention: Option<FeedRetention>) -> SpectaUuid {
    let input = NewFeed {
        url: url.into(),
        interval_seconds: Some(60),
        enabled: None,
        enrichment: FeedEnrichment::default(),
        retention,
    };
    match request(actor, Request::CreateFeed { input }).await.unwrap() {
        FeedsResponse::Feed { feed } => feed.id,
        _ => panic!("expected feed"),
    }
}

async fn refresh(actor: &mut Actor, id: SpectaUuid) -> Result<FeedsResponse, FeedsError> {
    let result = request(actor, Request::RefreshFeed { id }).await;
    pump(actor).await;
    result
}

async fn count(actor: &mut Actor, table: &str) -> i64 {
    let connection = actor.store().await.unwrap().connection().await.unwrap();
    let mut rows = connection
        .query(&format!("SELECT COUNT(*) FROM {table}"), ())
        .await
        .unwrap();
    rows.next().await.unwrap().unwrap().get(0).unwrap()
}

async fn start(actor: &mut Actor) {
    request(actor, Request::StartServer).await.unwrap();
    pump(actor).await;
}

#[tokio::test]
async fn each_format_silent_baseline_preserves_exact_raw_bytes() {
    for body in [rss1_fixture(), rss2_fixture(), atom_fixture()] {
        let dir = tempdir().unwrap();
        let fetcher = Arc::new(MockFetcher::default());
        let flows = Arc::new(StubFlows::default());
        let mut actor = actor_for(&dir, fetcher.clone(), flows.clone(), TestClock::new(100)).await;
        start(&mut actor).await;
        let id = create(&mut actor, URL, None).await;
        fetcher.push(URL, fetched(URL, body));
        refresh(&mut actor, id).await.unwrap();
        let items = actor
            .store()
            .await
            .unwrap()
            .list_items(&id.0.to_string(), 0, 200)
            .await
            .unwrap();
        assert!(!items.is_empty());
        for item in items {
            let (_, raw) = actor
                .store()
                .await
                .unwrap()
                .get_item_detail(&item.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(raw.as_deref(), Some(body));
        }
        assert!(flows.checked_calls.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn unchanged_body_never_reclocks_even_after_expiry_and_url_edit_resets_digest() {
    let dir = tempdir().unwrap();
    let fetcher = Arc::new(MockFetcher::default());
    let clock = TestClock::new(100);
    let flows = Arc::new(StubFlows::default());
    let mut actor = actor_for(&dir, fetcher.clone(), flows.clone(), clock.clone()).await;
    start(&mut actor).await;
    let retention = FeedRetention {
        raw: RetentionPolicy::AfterStorageDays { days: 1 },
        ..Default::default()
    };
    let id = create(&mut actor, URL, Some(retention)).await;
    actor.inventory.insert(Uuid::new_v4(), id.0);
    fetcher.push(URL, fetched(URL, rss2_fixture()));
    refresh(&mut actor, id).await.unwrap();
    let refs = count(&mut actor, "feed_snapshot_refs").await;
    fetcher.push(URL, fetched(URL, rss2_fixture()));
    clock.advance(10);
    refresh(&mut actor, id).await.unwrap();
    assert_eq!(count(&mut actor, "feed_snapshots").await, 1);
    assert_eq!(count(&mut actor, "feed_snapshot_refs").await, refs);
    clock.advance(86_400);
    retention::sweep(actor.store().await.unwrap(), 86_510, &HashSet::new())
        .await
        .unwrap();
    assert_eq!(count(&mut actor, "feed_snapshots").await, 0);
    assert_eq!(count(&mut actor, "feed_items").await, 0);
    fetcher.push(URL, fetched(URL, rss2_fixture()));
    refresh(&mut actor, id).await.unwrap();
    assert_eq!(count(&mut actor, "feed_snapshots").await, 0);
    assert_eq!(count(&mut actor, "feed_items").await, 0);
    let new_url = "https://example.org/new";
    request(
        &mut actor,
        Request::EditFeed {
            id,
            input: EditFeed {
                url: Some(new_url.into()),
                interval_seconds: None,
                enrichment: None,
                retention: None,
            },
        },
    )
    .await
    .unwrap();
    fetcher.push(new_url, fetched(new_url, rss2_fixture()));
    refresh(&mut actor, id).await.unwrap();
    assert_eq!(count(&mut actor, "feed_snapshots").await, 1);
    assert_eq!(count(&mut actor, "feed_items").await, 0);
    let edited = String::from_utf8(rss2_fixture().to_vec())
        .unwrap()
        .replace("RSS one", "edited after purge");
    fetcher.push(new_url, fetched(new_url, edited.as_bytes()));
    refresh(&mut actor, id).await.unwrap();
    assert_eq!(count(&mut actor, "feed_items").await, 0);
    assert_eq!(count(&mut actor, "feed_snapshot_refs").await, 0);
    assert!(flows.checked_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn changed_body_links_known_live_items_at_the_new_storage_time() {
    let dir = tempdir().unwrap();
    let fetcher = Arc::new(MockFetcher::default());
    let clock = TestClock::new(100);
    let mut actor = actor_for(&dir, fetcher.clone(), Arc::new(StubFlows::default()), clock.clone()).await;
    start(&mut actor).await;
    let id = create(&mut actor, URL, None).await;
    fetcher.push(URL, fetched(URL, rss2_fixture()));
    refresh(&mut actor, id).await.unwrap();
    let original_refs = count(&mut actor, "feed_snapshot_refs").await;
    clock.advance(30);
    let edited = String::from_utf8(rss2_fixture().to_vec())
        .unwrap()
        .replace("RSS one", "changed title");
    fetcher.push(URL, fetched(URL, edited.as_bytes()));
    refresh(&mut actor, id).await.unwrap();
    assert_eq!(count(&mut actor, "feed_snapshots").await, 2);
    assert_eq!(count(&mut actor, "feed_snapshot_refs").await, original_refs * 2);
    let connection = actor.store().await.unwrap().connection().await.unwrap();
    let mut rows = connection
        .query("SELECT COUNT(*) FROM feed_snapshot_refs WHERE stored_at = 130", ())
        .await
        .unwrap();
    let count: i64 = rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert_eq!(count, original_refs);
}

#[tokio::test]
async fn failure_backoff_doubles_caps_honors_server_and_success_resets() {
    let dir = tempdir().unwrap();
    let fetcher = Arc::new(MockFetcher::default());
    let clock = TestClock::new(100);
    let mut actor = actor_for(&dir, fetcher.clone(), Arc::new(StubFlows::default()), clock.clone()).await;
    start(&mut actor).await;
    let id = create(&mut actor, URL, None).await;
    for failure in 1..=12 {
        fetcher.push(URL, Err(FetchError::Timeout));
        assert!(refresh(&mut actor, id).await.is_err());
        let feed = actor
            .store()
            .await
            .unwrap()
            .get_feed(&id.0.to_string())
            .await
            .unwrap()
            .unwrap();
        let delay = (60_i64 * (1_i64 << failure)).min(86_400);
        assert_eq!(feed.backoff_until, Some((clock.clock())() + delay));
        assert!(matches!(
            refresh(&mut actor, id).await,
            Err(FeedsError::BackoffActive { .. })
        ));
        clock.advance(delay);
    }
    fetcher.push(
        URL,
        Ok(FetchOutcome::ServerBackoff {
            retry_after_seconds: 100_000,
            status: 429,
        }),
    );
    assert!(refresh(&mut actor, id).await.is_err());
    let feed = actor
        .store()
        .await
        .unwrap()
        .get_feed(&id.0.to_string())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(feed.backoff_until, Some((clock.clock())() + 100_000));
    clock.advance(100_000);
    fetcher.push(URL, fetched(URL, rss2_fixture()));
    refresh(&mut actor, id).await.unwrap();
    let feed = actor
        .store()
        .await
        .unwrap()
        .get_feed(&id.0.to_string())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(feed.consecutive_failures, 0);
    assert_eq!(feed.backoff_until, None);
}

#[tokio::test]
async fn manual_refresh_coalesces_and_disabled_or_stopped_feed_is_not_scheduled() {
    let dir = tempdir().unwrap();
    let fetcher = Arc::new(MockFetcher::default());
    let mut actor = actor_for(
        &dir,
        fetcher.clone(),
        Arc::new(StubFlows::default()),
        TestClock::new(100),
    )
    .await;
    start(&mut actor).await;
    let id = create(&mut actor, URL, None).await;
    let (release, started) = fetcher.push_gated_with_started(URL, fetched(URL, rss2_fixture()));
    let (first_tx, first_rx) = tokio::sync::oneshot::channel();
    actor
        .handle_message(FeedsRequest {
            payload: Request::RefreshFeed { id },
            reply_to: first_tx,
        })
        .await;
    pump_until_gated(&mut actor, started).await;
    let (second_tx, second_rx) = tokio::sync::oneshot::channel();
    actor
        .handle_message(FeedsRequest {
            payload: Request::RefreshFeed { id },
            reply_to: second_tx,
        })
        .await;
    assert_eq!(fetcher.requests.lock().unwrap().len(), 1);
    release.send(()).unwrap();
    pump(&mut actor).await;
    assert!(first_rx.await.unwrap().is_ok());
    assert!(second_rx.await.unwrap().is_ok());
    request(&mut actor, Request::SetFeedEnabled { id, enabled: false })
        .await
        .unwrap();
    assert!(matches!(refresh(&mut actor, id).await, Err(FeedsError::FeedDisabled)));
    actor.poll_tick().await;
    request(&mut actor, Request::StopServer).await.unwrap();
    actor.poll_tick().await;
    assert_eq!(fetcher.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn new_discovery_dispatches_once_per_candidate_and_never_replays_after_restart() {
    let dir = tempdir().unwrap();
    let fetcher = Arc::new(MockFetcher::default());
    let flows = Arc::new(StubFlows::default());
    let clock = TestClock::new(100);
    let mut actor = actor_for(&dir, fetcher.clone(), flows.clone(), clock.clone()).await;
    start(&mut actor).await;
    let id = create(&mut actor, URL, None).await;
    let first = Uuid::new_v4();
    let rejected = Uuid::new_v4();
    actor.inventory.insert(first, id.0);
    actor.inventory.insert(rejected, id.0);
    flows
        .current
        .lock()
        .unwrap()
        .insert(first, ("feeds".into(), serde_json::json!({"feed_id": id.0})));
    fetcher.push(URL, fetched(URL, rss2_fixture()));
    refresh(&mut actor, id).await.unwrap();
    assert!(flows.checked_calls.lock().unwrap().is_empty());
    let edited = String::from_utf8(rss2_fixture().to_vec())
        .unwrap()
        .replace("RSS one", "edited known item")
        .replace(
            "</channel>",
            "<item><guid>new-item</guid><title>new</title></item></channel>",
        );
    clock.advance(10);
    fetcher.push(URL, fetched(URL, edited.as_bytes()));
    refresh(&mut actor, id).await.unwrap();
    let calls = flows.checked_calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls.iter().filter(|call| call.trigger_id == first).count(), 1);
    assert_eq!(
        calls
            .iter()
            .filter(|call| call.trigger_id == rejected)
            .count(),
        1
    );
    drop(calls);
    assert_eq!(flows.accepted_starts.lock().unwrap().as_slice(), &[first]);
    let item_count = count(&mut actor, "feed_items").await;
    drop(actor);
    let mut actor = actor_for(&dir, fetcher.clone(), flows.clone(), clock).await;
    start(&mut actor).await;
    actor.inventory.insert(first, id.0);
    fetcher.push(URL, fetched(URL, edited.as_bytes()));
    refresh(&mut actor, id).await.unwrap();
    assert_eq!(count(&mut actor, "feed_items").await, item_count);
    assert_eq!(flows.checked_calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn restart_does_not_replay_missed_poll_intervals() {
    let dir = tempdir().unwrap();
    let fetcher = Arc::new(MockFetcher::default());
    let flows = Arc::new(StubFlows::default());
    let clock = TestClock::new(100);
    let mut actor = actor_for(&dir, fetcher.clone(), flows.clone(), clock.clone()).await;
    start(&mut actor).await;
    let id = create(&mut actor, URL, None).await;
    fetcher.push(URL, fetched(URL, rss2_fixture()));
    refresh(&mut actor, id).await.unwrap();
    drop(actor);
    clock.advance(600);
    let mut actor = actor_for(&dir, fetcher.clone(), flows, clock.clone()).await;
    start(&mut actor).await;
    fetcher.push(URL, Ok(FetchOutcome::NotModified));
    actor.poll_tick().await;
    pump(&mut actor).await;
    assert_eq!(fetcher.requests.lock().unwrap().len(), 2);
    actor.poll_tick().await;
    pump(&mut actor).await;
    assert_eq!(fetcher.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn publisher_edits_do_not_reenrich_known_items() {
    let dir = tempdir().unwrap();
    let fetcher = Arc::new(MockFetcher::default());
    let flows = Arc::new(StubFlows::default());
    let mut actor = actor_for(&dir, fetcher.clone(), flows.clone(), TestClock::new(100)).await;
    start(&mut actor).await;
    let input = NewFeed {
        url: URL.into(),
        interval_seconds: Some(60),
        enabled: None,
        enrichment: FeedEnrichment {
            full_text: true,
            markdown: false,
        },
        retention: None,
    };
    let id = match request(&mut actor, Request::CreateFeed { input })
        .await
        .unwrap()
    {
        FeedsResponse::Feed { feed } => feed.id,
        _ => panic!("expected feed"),
    };
    let parsed = super::super::super::ingest::parse_feed(rss2_fixture(), &URL.parse().unwrap()).unwrap();
    for item in parsed.items {
        if let Some(url) = item.article_url {
            fetcher.push(&url, Err(FetchError::Timeout));
        }
    }
    fetcher.push(URL, fetched(URL, rss2_fixture()));
    refresh(&mut actor, id).await.unwrap();
    let baseline_requests = fetcher.requests.lock().unwrap().len();
    let edited = String::from_utf8(rss2_fixture().to_vec())
        .unwrap()
        .replace("RSS one", "edited title");
    fetcher.push(URL, fetched(URL, edited.as_bytes()));
    refresh(&mut actor, id).await.unwrap();
    assert_eq!(fetcher.requests.lock().unwrap().len(), baseline_requests + 1);
    assert!(flows.checked_calls.lock().unwrap().is_empty());
}
