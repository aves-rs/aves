use std::sync::{Arc, atomic::Ordering};

use aves::flow::{FlowId, FlowTriggerRecord};
use aves::utils::uuid::SpectaUuid;
use serde_json::json;
use tempfile::TempDir;
use uuid::Uuid;

use super::super::super::enrichment::EnrichedArtifacts;
use super::super::super::fetch::{FetchError, FetchOutcome};
use super::super::super::messages::{FeedsRequestPayload, FeedsResponse};
use super::super::super::types::{EditFeed, FeedEnrichment, FeedItemDetail, NewFeed};
use super::super::{Actor, EnrichmentResult};
use super::support::{MockFetcher, StubFlows, TestClock, actor_for, pump, pump_until_gated, request};

const FEED: &str = "https://example.org/feed";
const ARTICLE: &str = "https://example.org/article";
const PAGE: &str = "<html><head><title>Example</title></head><body><nav>navigation sentinel</nav><article><h1>Example</h1><p>This is the first paragraph of a substantial article, with a thoughtful discussion of the subject and enough detail to distinguish it from navigation. It includes several sentences, examples, and observations about the world.</p><p>The second paragraph continues the discussion with more information, illustrating the point in a clear and useful way. Readers can learn more about the topic from this article, which contains enough text for extraction.</p></article></body></html>";

#[tokio::test]
async fn disabling_feed_cancels_queued_article_fetch_and_keeps_raw() {
    let (_dir, mut actor, fetcher, _flows, _, id) = setup(false).await;
    let permits = actor
        .fetch_slots
        .clone()
        .acquire_many_owned(4)
        .await
        .unwrap();
    let raw = body(true);
    commit(&mut actor, id, raw.clone()).await;
    request(
        &mut actor,
        FeedsRequestPayload::SetFeedEnabled {
            id: SpectaUuid(id),
            enabled: false,
        },
    )
    .await
    .unwrap();
    drop(permits);
    pump(&mut actor).await;
    assert!(fetcher.requests.lock().unwrap().is_empty());
    assert_eq!(item(&mut actor, id).await.raw_xml, Some(raw));
}

#[tokio::test]
async fn blocked_inventory_does_not_block_requests_or_stop() {
    let dir = tempfile::tempdir().unwrap();
    let flows = Arc::new(StubFlows::default());
    let (release, gate) = tokio::sync::oneshot::channel();
    *flows.inventory_gate.lock().unwrap() = Some(gate);
    let mut actor = actor_for(&dir, Arc::new(MockFetcher::default()), flows, TestClock::new(100)).await;
    request(&mut actor, FeedsRequestPayload::StartServer)
        .await
        .unwrap();
    request(&mut actor, FeedsRequestPayload::ListFeeds)
        .await
        .unwrap();
    request(&mut actor, FeedsRequestPayload::StopServer)
        .await
        .unwrap();
    drop(release);
}

#[tokio::test]
async fn startup_inventory_holds_ready_items_until_success_or_failure() {
    for fail in [false, true] {
        let (_dir, mut actor, fetcher, flows, _, id) = setup(false).await;
        let record = install(&mut actor, &flows, id).await;
        baseline(&mut actor, id).await;
        request(&mut actor, FeedsRequestPayload::StopServer)
            .await
            .unwrap();
        let (release, gate) = tokio::sync::oneshot::channel();
        *flows.inventory_gate.lock().unwrap() = Some(gate);
        flows.fail_inventory.store(fail, Ordering::SeqCst);
        request(&mut actor, FeedsRequestPayload::StartServer)
            .await
            .unwrap();
        fetcher.push(FEED, Ok(fetched(FEED, &body(false))));
        request(&mut actor, FeedsRequestPayload::RefreshFeed { id: SpectaUuid(id) })
            .await
            .unwrap();
        let result = actor.enrich_rx.recv().await.unwrap();
        actor.handle_enrichment_result(result).await;
        assert_eq!(actor.pending_dispatch.len(), 1);
        assert!(flows.checked_calls.lock().unwrap().is_empty());
        request(&mut actor, FeedsRequestPayload::ListFeeds)
            .await
            .unwrap();
        release.send(()).unwrap();
        pump(&mut actor).await;
        let calls = flows.checked_calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].trigger_id, record.trigger_id);
    }
}

#[tokio::test]
async fn superseded_startup_inventory_waits_for_current_refresh() {
    let (_dir, mut actor, fetcher, flows, _, id) = setup(false).await;
    let record = install(&mut actor, &flows, id).await;
    baseline(&mut actor, id).await;
    request(&mut actor, FeedsRequestPayload::StopServer)
        .await
        .unwrap();
    actor.inventory.clear();
    let (release_startup, startup_gate) = tokio::sync::oneshot::channel();
    *flows.inventory_gate.lock().unwrap() = Some(startup_gate);
    request(&mut actor, FeedsRequestPayload::StartServer)
        .await
        .unwrap();
    while flows.inventory_gate.lock().unwrap().is_some() {
        tokio::task::yield_now().await;
    }
    fetcher.push(FEED, Ok(fetched(FEED, &body(false))));
    request(&mut actor, FeedsRequestPayload::RefreshFeed { id: SpectaUuid(id) })
        .await
        .unwrap();
    let result = actor.enrich_rx.recv().await.unwrap();
    actor.handle_enrichment_result(result).await;
    let (release_current, current_gate) = tokio::sync::oneshot::channel();
    *flows.inventory_gate.lock().unwrap() = Some(current_gate);
    request(&mut actor, FeedsRequestPayload::TriggersChanged)
        .await
        .unwrap();
    while flows.inventory_gate.lock().unwrap().is_some() {
        tokio::task::yield_now().await;
    }
    release_startup.send(()).unwrap();
    let result = actor.inventory_rx.recv().await.unwrap();
    actor.apply_inventory(result).await;
    assert_eq!(actor.pending_dispatch.len(), 1);
    assert!(flows.checked_calls.lock().unwrap().is_empty());
    release_current.send(()).unwrap();
    pump(&mut actor).await;
    let calls = flows.checked_calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].trigger_id, record.trigger_id);
}

#[tokio::test]
async fn startup_inventory_held_items_are_cancelled_by_feed_changes_or_stop() {
    for change in ["disable", "stop"] {
        let (_dir, mut actor, fetcher, flows, _, id) = setup(false).await;
        install(&mut actor, &flows, id).await;
        baseline(&mut actor, id).await;
        request(&mut actor, FeedsRequestPayload::StopServer)
            .await
            .unwrap();
        let (release, gate) = tokio::sync::oneshot::channel();
        *flows.inventory_gate.lock().unwrap() = Some(gate);
        request(&mut actor, FeedsRequestPayload::StartServer)
            .await
            .unwrap();
        fetcher.push(FEED, Ok(fetched(FEED, &body(false))));
        request(&mut actor, FeedsRequestPayload::RefreshFeed { id: SpectaUuid(id) })
            .await
            .unwrap();
        let result = actor.enrich_rx.recv().await.unwrap();
        actor.handle_enrichment_result(result).await;
        assert_eq!(actor.pending_dispatch.len(), 1);
        let payload = if change == "disable" {
            FeedsRequestPayload::SetFeedEnabled {
                id: SpectaUuid(id),
                enabled: false,
            }
        } else {
            FeedsRequestPayload::StopServer
        };
        request(&mut actor, payload).await.unwrap();
        let _ = release.send(());
        pump(&mut actor).await;
        assert!(flows.checked_calls.lock().unwrap().is_empty(), "{change}");
    }
}

#[tokio::test]
async fn blocked_checked_fire_does_not_block_actor_or_other_fetches() {
    let (_dir, mut actor, fetcher, flows, _, id) = setup(false).await;
    let record = install(&mut actor, &flows, id).await;
    baseline(&mut actor, id).await;
    let (release, gate) = tokio::sync::oneshot::channel();
    *flows.fire_gate.lock().unwrap() = Some(gate);
    commit(&mut actor, id, body(false)).await;
    // Let the checked request enter its gate while the actor remains available.
    let result = actor.enrich_rx.recv().await.unwrap();
    actor.handle_enrichment_result(result).await;
    while flows.checked_calls.lock().unwrap().is_empty() {
        tokio::task::yield_now().await;
    }
    request(&mut actor, FeedsRequestPayload::ListFeeds)
        .await
        .unwrap();
    let other_url = "https://example.org/other";
    let FeedsResponse::Feed { feed } = request(
        &mut actor,
        FeedsRequestPayload::CreateFeed {
            input: NewFeed {
                url: other_url.into(),
                interval_seconds: None,
                enabled: None,
                enrichment: FeedEnrichment::default(),
                retention: None,
            },
        },
    )
    .await
    .unwrap() else {
        panic!("expected feed")
    };
    fetcher.push(other_url, Ok(fetched(other_url, &body(false))));
    request(&mut actor, FeedsRequestPayload::RefreshFeed { id: feed.id })
        .await
        .unwrap();
    assert_eq!(item(&mut actor, feed.id.0).await.raw_xml, Some(body(false)));
    release.send(()).unwrap();
    pump(&mut actor).await;
    assert_eq!(
        flows
            .checked_calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call.trigger_id == record.trigger_id)
            .count(),
        1
    );
    request(&mut actor, FeedsRequestPayload::StopServer)
        .await
        .unwrap();
}

fn body(link: bool) -> Vec<u8> {
    let link = if link {
        "<link>https://example.org/article</link>"
    } else {
        ""
    };
    format!("<rss version=\"2.0\"><channel><title>Feed</title><link>https://example.org/</link><description>Feed</description><item><guid isPermaLink=\"false\">item-one</guid><title>Article</title>{link}</item></channel></rss>").into_bytes()
}

fn fetched(url: &str, bytes: &[u8]) -> FetchOutcome {
    FetchOutcome::Fetched {
        body: bytes.to_vec(),
        etag: None,
        last_modified: None,
        final_url: url::Url::parse(url).unwrap(),
    }
}

fn trigger(feed_id: Uuid) -> FlowTriggerRecord {
    FlowTriggerRecord {
        trigger_id: Uuid::new_v4(),
        flow_id: FlowId(Uuid::new_v4()),
        revision: 1,
        adapter_kind: "feeds".into(),
        adapter_config: json!({"feed_id": feed_id}),
        state: json!({}),
        enabled: true,
        next_fire_at: None,
        last_fired_at: None,
    }
}

async fn setup(markdown: bool) -> (TempDir, Actor, Arc<MockFetcher>, Arc<StubFlows>, TestClock, Uuid) {
    let dir = tempfile::tempdir().unwrap();
    let fetcher = Arc::new(MockFetcher::default());
    let flows = Arc::new(StubFlows::default());
    let clock = TestClock::new(100);
    let mut actor = actor_for(&dir, fetcher.clone(), flows.clone(), clock.clone()).await;
    request(&mut actor, FeedsRequestPayload::StartServer)
        .await
        .unwrap();
    pump(&mut actor).await;
    let FeedsResponse::Feed { feed } = request(
        &mut actor,
        FeedsRequestPayload::CreateFeed {
            input: NewFeed {
                url: FEED.into(),
                interval_seconds: None,
                enabled: None,
                enrichment: FeedEnrichment {
                    full_text: true,
                    markdown,
                },
                retention: None,
            },
        },
    )
    .await
    .unwrap() else {
        panic!("expected feed")
    };
    (dir, actor, fetcher, flows, clock, feed.id.0)
}

async fn commit(actor: &mut Actor, id: Uuid, raw: Vec<u8>) {
    let feed = actor
        .store()
        .await
        .unwrap()
        .get_feed(&id.to_string())
        .await
        .unwrap()
        .unwrap();
    let epoch = actor.epoch;
    let now = (actor.clock)();
    actor
        .commit_fetched(&feed, epoch, &feed.url.parse().unwrap(), raw, (None, None), now)
        .await
        .unwrap();
}

async fn baseline(actor: &mut Actor, id: Uuid) {
    commit(actor, id, b"<rss version='2.0'><channel><title>Feed</title><link>https://example.org/</link><description>Feed</description></channel></rss>".to_vec()).await;
}

async fn item(actor: &mut Actor, id: Uuid) -> FeedItemDetail {
    let FeedsResponse::Items { items } = request(
        actor,
        FeedsRequestPayload::ListFeedItems {
            feed_id: SpectaUuid(id),
            offset: 0,
            limit: 10,
        },
    )
    .await
    .unwrap() else {
        panic!("expected items")
    };
    assert_eq!(items.len(), 1);
    let FeedsResponse::Item { item } = request(actor, FeedsRequestPayload::ReadFeedItem { item_id: items[0].id })
        .await
        .unwrap()
    else {
        panic!("expected item")
    };
    item
}

async fn install(actor: &mut Actor, flows: &StubFlows, id: Uuid) -> FlowTriggerRecord {
    let record = trigger(id);
    flows.set_triggers(vec![record.clone()]);
    request(actor, FeedsRequestPayload::TriggersChanged)
        .await
        .unwrap();
    pump(actor).await;
    record
}

async fn assert_raw_dispatch(actor: &mut Actor, flows: &StubFlows, id: Uuid, raw: &[u8], html: bool, markdown: bool) {
    let item = item(actor, id).await;
    assert_eq!(item.raw_xml.as_deref(), Some(raw));
    assert_eq!(item.html.is_some(), html);
    assert_eq!(item.markdown.is_some(), markdown);
    let calls = flows.checked_calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    let call = &calls[0];
    assert_eq!(call.expected_adapter_kind, "feeds");
    assert_eq!(call.expected_adapter_config, json!({"feed_id": id}));
    assert_eq!(call.pulse["html"], json!(item.html));
    assert_eq!(call.pulse["markdown"], json!(item.markdown));
    assert!(call.pulse.get("raw_xml").is_none());
    assert!(!call.pulse.to_string().contains("<rss"));
    assert!(flows.unchecked_calls.lock().unwrap().is_empty());
    assert_eq!(flows.accepted_starts.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn missing_url_fetch_and_extraction_failures_keep_raw_and_dispatch_without_placeholders() {
    for failure in ["missing", "fetch", "extract"] {
        let (_dir, mut actor, fetcher, flows, _clock, id) = setup(true).await;
        install(&mut actor, &flows, id).await;
        baseline(&mut actor, id).await;
        if failure == "fetch" {
            fetcher.push(ARTICLE, Err(FetchError::Timeout));
        }
        if failure == "extract" {
            fetcher.push(ARTICLE, Ok(fetched(ARTICLE, b"<html><body></body></html>")));
        }
        let raw = body(failure != "missing");
        commit(&mut actor, id, raw.clone()).await;
        pump(&mut actor).await;
        assert_raw_dispatch(&mut actor, &flows, id, &raw, false, false).await;
    }
}

#[tokio::test]
async fn conversion_failure_result_preserves_html_raw_and_dispatches() {
    let (_dir, mut actor, fetcher, flows, _clock, id) = setup(true).await;
    install(&mut actor, &flows, id).await;
    baseline(&mut actor, id).await;
    let (_release, started) = fetcher.push_gated_with_started(ARTICLE, Ok(fetched(ARTICLE, PAGE.as_bytes())));
    let raw = body(true);
    commit(&mut actor, id, raw.clone()).await;
    pump_until_gated(&mut actor, started).await;
    let item_id = item(&mut actor, id).await.summary.id.0.to_string();
    actor
        .handle_enrichment_result(EnrichmentResult {
            feed_id: id,
            generation: 0,
            epoch: actor.epoch,
            item_id,
            artifacts: EnrichedArtifacts {
                html: Some("<p>extracted</p>".into()),
                markdown: None,
            },
        })
        .await;
    while flows.checked_calls.lock().unwrap().is_empty() {
        tokio::task::yield_now().await;
    }
    actor.tasks.abort_all();
    assert_raw_dispatch(&mut actor, &flows, id, &raw, true, false).await;
}

#[tokio::test]
async fn html_only_and_html_markdown_have_independent_storage_anchors() {
    for markdown in [false, true] {
        let (_dir, mut actor, fetcher, flows, clock, id) = setup(markdown).await;
        install(&mut actor, &flows, id).await;
        baseline(&mut actor, id).await;
        fetcher.push(ARTICLE, Ok(fetched(ARTICLE, PAGE.as_bytes())));
        let raw = body(true);
        commit(&mut actor, id, raw.clone()).await;
        clock.set(150);
        pump(&mut actor).await;
        assert_raw_dispatch(&mut actor, &flows, id, &raw, true, markdown).await;
        let conn = actor.store().await.unwrap().connection().await.unwrap();
        let feed_id = id.to_string();
        let mut rows = conn
            .query(
                "SELECT html_stored_at, markdown_stored_at FROM feed_items WHERE feed_id = ?1",
                (feed_id.as_str(),),
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<Option<i64>>(0).unwrap(), Some(150));
        assert_eq!(row.get::<Option<i64>>(1).unwrap(), markdown.then_some(150));
    }
}

#[tokio::test]
async fn markdown_requires_full_text() {
    let (_dir, mut actor, _, _, _, _) = setup(false).await;
    let invalid = NewFeed {
        url: FEED.into(),
        interval_seconds: None,
        enabled: None,
        enrichment: FeedEnrichment {
            full_text: false,
            markdown: true,
        },
        retention: None,
    };
    assert!(
        request(&mut actor, FeedsRequestPayload::CreateFeed { input: invalid })
            .await
            .is_err()
    );
}

#[tokio::test]
async fn baseline_enriches_without_dispatch() {
    let (_dir, mut actor, fetcher, flows, _, id) = setup(true).await;
    install(&mut actor, &flows, id).await;
    fetcher.push(ARTICLE, Ok(fetched(ARTICLE, PAGE.as_bytes())));
    let raw = body(true);
    commit(&mut actor, id, raw.clone()).await;
    pump(&mut actor).await;
    let stored = item(&mut actor, id).await;
    assert_eq!(stored.raw_xml, Some(raw));
    assert!(stored.html.is_some() && stored.markdown.is_some());
    assert!(flows.checked_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn edit_disable_and_delete_fence_mid_enrichment() {
    for change in ["edit", "disable", "delete"] {
        let (_dir, mut actor, fetcher, flows, _, id) = setup(true).await;
        install(&mut actor, &flows, id).await;
        baseline(&mut actor, id).await;
        let (release, started) = fetcher.push_gated_with_started(ARTICLE, Ok(fetched(ARTICLE, PAGE.as_bytes())));
        let raw = body(true);
        commit(&mut actor, id, raw.clone()).await;
        pump_until_gated(&mut actor, started).await;
        let payload = match change {
            "edit" => FeedsRequestPayload::EditFeed {
                id: SpectaUuid(id),
                input: EditFeed {
                    url: Some("https://example.org/new".into()),
                    interval_seconds: None,
                    enrichment: None,
                    retention: None,
                },
            },
            "disable" => FeedsRequestPayload::SetFeedEnabled {
                id: SpectaUuid(id),
                enabled: false,
            },
            _ => FeedsRequestPayload::DeleteFeed { id: SpectaUuid(id) },
        };
        request(&mut actor, payload).await.unwrap();
        release.send(()).unwrap();
        pump(&mut actor).await;
        assert!(flows.checked_calls.lock().unwrap().is_empty());
        if change != "delete" {
            let stored = item(&mut actor, id).await;
            assert_eq!(stored.raw_xml, Some(raw));
            assert!(stored.html.is_none() && stored.markdown.is_none());
        } else {
            let FeedsResponse::Items { items } = request(
                &mut actor,
                FeedsRequestPayload::ListFeedItems {
                    feed_id: SpectaUuid(id),
                    offset: 0,
                    limit: 10,
                },
            )
            .await
            .unwrap() else {
                panic!("expected items")
            };
            assert!(items.is_empty());
        }
    }
}

#[tokio::test]
async fn trigger_changes_refresh_inventory_and_failed_read_preserves_it() {
    let (_dir, mut actor, _, flows, _, id) = setup(false).await;
    let first = install(&mut actor, &flows, id).await;
    assert_eq!(actor.inventory.get(&first.trigger_id), Some(&id));
    let second = trigger(id);
    flows.set_triggers(vec![second.clone()]);
    flows.fail_inventory.store(true, Ordering::SeqCst);
    request(&mut actor, FeedsRequestPayload::TriggersChanged)
        .await
        .unwrap();
    pump(&mut actor).await;
    assert_eq!(actor.inventory.get(&first.trigger_id), Some(&id));
    flows.fail_inventory.store(false, Ordering::SeqCst);
    request(&mut actor, FeedsRequestPayload::TriggersChanged)
        .await
        .unwrap();
    pump(&mut actor).await;
    assert!(!actor.inventory.contains_key(&first.trigger_id));
    assert_eq!(actor.inventory.get(&second.trigger_id), Some(&id));
}

#[tokio::test]
async fn stale_inventory_for_deleted_feed_is_inert_and_flow_records_unchanged() {
    let (_dir, mut actor, _, flows, _, id) = setup(false).await;
    let record = install(&mut actor, &flows, id).await;
    request(&mut actor, FeedsRequestPayload::DeleteFeed { id: SpectaUuid(id) })
        .await
        .unwrap();
    assert_eq!(actor.inventory.get(&record.trigger_id), Some(&id));
    actor.poll_tick().await;
    pump(&mut actor).await;
    assert!(flows.checked_calls.lock().unwrap().is_empty());
    let records = flows.inventory.lock().unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].trigger_id, record.trigger_id);
    assert_eq!(records[0].adapter_config, record.adapter_config);
    assert_eq!(records[0].enabled, record.enabled);
    assert_eq!(
        flows.current.lock().unwrap().get(&record.trigger_id),
        Some(&(record.adapter_kind, record.adapter_config))
    );
}

#[tokio::test]
async fn checked_fire_rejects_reassigned_retired_disabled_and_retargeted_triggers_without_retry() {
    for change in ["reassigned", "retired", "disabled", "kind"] {
        let (_dir, mut actor, fetcher, flows, _, id) = setup(true).await;
        let record = install(&mut actor, &flows, id).await;
        baseline(&mut actor, id).await;
        let (release, started) = fetcher.push_gated_with_started(ARTICLE, Ok(fetched(ARTICLE, PAGE.as_bytes())));
        commit(&mut actor, id, body(true)).await;
        pump_until_gated(&mut actor, started).await;
        match change {
            "reassigned" => {
                flows
                    .current
                    .lock()
                    .unwrap()
                    .insert(record.trigger_id, ("feeds".into(), json!({"feed_id": Uuid::new_v4()})));
            }
            "retired" => {
                flows.current.lock().unwrap().remove(&record.trigger_id);
            }
            "disabled" => {
                flows.disabled.lock().unwrap().insert(record.trigger_id);
            }
            _ => {
                flows
                    .current
                    .lock()
                    .unwrap()
                    .insert(record.trigger_id, ("other".into(), record.adapter_config.clone()));
            }
        }
        release.send(()).unwrap();
        pump(&mut actor).await;
        let calls = flows.checked_calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "{change}");
        assert_eq!(calls[0].trigger_id, record.trigger_id);
        assert_eq!(calls[0].expected_adapter_kind, "feeds");
        assert_eq!(calls[0].expected_adapter_config, json!({"feed_id": id}));
        assert!(flows.accepted_starts.lock().unwrap().is_empty());
        assert!(flows.unchecked_calls.lock().unwrap().is_empty());
    }
}
