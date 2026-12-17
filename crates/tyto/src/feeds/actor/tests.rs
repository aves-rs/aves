const RSS1_RDF_XML: &[u8] = br#"<?xml version="1.0"?>
<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns="http://purl.org/rss/1.0/" xmlns:dc="http://purl.org/dc/elements/1.1/">
 <channel rdf:about="https://example.org/"><title>RDF</title><link>https://example.org/</link></channel>
 <item rdf:about="urn:uuid:00000000-0000-0000-0000-000000000000"><title>RDF one</title><link>../one</link><dc:date>2024-02-03T04:05:06Z</dc:date></item>
 <item rdf:about="urn:example:a&amp;b"><title>RDF two</title><link>/two</link></item>
 <item rdf:about="5d78407428872d6090eeca4c90a5e228"><title>RDF opaque</title><link>/opaque</link></item>
 <item rdf:about=""><title>RDF empty</title><link>/empty</link></item>
 <item><title>RDF absent</title><link>/absent</link></item>
 <item rdf:about=""><title>RDF empty linkless</title></item>
 <item><title>RDF linkless</title></item>
</rdf:RDF>
"#;

const RSS2_XML: &[u8] = br#"<?xml version="1.0"?>
<rss version="2.0"><channel><title>RSS</title><link>https://example.org/</link><description>Example</description>
 <item><guid>urn:uuid:00000000-0000-0000-0000-000000000000</guid><title>RSS one</title><link>../one</link><pubDate>Sat, 03 Feb 2024 04:05:06 GMT</pubDate></item>
 <item><guid>urn:example:a&amp;b</guid><title>RSS two</title><link>/two</link></item>
 <item><guid>5d78407428872d6090eeca4c90a5e228</guid><title>RSS opaque</title><link>/opaque</link></item>
 <item><guid></guid><title>RSS empty</title><link>/empty</link></item>
 <item><title>RSS absent</title><link>/absent</link></item>
 <item><guid></guid><title>RSS empty linkless</title></item>
 <item><title>RSS linkless</title></item>
</channel></rss>
"#;

const ATOM_XML: &[u8] = br#"<?xml version="1.0"?>
<feed xmlns="http://www.w3.org/2005/Atom"><title>Atom</title><id>urn:example:feed</id><updated>2024-02-03T04:05:06Z</updated>
 <entry><id>urn:uuid:00000000-0000-0000-0000-000000000000</id><title>Atom one</title><link href="../one"/><published>2024-02-03T04:05:06Z</published></entry>
 <entry><id>urn:example:a&amp;b</id><title>Atom two</title><link href="/two"/></entry>
 <entry><id>5d78407428872d6090eeca4c90a5e228</id><title>Atom opaque</title><link href="/opaque"/></entry>
 <entry><id></id><title>Atom empty</title><link href="/empty"/></entry>
 <entry><title>Atom absent</title><link href="/absent"/></entry>
 <entry><id></id><title>Atom empty linkless</title></entry>
 <entry><title>Atom linkless</title></entry>
</feed>
"#;

mod enrichment_flow {
    use std::sync::{Arc, atomic::Ordering};

    use aves::flow::{FlowId, FlowTriggerRecord};
    use aves::utils::uuid::SpectaUuid;
    use serde_json::json;
    use tempfile::TempDir;
    use uuid::Uuid;

    use super::super::super::enrichment::EnrichedArtifacts;
    use super::super::super::fetch::{FetchError, FetchOutcome};
    use super::super::super::messages::{
        FeedItemEnrichmentFailure, FeedsBroadcast, FeedsRequestPayload, FeedsResponse,
    };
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
            assert!(flows.fire_calls.lock().unwrap().is_empty());
            request(&mut actor, FeedsRequestPayload::ListFeeds)
                .await
                .unwrap();
            release.send(()).unwrap();
            pump(&mut actor).await;
            let calls = flows.fire_calls.lock().unwrap();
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
        assert!(flows.fire_calls.lock().unwrap().is_empty());
        release_current.send(()).unwrap();
        pump(&mut actor).await;
        let calls = flows.fire_calls.lock().unwrap();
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
            assert!(flows.fire_calls.lock().unwrap().is_empty(), "{change}");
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
        while flows.fire_calls.lock().unwrap().is_empty() {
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
                .fire_calls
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

    async fn assert_raw_dispatch(
        actor: &mut Actor,
        flows: &StubFlows,
        id: Uuid,
        raw: &[u8],
        html: bool,
        markdown: bool,
    ) {
        let item = item(actor, id).await;
        assert_eq!(item.raw_xml.as_deref(), Some(raw));
        assert_eq!(item.html.is_some(), html);
        assert_eq!(item.markdown.is_some(), markdown);
        let calls = flows.fire_calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        let call = &calls[0];
        assert_eq!(call.pulse["source"], "feeds");
        assert_eq!(call.pulse["feed_id"], json!(id));
        assert_eq!(call.pulse["html"], json!(item.html));
        assert_eq!(call.pulse["markdown"], json!(item.markdown));
        assert!(call.pulse.get("raw_xml").is_none());
        assert!(!call.pulse.to_string().contains("<rss"));
        assert_eq!(flows.accepted_starts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn raw_baseline_broadcasts_once_without_enrichment() {
        let (_dir, mut actor, fetcher, flows, _, id) = setup(false).await;
        request(
            &mut actor,
            FeedsRequestPayload::EditFeed {
                id: SpectaUuid(id),
                input: EditFeed {
                    url: None,
                    interval_seconds: None,
                    enrichment: Some(FeedEnrichment {
                        full_text: false,
                        markdown: false,
                    }),
                    retention: None,
                },
            },
        )
        .await
        .unwrap();
        let (tx, mut events) = tokio::sync::mpsc::channel(4);
        actor.broadcast_tx = tx;

        let raw = body(true);
        commit(&mut actor, id, raw.clone()).await;
        let stored = item(&mut actor, id).await;
        assert_eq!(stored.raw_xml.as_deref(), Some(raw.as_slice()));
        assert_eq!(
            events.try_recv().unwrap(),
            FeedsBroadcast::FeedItemReceived {
                feed_id: SpectaUuid(id),
                item_id: stored.summary.id
            }
        );
        commit(&mut actor, id, raw).await;
        assert!(matches!(
            events.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        assert!(fetcher.requests.lock().unwrap().is_empty());
        assert!(flows.fire_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn enriched_baseline_broadcasts_only_after_artifacts_are_stored() {
        let (_dir, mut actor, fetcher, flows, _, id) = setup(true).await;
        let (tx, mut events) = tokio::sync::mpsc::channel(4);
        actor.broadcast_tx = tx;
        let (release, started) = fetcher.push_gated_with_started(ARTICLE, Ok(fetched(ARTICLE, PAGE.as_bytes())));
        commit(&mut actor, id, body(true)).await;
        pump_until_gated(&mut actor, started).await;
        assert!(matches!(
            events.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        release.send(()).unwrap();
        pump(&mut actor).await;
        let stored = item(&mut actor, id).await;
        assert!(stored.html.is_some() && stored.markdown.is_some());
        assert_eq!(
            events.try_recv().unwrap(),
            FeedsBroadcast::FeedItemReceived {
                feed_id: SpectaUuid(id),
                item_id: stored.summary.id
            }
        );
        assert!(matches!(
            events.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        assert!(flows.fire_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn missing_url_fetch_and_extraction_failures_keep_raw_and_dispatch_without_placeholders() {
        for failure in ["missing", "fetch", "extract"] {
            let (_dir, mut actor, fetcher, flows, _clock, id) = setup(true).await;
            let (tx, mut events) = tokio::sync::mpsc::channel(4);
            actor.broadcast_tx = tx;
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
            let item_id = item(&mut actor, id).await.summary.id;
            let feed_id = SpectaUuid(id);
            let reason = match failure {
                "missing" => FeedItemEnrichmentFailure::ArticleUrlUnavailable,
                "fetch" => FeedItemEnrichmentFailure::ArticleFetchFailed,
                _ => FeedItemEnrichmentFailure::ArticleExtractionFailed,
            };
            assert_eq!(
                events.try_recv().unwrap(),
                FeedsBroadcast::FeedItemReceived { feed_id, item_id }
            );
            assert_eq!(
                events.try_recv().unwrap(),
                FeedsBroadcast::FeedItemEnrichmentFailed {
                    feed_id,
                    item_id,
                    reason
                }
            );
            assert!(matches!(
                events.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ));
        }
    }

    #[tokio::test]
    async fn conversion_failure_result_preserves_html_raw_and_dispatches() {
        let (_dir, mut actor, fetcher, flows, _clock, id) = setup(true).await;
        let (tx, mut events) = tokio::sync::mpsc::channel(4);
        actor.broadcast_tx = tx;
        install(&mut actor, &flows, id).await;
        baseline(&mut actor, id).await;
        let (_release, started) = fetcher.push_gated_with_started(ARTICLE, Ok(fetched(ARTICLE, PAGE.as_bytes())));
        let raw = body(true);
        commit(&mut actor, id, raw.clone()).await;
        pump_until_gated(&mut actor, started).await;
        let item_id = item(&mut actor, id).await.summary.id;
        actor
            .handle_enrichment_result(EnrichmentResult {
                feed_id: id,
                generation: 0,
                epoch: actor.epoch,
                item_id: item_id.0.to_string(),
                artifacts: EnrichedArtifacts {
                    html: Some("<p>extracted</p>".into()),
                    markdown: None,
                    failure: Some(FeedItemEnrichmentFailure::MarkdownConversionFailed),
                },
            })
            .await;
        while flows.fire_calls.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        actor.tasks.abort_all();
        assert_raw_dispatch(&mut actor, &flows, id, &raw, true, false).await;
        let feed_id = SpectaUuid(id);
        assert_eq!(
            events.try_recv().unwrap(),
            FeedsBroadcast::FeedItemReceived { feed_id, item_id }
        );
        assert_eq!(
            events.try_recv().unwrap(),
            FeedsBroadcast::FeedItemEnrichmentFailed {
                feed_id,
                item_id,
                reason: FeedItemEnrichmentFailure::MarkdownConversionFailed,
            }
        );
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
        assert!(flows.fire_calls.lock().unwrap().is_empty());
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
            assert!(flows.fire_calls.lock().unwrap().is_empty());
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
        assert!(flows.fire_calls.lock().unwrap().is_empty());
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
    async fn source_fire_leaves_retired_and_disabled_trigger_admission_to_flow_without_retry() {
        for change in ["retired", "disabled"] {
            let (_dir, mut actor, fetcher, flows, _, id) = setup(true).await;
            let record = install(&mut actor, &flows, id).await;
            baseline(&mut actor, id).await;
            let (release, started) = fetcher.push_gated_with_started(ARTICLE, Ok(fetched(ARTICLE, PAGE.as_bytes())));
            commit(&mut actor, id, body(true)).await;
            pump_until_gated(&mut actor, started).await;
            if change == "retired" {
                flows.current.lock().unwrap().remove(&record.trigger_id);
            } else {
                flows.disabled.lock().unwrap().insert(record.trigger_id);
            }
            release.send(()).unwrap();
            pump(&mut actor).await;
            let calls = flows.fire_calls.lock().unwrap();
            assert_eq!(calls.len(), 1, "{change}");
            assert_eq!(calls[0].trigger_id, record.trigger_id);
            assert!(flows.accepted_starts.lock().unwrap().is_empty());
        }
    }
}

mod ingest {
    use reqwest::Url;

    use crate::feeds::ingest::{IngestError, body_digest, parse_feed};

    #[test]
    fn fixture_identities_and_fallbacks_are_stable() {
        let base = Url::parse("https://example.org/feeds/source.xml").unwrap();
        for (name, bytes) in [
            ("RDF", super::RSS1_RDF_XML),
            ("RSS", super::RSS2_XML),
            ("Atom", super::ATOM_XML),
        ] {
            let original = bytes.to_vec();
            let parsed = parse_feed(bytes, &base).unwrap();
            assert_eq!(bytes, original.as_slice());
            assert_eq!(parsed, parse_feed(bytes, &base).unwrap());
            assert_eq!(parsed.items.len(), 7);
            assert_eq!(parsed.items[0].key, "urn:uuid:00000000-0000-0000-0000-000000000000");
            assert_eq!(parsed.items[0].title.as_deref(), Some(format!("{name} one").as_str()));
            assert_eq!(parsed.items[0].article_url.as_deref(), Some("https://example.org/one"));
            assert_eq!(parsed.items[0].published_at, Some(1706933106));
            assert_eq!(parsed.items[1].key, "urn:example:a&b");
            assert_eq!(parsed.items[1].title.as_deref(), Some(format!("{name} two").as_str()));
            assert_eq!(parsed.items[1].article_url.as_deref(), Some("https://example.org/two"));
            assert_eq!(parsed.items[1].published_at, None);
            assert_eq!(parsed.items[2].key, "5d78407428872d6090eeca4c90a5e228");
            assert_eq!(
                parsed.items[2].title.as_deref(),
                Some(format!("{name} opaque").as_str())
            );
            assert_eq!(
                parsed.items[2].article_url.as_deref(),
                Some("https://example.org/opaque")
            );
            assert_eq!(parsed.items[2].published_at, None);
            assert_eq!(parsed.items[3].key, "https://example.org/empty");
            assert_eq!(parsed.items[3].title.as_deref(), Some(format!("{name} empty").as_str()));
            assert_eq!(
                parsed.items[3].article_url.as_deref(),
                Some("https://example.org/empty")
            );
            assert_eq!(parsed.items[3].published_at, None);
            assert_eq!(parsed.items[4].key, "https://example.org/absent");
            assert_eq!(
                parsed.items[4].title.as_deref(),
                Some(format!("{name} absent").as_str())
            );
            assert_eq!(
                parsed.items[4].article_url.as_deref(),
                Some("https://example.org/absent")
            );
            assert_eq!(parsed.items[4].published_at, None);
            for (index, title) in [(5, "empty linkless"), (6, "linkless")] {
                assert_eq!(parsed.items[index].key.len(), 64);
                assert_eq!(
                    parsed.items[index].title.as_deref(),
                    Some(format!("{name} {title}").as_str())
                );
                assert_eq!(parsed.items[index].article_url, None);
                assert_eq!(parsed.items[index].published_at, None);
            }
        }
    }

    #[test]
    fn digest_and_invalid_input() {
        assert_eq!(
            body_digest(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        let base = Url::parse("https://example.org/").unwrap();
        assert!(parse_feed(b"not xml", &base).is_err());
        assert!(parse_feed(br#"{"version":"https://jsonfeed.org/version/1.1","items":[]}"#, &base).is_err());
        assert!(parse_feed(br#"<rss version="0.91"><channel/></rss>"#, &base).is_err());
        assert!(parse_feed(br#"<rss version="2.0"><channel></rss>"#, &base).is_err());
    }

    #[test]
    fn rdf_requires_rss_content_and_empty_links_are_absent() {
        let base = Url::parse("https://example.org/feed.xml").unwrap();
        let unrelated =
            br#"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"><thing xmlns="urn:other"/></rdf:RDF>"#;
        assert!(matches!(parse_feed(unrelated, &base), Err(IngestError::Unparseable(_))));
        let rss = br#"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns="http://purl.org/rss/1.0/"><channel/><item><title>Blank</title><link>   </link></item><item><title>Empty</title><link/></item></rdf:RDF>"#;
        let first = parse_feed(rss, &base).unwrap();
        assert_eq!(first, parse_feed(rss, &base).unwrap());
        assert_eq!(first.items.len(), 2);
        for item in first.items {
            assert_eq!(item.article_url, None);
            assert_eq!(item.key.len(), 64);
            assert_ne!(item.key, base.as_str());
        }
    }

    #[test]
    fn rdf_nested_relative_bases_resolve_item_links() {
        let base = Url::parse("https://example.org/feed.xml").unwrap();
        let xml = br#"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns="http://purl.org/rss/1.0/" xml:base="news/"><item rdf:about="publisher-id" xml:base="world/"><link xml:base="today/">story</link></item></rdf:RDF>"#;
        let parsed = parse_feed(xml, &base).unwrap();
        assert_eq!(parsed.items[0].key, "publisher-id");
        assert_eq!(
            parsed.items[0].article_url.as_deref(),
            Some("https://example.org/news/world/today/story")
        );
    }
}

mod management {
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
        assert!(flows.fire_calls.lock().unwrap().is_empty());
        fetcher.push(NEW_URL, fetched(NEW_URL, body("new")));
        refresh(&mut actor, id).await;
        pump(&mut actor).await;
        assert_eq!(items(&mut actor, id, 200).await.len(), 2);
        assert_eq!(flows.fire_calls.lock().unwrap().len(), 1);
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
        assert!(flows.fire_calls.lock().unwrap().is_empty());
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
        assert!(flows.fire_calls.lock().unwrap().is_empty());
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
        assert!(flows.fire_calls.lock().unwrap().is_empty());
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
        assert!(flows.fire_calls.lock().unwrap().is_empty());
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
        let calls_before = flows.fire_calls.lock().unwrap().len();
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
        assert_eq!(flows.fire_calls.lock().unwrap().len(), calls_before);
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
}

mod polling {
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
                let (_, raw, _, _) = actor
                    .store()
                    .await
                    .unwrap()
                    .get_item_detail(&item.id)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(raw.as_deref(), Some(body));
            }
            assert!(flows.fire_calls.lock().unwrap().is_empty());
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
        assert!(flows.fire_calls.lock().unwrap().is_empty());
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
        assert!(flows.fire_calls.lock().unwrap().is_empty());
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
        let calls = flows.fire_calls.lock().unwrap();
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
        assert_eq!(flows.fire_calls.lock().unwrap().len(), 2);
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
        assert!(flows.fire_calls.lock().unwrap().is_empty());
    }
}

mod retention_clocks {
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
                title: None,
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
                title: None,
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
                        summary_text: None,
                        body_raw: None,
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
            let (item, raw, _, _) = store.get_item_detail(&id).await.unwrap().unwrap();
            let present = [raw.is_some(), item.html.is_some(), item.markdown.is_some()];
            for slot in 0..3 {
                assert_eq!(present[slot], policies[(rotation + slot) % 3] != policies[1]);
            }
            clock.advance(2 * DAY);
            sweep(&store, &clock).await;
            let (item, raw, _, _) = store.get_item_detail(&id).await.unwrap().unwrap();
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
        let (item, raw, _, _) = store.get_item_detail(&id).await.unwrap().unwrap();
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
}

mod support {
    use std::collections::{HashMap, HashSet, VecDeque};
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicI64, Ordering},
    };

    use aves::flow::{
        FireSourceTriggerInput, FlowError, FlowExecutionId, FlowTriggerRecord, FlowTriggerSourceService,
        ListSourceTriggersInput, SourceTriggersListedOutput, StartedOutput,
    };
    use aves::runtime::ServiceReader;
    use tempfile::TempDir;
    use tokio::sync::{mpsc, oneshot};
    use uuid::Uuid;

    use super::super::super::error::FeedsError;
    use super::super::super::fetch::{FeedFetcher, FetchError, FetchOutcome, FetchRequest};
    use super::super::super::messages::{FeedsRequest, FeedsRequestPayload, FeedsResponse};
    use super::super::{Actor, Clock};

    type FetchReply = Result<FetchOutcome, FetchError>;

    struct ScriptedFetch {
        result: FetchReply,
        gate: Option<oneshot::Receiver<()>>,
        entered: Option<oneshot::Sender<()>>,
    }

    #[derive(Default)]
    pub(super) struct MockFetcher {
        scripts: Mutex<HashMap<String, VecDeque<ScriptedFetch>>>,
        pub(super) requests: Mutex<Vec<FetchRequest>>,
    }

    impl MockFetcher {
        pub(super) fn push(&self, url: &str, result: FetchReply) {
            self.enqueue(url, result, None, None);
        }

        pub(super) fn push_gated_with_started(
            &self,
            url: &str,
            result: FetchReply,
        ) -> (oneshot::Sender<()>, oneshot::Receiver<()>) {
            let (release, gate) = oneshot::channel();
            let (entered, started) = oneshot::channel();
            self.enqueue(url, result, Some(gate), Some(entered));
            (release, started)
        }

        fn enqueue(
            &self,
            url: &str,
            result: FetchReply,
            gate: Option<oneshot::Receiver<()>>,
            entered: Option<oneshot::Sender<()>>,
        ) {
            self.scripts
                .lock()
                .unwrap()
                .entry(url.to_owned())
                .or_default()
                .push_back(ScriptedFetch { result, gate, entered });
        }
    }

    #[async_trait::async_trait]
    impl FeedFetcher for MockFetcher {
        async fn fetch(&self, request: FetchRequest) -> FetchReply {
            let url = request.url.to_string();
            self.requests.lock().unwrap().push(request);
            let scripted = self
                .scripts
                .lock()
                .unwrap()
                .get_mut(&url)
                .and_then(VecDeque::pop_front)
                .expect("no scripted response for fetch URL");
            if let Some(entered) = scripted.entered {
                let _ = entered.send(());
            }
            if let Some(gate) = scripted.gate {
                gate.await.expect("fetch gate dropped without release");
            }
            scripted.result
        }
    }

    #[derive(Clone, Default)]
    pub(super) struct TestClock(Arc<AtomicI64>);

    impl TestClock {
        pub(super) fn new(now: i64) -> Self {
            Self(Arc::new(AtomicI64::new(now)))
        }
        pub(super) fn set(&self, now: i64) {
            self.0.store(now, Ordering::SeqCst);
        }
        pub(super) fn advance(&self, seconds: i64) {
            self.0.fetch_add(seconds, Ordering::SeqCst);
        }
        pub(super) fn clock(&self) -> Clock {
            let now = self.0.clone();
            Arc::new(move || now.load(Ordering::SeqCst))
        }
    }

    #[derive(Default)]
    pub(super) struct StubFlows {
        pub(super) inventory: Mutex<Vec<FlowTriggerRecord>>,
        pub(super) current: Mutex<HashMap<Uuid, (String, serde_json::Value)>>,
        pub(super) disabled: Mutex<HashSet<Uuid>>,
        pub(super) fail_inventory: AtomicBool,
        pub(super) fire_calls: Mutex<Vec<FireSourceTriggerInput>>,
        pub(super) accepted_starts: Mutex<Vec<Uuid>>,
        pub(super) inventory_gate: Mutex<Option<oneshot::Receiver<()>>>,
        pub(super) fire_gate: Mutex<Option<oneshot::Receiver<()>>>,
    }

    impl StubFlows {
        pub(super) fn set_triggers(&self, triggers: Vec<FlowTriggerRecord>) {
            let current = triggers
                .iter()
                .map(|trigger| {
                    (
                        trigger.trigger_id,
                        (trigger.adapter_kind.clone(), trigger.adapter_config.clone()),
                    )
                })
                .collect();
            *self.current.lock().unwrap() = current;
            *self.disabled.lock().unwrap() = triggers
                .iter()
                .filter(|trigger| !trigger.enabled)
                .map(|trigger| trigger.trigger_id)
                .collect();
            *self.inventory.lock().unwrap() = triggers;
        }
    }

    #[async_trait::async_trait]
    impl FlowTriggerSourceService for StubFlows {
        async fn list_source_triggers(
            &self,
            input: ListSourceTriggersInput,
        ) -> Result<SourceTriggersListedOutput, FlowError> {
            assert_eq!(input.adapter_kind, "feeds");
            let gate = self.inventory_gate.lock().unwrap().take();
            if let Some(gate) = gate {
                let _ = gate.await;
            }
            if self.fail_inventory.load(Ordering::SeqCst) {
                return Err(FlowError::TriggerNotFound);
            }
            Ok(SourceTriggersListedOutput {
                triggers: self.inventory.lock().unwrap().clone(),
            })
        }

        async fn fire_source_trigger(&self, input: FireSourceTriggerInput) -> Result<StartedOutput, FlowError> {
            let matches = self
                .current
                .lock()
                .unwrap()
                .get(&input.trigger_id)
                .is_some_and(|(kind, _)| kind != "cron")
                && !self.disabled.lock().unwrap().contains(&input.trigger_id);
            let trigger_id = input.trigger_id;
            self.fire_calls.lock().unwrap().push(input);
            let gate = self.fire_gate.lock().unwrap().take();
            if let Some(gate) = gate {
                let _ = gate.await;
            }
            if !matches {
                return Err(FlowError::TriggerNotFound);
            }
            self.accepted_starts.lock().unwrap().push(trigger_id);
            Ok(StartedOutput {
                execution_id: FlowExecutionId(Uuid::new_v4()),
            })
        }
    }

    pub(super) async fn actor_for(
        dir: &TempDir,
        fetcher: Arc<MockFetcher>,
        flows: Arc<StubFlows>,
        clock: TestClock,
    ) -> Actor {
        let (_, receiver) = mpsc::channel(16);
        let (broadcast_tx, _) = mpsc::channel(16);
        Actor::new(
            receiver,
            broadcast_tx,
            dir.path().to_path_buf(),
            fetcher,
            clock.clock(),
            ServiceReader::from_published_test_service(flows),
        )
        .await
        .unwrap()
    }

    pub(super) async fn request(actor: &mut Actor, payload: FeedsRequestPayload) -> Result<FeedsResponse, FeedsError> {
        let (reply_to, mut reply) = oneshot::channel();
        actor
            .handle_message(FeedsRequest { payload, reply_to })
            .await;
        loop {
            tokio::select! {
                result = &mut reply => return result.expect("actor dropped reply"),
                Some(result) = actor.fetch_rx.recv() => actor.handle_fetch_result(result).await,
                Some(result) = actor.enrich_rx.recv() => actor.handle_enrichment_result(result).await,
                Some(result) = actor.inventory_rx.recv() => actor.apply_inventory(result).await,
            }
        }
    }

    /// Settle all actor-owned workers and the results they produce. Release gates first.
    pub(super) async fn pump(actor: &mut Actor) {
        loop {
            if let Ok(result) = actor.fetch_rx.try_recv() {
                actor.handle_fetch_result(result).await;
            } else if let Ok(result) = actor.enrich_rx.try_recv() {
                actor.handle_enrichment_result(result).await;
            } else if let Ok(result) = actor.inventory_rx.try_recv() {
                actor.apply_inventory(result).await;
            } else if actor.tasks.is_empty() {
                break;
            } else {
                tokio::select! {
                    Some(result) = actor.fetch_rx.recv() => actor.handle_fetch_result(result).await,
                    Some(result) = actor.enrich_rx.recv() => actor.handle_enrichment_result(result).await,
                    Some(result) = actor.inventory_rx.recv() => actor.apply_inventory(result).await,
                    Some(result) = actor.tasks.join_next() => result.expect("actor worker failed"),
                }
            }
        }
    }

    /// Drive the actor until a specific scripted fetch reaches its closed gate.
    pub(super) async fn pump_until_gated(actor: &mut Actor, mut started: oneshot::Receiver<()>) {
        loop {
            tokio::select! {
                result = &mut started => { result.expect("gated fetch never started"); return; }
                Some(result) = actor.fetch_rx.recv() => actor.handle_fetch_result(result).await,
                Some(result) = actor.enrich_rx.recv() => actor.handle_enrichment_result(result).await,
                Some(result) = actor.inventory_rx.recv() => actor.apply_inventory(result).await,
                Some(result) = actor.tasks.join_next(), if !actor.tasks.is_empty() => result.expect("actor worker failed"),
            }
        }
    }

    pub(super) fn rss1_fixture() -> &'static [u8] {
        super::RSS1_RDF_XML
    }
    pub(super) fn rss2_fixture() -> &'static [u8] {
        super::RSS2_XML
    }
    pub(super) fn atom_fixture() -> &'static [u8] {
        super::ATOM_XML
    }
}
