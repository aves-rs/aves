---
title: Using Feeds
type: guide
updated: 2026-12-14
references:
  - crates/tyto/src/lib.rs
  - crates/tyto/src/feeds/messages.rs
  - crates/tyto/src/feeds/flow.rs
  - crates/tyto/src/feeds/management.rs
  - crates/tyto/src/feeds/pipeline.rs
  - crates/tyto/src/feeds/poll.rs
  - crates/aves/src/flow/triggers.rs
  - crates/aves/src/runtime/context.rs
---

# Using Feeds

Register RSS 1.0, RSS 2.0 or Atom feeds, read their items, and start Flows when new items arrive. For the fetch policy, identity and retention contracts, see [Tyto Feeds Architecture](../architecture/tyto/feeds.md).

## 1. Compose the Flow registry

```rust
use aves::flow::TriggerRegistry;
use tyto::{messaging_trigger_registry, register_feeds_triggers};

// Feeds only: `TriggerRegistry::new()`. Feeds with Messaging: `messaging_trigger_registry()`.
let mut registry = messaging_trigger_registry();
register_feeds_triggers(&mut registry)?;
// Supply `registry` as Flow's construction input (`aves::runtime::ConstructionInputs::with`).
```

Register the kind before creating feeds triggers. An application that creates no feeds triggers does not need the helper. Start Feeds with the public `startServer` operation; it needs no credential.

## 2. Create and read feeds

Each dispatcher takes an `&aves::BusRpcContext` and a generated input struct, and returns `Result<Output, FeedsError>`. No downstream error conversion is required.

```rust
use tyto::{
    CreateFeedInput, EditFeed, EditFeedInput, FeedEnrichment, FeedRetention, ListFeedItemsInput,
    NewFeed, ReadFeedItemInput, RefreshFeedInput, RetentionPolicy, dispatch_create_feed,
    dispatch_edit_feed, dispatch_list_feed_items, dispatch_read_feed_item, dispatch_refresh_feed,
};

let created = dispatch_create_feed(&context, CreateFeedInput {
    input: NewFeed {
        url: "https://example.com/feed.xml".into(),   // absolute https, no userinfo
        interval_seconds: Some(900),                  // minimum 60
        enabled: None,                                // defaults to enabled
        enrichment: FeedEnrichment { full_text: true, markdown: true },
        retention: None,                              // defaults to 30 days after mark-read
    },
}).await?;

dispatch_edit_feed(&context, EditFeedInput {
    id: created.feed.id,
    input: EditFeed {
        url: None,
        interval_seconds: None,
        enrichment: None,
        retention: Some(FeedRetention {
            raw: RetentionPolicy::AfterStorageDays { days: 7 },
            html: RetentionPolicy::AfterMarkReadDays { days: 30 },
            markdown: RetentionPolicy::AfterMarkReadDays { days: 30 },
        }),
    },
}).await?;

// A new feed has no items until its first body is ingested. Refresh runs a normal
// immediate poll (no force); the list stays empty if that poll has not stored items.
dispatch_refresh_feed(&context, RefreshFeedInput { id: created.feed.id }).await?;

let page = dispatch_list_feed_items(&context, ListFeedItemsInput {
    feed_id: created.feed.id,
    offset: 0,
    limit: 50,                                        // clamped to 200
}).await?;

if let Some(first) = page.items.first() {
    // Does not change read state.
    let item = dispatch_read_feed_item(&context, ReadFeedItemInput { item_id: first.id }).await?;
}
```

Without an explicit refresh, the first scheduled poll runs within about a minute of creation. Other operations: `listFeeds`, `setFeedEnabled`, `deleteFeed`, `markFeedItemRead`, `markFeedItemUnread`, and `stopServer`.

## 3. Start a Flow for new items

Create a Flow trigger through Flow's own operation (`createFlowTrigger`). Feeds exposes no trigger operations. The trigger row needs:

```json
{
  "trigger": {
    "trigger_id": "2b0c6f0e-6c1f-4c7a-9d3e-7f1a2b3c4d5e",
    "flow_id": "<existing flow id>",
    "revision": 1,
    "adapter_kind": "feeds",
    "adapter_config": { "feed_id": "<feed uuid>" },
    "state": {},
    "enabled": true,
    "next_fire_at": null,
    "last_fired_at": null
  }
}
```

`adapter_config` must contain only `feed_id`, with a non-nil UUID; any other field is rejected. The Flow must be automatic-enabled to be started by a source.

When a new item is discovered, the Flow receives this pulse. The `source` value is the adapter kind:

```json
{
  "source": "feeds",
  "trigger_id": "2b0c6f0e-6c1f-4c7a-9d3e-7f1a2b3c4d5e",
  "feed_id": "9f1e…",
  "item_id": "5a7d…",
  "title": "Release notes",
  "url": "https://example.com/posts/1",
  "published_at": 1797200000,
  "html": "<article>…</article>",
  "markdown": "# Release notes…"
}
```

`title`, `url`, `published_at`, `html` and `markdown` are `null` when absent. Treat `html` and `markdown` as untrusted text. The raw feed XML is never included; read it with `readFeedItem` if needed.

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| The first ingested body stores items but fires nothing | Intended silent baseline. Only items discovered after the first ingested body fire. A `304` does not initialize a feed. |
| `refreshFeed` returns `FeedDisabled` | Enable the feed with `setFeedEnabled`. |
| `refreshFeed` returns `BackoffActive { until }` | The server asked for a delay, or failures are backing off. Refresh is not forced; wait until `until`. |
| `refreshFeed` reports an internal error about stopping | Start Feeds with `startServer`. |
| Creating a `feeds` trigger reports an unknown adapter kind | The Flow registry lacks the `feeds` kind. Register it with `register_feeds_triggers` in the registry Flow is built from. |
| Creating a `feeds` trigger reports invalid configuration | `adapter_config` has an unknown field or a nil `feed_id`. Use exactly `{ "feed_id": "<non-nil uuid>" }`. |
| A trigger never fires | Check the trigger is enabled, `adapter_kind` is `feeds`, `feed_id` matches the feed, and the Flow is automatic-enabled. A trigger changed to another feed or config stops matching. |
| `readFeedItem` returns no `html`, `markdown` or `raw_xml` | Artifact absence, not an error: the artifact was never produced (enrichment disabled or failed, not retried), or retention expired it. |
| `readFeedItem` or `markFeedItemRead` returns `ItemPurged` | The item row was purged after its artifacts and references expired. Only its seen key remains, so it is not recreated and does not trigger again. |
| Invalid URL or settings errors on create or edit | URLs must be absolute `https` with no userinfo. Markdown requires `full_text`. Interval must be at least 60 s. Retention days must be positive. |
| Fetch failures to a public host | A destination that resolves to a non-public address, a redirect past 3 hops, a body over 4 MiB, or a 10 s timeout is refused. Check the feed host's DNS and redirects. |

## Related

- [Tyto Feeds Architecture](../architecture/tyto/feeds.md)
- [Flow Domain Architecture](../architecture/aves/flow-domain.md#source-triggers)
- [Tyto AGENTS.md](../../crates/tyto/AGENTS.md)
