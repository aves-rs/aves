---
title: Tyto Feeds Architecture
type: architecture
updated: 2026-12-14
references:
  - crates/tyto/AGENTS.md
  - crates/tyto/src/lib.rs
  - crates/tyto/src/feeds/mod.rs
  - crates/tyto/src/feeds/domain.rs
  - crates/tyto/src/feeds/handle.rs
  - crates/tyto/src/feeds/actor.rs
  - crates/tyto/src/feeds/actor/tests.rs
  - crates/tyto/src/feeds/pipeline.rs
  - crates/tyto/src/feeds/poll.rs
  - crates/tyto/src/feeds/fetch.rs
  - crates/tyto/src/feeds/ingest.rs
  - crates/tyto/src/feeds/enrichment.rs
  - crates/tyto/src/feeds/retention.rs
  - crates/tyto/src/feeds/flow.rs
  - crates/tyto/src/feeds/store_items.rs
  - crates/tyto/src/feeds/store_retention.rs
  - crates/tyto/src/feeds/queries/retention_candidates.sql
  - crates/tyto/src/feeds/queries/retention_snapshots.sql
  - crates/tyto/src/feeds/queries/retention_purge.sql
  - crates/tyto/migrations/0002_feeds_store.sql
  - crates/aves/src/utils/net.rs
  - crates/corv/src/discuss/asset_sources.rs
  - crates/aves/src/flow/triggers.rs
  - crates/aves/src/flow/messages.rs
  - crates/aves/src/flow/actor.rs
---

# Tyto Feeds Architecture

Feeds is a private sibling domain in `aves-tyto` beside Messaging. It polls one explicit RSS or Atom URL per feed over public HTTPS, stores exact raw bodies and discovered items in `messages.db`, optionally extracts article HTML and Markdown, applies per-artifact retention, and starts Flows through a `feeds` source trigger. Feeds takes no Messaging credential and reads no Config section.

## Composition

- `src/lib.rs` is the only export boundary. Feeds exports typed DTOs, `FeedsDomain`, `FeedsBroadcast`, `FeedsError`, `FeedsTriggerConfig`, and `register_feeds_triggers`.
- `register_feeds_triggers(&mut TriggerRegistry)` adds the `feeds` kind to a registry the application owns. `TriggerRegistry` has no merge. An application that uses Feeds triggers only starts from `TriggerRegistry::new()`; one that also uses Messaging triggers starts from `messaging_trigger_registry()`. Either then calls this helper on that registry. Register the kind in the registry Flow is constructed with before creating feeds triggers. Applications that create no Feeds triggers do not need the helper.
- The embedding application installs `FeedsDomain` in its root context. The domain requires `FeedsBroadcast: Into<Root>` and `FlowBroadcast: TryFrom<Root>`.
- Feeds declares `aves::domain!` with outbound routing and no privileged services or Config section. Its lifecycle hooks call the public `startServer`/`stopServer` operations. See [Declaration-Driven Handler Routing](../../concepts/declaration-driven-handler-routing.md#routing-only-declarations).
- `FeedItemReceived` is emitted for newly stored items (including the first poll) after any requested enrichment settles. `FeedItemEnrichmentFailed` identifies the failure stage without exposing remote error text. Neither broadcast depends on Flow.

## Storage

- Feeds opens `<BootDirectories.data_dir>/messages.db` with its own ledger `__feeds_migrations` and migration `0002_feeds_store.sql`. Messaging's `__peitho_migrations` and its SQL are unchanged.
- Tables: `feeds` (settings, retention slots, poll state, validators, last body digest, generation, initialized flag), `feed_items`, `feed_snapshots` (exact raw bytes, unique per feed and digest), `feed_snapshot_refs` (item-to-snapshot references with their own storage clock), and `feed_seen_keys` (unique per feed and key).
- The Feeds actor is the sole writer of these tables. It opens its own connection. On `StopServer` it runs maintenance once.

## Fetch policy

Every outbound request goes through `fetch.rs`. Only feed URLs and parsed article URLs are fetched.

- Scheme must be `https`. URLs with credentials are refused before any connection.
- Each hop resolves its host once. Every resolved address must pass `aves::utils::net::global_address`, which rejects special-purpose ranges and all IPv4-mapped IPv6 addresses. The shared classifier is also used by Corv's `asset_sources`. Feeds does not depend on Corv.
- The transport connects only to the addresses validated for that hop, and it sees the hostname for TLS identity.
- Redirects are followed manually, up to 3 hops. Each hop repeats the validate-then-connect cycle. A fourth redirect is a typed error.
- A 10 s deadline covers the whole fetch. The body is capped at 4 MiB while streaming. Fetch and enrichment together use 4 concurrency slots.
- `304` is a not-modified outcome. `429` or `503` with `Retry-After` is a server-backoff outcome, honored in full. Other non-2xx statuses are fetch errors.

## Parsing and identity

- Format validation runs first over the whole document: one root, RSS 1.0, RSS 2.0 or Atom only, no text outside the root, and XML depth at most 64. The base-URI budgets (4096 bytes per URI, 16 KiB base stack) apply to the RSS 1.0 (RDF) path only.
- RSS 1.0 goes through the direct RDF path. RSS 2.0 and Atom go through `feed-rs =3.1.0` with an empty-returning id generator. Absent ids stay absent.
- Seen key: a non-empty entry id (decoded by the XML layer) is the publisher's key. An empty id falls back to the canonical article URL, then to a SHA-256 digest of length-prefixed title, publication time and link. Keys carry no source-kind tag.
- Known and accepted (noFix): a publisher id equal to another item's article URL collides, and the two are deduplicated as one item. A publisher id equal to its own permalink is intentionally keyed by that URL, so it deduplicates against that permalink.
- The body digest is SHA-256 of the raw bytes. A `200` whose digest equals the feed's last successful digest writes no snapshot, no reference and no item, and renews no retention clock. Poll schedule and failure state still update.

## Poll lifecycle

- One select loop runs requests, a 60 s poll tick, fetch results, enrichment results, inventory results, and a 300 s retention sweep. Fetches run off-loop; the actor alone commits.
- Failures double the feed's configured interval per consecutive failure, capped at 24 h. A server `Retry-After` is honored in full. The effective backoff is the later of the two.
- Manual refresh is a normal immediate poll. It is rejected while backoff is active or the feed is disabled. It coalesces with an in-flight poll. There is no force and no replay.
- The first successfully ingested body is the **silent baseline**: it stores every discovered item and never fires Flows. The initialized flag commits in the same write. A `304` does not initialize a feed.
- Commit order for new items: raw snapshot, references, seen key, item row, then enrichment, then dispatch.

## Fencing

Every asynchronous stage re-checks: runtime running state, runtime epoch, feed existence, enabled state and URL generation. The stages are fetch result intake, ingest commit, enrichment intake, and dispatch. A mismatch drops the result with a warning.

- A URL edit bumps the generation, clears validators and the last digest, and cancels feed work. The feed ID, settings, seen keys, history and initialized flag are kept.
- Disable and delete fence the same way.
- `StopServer` bumps the epoch and aborts owned tasks. Results from before a stop are discarded after a restart.
- In-flight requests may still complete, but their results are fenced. Cancellation does not abort a request already on the wire.

## Flow dispatch

- Trigger configuration is `FeedsTriggerConfig { feed_id }` with `deny_unknown_fields`. The adapter kind is `feeds`.
- Dispatch uses the existing `FireSourceTrigger` operation. Flow owns start admission; Feeds matches candidates using the latest inventory it has received.
- Inventory comes from `ListSourceTriggers` and refreshes on `TriggersChanged`. Dispatch is held until the startup inventory read settles.
- For each new non-baseline item, after enrichment settles (even if it failed), Feeds makes one attempt per matching trigger. A rejected or failed attempt is logged and not retried.
- The pulse is JSON: `source`, `trigger_id`, `feed_id`, `item_id`, `title`, `url`, `published_at`, `html`, `markdown`. Raw XML stays in Tyto. Copies inside Flow are governed by Flow.

## Enrichment

- Options: `full_text`, and `markdown` (which requires `full_text`).
- Full text fetches the article URL through `fetch.rs`, extracts the main body with Readability, and keeps the extracted HTML only. Markdown is converted from that extracted HTML.
- Missing URL, fetch failure, extraction failure or conversion failure leaves the artifact absent. HTML survives a Markdown failure. There is no excerpt fallback and no retry.
- Enrichment lost to a stop or crash stays absent. Enrichment for a purged item is a no-op.

## Retention

- Slots `raw`, `html` and `markdown` each take `forever`, `after_storage` days, or `after_mark_read` days. The default is 30 days after mark-read, so unread items do not expire.
- `markFeedItemRead` sets `read_at` once. Repeat marks do not renew it. `markFeedItemUnread` clears it. Reads never mutate read state.
- Raw references expire by their own `stored_at` under `after_storage`, or by the item's `read_at` under `after_mark_read`. Expiry is derived from anchors on every sweep, so a policy edit re-times survivors only. An item whose references all expire is marked `raw_expired`, a terminal state for the raw slot that cannot be re-created. Item purge is a separate step: it deletes the item row only when no artifacts or references remain, and keeps the seen key.
- `readFeedItem` returns the newest surviving snapshot among the item's retained references as its raw body. When no reference survives, the raw artifact is absent.
- A snapshot with no references that was previously referenced is deleted. A snapshot that was never referenced uses its fetch time.
- Items with no artifacts and no references are purged, except items with enrichment in flight. Purged rows keep only their seen key, which keeps suppressing triggers.
- The sweep filters candidates in SQL by policy kind and anchor. It is neither batched nor limited to already-due rows. Rust `is_expired` decides due-ness. Purge is one set-based `DELETE` with in-flight exclusions bound through `json_each`.
- `deleteFeed` removes Feeds-owned rows in one transaction. Flow trigger rows persist and become inert.

## Untrusted artifacts

Feed bodies, extracted HTML and Markdown are stored and forwarded as data. Feeds never renders or evaluates them, and never follows links in them. Consumers must sanitize before rendering.

## Accepted limits

- Enrichment lost to a stop or crash is not retried.
- Server backoff is not capped by design.
- A crash between commit and fire can miss a Flow start. A restart does not replay it.
- Trigger changes racing dispatch are best effort. A dispatch can use an inventory entry from before a trigger was reassigned.
- Three formats only. No URL discovery, authenticated feeds, publishing, backfill, or browser-rendered assets.

## Related

- [Using Feeds](../../guides/using-feeds.md)
- [Flow Domain Architecture](../aves/flow-domain.md#source-triggers)
- [Tyto AGENTS.md](../../../crates/tyto/AGENTS.md)
- [Tyto Subscriptions](subscriptions.md)
