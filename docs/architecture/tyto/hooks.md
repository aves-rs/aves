---
title: Hooks Domain
type: architecture
updated: 2026-12-23
references:
  - crates/tyto/src/hooks/mod.rs
  - crates/tyto/src/hooks/actor.rs
  - crates/tyto/src/hooks/listener.rs
  - crates/tyto/src/hooks/intake.rs
  - crates/tyto/src/hooks/management.rs
  - crates/tyto/src/hooks/database.rs
  - crates/tyto/src/hooks/flow.rs
  - crates/tyto/src/hooks/messages.rs
  - crates/tyto/src/hooks/domain.rs
  - crates/tyto/migrations/0005_hooks_store.sql
  - crates/tyto/src/limits.rs
---

# Hooks Domain

Hooks is a private sibling domain on the Tyto runtime. It owns an in-process HMAC-authenticated HTTP listener for provider webhooks (currently GitHub PR-opened events) and a memory-only receipt intake the application drains through `HooksManagementService`. No public surface, no broadcasts, no receipt persistence — a delivery edge, not a ledger.

## Lifecycle and store

`HooksDomain` has three privileged services: `HooksLifecycleService` (Start/Stop), `HooksManagementService` (sources, endpoint, discover/lookup/take-receipts), `HooksSecretService` (SupplySecret/RemoveSecret).

`handle.rs` constructs the actor eagerly. `HooksStore::open` against `<BootDirectories.data_dir>/messages.db` and the `__hooks_migrations` ledger (migration `0005_hooks_store.sql`) **panic on failure** via `new(...).expect` — construction aborts, not a recoverable error. The same `messages.db` holds Messaging and Feeds tables under disjoint ledgers.

Post-open, `registry.load()` and `registry.get_endpoint()` are warn-and-continue. `StopServer` calls `registry.maintain()` but **retains the store** (no reopen, no re-migrate). `StartServer` re-uses the existing store handle.

## Store tables

- `hooks_sources(id, display_name, provider, repository, event_filter, enabled, secret_ref, version)` — one row per source. `version` is a monotonic u32 advanced inside `update_source` and `advance_secret_versions` transactions.
- `hooks_endpoint(id = 1, address)` — single-row endpoint configuration.
- Secrets are **memory-only** (`SourceSecretState.secrets`). `secret_ref` on the source row is a label, not the secret. Rotation fences every source using that reference atomically via `advance_secret_versions`.

## Source state and availability

A source is `available` only when all of: server running, endpoint configured **and** listener bound, source `enabled`, and secret supplied for its `secret_ref`. `version` advances on every committed settings change, enable/disable, secret supply and secret remove. `HookLookup` / `HookDiscovery` report computed availability as claim-time facts — neither is a promise the next delivery succeeds, because a concurrent change can fence it first.

## Listener and endpoint

`set_endpoint` stages a fresh bind before committing. The configured address is parsed as a numeric `SocketAddr`. If the bind fails, the previous endpoint and listener stay live (staged failure preserves old state); while currently bound the same endpoint is reused, and while stopped persists only in the store.

The listener is a plain TCP `axum` server bound to the configured `SocketAddr`. **TLS and external exposure are the embedding application's responsibility** — Hooks binds plain TCP; the address is parsed and validated as a `SocketAddr` but Hooks does not terminate TLS or manage public reachability.

A listener carries a monotonic `generation`. Only the current generation's offers are admitted; superseded listeners return `503` at request entry. `IN_FLIGHT = 4` delivery slots per listener (semaphore), `BODY_DEADLINE = 30s`, `OFFER_DEADLINE = 30s`. The per-listener shutdown task uses a 5-second `tokio::time::timeout` before abort — a shutdown-timeout cap, not a fixed drain.

## Delivery path and request semantics

Path: `POST /hooks/{source_id}` (`hooks_delivery_path(source_id)` returns the path only, e.g. `/hooks/<uuid>`). Required headers: `x-hub-signature-256: sha256=<64 hex>`, `x-github-event`, `x-github-delivery` (parsed UUID; non-UUID rejected).

Signature: strict `sha256=` prefix, exactly 64 hex digits, HMAC-SHA256 over the raw body. No SHA-1 fallback. **Form-urlencoded bodies are rejected** (`415`); any other JSON-friendly content type is accepted — no strict allowlist, and `application/json` is the documented provider-configuration form. Body size bounded by `DefaultBodyLimit::max(RECEIPT_SIZE_LIMIT_BYTES)` at the handler (100 MB, `src/limits.rs`), enforced on the wire before signature verification.

### Response semantics

| Code | Meaning |
|---|---|
| 204 | **Accepted-authenticated.** Returned both for qualifying deliveries that are admitted and for authenticated-but-ignored events (ping, wrong action, wrong repo). Not returned for bad signatures or unavailable sources. |
| 400 | Malformed payload or missing required header. |
| 401 | Invalid or missing `x-hub-signature-256`. |
| 404 | Source unknown or unavailable (disabled, missing secret, not in snapshot). |
| 408 | Body read timed out (`BODY_DEADLINE`). |
| 409 | Stale offered configuration — listener's source/snapshot generation moved between verification and admission. |
| 413 | Body or serialized receipt exceeds `RECEIPT_SIZE_LIMIT_BYTES`. |
| 503 | Intake closed, full intake (count bound 64), handler saturation (no in-flight permit), or retired listener observed at request entry. |
| 504 | Offer reply channel lapsed — admission is uncertain; the receipt may still have been admitted. |

Repository and PR number come from the body; the delivery id is a parsed UUID and is **correlation only** — body authenticity comes from the HMAC, not from any header value. `HookProvider::GitHub` is the wire value `"github"`.

## Receipt ownership and intake

`HookIntake` is a memory-only `VecDeque<HookReceipt>` capped at `INTAKE_CAPACITY = 64`. The offer channel is also capacity 64. `TakeReceipts { count }` drains up to `count`. **No receipt is persisted.** `StopServer` clears the queue; receipts do not survive restarts. A receipt's serialized form is re-checked against `RECEIPT_SIZE_LIMIT_BYTES` at admission; an oversize receipt is refused even if the wire body was within the limit. Offer outcomes are fenced by listener `generation`, source `version`, `secret_generation`, and the `accepting` flag. A source edit, disable, delete, or secret rotation after delivery verification produces `SourceChanged` → `409`.

## Flow trigger binding

Adapter kind: `HOOKS_TRIGGER_ADAPTER_KIND = "webhook"` (`flow.rs`). `HookTriggerConfig { source_id: SpectaUuid }` — validates non-nil. Flow does not import Hooks; the application registers the kind via `register_hooks_triggers(&mut registry)` alongside Messaging and Feeds. Hooks does **not** read Flow's trigger inventory and does not subscribe to `TriggersChanged`. The application is the only receipt consumer; Flow dispatch is the application's responsibility after `TakeReceipts`, with its own freshness checks.

## Related

- [Tyto Subscriptions](subscriptions.md) — legacy trigger path and routines
- [Tyto Connection](connection.md) — connection model
- [Tyto Send](send.md) — outbound delivery, independent of Hooks
- [Tyto AGENTS.md](../../../crates/tyto/AGENTS.md) — local ownership
