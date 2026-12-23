# Tyto

Aves-based crate with three sibling private domains on one runtime: **Messaging** (inbound Email/Slack/Telegram listener runtime AND outbound `subscription.send`, plus the application-owned routine side branch), **Feeds** (RSS/Atom subscriptions and article enrichment), and **Hooks** (in-process provider webhook listener and receipt intake). Tyto never depends on Poseidon or knows how the embedding application stores credentials.

`src/lib.rs` is the only crate-root export boundary; `mod feeds`, `mod hooks`, and `mod messaging` are private. Paths in the Messaging section are relative to `crates/tyto/src/messaging/`, paths in the Feeds section are relative to `crates/tyto/src/feeds/`, and paths in the Hooks section are relative to `crates/tyto/src/hooks/`, unless shown in full.

## Messaging (`src/messaging/`)

### Ownership

- `actor.rs`: Actor state (credentials, listeners, inflows, channels), lifecycle (`new`/`start_server`/`stop_server`/`run` select loop), worker schedule, lazy `store()`, reconcile orchestration, `handle_message` public request routing, and credential supply/remove handlers inline.
- `connections.rs`: Connection CRUD handlers (`create_connection`, `update_connection`, `delete_connection`, `set_connection_enabled`, `list_connections`) and `start_test_connection` pre-save verification probe.
- `reconciliation.rs`: `reconcile`, `desired_connections`, `reconcile_inflows`, inflow management (`run_inflow`, `start_inflows`), subscriber dispatch (`dispatch_messages`), Flow trigger listener attachment (`trigger_inventory`, `desired_listeners`, `attach_listeners`, `remove_stale_listeners`).
- `sender.rs`: `prepare_send` connection/credential/transport resolution, Send dispatch setup (`start_send`).
- `delivery.rs`: `send_message` (Aves retry), Knowledge handoff, history event handlers (inbound/interaction/send completion).
- `flow_nodes.rs`: MessageNode/PermissionNode command routing (`handle_node_command`) and shared `NodeSetupError`.
- `messaging_nodes.rs`: MessageNode start/tick/cancel implementation.
- `permission_node.rs`: PermissionNode start/tick/cancel, interactive send, permission-request persistence.
- `permission_callbacks.rs`: Permission callback arbitration (`handle_interaction`), provider edit dispatch, expiry scanning.
- `domain.rs`: Generic runtime registration, `SUBSCRIPTION_TRIGGER_ADAPTER_KIND = "messaging"` and `ROUTINE_TRIGGER_ADAPTER_KIND = "messaging_routine"` constants, `is_connection_trigger` (raw `connection_id` string match against the subscription kind), `messaging_trigger_registry()` which registers **both** adapter kinds, and the privileged `MessagingRuntimeService` / `MessagingRoutineService`.
- `handle.rs`: Generated service routing; subscribes to `FlowBroadcast::TriggersChanged` on the root broadcast and dispatches `MessagingRequestPayload::TriggersChanged` to the actor (which re-applies routine registrations only — the legacy path does not react to this broadcast).
- `messages.rs`: Request/response envelopes, broadcast events, and generated RPC types.
- `types.rs`: Non-secret settings, trigger configuration, `MessagingCredentials`, `MessagingSenderConfig` (Email/Slack/Telegram variants), `PersistencePolicy`, `MessagingSendError`, `MessagingError` (stable `subscription` domain), `RetentionDuration`, `ConnectionRecord`, `NewConnection`, `EditConnection`, and provider config types.
- `database.rs`: `MessageStore` — `messages.db` query interface (connection CRUD, history writes, permission lifecycle, retention prune). The actor is the sole caller and writer of Messaging's tables.
- `migrations.rs` registers the SQL in `crates/tyto/migrations/` (a peer of `src/`) with Aves `MigrationRunner` for `messages.db` (`__peitho_migrations`). Do not edit `0001_messaging_store.sql`.
- `queries/`: SQL for connection CRUD, history writes, permission lifecycle, and the two-mode retention prune (`prune_expired` / `prune_callbacks` / `prune_accepted_sends`).
- `registrations.rs`: `NodeKindRegistration` for `MessageNode` and `PermissionNode`.
- `channels/mod.rs`: Contract-only — the stateful `MessagingPlugin` trait (`connect` / `verify_remote` / `send` / `send_metadata_schema` / `listen` / `subscribe` / `send_interactive` / `edit_interactive`), the `MessagingSubscription` target/ACL policy, `for_kind` selector, and the `CHANNEL_MESSAGE_BUFFER_SIZE` constant.
- `channels/{email,slack,telegram}/`: Per-provider module with `plugin.rs` (MessagingPlugin impl) / `connection.rs` / `subscribe.rs` / `filter.rs` / `send.rs` / `helpers.rs` / `test.rs` / `mod.rs` (composition, re-exports plugin).

### connect vs verify_remote

`connect` may prepare local provider state or authenticate a subset of transports (e.g., IMAP-only when SMTP is also configured), but does not exercise every configured transport end-to-end:
- **Slack**: calls `configure(settings, credentials)` to build the local `SlackClient` (plugin.rs:42-50); does not verify tokens.
- **Telegram**: builds the `Bot` client locally; does not call the Bot API.
- **Email**: opens an authenticated IMAP login session (only when IMAP is configured); SMTP-only send paths skip IMAP entirely.

`verify_remote` is the only authoritative all-configured authentication probe. It exercises every configured transport end-to-end without retaining connection state: IMAP login plus SMTP authentication (Email), `auth_test` plus `apps_connections_open` (Slack), and `get_me` (Telegram). The `MessagingPlugin` trait requires both methods.

### `messages.db` ownership

`MessageStore::open(&data_dir)` opens and migrates `<BootDirectories.data_dir>/messages.db` via `aves::MigrationRunner` (`__peitho_migrations`). `Actor::new` opens it eagerly; `actor.store()` lazily reopens on demand after `StopServer` clears it. `StopServer` calls `store.maintain()` before dropping the handle — Aves DB maintenance runs once per stop. The actor is the **sole writer** of Messaging's tables in `messages.db`; inflow tasks forward `InboundEvent` and `MessagingInteraction` to the actor over bounded channels, and the actor performs every `insert_inbound` / `insert_callback` / `insert_accepted_send` / permission-request write.

### Connection model

`messages.db.messaging_connections` is the **sole authority** for provider connections. The retired `peitho` Config section, `ReloadSettings`, `listChannelConfigs`, `config_key`, `MessagingConfigMap`, and `MessagingSettings` are gone. One inflow runs per enabled connection, keyed by the connection UUID. Each row holds `id`, `display_name`, `provider_type`, `credential_id` (Enclave UUID), `transport_settings` (JSON `ConnectionTransport`), `enabled`, and `retention_seconds`. Public bus ops: `listConnections`, `createConnection`, `updateConnection`, `setConnectionEnabled`, `deleteConnection`. `DeleteConnection` walks Flow on a best-effort basis via `remove_connection_triggers` — it iterates all Flows, calls `ListFlowTriggers`, filters each record with `is_connection_trigger` (compares `adapter_kind == "messaging"` and the raw `connection_id` string against `adapter_config.connection_id`), deletes matches, then `mark_deleted_for_connection` finalizes pending permission requests and `delete_connection` removes the row. A failed walk can leave trigger rows pointing at a deleted connection.

### Sender config

`MessagingSenderConfig::Email | Slack | Telegram` (defined in `types.rs`) references a `connection_id: SpectaUuid` plus a destination field (`channel_id` / `chat_id` / `from`). The credential and transport are resolved from `messages.db` by the actor — senders no longer carry a `credential_id` or inline transport.

### Subscription trigger config

`SubscriptionTriggerConfig` is `{ connection_id, subscribed_channels, allowed_senders, persistence }` only — no `listener_type`, no `config_key`, no `credential_id`. The connection UUID carries provider, credential, and transport. `messaging_trigger_registry()` validates both kinds: `connection_id` non-nil for the subscription kind, plus non-empty `allowed_senders` for the routine kind.

### Flow node kinds

`registrations.rs` pushes two `NodeKindRegistration`s onto the shared `NodeRegistrationSupply` during `Actor::new`:

- **`MessageNode`** — `MessageNodeConfig { connection_id, provider, destination, body, metadata }`. Typed start/tick/cancel; `body`/`metadata` inputs override config on start. Terminal state carries a `receipt` output.
- **`PermissionNode`** — `PermissionNodeConfig { connection_id, provider, destination, body, metadata, duration_seconds }`. Rejects `ListenerType::Email`. `duration_seconds` must be positive. Persists a `permission_requests` row at start, transitions through `prepared` → `pending` on provider receipt, and finalizes on callback.

### History tables and retention

Four history tables, all written by the actor:

- `inbound_messages` — raw payload + optional normalized body/metadata per delivery.
- `permission_callbacks` — raw callback payload with optional `request_id` / `action`.
- `accepted_sends` — body + `provider_receipt` for accepted outbound (Send and PermissionNode); `raw_payload` is deliberately SQL `NULL`.
- `permission_requests` — not retention-pruned; lifecycle-managed (prepared/pending/approved/denied/expired/cancelled/deleted/failed).

`NewConnection` takes explicit `retention: RetentionDuration`; no provider defaults.

**Two-mode prune** — `prune_expired` runs three DELETE queries (one per history table) with the same semantics:

- **Live connection**: `received_at + messaging_connections.retention_seconds <= now` — honors the current connection retention, so a connection edit changes expiry of existing rows on the next prune tick.
- **Orphan fallback**: when the connection is gone, use the row's own `expires_at` (snapshot of `received_at + retention_seconds` at write time) so history doesn't linger forever after deletion.

Prune runs on a 5-minute worker tick (`worker_loop`).

### Credential supply

Enclave is the sole credential supplier. It acquires Tyto's privileged `MessagingRuntimeService` through its own `ServiceReader` (no `app.rs` wiring) and calls `supply_credential` inline on `StartServer`, credential create, credential replace, and credential rename; it calls `remove_credential` inline on credential delete. The `CredentialMetadataChanged` and `CredentialChanged` broadcasts are separate metadata-refresh signals for other consumers and do not drive supply. Tyto holds a UUID-keyed `credentials: HashMap<SpectaUuid, MessagingCredentials>` plus a per-UUID `credential_generation` counter; only the UUID crosses public RPC, MCP, config, persistence, and logs. The three messaging credential plugins and their schema/decode live under `pkg/poseidon/src/plugins/messaging/`; there is no `pkg/poseidon/src/messaging/` module.

### Runtime

Aves Flow owns trigger persistence in its existing `flow_triggers` table. One inflow runs per enabled connection (keyed by the connection UUID), only while the credential is supplied. Its bounded input queue (`CHANNEL_MESSAGE_BUFFER_SIZE = 100`) fans out into dedicated bounded subscriber queues; messages are not divided among competing receivers. Subscriptions filter before emitting accepted updates. `subscribed_channels: None` admits every delivered channel; `Some([])` is invalid. An empty sender allowlist is unrestricted; restricted subscriptions reject updates lacking sender identity. Email lists all selectable folders and tracks each mailbox's UID cursor; provider polling timing is internal. Protocol SDK types remain private.

### Outbound Send

`subscription.send` is a public mutation taking a provider-specific `MessagingSenderConfig` (connection UUID + destination) plus a `NormalizedMessage`. The actor resolves the connection row, the credential from its memory map, and the transport from the connection's `transport_settings`, spawns `send_message` off the actor loop, selects and connects the plugin, and runs `plugin.send` through `aves::utils::retry::retry_with_backoff` with exactly **three total attempts** (10s–60s exponential backoff). Only `MessagingSendError::Retryable` (transport/server/rate-limit, honoring `retry_after_seconds`) retries; invalid credentials, destination, permission, and validation are terminal. Email Send is SMTP-only — `EmailPlugin::connect` short-circuits to send-only mode when `smtp_server` is set and `imap_server` is absent. Slack Send uses the bot token from the supplied credential. `subscription.sendMetadataSchema` returns the per-provider JSON Schema (`EmailSendMetadata` / `SlackSendMetadata` / `TelegramSendMetadata`). Accepted sends are written to `accepted_sends` by the actor on provider receipt.

### Optional Knowledge persistence

Each inbound `SubscriptionTriggerConfig` and each outbound sender config carries an optional `PersistencePolicy` (`None | Note { directory } | Data { namespace }`, default `None`). A non-`None` policy fires one async `CreateKnowledge` / `UpsertData` bus request via `spawn_knowledge_handoff`; it never gates Flow triggering, never gates Send result, and never writes files or DB directly. A 30s timeout caps the handoff; failure warns.

### Reconcile

`reconcile` calls `flows.list_source_triggers(ListSourceTriggersInput { adapter_kind: SUBSCRIPTION_TRIGGER_ADAPTER_KIND.to_owned() })` (i.e. `"messaging"`) at `StartServer`, `SupplyCredential`, `RemoveCredential`, and on every connection mutation. It also runs after connection CRUD. `reconcile` also calls `reapply_routine_registrations`, so the routine side branch stays current with the same events — see the routine section below. Messaging does not poll and, for the legacy path, does not subscribe to Flow's `TriggersChanged` broadcast (accepted limitation); the routine side branch does react to that broadcast via `handle.rs`, which dispatches `MessagingRequestPayload::TriggersChanged` to the actor.

### Routine side branch (`messaging_routine`)

Routines are application-owned registrations pushed through `MessagingRoutineService` (privileged: `AddRoutineRegistration`, `UpdateRoutineRegistration`, `RemoveRoutineRegistration`, `RefreshRoutineRegistrations`, `TakeRoutineReceipts`). They reuse `SubscriptionTriggerConfig` as the filter form but are **not** reconciled from Flow's trigger inventory.

`RoutineState` splits `desired` (`RoutineDesiredSet`) from `live` (filter + receipt tasks keyed by `routine_id`). A missing inflow, credential or invalid transport keeps the routine in `desired` and surfaces it in `refused`. Per-inflow `InflowIncarnation(Uuid)` tags filter tasks; `offer_routine_copy` (called from `handle_inbound_delivery` in `delivery.rs`) uses non-blocking `try_send` — independent routine copies never wait on each other and never on legacy channels. `project_routine_receipt` extracts channel/sender/provider-message-id per provider; a missing matching sender drops the receipt silently. Refusal variants are typed (`RoutineRefusal::Connection | SenderAllowlist | ChannelSelection`). Intake capacity is 100; serialized receipts are capped at `RECEIPT_SIZE_LIMIT_BYTES` (100 MB); oversize receipts warn and drop (count bound, not aggregate-byte bound). `TakeRoutineReceipts { count }` drains and returns.

**Snapshot id semantics.** `add` / `update` return a `snapshot_id`, but:

  - A provider change suspends the existing pin. An explicit update
    admitted on the new provider gets a fresh `snapshot_id`. If its
    `connection_id`, `subscribed_channels` and `allowed_senders` are
    unchanged and admission fails, update can still return the old ID
    while refresh reports the provider mismatch and no live
    registration.
- An `add` whose initial admission fails is **not** retained at all — `RoutineRejected` is returned and no entry is stored.
- Previously desired entries **survive `StopServer`** (only `routines.live` is cleared and `routines.intake` is rebuilt); they do **not** survive a process restart — routine state has no persistence and there is no replay.

Use `RefreshRoutineRegistrations` to read the current `RoutineRegistrationReport { admitted, refused }` as a claim-time fact. Do not treat a successful `add` / `update` return as proof the routine is live.

Legacy identity: the legacy `messaging` adapter kind and its Flow inventory/deletion lookup use the same `SUBSCRIPTION_TRIGGER_ADAPTER_KIND` (`"messaging"`); deletion filters with `is_connection_trigger` against the raw connection-UUID text in `adapter_config.connection_id`. Legacy triggers persist in `flow_triggers`; routine registrations persist only in memory. The two paths share `SubscriptionTriggerConfig`, connections and credentials but are not reconciled against each other. Legacy spawned waiting sends are not bounded by channel counts and are independent of `permission_requests` rows.

### Lifecycle

Connection edits and credential changes apply live. Stopping the runtime aborts listeners, runs `store.maintain()`, and drops the `MessageStore` handle — the next `StartServer` reopens and re-migrates. Flow remains authoritative for enablement, revision selection, and local ownership admission.

### Crate exports

See `src/lib.rs` for the authoritative Messaging surface. The crate root reexports the domain marker, services (`MessagingDomain`, `MessagingRuntimeService`, `MessagingRoutineService`), the trigger helper (`messaging_trigger_registry`, `ROUTINE_TRIGGER_ADAPTER_KIND`), the broadcast, error, settings and config DTOs (`MessagingBroadcast`, `MessagingError`, `MessagingCredentials`, `SubscriptionTriggerConfig`, the provider configs, `RetentionDuration`, `ListenerType`, `PersistencePolicy`), connection CRUD IO types, and all routine DTOs (`RoutineRegistration`, `RoutineFilterSnapshot`, `RoutineReceipt`, `RoutineRefusal`, `RoutineRegistrationReport`, the routine input/output types, `dispatch_*` for connection CRUD and `TestConnection`). Wire types (`MessagingSenderConfig`, `NormalizedMessage`) are not crate-root Rust exports.

## Feeds (`src/feeds/`)

### Ownership

- `domain.rs`: `aves::domain!` with `marker FeedsDomain`, target `feeds`, no `service` block, and outbound item received and enrichment failure broadcasts. No privileged operations, sudo services, or Config section. Start/stop dispatch the public `startServer`/`stopServer` ops. `FEEDS_TRIGGER_ADAPTER_KIND = "feeds"` lives in `flow.rs`.
- `handle.rs`: generated routing and the `FlowBroadcast::TriggersChanged` subscription that refreshes the trigger inventory.
- `actor.rs`, `pipeline.rs`, `poll.rs`, `management.rs`: the Feeds actor is the sole writer of Feeds' own tables (the Messaging actor writes only Messaging's tables). The 60 s poll tick, 300 s retention sweep, and fetch/enrichment result channels run in one select loop. `StopServer` bumps the runtime epoch and cancels owned tasks.
- `fetch.rs`: the single outbound HTTP seam for feed and article URLs. Scheme must be HTTPS, no userinfo. Every resolved address must pass `aves::utils::net::global_address`. The transport connects only to the validated addresses for that hop. Redirects are manual (max 3 hops), with a 10 s fetch deadline and a 4 MiB streaming cap. Four fetch slots bound concurrency across feed and article fetches. The transport is an injected trait for mock tests.
- `ingest.rs`: format validation and parsing. Format validation runs first over the whole document: one root, RSS 1.0/RSS 2.0/Atom only, XML depth at most 64. The base-URI budgets (4096 bytes per URI, 16 KiB base stack) apply to the RSS 1.0 (RDF) path only. RSS 1.0 uses the direct RDF path. RSS 2.0 and Atom use `feed-rs =3.1.0` with an empty-return id generator, so absence stays absence. Seen keys: non-empty id, then canonical article URL, then SHA-256 digest of title, publication time and link.
- `enrichment.rs`: Readability extraction (HTML only) and `htmd` Markdown from that extracted HTML. Failures are absence, with no retry.
- `retention.rs`, `store_retention.rs`, `queries/retention_*.sql`: anchor-derived expiry per slot and reference, set-based purge with in-flight exclusions. SQL filters candidates by policy kind and anchors; Rust `is_expired` decides due-ness.
- `flow.rs`: `register_feeds_triggers(&mut TriggerRegistry)`, `FeedsTriggerConfig` validation, inventory reads, and best-effort dispatch through `FlowTriggerSourceService`.
- `database.rs`, `migrations.rs`, `store_*.rs`, `queries/`: opens `<BootDirectories.data_dir>/messages.db` through `MigrationRunner::new("__feeds_migrations", FEEDS_MIGRATIONS)` and registers `crates/tyto/migrations/0002_feeds_store.sql`. The same `messages.db` holds Messaging's ledger and tables; they are disjoint.

### Crate exports

See `src/lib.rs` for the authoritative Feeds surface.

## Hooks (`src/hooks/`)

### Ownership

- `domain.rs`: `aves::domain!` with `marker HooksDomain`, target `hooks`, three privileged services (`HooksLifecycleService`, `HooksManagementService`, `HooksSecretService`). No broadcasts. Start/stop dispatch `StartServer`/`StopServer`. `HOOKS_TRIGGER_ADAPTER_KIND = "webhook"` lives in `flow.rs`.
- `handle.rs`: construction is eager; `HooksStore::open` against `<BootDirectories.data_dir>/messages.db` and the `__hooks_migrations` ledger (migration `0005_hooks_store.sql`) **panic on failure** via `new(...).expect` — the same `messages.db` holds Messaging and Feeds tables under disjoint ledgers.
- `actor.rs`: actor state, listener generation, staged bind, offer routing. `registry.load()` (source inventory) and `registry.get_endpoint()` are warn-and-continue; the actor accepts requests with `loaded=false` and no endpoint. `StopServer` calls `registry.maintain()` but **retains the store** (no reopen or re-migrate); `StartServer` re-uses the existing store handle.
- `listener.rs`: the in-process `axum` TCP server on a `SocketAddr` parsed numerically, HMAC-SHA256 signature verification over the raw body, body-limit enforcement at the handler (`DefaultBodyLimit::max(RECEIPT_SIZE_LIMIT_BYTES)`, 100 MB in `src/limits.rs`), 4 in-flight slots (semaphore), 30 s body and offer deadlines. The per-listener shutdown task uses a 5-second `tokio::time::timeout` before abort — a shutdown-timeout cap, not a fixed drain. **`application/x-www-form-urlencoded` is the only rejected content type** — there is no strict content-type allowlist, and `application/json` is the documented provider configuration. **TLS and external exposure are the embedding application's responsibility**; Hooks binds a plain TCP listener.
- `intake.rs`: memory-only `VecDeque<HookReceipt>` capped at `INTAKE_CAPACITY = 64`. The offer channel is also capacity 64. No receipt is persisted. Offers are fenced by listener `generation`, source `version`, `secret_generation` and the `accepting` flag.
- `management.rs`: `HooksSourceRegistry`, `ListenerState`, memory-only `SourceSecretState`. `version` advances in `update_source` and `advance_secret_versions` transactions. A source is `available` only when server running, endpoint configured, listener bound, source enabled, and secret supplied.
- `database.rs`: `hooks_sources` and `hooks_endpoint` (single-row) tables; `advance_secret_versions` atomically fences every source using a rotated reference.
- `messages.rs`: every request is `#[privileged]`; Hooks has no public bus surface. `SupplySecretInput.secret` is `Zeroizing<String>`, skipped on serialize, redacted in `Debug`.
- `flow.rs`: registers the `webhook` adapter kind against `HookTriggerConfig { source_id }` (validates non-nil UUID). The application calls `register_hooks_triggers(&mut registry)` — Hooks does not read Flow's trigger inventory.
- `types.rs`: `HookProvider::GitHub` (wire value `"github"`), `HookEventKind::PullRequestOpened`, `HookReceipt`, `HookLookup`, `HookDiscovery`. `HookLookup::Found { available, version }` is a claim-time fact; it is not a promise that the next delivery will succeed.

**Delivery response semantics.** Path `POST /hooks/{source_id}` (`hooks_delivery_path`); required headers `x-hub-signature-256: sha256=<64 hex>`, `x-github-event`, `x-github-delivery` (UUID, parsed; non-UUID rejected); repository and PR number come from the body, the delivery id is correlation only (authenticity comes from the HMAC over the body, not the header). `204` is the accepted-authenticated response — returned both for qualifying deliveries that are admitted and for authenticated-but-ignored events (ping, wrong action, wrong repo); it is not returned for bad signatures or unavailable sources. `401` invalid or missing signature. `404` source unknown or unavailable (disabled, missing secret, not in snapshot). `408` body read timed out (`BODY_DEADLINE`). `409` stale offered configuration — the listener's source/snapshot generation moved between verification and admission. `413` body or serialized receipt exceeds `RECEIPT_SIZE_LIMIT_BYTES`. `503` closed intake, full intake (count bound 64), handler-saturation (no in-flight permit), or retired listener observed at request entry. `504` offer reply channel lapsed — admission is uncertain; the receipt may still have been admitted.

### Crate exports

See `src/lib.rs` for the authoritative Hooks surface. Hooks has no credential surface and no dispatchers (every op is privileged).

## Scope-local rules

- **Flow registration.** A Messaging `messaging` kind and a Feeds `feeds` kind are registered through `register_configuration`. The Flow registry an application constructs must contain every kind its triggers use; Feeds triggers need `register_feeds_triggers` applied to that registry.
- **Identity.** Seen keys carry no source-kind tag. A publisher id equal to another item's article URL collides and is deduplicated as one item. This is accepted (noFix). A publisher id equal to its own permalink is intentionally keyed by that URL.
- **Silent baseline.** The first successfully ingested body is stored silently and never fires Flows; a `304` does not initialize. Later polls trigger only genuinely new items.
- **Fencing.** Every asynchronous stage re-checks running state, epoch, enabled state and generation. Stale results are dropped with a warning.
- **Untrusted content.** Feed bodies and extracted HTML or Markdown are stored and forwarded as inert data. Nothing is rendered or evaluated.
- **Mock-only tests.** Automated network tests use mocks; there is no live network, no live provider, and no credential in automated tests. Feeds network-policy tests exercise refusal classes with inert fixtures.

## Testing

Messaging tests live in `src/messaging/actor/tests.rs` (actor + nested types tests); provider helper tests remain co-located under `src/messaging/channels/`. Feeds tests are listed under Feeds ownership. Follow repository code/test standards. Use `cargo test --package aves-tyto` for unit coverage; protocol tests MUST NOT exercise live external providers — use mocks exclusively; live credentials are prohibited.

## Commands and related docs

- `direnv exec . cargo test --package aves-tyto`
- [Tyto Credential Supply](../../docs/architecture/tyto/credentials.md), [Tyto Connection](../../docs/architecture/tyto/connection.md), [Tyto Subscriptions](../../docs/architecture/tyto/subscriptions.md), [Tyto Send](../../docs/architecture/tyto/send.md), [Tyto Hooks](../../docs/architecture/tyto/hooks.md)
- [Tyto Feeds Architecture](../../docs/architecture/tyto/feeds.md), [Using Feeds](../../docs/guides/using-feeds.md)
- [Using External Routine Receipts](../../docs/guides/using-external-routine-receipts.md)
- [Messaging Send and Persistence](../../docs/concepts/messaging-send-and-persistence.md)
- Hooks tests live in `src/hooks/actor/tests.rs` and `src/hooks/listener/tests.rs`; `management.rs`, `flow.rs`, `types.rs`, `messages.rs` and `intake.rs` carry inline `#[cfg(test)]` modules.
