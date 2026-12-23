---
title: Using External Routine Receipts
type: guide
updated: 2026-12-23
references:
  - crates/tyto/src/messaging/routine.rs
  - crates/tyto/src/messaging/routine_admission.rs
  - crates/tyto/src/messaging/routine_runtime.rs
  - crates/tyto/src/messaging/domain.rs
  - crates/tyto/src/messaging/actor.rs
  - crates/tyto/src/hooks/listener.rs
  - crates/tyto/src/hooks/flow.rs
  - crates/tyto/src/limits.rs
  - crates/tyto/src/lib.rs
  - docs/architecture/tyto/subscriptions.md
  - docs/architecture/tyto/hooks.md
  - docs/guides/using-feeds.md
  - crates/aves/src/flow/triggers.rs
---

# Using External Routine Receipts

Two independent paths move external events into an Aves application:

- **Hooks** — an in-process HTTP listener for provider webhooks. The provider is configured with a delivery path, the application drains receipts from the Hooks intake.
- **Routines** — application-owned filter registrations bound to an existing Messaging connection (Email / Slack / Telegram). Receipts are projected from inbound messages the connection already receives.

They are not reconciled against each other. Choose Hooks when the provider pushes events to an HTTP endpoint; choose routines when the provider is already a Messaging connection and you want per-sender, per-channel filtering on top of that stream.

## Flow registry bindings

Both Messaging adapter kinds (`messaging` and `messaging_routine`) are added by a single call to `messaging_trigger_registry()`, which returns a fresh `TriggerRegistry`. Hooks adds its `webhook` kind by calling `register_hooks_triggers(&mut registry)` on a registry the application already owns. Feeds uses the same pattern with `register_feeds_triggers` (see `docs/guides/using-feeds.md`).

```rust
use tyto::{messaging_trigger_registry, register_hooks_triggers};

let mut registry = messaging_trigger_registry();
register_hooks_triggers(&mut registry)?;
// Supply `registry` as Flow's construction input.
```

Neither path causes Hooks or routines to fire Flows directly — the application drains receipts and (if it chooses) calls `FlowTriggerSourceService::fire_source_trigger` itself, after its own freshness and dedupe checks.

## Webhook path (Hooks)

1. Create a source via `HooksManagementService`. The provider is `HookProvider::GitHub` (wire value `"github"`), the event filter is a non-empty list of `HookEventKind`, and the `secret_ref` is a label — the secret itself is supplied separately.
2. Supply the shared secret: `HooksSupplySecretInput { secret_ref, secret: Zeroizing::new(...) }`.
3. Bind an endpoint. Configure a **loopback** address (e.g. `127.0.0.1:8080`) and place an external HTTPS ingress (reverse proxy, tunnel, or TLS-terminating load balancer) in front of it — Hooks binds plain TCP, parses the address as a `SocketAddr` and does not terminate TLS or manage external exposure. The runtime lifecycle starts and stops the listener; applications do **not** call `HooksStartServer` manually.
4. Configure the provider with the path returned by `hooks_delivery_path(source_id)` (returns a path only — the application prepends its own scheme and host, e.g. `https://hooks.example.com{path}`) and content type `application/json`. **`application/x-www-form-urlencoded` is rejected**; any other JSON-friendly type is accepted.
5. Drain receipts with `HooksTakeReceiptsInput { count }`. Receipts are memory-only and gone on stop.
6. For each receipt, call `HooksLookupSourceInput { id: receipt.source_id }` and compare `available=true` plus matching `version` as a claim-time fact — do not treat the receipt as proof the source is currently available.

A 204 response means the delivery was admitted **or** ignored (wrong event, wrong repo, wrong action) — 204 alone does not prove acceptance; the HMAC authenticates the body, not the headers. A 504 response means the listener's reply channel lapsed; the receipt may still have been admitted. Oversize bodies or receipts produce 413. See the Hooks architecture doc for the full status table.

## Routine path (Messaging)

1. Ensure a Messaging `ConnectionRecord` exists, is enabled, and its credential is supplied.
2. Register a routine with a concrete provider form:

   ```rust
   let add = AddRoutineRegistrationInput {
       registration: RoutineRegistration {
           routine_id: "oncall-sre".into(),
           config: SubscriptionTriggerConfig {
               connection_id: slack_connection_id,
               // None = all channels; Some([]) is invalid.
               subscribed_channels: Some(vec!["C0123ABC456".into()]),
               // Slack uses native user IDs, matched as-is.
               allowed_senders: vec!["U01234ABCDE".into()],
               persistence: PersistencePolicy::None,
           },
       },
   };
   ```

   Provider forms:
   - **Email**: bare address + IMAP server required (SMTP-only connections refuse routine admission). Sender is the parsed From header; channel is the configured mailbox.
   - **Slack**: native channel and user IDs, matched as values (identifiers are not validated for `C`/`U`/`W` prefixes).
   - **Telegram**: integer `chat_id`, sender is the canonical decimal `user_id` (e.g. `42`, no leading zeros) or a username matched case-insensitively (with or without `@`).

3. Read state: `RefreshRoutineRegistrationsInput {}` → `RoutineRegistrationReport { admitted, refused }`. Treat the routine `snapshot_id` as a **claim-time fact** — it changes when filter fields change; a successful `add` / `update` return is not proof the routine will accept the next message.
4. Drain receipts with `TakeRoutineReceiptsInput { count }`. Each receipt carries `routine_id`, `snapshot_id`, `connection_id`, `channel`, `sender`, `provider_message_id`, and `body`.

Routine registrations are **not** persisted. `StopServer` rebuilds the intake; receipts do not survive restarts. The application owns all claims and freshness checks; there is no replay.

## Size, intake, and drop semantics

| Path | Intake bound | Oversize behaviour |
|---|---|---|
| Hooks | 64 receipts + 64-offer channel | 413 on the wire |
| Routines | 100 receipts | warn and drop |

Both bounds are counts, not aggregate bytes. A full Hooks intake returns 503; a full routine intake warns and drops. Receipts are capped at `RECEIPT_SIZE_LIMIT_BYTES` (100 MB) on either path.

## Related

- [Hooks Domain Architecture](../architecture/tyto/hooks.md)
- [Tyto Subscriptions Architecture](../architecture/tyto/subscriptions.md)
- [Tyto Connection Architecture](../architecture/tyto/connection.md)
- [Tyto Send Architecture](../architecture/tyto/send.md)
