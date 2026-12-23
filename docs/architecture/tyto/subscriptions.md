---
title: Tyto Subscription Architecture
type: architecture
updated: 2026-12-23
references:
  - crates/tyto/AGENTS.md
  - crates/tyto/src/messaging/domain.rs
  - crates/tyto/src/messaging/actor.rs
  - crates/tyto/src/messaging/reconciliation.rs
  - crates/tyto/src/messaging/connections.rs
  - crates/tyto/src/messaging/delivery.rs
  - crates/tyto/src/messaging/routine.rs
  - crates/tyto/src/messaging/routine_admission.rs
  - crates/tyto/src/messaging/routine_runtime.rs
  - crates/tyto/src/messaging/types.rs
  - crates/tyto/src/messaging/messages.rs
  - crates/tyto/src/messaging/database.rs
  - crates/tyto/src/messaging/channels/mod.rs
  - crates/tyto/src/messaging/handle.rs
  - crates/aves/src/flow/triggers.rs
---

# Tyto Subscription Architecture

Two independent paths share the Messaging actor:

- **Legacy** — Flow-persisted `messaging` triggers, reconciled via `list_source_triggers` and deleted by `is_connection_trigger`.
- **Routine** — application-owned `messaging_routine` registrations, pushed through `MessagingRoutineService` and attached to live inflows.

Both share `SubscriptionTriggerConfig`, connections and credentials but are **not** reconciled against each other.

## Flow trigger registration

`messaging_trigger_registry()` returns a fresh `TriggerRegistry` containing **both** Messaging adapter kinds. The application also calls `register_feeds_triggers` and `register_hooks_triggers` on the same registry before handing it to Flow. Messaging's `MessagingDomain` callbacks do **not** auto-register any adapter kind.

## Ownership and boundaries

**Aves Flow** owns `flow_triggers` persistence and `FlowTriggerSourceService::ListSourceTriggers` / `FireSourceTriggerInput`.

**Tyto** owns `SubscriptionTriggerConfig` (fields: `connection_id`, `subscribed_channels`, `allowed_senders`, `persistence`; retired: `listener_type`, `config_key`, `credential_id`), the two adapter-kind constants (`SUBSCRIPTION_TRIGGER_ADAPTER_KIND = "messaging"`, `ROUTINE_TRIGGER_ADAPTER_KIND = "messaging_routine"`), the `messaging_trigger_registry()` constructor, `is_connection_trigger` (raw connection-UUID string match against the subscription kind) and the reconcile loop in `reconciliation.rs`. The constructor rejects nil `connection_id` for both kinds and empty `allowed_senders` for the routine kind.

Messaging does not subscribe to Flow's `TriggersChanged` broadcast for the legacy path and does not poll (accepted limitation). `handle.rs` subscribes to `FlowBroadcast::TriggersChanged` on the root broadcast and dispatches `MessagingRequestPayload::TriggersChanged` to the actor, which re-applies routine registrations only.

## Reconcile triggers (legacy)

`reconcile` runs after `StartServer`, credential seams, and every connection mutation. It calls `flows.list_source_triggers(ListSourceTriggersInput { adapter_kind: SUBSCRIPTION_TRIGGER_ADAPTER_KIND.to_owned() })` (i.e. `"messaging"`). `reconcile` also calls `reapply_routine_registrations` so the routine side branch stays current. `ReloadSettings` is retired.

## Data flow (legacy)

Each returned `FlowTriggerRecord.adapter_config` is deserialized into `SubscriptionTriggerConfig`; invalid rows warn and skip. Per desired trigger the actor opens (or reuses) the shared `Inflow` for the connection UUID, registers a `filter.subscribe` task, and spawns `dispatch_messages`, which broadcasts `ChannelMessage` for observability and then calls `flows.fire_source_trigger` asynchronously.

## Persistence (legacy)

`SubscriptionTriggerConfig` is persisted by Flow as JSON in `flow_triggers.adapter_config`. Optional `PersistencePolicy` fires an async `CreateKnowledge` / `UpsertData` bus request via `spawn_knowledge_handoff`; it never gates Flow triggering and never writes files or DB directly.

Deleting a connection walks Flow on a best-effort basis via `remove_connection_triggers`: it iterates all Flows, lists each one's triggers, filters with `is_connection_trigger` (compares `adapter_kind == "messaging"` and the raw `connection_id` string against `adapter_config.connection_id`), deletes matches, then `mark_deleted_for_connection` finalizes pending `permission_requests` and `delete_connection` removes the row. A failed walk can leave trigger rows pointing at a deleted connection.

## Routine side branch

Routines are application-owned, in-Messaging, and do not go through Flow's trigger inventory. They reuse `SubscriptionTriggerConfig` as the filter form and the same connection/credential model.

**Typed surface.** `MessagingRoutineService` (privileged) owns `AddRoutineRegistration`, `UpdateRoutineRegistration`, `RemoveRoutineRegistration`, `RefreshRoutineRegistrations`, and `TakeRoutineReceipts`. `messaging_trigger_registry()` registers the routine kind alongside the subscription kind — no separate register function.

**Filter form.** `RoutineFilterSnapshot { connection_id, provider, subscribed_channels, allowed_senders }`. `allowed_senders` must be non-empty. `subscribed_channels: None` admits every channel; an explicit `Some([])` is invalid.

**Desired vs live.** `RoutineState` splits `desired` (the application's intent, in `RoutineDesiredSet`) from `live` (running filter tasks and receipt-projection tasks keyed by `routine_id`). A routine whose connection has no live inflow, whose credential is missing, or whose provider form is invalid stays in `desired` and appears in `refused`.

**Provider and credentials.** `reapply_routine_registrations` re-runs admission against current `messages.db` rows and the in-memory credential map. A per-inflow `InflowIncarnation(Uuid)` tags filter tasks; credential or connection edits that swap incarnation rebuild the live registration. `offer_routine_copy` (called from `handle_inbound_delivery` in `delivery.rs`) uses non-blocking `try_send` — independent routine copies never wait on each other or on legacy channels. `project_routine_receipt` extracts channel/sender/provider-message-id per provider; a missing matching sender drops the receipt silently.

**Refusals and limits.** `RoutineRefusal` is typed (`Connection`, `SenderAllowlist`, `ChannelSelection`). Intake capacity is 100; a full intake warns and drops. Each serialized receipt is capped at `RECEIPT_SIZE_LIMIT_BYTES` (100 MB); oversize receipts warn and drop. All bounds are counts, not aggregate bytes. `TakeRoutineReceipts { count }` drains and returns.

**Snapshot id semantics.** A provider change suspends the existing pin. An explicit update admitted on the new provider gets a fresh `snapshot_id`. If its `connection_id`, `subscribed_channels` and `allowed_senders` are unchanged and admission fails, update can still return the old ID while refresh reports the provider mismatch and no live registration. An `add` whose initial admission fails is **not retained** — `RoutineRejected` is returned and no entry is stored. Previously desired entries **survive `StopServer`** (only `routines.live` is cleared and `routines.intake` is rebuilt); they do not survive a process restart — routine state has no persistence and there is no replay.

Use `RefreshRoutineRegistrations` to read the current `RoutineRegistrationReport { admitted, refused }` as a claim-time fact. Do not treat a successful `add` / `update` return as proof the routine is live.

**Lifecycle.** `reapply_routine_registrations` runs on `StartServer`, every credential seam, every connection mutation, `RefreshRoutineRegistrations`, and `TriggersChanged` (received by `handle.rs`). `StopServer` clears `routines.live` and rebuilds `routines.intake`; routine state is not persisted.

## Related

- [Tyto Credential Supply](credentials.md)
- [Tyto Connection](connection.md)
- [Tyto Send](send.md)
- [Hooks Domain](hooks.md) — provider webhooks, a separate sibling path
- [Messaging Send and Persistence](../../concepts/messaging-send-and-persistence.md)
- [Tyto AGENTS.md](../../../crates/tyto/AGENTS.md)
