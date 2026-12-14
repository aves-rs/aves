---
title: Aves Flow Domain Architecture
type: architecture
updated: 2026-12-14
references:
  - crates/aves/src/flow/domain.rs
  - crates/aves/src/flow/handle.rs
  - crates/aves/src/flow/actor.rs
  - crates/aves/src/flow/hook.rs
  - crates/aves/src/flow/checkpoints.rs
  - crates/aves/src/flow/snapshot.rs
  - crates/aves/src/flow/mobility.rs
  - crates/aves/src/flow/registration.rs
  - crates/aves/src/flow/types.rs
  - crates/aves/src/flow/triggers.rs
  - crates/aves/src/flow/messages.rs
  - crates/aves/src/flow/cron.rs
---

# Aves Flow Domain Architecture

Flow owns graph orchestration, definition revisions, execution state, recovery and mobility. Node owners supply registrations; workspace operations go through one selected `FlowAppWorkspaceHook` implementation.

## Construction and operation

- `domain.rs` acquires construction inputs and kernel service readers and publishers, then delegates construction to `handle.rs`.
- `handle.rs` assembles the registry, workspace, mobility service and actor. Its authorization hook checks the authenticated issuer for mobility imports and requires `PullCloudBlobs` or `AllBus` for blob downloads.
- `FlowBootOptions.workspace_hook` is required (`types.rs`). `handle.rs` calls the factory once with `FlowWorkspaceHookBoot` before the actor is constructed, and the actor operates only through the hook trait. Aves ships no default workspace implementation.
- At `StartRuntime`, the actor resolves Machine's late-bound peer service into a boolean indicating peer sync availability.

## Workspace and persistence

The embedding application supplies the `FlowAppWorkspaceHook` implementation for its workspace. See [Flow Workspace Trait](../../concepts/flow-workspace-trait.md) for lifecycle boundaries.

The hook's checkpoint runs at start and at each transition, before the snapshot is durable. `checkpoint_committed` runs after the snapshot is saved. A takeoff failure fails Start with `AppWorkspaceTakeoff`.

Recovery and restart call the hook's `recoverable` and `restore` methods.

Terminal `landing` runs after the durable terminal snapshot and before terminal broadcasts; retention replays `landing` before `release_artifacts`. A landing failure is logged and does not block terminalization.

## Source triggers

Source-domain adapters (`messaging`, `feeds`) register typed configuration with `TriggerRegistry::register_configuration::<T>`. `T` must implement `PartialEq`, and comparisons use the registered type, not raw JSON: `configurations_match` deserializes both sides as `T` and fails closed when either side is invalid or the kind is unknown. `cron` is reserved.

Two privileged, bus-only services fire source triggers:

- `FlowTriggerSourceService` — `ListSourceTriggers` (running, enabled, locally workable, automatic flows only) and the unchecked `FireSourceTrigger`, which Messaging still calls and which is unchanged.
- `FlowCheckedTriggerSourceService` — `FireCheckedSourceTrigger`. In one actor turn it checks the trigger is enabled and not cron, that its current `adapter_kind` equals `expected_adapter_kind`, and that its stored configuration matches `expected_adapter_config` under the registered type; only then does it run the existing `begin_start` admission with `FlowInvocationKind::Event`. Otherwise it returns `TriggerNotFound` and starts nothing.

`FlowBroadcast::TriggersChanged` is published on every trigger-affecting write so subscribers can refresh their inventory. It is a candidate hint only; the checked fire is the correctness boundary.

## Related

- [Flow Workspace Trait](../../concepts/flow-workspace-trait.md)
- [Flow Dataflow](../../concepts/flow-dataflow.md)
- [Pluggable Flow Nodes Architecture](pluggable-flow-nodes.md)
- [Selective Flow Mobility](../../concepts/selective-flow-mobility.md)
