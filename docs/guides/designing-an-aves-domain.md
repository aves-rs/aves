---
title: Designing an Aves Domain
type: guide
updated: 2026-12-18
references:
- crates/aves/macros/AGENTS.md
- crates/aves/macros/src/request.rs
- crates/aves/src/config/domain.rs
- crates/aves/src/config/handle.rs
- crates/aves/src/config/messages.rs
- crates/aves/src/config/actor.rs
- crates/aves/src/config/mod.rs
- crates/aves/src/config/actor/tests.rs
- crates/aves/src/runtime/domains.rs
- crates/aves/src/runtime/supervisor.rs
- crates/tyto/src/feeds/domain.rs
- crates/tyto/src/feeds/handle.rs
- crates/tyto/src/feeds/messages.rs
- crates/tyto/src/feeds/error.rs
- crates/tyto/src/feeds/actor.rs
- crates/tyto/src/feeds/flow.rs
- crates/tyto/src/feeds/database.rs
- crates/tyto/src/messaging/domain.rs
- crates/tyto/src/messaging/delivery.rs
---
# Designing an Aves Domain

How to shape a bus domain on the Aves runtime, in Aves itself, in a domain crate (Corv, Kea, Tyto), or in an embedding application. The nearest `AGENTS.md` is binding and may narrow these rules. Config (`crates/aves/src/config/`) is the smallest complete model; Tyto Feeds (`crates/tyto/src/feeds/`) is a model with persistence, background work and lifecycle.

## Files and ownership

| File | Owns |
|---|---|
| `domain.rs` | Empty marker struct, the one `aves::domain!` declaration, the `DomainDescriptorFactory` impl (construct, start, stop) |
| `handle.rs` | Construction only: register the marker on the bus, create channels, spawn the actor, publish sudo services, return the generated handler |
| `messages.rs` | Request envelope, `#[aves::bus_requests]` payload enum, `#[aves::bus_responses]` response enum, broadcast enum |
| `actor.rs` | All mutable domain state and the sequential `handle_message` match |
| `types.rs` | Domain models and the typed error (Feeds keeps the error in `error.rs`) |
| `mod.rs` | Private `mod` lines and explicit re-exports of consumer contracts only |
| `queries/*.sql` | SQL, loaded with `include_str!` constants in the owning store file |
| `actor/tests.rs` | Actor tests, mounted by `#[cfg(test)] mod tests;` at the bottom of `actor.rs` |

Implementation modules stay private. `mod.rs` re-exports the marker, sudo service traits, broadcast, error, generated input and output types, `dispatch_*` functions and the operation descriptors. No wildcard exports.

## Declare operations in `messages.rs`

- The request envelope is `{ payload, reply_to: oneshot::Sender<Result<Response, DomainError>> }`.
- Annotate the payload enum with `#[aves::bus_requests(marker = ..., context = BusRpcContext, root_error = ..., domain_error = ...)]`.
- A public variant carries `#[operation(name = "camelCase", kind = "query" | "mutation", response = XOutput, response_variant = "X")]`. The `response` path must end in `{response_variant}Output`. Operation names are unique within the domain.
- Public operations enter both the generated RPC and MCP surfaces. Anything another domain may call but a client must not is `#[privileged(reason = "...")]`.
- A variant only the domain's own handle sends (Feeds `TriggersChanged`) is `#[serde(skip)]` with no `#[operation]`.
- Fields named `password`, `private_key`, `passphrase`, `local_passphrase`, `digest`, `api_key`, `secret` or `token` are redacted in generated `Debug`. Name secret fields accordingly.

## Declare routing in `domain.rs`

```rust
aves::domain! {
    marker FeedsDomain;

    request FeedsRequestPayload => FeedsResponse
    error = FeedsError
    transport = FeedsError
    target = "feeds";

    outbound FeedsBroadcast => FeedsBroadcast {
        FeedItemReceived { feed_id, item_id } => FeedItemReceived { feed_id, item_id },
    }
}

pub(super) use __Feeds_generated_routing::FeedsGeneratedHandler;
```

- `target` is the domain's wire identity. Preserve existing wire, migration and storage identities unless a change explicitly calls for a migration.
- Every `#[privileged]` variant must be mapped by a `pub service Name { Variant => ResponseVariant }` block; the build fails otherwise. A domain with no privileged variants still declares at least one routing block.
- `outbound` maps actor responses or events to broadcasts. The actor never publishes to the bus itself.
- `inbound RootBroadcast => Payload { ... }` is how a domain reacts to other domains' broadcasts. Mappings return `Option`, guards must be side-effect-free, and delivery is fire-and-forget. A domain without an inbound block gets no broadcast subscription.
- `response_timeout { predicate, duration }` bounds replies for non-side-effecting requests only.
- Do not hand-write routing, a second dispatch path, or a select loop that duplicates the generated handler.

## Construction, start and stop

- The construct callback receives a `ConstructionFacade`. Read explicit inputs with `input::<T>()`, take `reader::<Service>()` and `publisher::<Service>()` slots, and register through `bus_mut()`. Bundle the slots in a private `{Domain}KernelServices` struct.
- Domains construct sequentially and a construction panic is fatal. Fail fast with `expect` on state the domain cannot run without (Config file readable, store opens).
- Service slots are late-bound. A reader may be empty before its provider publishes and during shutdown; handle `None` at the call site, as `feeds/flow.rs` `read_inventory` does.
- Start and stop callbacks run concurrently across domains with no order and no rollback. Stop is capped by one 30-second deadline for all domains.
- A domain with a runtime to start sends its own `StartServer` and `StopServer` payloads through `dispatch_lifecycle_request`, so lifecycle goes through the same actor loop as every other request.

## The actor

- One actor owns the domain's state and is the sole writer of its tables and files. Other tasks send results back over actor-owned bounded channels; they do not write.
- `handle_message` is an exhaustive match and replies on the oneshot. Keep handlers short: one slow handler blocks every later message.
- Spawn long work into an actor-owned `JoinSet`. Fence every asynchronous result against current state (Feeds checks running state, epoch and generation) and drop stale results.
- Stop cancels owned tasks, fails pending waiters with a typed error, and runs database maintenance before dropping the store.
- Inject clocks and external transports as trait objects so tests can replace them.

## Calling another domain

| Target operation | Mechanism | Returns |
|---|---|---|
| Public `#[operation]` | Generated `dispatch_<operation>(&BusRpcContext, Input)` | `Result<Output, RootError>` where `RootError: From<GeneratedCallError<DomainError>>` |
| `#[privileged]` | `ServiceReader<dyn XService>` slot, then the typed method | `Result<Output, DomainError>` |

- Every public request carries a JWT and is admitted before routing; there is no empty-auth carrier. Use the context the runtime or an issued delegation supplies.
- Use generated routing and typed services. Do not reach another domain by any parallel path.
- A domain crate stays generic over the application's root broadcast: bound it with `DomainBroadcast: Into<Root>` and, to read another domain's events, `OtherBroadcast: TryFrom<Root>`. Never name an embedding application's types.
- The application composes domains with `aves::runtime_domains!` and supplies root broadcasts, root errors and transport bindings.

## Errors

- One `thiserror` enum per domain. It derives `Clone`, `Serialize`, `Deserialize` and `specta::Type` because it crosses the wire; `aves::ErrorCode` derives stable codes from variant names.
- Implement `From<GeneratedCallError<DomainError>>` and `From<DispatchContextError>` so `?` works at call sites.
- Never use `.ok()?` at a typed-error boundary: callers discriminate on the typed identity.
- `SharedInfraError` is public for cross-package conversion and is never a wire type.

## Persistence

- Open the database through `aves::utils::database` and apply the domain's own `MigrationRunner` ledger. Two domains may share a database file only with disjoint tables and separate ledgers.
- Do not edit a shipped migration; add a new one.
- Import helpers from concrete `aves::utils` modules. Do not fork a shared mechanism per crate.

## Tests

- Construct the actor directly on `tempfile::tempdir()` and call `handle_message`; no bus setup.
- Cover behaviour, error paths, persistence boundaries and lifecycle transitions.
- Never exercise a live external provider. Mock the transport or SDK layer.
- Do not widen production visibility for tests. Downstream fixtures use Aves's `test-support` feature.

## Related

- [Aves Domain RPC](aves-domain-rpc.md)
- [Declaration-Driven Handler Routing](../concepts/declaration-driven-handler-routing.md)
- [Aves Runtime Supervisor](../architecture/aves/runtime-supervisor.md)
- [Bus JWT Admission](../concepts/bus-jwt-admission.md)
- `crates/aves/macros/AGENTS.md` for attribute syntax
