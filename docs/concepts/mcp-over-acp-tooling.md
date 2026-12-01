---
title: MCP-over-ACP Tooling
type: concept
updated: 2026-11-30
references:
  - crates/corv/src/discuss/mcp.rs
  - crates/corv/src/discuss/mcp_http.rs
  - crates/aves/src/utils/transport.rs
  - crates/corv/src/discuss/mcp_direct.rs
  - crates/corv/src/discuss/mcp_relay.rs
  - crates/corv/src/discuss/actor.rs
  - crates/corv/src/discuss/session.rs
  - crates/corv/src/discuss/session_launch.rs
  - crates/corv/src/discuss/worker.rs
  - crates/corv/src/discuss/messages.rs
  - crates/aves/src/config/types.rs
  - crates/aves/src/bus/control.rs
  - crates/aves/src/bus/messages.rs
  - crates/aves/macros/src/lib.rs
  - crates/aves/src/auth/messages.rs
  - crates/aves/src/auth/domain.rs
---

# MCP-over-ACP Tooling

Corv exposes eligible application bus operations as flat MCP tools to opted-in ACP agents. The preferred transport is native MCP-over-ACP; a loopback HTTP lease is the fallback. External MCP access is not permitted.

## Key points

- One MCP tool per qualified bus op; non-privileged `#[operation]`s generate into both RPC and MCP (`mcp_eligible: true`). Privileged variants are omitted from generated descriptors. Designated resource operations are not tools (see [Resource seam](#resource-seam)).
- Chat MCP policy is Provider-level `AcpProvider.application_mcp_enabled` (defaults false). Sharing a connection does not inherit descriptors or leases.
- `ApplicationMcpService` collates descriptors and calls the generated dispatcher with a caller-supplied `BusRpcContext`.

## Transport selection

`select_mcp_transport` (`session.rs`) is called from `worker.rs` when a session prepares its transports, on new and loaded or reconnected sessions:

```text
application_mcp_enabled=false  → None (no MCP server)
native mcp_capabilities.acp    → NativeAcp (McpServer::Acp via mcp_direct.rs)
no native ACP + http cap       → Http (loopback lease via mcp_relay.rs)
no supported transport         → None + SessionWarning broadcast
```

### Native ACP (preferred)

`McpAcpShim` in `mcp_direct.rs` is chat-worker-local even on a shared ACP transport (`_owner` is the session id). It installs dynamic handlers (`mcp/connect`, `mcp/message`, `mcp/disconnect`), supplies an `McpServer::Acp` descriptor, and is never persisted.

### Loopback HTTP lease (fallback)

`McpHttpLease` in `mcp_relay.rs` opens a bus-owned loopback listener (`127.0.0.1:0`, `BusSudoService::open_mcp`). The worker's JWT is added to each bus-provided `McpServer::Http` descriptor as `Authorization: Bearer <JWT>`. `run_mcp` in `mcp_http.rs` serves `/mcp/{domain}` behind `require_http_mcp_bearer`, which accepts exactly one well-formed compact JWT header before bus ingress. Missing, malformed, duplicated, empty or non-compact headers are rejected with UNAUTHORIZED.

- Loopback only; reconnect opens a fresh lease; close is bus `close_mcp`. Lease open failure keeps the ACP session alive without Discuss tools and emits a `SessionWarning`.
- Tokens are never logged, persisted or broadcast. The JTI is revoked through `AuthSudoService` on terminal paths; 30-day expiry is the fallback.

### Worker identity

- Chat and transient workers: `issue_worker_jwt` (`session.rs`) issues `sub = discuss-session:<session id>`, `cap = AllBus`, 30-day expiry. Flow AgentNode reuses the Flow-issued node token instead (`session_worker_auth`, `session_launch.rs`).
- Transport bearers: HTTP requests carry the bearer that passed the header shape check; ACP requests use the session worker JWT. Both then pass the same bus admission.

When policy enables MCP but neither native ACP nor HTTP MCP is advertised, the session continues without Corv tools and one `SessionWarning` is published.

## Shared MCP core

Corv owns the shared MCP core in `mcp.rs` and HTTP serving in `mcp_http.rs`. RPC serving remains in Aves `utils/transport.rs`, which has no MCP code. The embedding application composes both factories through `TransportBindings::new`.

```text
Aves descriptors (mcp_eligible + schemas)
  → collate_mcp_specs_with_resources() → McpSpec → ApplicationMcpService
  → generated aves::domain! dispatcher → domain actor
```

Both transports reach the same `ApplicationMcpService` with a worker-local `BusRpcContext`; the tool registry is identical and both converge on the same pre-route bus admission boundary.

## Resource seam

The embedding application designates resource operations per route with `McpResourceDesignation { route_slug, list_operation, read_operation }`, passed to `discuss_mcp_domains_with_resources` and `run_mcp_with_resources`. The legacy `discuss_mcp_domains` and `run_mcp` stay tools-only.

- **Validation.** Collation rejects a route designated twice (`DuplicateResourceDesignation`), a missing route, and list or read operations that are not `mcp_eligible` on that route (`MissingResourceOperation`).
- **Exclusion.** Designated list and read operations are removed from the tool registry.
- **Dispatch.** `resources/list` and `resources/read` use the same descriptors and context as tools. Absent contents map to `resource_not_found` (-32002).
- **Capability.** `resources` is advertised only on designated routes. `subscribe` and `list_changed` are never advertised.
- **Transports.** Native ACP and loopback HTTP both serve through `ApplicationMcpService`. Corv holds no provider-specific or application corpus logic.

## Image presentation seam

`is_image_output_schema()` sets `McpToolSpec.image_response`; `to_tool()` then omits `output_schema`. `image_tool_result()` maps `image` → PNG content (raw base64), `content` → text and `data` → `structured_content`. No `readOnlyHint` is added (native ACP and HTTP).

## Known pitfalls

- **Do not add an external MCP endpoint or persist lease material.** Loopback admission is deliberate; reconnect opens a fresh listener.
- **Do not bypass `ApplicationMcpService`.** Both transports dispatch through it; there is no parallel tool registry.
- **Sharing a connection is not sharing MCP.** Descriptors and leases stay per worker.
- **Do not add `readOnlyHint` to image tools.** The user explicitly declined that recommendation.

## Related

- [Discuss Domain Architecture](../architecture/corv/discuss-domain.md) — worker-token lifecycle and typed errors
- [Bus JWT Admission](bus-jwt-admission.md) and [Aves Auth Domain Architecture](../architecture/aves/auth-domain.md) — worker JWT admission, issuance and JTI revocation
- [Discuss Custom MCP](discuss-custom-mcp.md) — user-supplied MCP servers composed into a session
