---
title: Aves Engineering Navigation
type: reference
updated: 2026-12-23
references:
  - AGENTS.md
  - crates/aves/AGENTS.md
  - crates/aves/macros/AGENTS.md
  - crates/corv/AGENTS.md
  - crates/kea/AGENTS.md
  - crates/tyto/AGENTS.md
  - docs/architecture/tyto/feeds.md
  - docs/guides/using-feeds.md
---

# Aves Engineering Navigation

Start with the nearest `AGENTS.md`; use this index to load only the relevant supporting docs. Code is authoritative when a doc is stale.

## Standards

| File | Use when |
|---|---|
| [Code Quality](standards/code-quality.md) | Editing Rust code |
| [Documentation](standards/documentation.md) | Editing docs |
| [Tests](standards/tests.md) | Writing or changing tests |

## Architecture

| File | Use when |
|---|---|
| [Runtime Supervisor](architecture/aves/runtime-supervisor.md) | Domain construction and lifecycle |
| [Auth Domain](architecture/aves/auth-domain.md) | JWT issuance and peer admission |
| [Machine Domain](architecture/aves/machine-domain.md) | Peering, inventory, content and encryption |
| [Coordination Domain](architecture/aves/coordination-domain.md) | Chain hosting, signing and recovery |
| [Flow Domain](architecture/aves/flow-domain.md) | Graph execution and persistence |
| [Tasks Domain](architecture/aves/tasks-domain.md) | ScriptNode, ShellNode and WASI |
| [Iroh Peer Runtime](architecture/aves/iroh-peer-runtime.md) | Native transport and trust |
| [Pluggable Flow Nodes](architecture/aves/pluggable-flow-nodes.md) | Node registration and dispatch |
| [Discuss Domain](architecture/corv/discuss-domain.md) | ACP sessions, providers and MCP |
| [Harness Configuration](architecture/corv/harness-configuration.md) | Provider launch configuration, permissions and disclosed limitations |
| [Decide Domain](architecture/corv/decide-domain.md) | Bounded bool/choice/score model questions and Decide nodes |
| [Knowledge Domain](architecture/kea/knowledge-domain.md) | Notes, Data and Canvas |
| [Tyto Credentials](architecture/tyto/credentials.md) | Credential supply boundary |
| [Tyto Connection](architecture/tyto/connection.md) | Provider connections and inflows |
| [Tyto Subscriptions](architecture/tyto/subscriptions.md) | Inbound triggers, reconciliation and routine side branch |
| [Tyto Send](architecture/tyto/send.md) | Outbound provider delivery |
| [Tyto Feeds](architecture/tyto/feeds.md) | RSS/Atom polling, fetch policy, identity, enrichment, retention and Flow dispatch |
| [Tyto Hooks](architecture/tyto/hooks.md) | In-process webhook listener, receipt intake and Flow binding |

## Concepts

| File | Use when |
|---|---|
| [Bus JWT Admission](concepts/bus-jwt-admission.md) | Authenticated bus ingress |
| [Declaration-Driven Routing](concepts/declaration-driven-handler-routing.md) | Generated domain handlers |
| [Discuss Accepted Limits](concepts/discuss-accepted-limits.md) | Settled Discuss behaviour that must not be re-raised |
| [Discuss Accounting Ledgers](concepts/discuss-accounting-ledgers.md) | Token, spend and allowance capture, pricing and retention |
| [Discuss Accounting Reports](concepts/discuss-accounting-reports.md) | Report operations, grouping, coverage and throughput |
| [Discuss Custom Content](concepts/discuss-custom-content.md) | Custom agents, skills, Teams, imports and instructions |
| [Discuss Custom MCP](concepts/discuss-custom-mcp.md) | User-supplied MCP servers and their scopes |
| [Flow Dataflow](concepts/flow-dataflow.md) | Node inputs, outputs and blackboard |
| [Flow Execution Workspace](concepts/flow-execution-workspace.md) | Checkpoints and workspace files |
| [Flow Workspace Trait](concepts/flow-workspace-trait.md) | Workspace ownership and lifecycle |
| [Knowledge Data Store](concepts/knowledge-data-store.md) | Kea JSON data |
| [Knowledge Markdown Directory](concepts/knowledge-markdown-directory.md) | Kea notes and search |
| [MCP-over-ACP Tooling](concepts/mcp-over-acp-tooling.md) | Discuss MCP transport |
| [MessageNode](concepts/message-node.md) | Tyto Flow delivery node |
| [Messaging Send and Persistence](concepts/messaging-send-and-persistence.md) | Tyto outbound send and Kea handoff |
| [Named Config References](concepts/named-config-references.md) | Tyto connection and credential identity |
| [Subagent Reporting](concepts/subagent-reporting.md) | How each provider reports subagents and their working state |
| [PermissionNode](concepts/permission-node.md) | Tyto interactive Flow node |
| [Pluggable Flow Nodes](concepts/pluggable-flow-nodes.md) | Open node-kind envelope |
| [Selective Flow Mobility](concepts/selective-flow-mobility.md) | Replica handoff and promotion |

## Guides

| File | Use when |
|---|---|
| [Adding a Flow Node Kind](guides/adding-a-flow-node-kind.md) | Implementing a node registration |
| [Aves Domain RPC](guides/aves-domain-rpc.md) | Publishing generated RPC operations |
| [Using the Decide Domain](guides/using-the-decide-domain.md) | Installing Decide, supplying credentials, asking questions, Decide nodes |
| [Using Shell Nodes](guides/using-shell-nodes.md) | Running host shell commands from a Flow node |
| [Stale Named References](guides/stale-named-references.md) | Diagnosing missing Tyto connections |
| [Using Feeds](guides/using-feeds.md) | Registering feeds, reading items, Feeds Flow triggers and troubleshooting |
| [Using External Routine Receipts](guides/using-external-routine-receipts.md) | Draining Hooks webhook receipts and Messaging routine receipts |

## External Documentation Cache

Third-party library documentation with versioned official source URLs. Verify freshness before reuse; pinned dependency versions in Cargo.lock are authoritative.

| File | Library | Version | Use when |
|---|---|---|---|
| [External Navigation](external/navigation.md) | Multiple | Various | Third-party SDK docs index |
| [lettre/test_connection.md](external/lettre/test_connection.md) | lettre | 0.11.23 | SMTP `test_connection` authentication behavior |
| [slack-morphism/slackclienthttpconnector-mock.md](external/slack-morphism/slackclienthttpconnector-mock.md) | slack-morphism | 2.31.1 | `SlackClientHttpConnector` trait for mock implementations |
