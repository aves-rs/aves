---
title: Discuss Accounting Ledgers
type: concept
updated: 2026-12-23
references:
  - crates/corv/migrations/0005_accounting_ledgers.sql
  - crates/corv/src/discuss/usage.rs
  - crates/corv/src/discuss/session.rs
  - crates/corv/src/discuss/report_types.rs
  - crates/corv/src/discuss/types.rs
  - crates/corv/src/discuss/pricing.rs
  - crates/corv/src/discuss/allowance.rs
  - crates/corv/src/discuss/plugins/mod.rs
  - crates/corv/src/discuss/plugins/claude/mod.rs
  - crates/corv/src/discuss/plugins/codex/mod.rs
  - crates/corv/src/discuss/plugins/grok/mod.rs
  - crates/corv/src/discuss/plugins/opencode/mod.rs
  - crates/corv/src/discuss/worker.rs
  - crates/corv/src/discuss/boot.rs
---

# Discuss Accounting Ledgers

Corv records what each Discuss turn consumed, what it cost, and what the provider's subscription allowance looked like. Accounting is session-level: interactive chats and Flow AgentNode sessions share one ledger.

## Schema (migration 0005)

| Table | Holds |
|---|---|
| `discuss_usage_turns` | one row per turn; unique on `(discuss_session_id, turn_ordinal)` |
| `discuss_usage_model_entries` | one row per model observed in a turn; unique on `(session, ordinal, IFNULL(model_id,''))` |
| `discuss_allowance_observations` | sampled allowance snapshots per `(provider, account)` |
| `discuss_models_catalog` | singleton last-good models.dev body plus cache validators |

Token counts are nullable `INTEGER`; costs and prices are exact decimal `TEXT`. A missing observation stays `NULL` — absent is unknown, never zero.

## Capture

`usage.rs` owns a worker-local `UsageTurnAccumulator`. `capture_standard_usage` — the default `DiscussAgentPlugin::capture_usage_evidence` — reads two `session/update` kinds: `token_usage` (the counts of a completed model call) and `usage_update` (context occupancy `used`/`size` and the cumulative harness `cost`).

Agents send `token_usage` only because `initialize_request` advertises the `session.tokenUsage` client capability. Calls add up per model within a turn. Input, output and total stay known only while every call reports them. A child session's calls arrive under the child's own session id and are not added to its parent. `usage_update.cumulativeUsage` is not read. An adapter that does not send `token_usage` leaves the turn without token counts or calculated cost.

A provider may override the default, and its own turn total then replaces the per-call counts. Grok reads `PromptResponse._meta.usage` with `_meta.modelId`, plus the `x.ai/session/prompt_complete` extension notification, its `usageIsIncomplete` / `costIsPartial` flags, and `costUsdTicks` (10^10 ticks = 1 USD).

Raw provider metadata is never retained: `evidence_json` holds only normalized counts, model ids, and cost fields. `evidence_source` records which surface won (`token_usage`, `prompt_response_meta`, `prompt_complete`); `prompt_response` appears only on rows written before ACP 5.10.

## Per-provider billing semantics

`BillingCategorySemantics` declares which categories a provider guarantees and whether input already contains cache tokens.

| Provider | Guaranteed categories | `input_includes_cache` | models.dev id |
|---|---|---|---|
| `claude-acp` | input, output, total | `true` | `anthropic` |
| `codex-acp` | all six | `true` | `openai` |
| `grok-build` | all six | `true` | `xai` |
| `antigravity-acp` | none declared | – | none |
| `opencode` | input, output, total | `true` | from the model id prefix (`claude-agent` → `anthropic`) |

`input_includes_cache = true` subtracts cache reads and cache writes from input before the input rate applies, so cache tokens are not billed twice. ACP defines `inputTokens` as including cached input and `outputTokens` as including thoughts. Reasoning tokens are never billed separately: they stay inside output. A provider that declares no semantics produces **no calculated cost**; its occupancy and harness cost are still recorded.

## Spend

`pricing.rs` fetches `https://models.dev/api.json` itself. It keeps the `ETag` and `Last-Modified` validators, refreshes daily, and retains the last good catalog when a refresh fails. Prices are parsed as exact `rust_decimal` values from the raw JSON text; no price passes through `f64`.

> The `models-dev-rs` crate is **not** used and must not be reintroduced: it enables serde_json's `arbitrary_precision` feature workspace-wide, which broke Aves Config TOML writes.

A model is priced only on an exact `(provider, model)` catalog match. `pricing_basis` records `base tier; tiered/batch/long-context rates not applied`.

## Allowance

Corv does not fetch allowance data. The embedding application polls its provider-usage source, converts each snapshot to `DiscussAllowanceProjection`, and sends it with the public `discuss.recordAllowance` operation. Corv rejects it with `AccountingUnavailable` while the Discuss server is stopped. Each accepted snapshot replaces the actor's current copy and goes to `allowance.rs`, which stores the projection JSON in `entry_json`; reports read it back unchanged.

Observations are written at most once per 15-minute window per `(provider, account)`, plus an immediate row on a structural transition (error class change, account appears or disappears, reset time crossed). The live snapshot is the actor's in-memory copy and is exact; the history is a sample series.

## Writes, ordinals, and retention

Ledger rows are written only at a turn's terminal boundary — completion, cancellation, or worker failure. A turn's ordinal comes from the ledger itself (`MAX(turn_ordinal) + 1` for the session) when the session spawns, then increments in memory.

`DiscussSettings.accounting_retention_days` defaults to **90**; `0` disables pruning. The actor prunes once per day: model entries before their turns, allowance observations last.

## Turn usage sidecar

`DiscussStreamEvent::AgentMessage` carries optional `turn_usage` (`DiscussTurnUsage`, `types.rs`). It rides the existing envelope; no new event variant exists.

- `turn_ordinal` is set for every dispatched turn, even with no counts. Missing counts stay `None`, and `usage_is_incomplete` is true when the turn has no model entries, so an empty turn is never reported as zero.
- Only real provider counts are used (`token_usage`, `usage_update`); nothing is estimated.
- `end_to_end_ms` exists only for `Completed` turns. Cancelled and failed turns have no elapsed time. Corv records no time-to-first-token.
- `finish` takes the active turn once, enqueues one `UsageTurn`, and retains it as the last slot.
- Order at a terminal boundary (`worker.rs`): `finish` enqueues `UsageTurn` first; the assistant row is queued next; `bind_assistant_position` runs only after that queue send succeeds. A failed send leaves the row unbound.
- Eager cancel (`cancel_turn`) finishes the turn as `Cancelled` before queuing the flushed partial row, so its `finalized_snapshot` carries the cancelled ordinal and no elapsed time.
- Usage that arrives after the cancel (`token_usage`, or a `PromptResponse` carrying provider metadata) finds no active turn. It reaches the retained slot and enqueues `UpdateTurnUsage` for that ordinal, with the bound position when a row was queued. Uncorrelated late evidence is dropped.

## Related

- [Discuss Accounting Reports](discuss-accounting-reports.md)
- [Discuss Accepted Limits](discuss-accepted-limits.md)
- [Discuss Domain Architecture](../architecture/corv/discuss-domain.md)
