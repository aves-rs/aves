use std::cmp::Reverse;
use std::time::Instant;

use agent_client_protocol::v1::schema::{PromptResponse, SessionUpdate};
use chrono::Utc;
use serde::Serialize;
use serde_json::Value;
use tokio::sync::mpsc;

use super::database::{PersistenceJob, enqueue_persistence_job};
use super::plugins::{BillingCategorySemantics, DiscussAgentPlugin};
use super::pricing::{PriceIndex, PriceSnapshot};
use super::report_types::{
    DiscussCompletionKind, DiscussHarnessCostKind, DiscussModelUsageEntry, DiscussTurnRecord,
    DiscussUsageEvidenceSource,
};
use super::types::DiscussTurnUsage;

/// A plugin's provider-prefix mapping onto models.dev provider IDs.
type ProviderAliases = &'static [(&'static str, &'static str)];

/// One model's observed per-turn token counts.
#[derive(Clone, Debug, Default, Serialize)]
pub(super) struct ModelUsage {
    pub model_id: Option<String>,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub thought_tokens: Option<u64>,
    pub cached_read_tokens: Option<u64>,
    pub cached_write_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
}

impl ModelUsage {
    /// Add another model call's counts. A headline count stays known only while every call reports it;
    /// the optional parts add up whatever was reported.
    fn add_call(&mut self, call: &Self) {
        let whole = |a: Option<u64>, b: Option<u64>| a.zip(b).map(|(a, b)| a.saturating_add(b));
        let part = |a: Option<u64>, b: Option<u64>| a.into_iter().chain(b).reduce(u64::saturating_add);
        self.input_tokens = whole(self.input_tokens, call.input_tokens);
        self.output_tokens = whole(self.output_tokens, call.output_tokens);
        self.total_tokens = whole(self.total_tokens, call.total_tokens);
        self.thought_tokens = part(self.thought_tokens, call.thought_tokens);
        self.cached_read_tokens = part(self.cached_read_tokens, call.cached_read_tokens);
        self.cached_write_tokens = part(self.cached_write_tokens, call.cached_write_tokens);
    }
}

/// Bounded, normalized evidence; raw provider metadata is never retained.
#[derive(Clone, Debug)]
pub(super) struct DiscussUsageEvidence {
    pub source: DiscussUsageEvidenceSource,
    pub models: Vec<ModelUsage>,
    pub context_used_tokens: Option<u64>,
    pub context_window_tokens: Option<u64>,
    pub cost: Option<(String, String, DiscussHarnessCostKind)>,
    pub usage_is_incomplete: bool,
    pub cost_is_partial: bool,
    pub turn_correlatable: bool,
}

/// The typed session update, extension notification, or prompt response supplied to a plugin.
pub(super) enum UsageCaptureEvent<'a> {
    Notification { method: &'a str, params: &'a Value },
    Update(&'a SessionUpdate),
    PromptResponse(&'a PromptResponse),
}

/// Standard ACP capture shared by every provider.
pub(super) fn capture_standard_usage(event: &UsageCaptureEvent<'_>) -> Option<DiscussUsageEvidence> {
    let mut evidence = DiscussUsageEvidence {
        source: DiscussUsageEvidenceSource::TokenUsage,
        models: Vec::new(),
        context_used_tokens: None,
        context_window_tokens: None,
        cost: None,
        usage_is_incomplete: false,
        cost_is_partial: false,
        turn_correlatable: false,
    };
    match event {
        UsageCaptureEvent::Update(SessionUpdate::TokenUsage(update)) => {
            let usage = &update.usage;
            evidence.models.push(ModelUsage {
                model_id: update.model.clone(),
                input_tokens: usage.input_tokens,
                output_tokens: usage.output_tokens,
                thought_tokens: usage.thought_tokens,
                cached_read_tokens: usage.cached_read_tokens,
                cached_write_tokens: usage.cached_write_tokens,
                total_tokens: Some(usage.total_tokens),
            });
            evidence.turn_correlatable = true;
        }
        UsageCaptureEvent::Update(SessionUpdate::UsageUpdate(update)) => {
            evidence.context_used_tokens = Some(update.used);
            evidence.context_window_tokens = Some(update.size);
            if let Some(cost) = &update.cost {
                evidence.cost = Some((
                    cost.amount.to_string(),
                    cost.currency.clone(),
                    DiscussHarnessCostKind::SessionCumulative,
                ));
            }
        }
        _ => return None,
    }
    Some(evidence)
}

struct ActiveTurn {
    started: Instant,
    turn: DiscussTurnRecord,
    assistant_position: Option<i64>,
    evidence: Vec<DiscussUsageEvidence>,
    pricing: Option<(
        PriceSnapshot,
        BillingCategorySemantics,
        Option<&'static str>,
        ProviderAliases,
    )>,
}

/// Worker-local turn accounting with one retained late-evidence slot.
pub(super) struct UsageTurnAccumulator {
    session_id: String,
    provider: String,
    next_ordinal: i64,
    occupancy: (Option<u64>, Option<u64>),
    active: Option<ActiveTurn>,
    last: Option<ActiveTurn>,
    pricing: Option<(
        PriceIndex,
        BillingCategorySemantics,
        Option<&'static str>,
        ProviderAliases,
    )>,
}

impl UsageTurnAccumulator {
    /// Snapshot the finalized turn retained for late evidence and persistence.
    pub(super) fn finalized_snapshot(&self) -> Option<DiscussTurnUsage> {
        self.last.as_ref().map(usage_snapshot)
    }

    /// Bind the finalized turn to the transcript row queued for it.
    pub(super) fn bind_assistant_position(&mut self, position: i64) {
        if let Some(last) = &mut self.last {
            last.assistant_position = Some(position);
        }
    }

    /// Snapshot only evidence accepted by the active or retained turn.
    pub(super) fn evidence_snapshot(&self, correlatable: bool) -> Option<DiscussTurnUsage> {
        self.active
            .as_ref()
            .or(if correlatable { self.last.as_ref() } else { None })
            .filter(|turn| !turn.evidence.is_empty())
            .map(usage_snapshot)
    }

    pub(super) fn has_active_turn(&self) -> bool {
        self.active.is_some()
    }
    pub(super) fn new(session_id: String, provider: String, next_ordinal: i64) -> Self {
        Self {
            session_id,
            provider,
            next_ordinal,
            occupancy: (None, None),
            active: None,
            last: None,
            pricing: None,
        }
    }

    /// Attach the shared catalog and source-verified provider billing rules.
    pub(super) fn set_pricing(&mut self, index: PriceIndex, plugin: &dyn DiscussAgentPlugin) {
        self.pricing = Some((
            index,
            plugin.billing_semantics(),
            plugin.models_dev_provider_id(),
            plugin.models_dev_provider_aliases(),
        ));
    }

    pub(super) fn dispatch(&mut self, model_id: Option<String>) {
        self.last = None;
        let now = Utc::now().timestamp_millis();
        let turn = DiscussTurnRecord {
            discuss_session_id: self.session_id.clone(),
            turn_ordinal: self.next_ordinal,
            provider_name: self.provider.clone(),
            model_id,
            turn_started_at_ms: now,
            turn_completed_at_ms: None,
            end_to_end_ms: None,
            completion_kind: DiscussCompletionKind::Completed,
            stop_reason: None,
            context_used_tokens: self.occupancy.0,
            context_window_tokens: self.occupancy.1,
            harness_cost_amount: None,
            harness_cost_currency: None,
            harness_cost_kind: None,
            usage_is_incomplete: false,
            cost_is_partial: false,
            evidence_source: DiscussUsageEvidenceSource::TokenUsage,
            evidence_json: None,
            created_at_ms: now,
        };
        self.next_ordinal = self.next_ordinal.saturating_add(1);
        self.active = Some(ActiveTurn {
            started: Instant::now(),
            turn,
            assistant_position: None,
            evidence: Vec::new(),
            pricing: None,
        });
    }

    pub(super) async fn capture(&mut self, evidence: DiscussUsageEvidence, queue: &mpsc::Sender<PersistenceJob>) {
        if evidence.context_used_tokens.is_some() {
            self.occupancy.0 = evidence.context_used_tokens;
        }
        if evidence.context_window_tokens.is_some() {
            self.occupancy.1 = evidence.context_window_tokens;
        }
        if let Some(active) = &mut self.active {
            active.evidence.push(evidence);
        } else if evidence.turn_correlatable {
            if let Some(last) = &mut self.last {
                last.evidence.push(evidence);
                let (turn, entries) = assemble(last);
                let usage = usage_snapshot(last);
                enqueue_persistence_job(
                    queue,
                    PersistenceJob::UpdateTurnUsage {
                        turn,
                        entries,
                        assistant_position: last.assistant_position,
                        usage,
                    },
                )
                .await;
            } else {
                tracing::debug!("Dropping uncorrelated late usage evidence");
            }
        }
    }

    pub(super) async fn finish(
        &mut self,
        kind: DiscussCompletionKind,
        stop_reason: Option<String>,
        queue: &mpsc::Sender<PersistenceJob>,
    ) {
        let Some(mut active) = self.active.take() else {
            return;
        };
        active.turn.turn_completed_at_ms = Some(Utc::now().timestamp_millis());
        active.turn.end_to_end_ms = (kind == DiscussCompletionKind::Completed)
            .then(|| i64::try_from(active.started.elapsed().as_millis()).unwrap_or(i64::MAX));
        active.turn.completion_kind = kind;
        active.turn.stop_reason = stop_reason;
        active.turn.context_used_tokens = self.occupancy.0;
        active.turn.context_window_tokens = self.occupancy.1;
        active.pricing = self
            .pricing
            .as_ref()
            .map(|(index, semantics, provider, aliases)| (index.snapshot(), *semantics, *provider, *aliases));
        let (turn, entries) = assemble(&active);
        enqueue_persistence_job(queue, PersistenceJob::UsageTurn { turn, entries }).await;
        self.last = Some(active);
    }
}

fn usage_snapshot(active: &ActiveTurn) -> DiscussTurnUsage {
    let (turn, entries) = assemble(active);
    let sum = |field: fn(&DiscussModelUsageEntry) -> Option<u64>| {
        entries.iter().filter_map(field).reduce(u64::saturating_add)
    };
    DiscussTurnUsage {
        turn_ordinal: turn.turn_ordinal,
        model_id: turn.model_id,
        output_tokens: sum(|entry| entry.output_tokens),
        thought_tokens: sum(|entry| entry.thought_tokens),
        input_tokens: sum(|entry| entry.input_tokens),
        total_tokens: sum(|entry| entry.total_tokens),
        end_to_end_ms: turn.end_to_end_ms,
        usage_is_incomplete: turn.usage_is_incomplete || entries.is_empty(),
    }
}

fn priority(source: DiscussUsageEvidenceSource) -> u8 {
    match source {
        DiscussUsageEvidenceSource::ResponseMeta => 3,
        DiscussUsageEvidenceSource::Complete => 2,
        DiscussUsageEvidenceSource::TokenUsage | DiscussUsageEvidenceSource::Response => 1,
    }
}

fn assemble(active: &ActiveTurn) -> (DiscussTurnRecord, Vec<DiscussModelUsageEntry>) {
    let mut turn = active.turn.clone();
    let mut sources: Vec<_> = active.evidence.iter().rev().collect();
    sources.sort_by_key(|item| Reverse(priority(item.source)));
    if let Some(first) = sources.first() {
        turn.evidence_source = first.source;
    }
    // A provider's own turn total already contains the calls `token_usage` reports one by one.
    let has_turn_total = sources
        .iter()
        .any(|item| item.source != DiscussUsageEvidenceSource::TokenUsage && !item.models.is_empty());
    let mut models: Vec<ModelUsage> = Vec::new();
    for evidence in sources {
        turn.usage_is_incomplete |= evidence.usage_is_incomplete;
        turn.cost_is_partial |= evidence.cost_is_partial;
        if turn.harness_cost_amount.is_none()
            && let Some((amount, currency, kind)) = &evidence.cost
        {
            turn.harness_cost_amount = Some(amount.clone());
            turn.harness_cost_currency = Some(currency.clone());
            turn.harness_cost_kind = Some(*kind);
        }
        let per_call = evidence.source == DiscussUsageEvidenceSource::TokenUsage;
        if per_call && has_turn_total {
            continue;
        }
        for model in &evidence.models {
            let mut model = model.clone();
            if model.model_id.is_none() {
                model.model_id = turn.model_id.clone();
            }
            if let Some(existing) = models
                .iter_mut()
                .find(|item| item.model_id == model.model_id)
            {
                if per_call {
                    existing.add_call(&model);
                    continue;
                }
                existing.input_tokens = existing.input_tokens.or(model.input_tokens);
                existing.output_tokens = existing.output_tokens.or(model.output_tokens);
                existing.thought_tokens = existing.thought_tokens.or(model.thought_tokens);
                existing.cached_read_tokens = existing.cached_read_tokens.or(model.cached_read_tokens);
                existing.cached_write_tokens = existing.cached_write_tokens.or(model.cached_write_tokens);
                existing.total_tokens = existing.total_tokens.or(model.total_tokens);
            } else {
                models.push(model);
            }
        }
    }
    if !models.is_empty() || turn.harness_cost_amount.is_some() {
        turn.evidence_json = Some(serde_json::json!({"models": models, "cost_amount": turn.harness_cost_amount, "cost_currency": turn.harness_cost_currency, "cost_kind": turn.harness_cost_kind}).to_string());
    }
    let entries = models
        .into_iter()
        .map(|model| {
            let mut entry = DiscussModelUsageEntry {
                discuss_session_id: turn.discuss_session_id.clone(),
                turn_ordinal: turn.turn_ordinal,
                provider_name: turn.provider_name.clone(),
                turn_started_at_ms: turn.turn_started_at_ms,
                model_id: model.model_id,
                input_tokens: model.input_tokens,
                output_tokens: model.output_tokens,
                thought_tokens: model.thought_tokens,
                cached_read_tokens: model.cached_read_tokens,
                cached_write_tokens: model.cached_write_tokens,
                total_tokens: model.total_tokens,
                calculated_cost_usd: None,
                incomplete_categories: 0,
                usage_is_incomplete: turn.usage_is_incomplete,
                cost_is_partial: turn.cost_is_partial,
                pricing_basis: None,
                price_snapshot_json: None,
            };
            if let Some((snapshot, semantics, provider, aliases)) = &active.pricing {
                snapshot.price(&mut entry, *semantics, *provider, aliases, turn.context_used_tokens);
            }
            entry
        })
        .collect();
    (turn, entries)
}

#[cfg(test)]
mod tests {
    use agent_client_protocol::v1::schema::{TokenUsage, Usage};

    use super::*;

    fn call(model: Option<&str>, usage: Usage) -> DiscussUsageEvidence {
        let update = SessionUpdate::TokenUsage(TokenUsage::new(usage).model(model.map(str::to_owned)));
        capture_standard_usage(&UsageCaptureEvent::Update(&update)).expect("token usage is evidence")
    }

    async fn finished(evidence: Vec<DiscussUsageEvidence>) -> (DiscussTurnRecord, Vec<DiscussModelUsageEntry>) {
        let (queue, mut jobs) = mpsc::channel(4);
        let mut usage = UsageTurnAccumulator::new("session".to_owned(), "provider".to_owned(), 0);
        usage.dispatch(Some("selected".to_owned()));
        for item in evidence {
            usage.capture(item, &queue).await;
        }
        usage
            .finish(DiscussCompletionKind::Completed, None, &queue)
            .await;
        let Some(PersistenceJob::UsageTurn { turn, entries }) = jobs.recv().await else {
            panic!("finish queues one usage turn");
        };
        (turn, entries)
    }

    #[tokio::test]
    async fn token_usage_adds_up_model_calls_per_model() {
        let (turn, entries) = finished(vec![
            call(
                None,
                Usage::new(110)
                    .input_tokens(100)
                    .output_tokens(10)
                    .cached_read_tokens(60),
            ),
            call(None, Usage::new(230).input_tokens(200).output_tokens(30)),
            call(Some("other"), Usage::new(7).input_tokens(5).output_tokens(2)),
        ])
        .await;

        assert_eq!(turn.evidence_source, DiscussUsageEvidenceSource::TokenUsage);
        assert_eq!(entries.len(), 2);
        let selected = entries
            .iter()
            .find(|entry| entry.model_id.as_deref() == Some("selected"))
            .expect("calls without a model use the turn's model");
        assert_eq!(selected.input_tokens, Some(300));
        assert_eq!(selected.output_tokens, Some(40));
        assert_eq!(selected.total_tokens, Some(340));
        assert_eq!(selected.cached_read_tokens, Some(60));
        assert_eq!(selected.thought_tokens, None);
    }

    #[tokio::test]
    async fn a_call_without_an_input_count_leaves_the_turn_input_unknown() {
        let (_, entries) = finished(vec![
            call(None, Usage::new(110).input_tokens(100).output_tokens(10)),
            call(None, Usage::new(50)),
        ])
        .await;

        assert_eq!(entries[0].input_tokens, None);
        assert_eq!(entries[0].total_tokens, Some(160));
    }

    #[tokio::test]
    async fn a_provider_turn_total_replaces_per_call_counts() {
        let mut total = call(Some("billed"), Usage::new(110).input_tokens(100).output_tokens(10));
        total.source = DiscussUsageEvidenceSource::ResponseMeta;
        let (_, entries) = finished(vec![
            call(None, Usage::new(110).input_tokens(100).output_tokens(10)),
            total,
        ])
        .await;

        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].model_id.as_deref(), Some("billed"));
        assert_eq!(entries[0].total_tokens, Some(110));
    }
}
