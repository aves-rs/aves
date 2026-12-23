//! In-memory, generation-fenced receipt admission.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::Arc;

use aves::utils::uuid::SpectaUuid;
use tokio::sync::{mpsc, oneshot, watch};
use zeroize::Zeroizing;

use super::types::{HookEventFilter, HookReceipt};
use crate::limits::RECEIPT_SIZE_LIMIT_BYTES;

const INTAKE_CAPACITY: usize = 64;

/// A source and the exact configuration against which a delivery is verified.
#[derive(Clone)]
pub(super) struct PublishedSource {
    pub(super) id: SpectaUuid,
    pub(super) available: bool,
    pub(super) version: u32,
    pub(super) secret_generation: u64,
    pub(super) repository: String,
    pub(super) event_filter: HookEventFilter,
    pub(super) secret: Option<Arc<Zeroizing<Vec<u8>>>>,
}

impl fmt::Debug for PublishedSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PublishedSource")
            .field("id", &self.id)
            .field("available", &self.available)
            .field("version", &self.version)
            .field("secret_generation", &self.secret_generation)
            .field("repository", &self.repository)
            .field("event_filter", &self.event_filter)
            .field("secret", &"[REDACTED]")
            .finish()
    }
}

/// Replaced as a single value so verification never mixes source revisions.
#[derive(Debug, Clone, Default)]
pub(super) struct PublishedSnapshot {
    pub(super) generation: Option<u64>,
    pub(super) accepting: bool,
    pub(super) sources: HashMap<SpectaUuid, PublishedSource>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HookOfferOutcome {
    Accepted,
    SourceChanged,
    ReceiptTooLarge,
    IntakeFull,
    IntakeClosed,
}

#[derive(Debug)]
pub(super) struct HookOffer {
    pub(super) generation: u64,
    pub(super) source_id: SpectaUuid,
    pub(super) source_version: u32,
    pub(super) secret_generation: u64,
    pub(super) receipt: HookReceipt,
    pub(super) reply_to: oneshot::Sender<HookOfferOutcome>,
}

impl HookOffer {
    /// Do not wait for capacity; a dropped actor reply is also a closed intake.
    pub(super) async fn send(
        snapshot: &watch::Receiver<Arc<PublishedSnapshot>>,
        sender: &mpsc::Sender<HookOffer>,
        generation: u64,
        source_id: SpectaUuid,
        source_version: u32,
        secret_generation: u64,
        receipt: HookReceipt,
    ) -> HookOfferOutcome {
        if !snapshot.borrow().accepting {
            return HookOfferOutcome::IntakeClosed;
        }
        let (reply_to, reply) = oneshot::channel();
        let offer = Self {
            generation,
            source_id,
            source_version,
            secret_generation,
            receipt,
            reply_to,
        };
        match sender.try_send(offer) {
            Ok(()) => reply.await.unwrap_or(HookOfferOutcome::IntakeClosed),
            Err(mpsc::error::TrySendError::Full(_)) => HookOfferOutcome::IntakeFull,
            Err(mpsc::error::TrySendError::Closed(_)) => HookOfferOutcome::IntakeClosed,
        }
    }
}

/// Actor-owned queue and publisher. No receipt survives stop.
pub(super) struct HookIntake {
    snapshot: PublishedSnapshot,
    published: watch::Sender<Arc<PublishedSnapshot>>,
    receipts: VecDeque<HookReceipt>,
}

impl HookIntake {
    pub(super) fn new() -> Self {
        let snapshot = PublishedSnapshot::default();
        let (published, _) = watch::channel(Arc::new(snapshot.clone()));
        Self {
            snapshot,
            published,
            receipts: VecDeque::new(),
        }
    }

    pub(super) fn subscribe(&self) -> watch::Receiver<Arc<PublishedSnapshot>> {
        self.published.subscribe()
    }

    fn publish(&self) {
        self.published.send_replace(Arc::new(self.snapshot.clone()));
    }

    pub(super) fn replace_sources(&mut self, sources: HashMap<SpectaUuid, PublishedSource>) {
        self.snapshot.sources = sources;
        self.publish();
    }

    /// Call only after a listener has successfully bound while the server runs.
    pub(super) fn bound(&mut self, generation: u64) {
        self.snapshot.generation = Some(generation);
        self.snapshot.accepting = true;
        self.publish();
    }

    pub(super) fn listener_exited(&mut self, generation: u64) {
        if self.snapshot.generation == Some(generation) {
            self.snapshot.generation = None;
            self.snapshot.accepting = false;
            self.publish();
        }
    }

    pub(super) fn stop(&mut self) {
        self.snapshot.generation = None;
        self.snapshot.accepting = false;
        self.receipts.clear();
        self.publish();
    }

    pub(super) fn accept(&mut self, offer: HookOffer) {
        let HookOffer {
            generation,
            source_id,
            source_version,
            secret_generation,
            mut receipt,
            reply_to,
        } = offer;
        let outcome = if !self.snapshot.accepting || self.snapshot.generation.is_none() {
            HookOfferOutcome::IntakeClosed
        } else if self.snapshot.generation != Some(generation) {
            HookOfferOutcome::SourceChanged
        } else if let Some(source) = self.snapshot.sources.get(&source_id) {
            if !source.available
                || source.version != source_version
                || source.secret_generation != secret_generation
                || receipt.source_id != source_id
            {
                HookOfferOutcome::SourceChanged
            } else {
                receipt.source_version = source.version;
                match serde_json::to_vec(&receipt) {
                    Ok(bytes) if bytes.len() as u64 <= RECEIPT_SIZE_LIMIT_BYTES => {
                        if self.receipts.len() >= INTAKE_CAPACITY {
                            HookOfferOutcome::IntakeFull
                        } else {
                            self.receipts.push_back(receipt);
                            HookOfferOutcome::Accepted
                        }
                    }
                    _ => HookOfferOutcome::ReceiptTooLarge,
                }
            }
        } else {
            HookOfferOutcome::SourceChanged
        };
        let _ = reply_to.send(outcome);
    }

    pub(super) fn take(&mut self, count: usize) -> Vec<HookReceipt> {
        let count = count.min(self.receipts.len());
        self.receipts.drain(..count).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::super::types::HookEventKind;
    use super::*;
    use uuid::Uuid;

    fn fixture() -> (HookIntake, PublishedSource, HookReceipt) {
        let id = SpectaUuid(Uuid::new_v4());
        let source = PublishedSource {
            id,
            available: true,
            version: 3,
            secret_generation: 4,
            repository: "owner/repo".into(),
            event_filter: HookEventFilter {
                kinds: vec![HookEventKind::PullRequestOpened],
            },
            secret: Some(Arc::new(Zeroizing::new(b"fixture-secret".to_vec()))),
        };
        let receipt = HookReceipt {
            source_id: id,
            source_version: 0,
            delivery_id: "delivery".into(),
            event_kind: HookEventKind::PullRequestOpened,
            repository: "owner/repo".into(),
            pull_request_number: 1,
            pull_request_title: "title".into(),
            pull_request_url: "url".into(),
        };
        (HookIntake::new(), source, receipt)
    }

    fn offer(
        intake: &mut HookIntake,
        source: &PublishedSource,
        receipt: HookReceipt,
        generation: u64,
    ) -> HookOfferOutcome {
        let (reply_to, reply) = oneshot::channel();
        intake.accept(HookOffer {
            generation,
            source_id: source.id,
            source_version: source.version,
            secret_generation: source.secret_generation,
            receipt,
            reply_to,
        });
        reply.blocking_recv().unwrap()
    }

    #[test]
    fn lifecycle_fencing_and_order() {
        let (mut intake, source, mut receipt) = fixture();
        intake.replace_sources(HashMap::from([(source.id, source.clone())]));
        assert_eq!(
            offer(&mut intake, &source, receipt.clone(), 1),
            HookOfferOutcome::IntakeClosed
        );
        intake.bound(1);
        assert_eq!(
            offer(&mut intake, &source, receipt.clone(), 1),
            HookOfferOutcome::Accepted
        );
        receipt.delivery_id = "second".into();
        assert_eq!(
            offer(&mut intake, &source, receipt.clone(), 1),
            HookOfferOutcome::Accepted
        );
        intake.bound(2);
        intake.listener_exited(1);
        assert_eq!(
            offer(&mut intake, &source, receipt.clone(), 1),
            HookOfferOutcome::SourceChanged
        );
        let taken = intake.take(2);
        assert_eq!(taken[0].delivery_id, "delivery");
        assert_eq!(taken[0].source_version, source.version);
        assert_eq!(taken[1].delivery_id, "second");
        assert!(intake.take(1).is_empty());
        intake.listener_exited(2);
        assert_eq!(
            offer(&mut intake, &source, receipt.clone(), 2),
            HookOfferOutcome::IntakeClosed
        );
        intake.bound(3);
        assert_eq!(offer(&mut intake, &source, receipt, 3), HookOfferOutcome::Accepted);
        intake.stop();
        assert!(intake.take(1).is_empty());
        assert!(!format!("{source:?}").contains("fixture-secret"));
    }
}
