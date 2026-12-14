//! Retention is derived from stored anchors and the current feed policies.

use std::collections::HashSet;

use super::database::{FeedsStore, FeedsStoreError};
use super::types::RetentionPolicy;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct SweepReport {
    pub(super) raw_expired: usize,
    pub(super) html_expired: usize,
    pub(super) markdown_expired: usize,
    pub(super) snapshots_deleted: usize,
    pub(super) items_purged: usize,
}

pub(super) fn is_expired(policy: &RetentionPolicy, stored_at: i64, read_at: Option<i64>, now: i64) -> bool {
    let (anchor, days) = match policy {
        RetentionPolicy::Forever => return false,
        RetentionPolicy::AfterStorageDays { days } => (stored_at, *days),
        RetentionPolicy::AfterMarkReadDays { days } => match read_at {
            Some(anchor) => (anchor, *days),
            None => return false,
        },
    };
    // Compare in a wider type so extreme timestamps cannot overflow or expire early.
    i128::from(now) >= i128::from(anchor) + i128::from(days) * 86_400
}

pub(super) async fn sweep(
    store: &FeedsStore,
    now: i64,
    skip_items: &HashSet<String>,
) -> Result<SweepReport, FeedsStoreError> {
    let mut report = SweepReport::default();
    let items = store.retention_candidates().await?;
    for item in &items {
        if skip_items.contains(&item.item_id) {
            continue;
        }

        let expired: Vec<String> = item
            .refs
            .iter()
            .filter(|reference| is_expired(&item.raw, reference.stored_at, item.read_at, now))
            .map(|reference| reference.ref_id.clone())
            .collect();
        if !expired.is_empty() {
            let terminal = expired.len() == item.refs.len();
            store.expire_refs(&item.item_id, &expired, terminal).await?;
            report.raw_expired += expired.len();
        }
        if item
            .html_stored_at
            .is_some_and(|anchor| is_expired(&item.html, anchor, item.read_at, now))
        {
            store.clear_html(&item.item_id).await?;
            report.html_expired += 1;
        }
        if item
            .markdown_stored_at
            .is_some_and(|anchor| is_expired(&item.markdown, anchor, item.read_at, now))
        {
            store.clear_markdown(&item.item_id).await?;
            report.markdown_expired += 1;
        }
    }

    for snapshot in store.orphan_snapshots().await? {
        // Only snapshots that never had references receive a fetch-time clock.
        let expired = snapshot.ever_referenced
            || match snapshot.raw {
                RetentionPolicy::Forever => false,
                RetentionPolicy::AfterStorageDays { days } | RetentionPolicy::AfterMarkReadDays { days } => is_expired(
                    &RetentionPolicy::AfterStorageDays { days },
                    snapshot.fetched_at,
                    None,
                    now,
                ),
            };
        if expired {
            store.delete_snapshot(&snapshot.snapshot_id).await?;
            report.snapshots_deleted += 1;
        }
    }

    report.items_purged = store.purge_items(skip_items).await?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retention_clocks_use_injected_time() {
        let stored = RetentionPolicy::AfterStorageDays { days: 2 };
        let read = RetentionPolicy::AfterMarkReadDays { days: 2 };
        assert!(!is_expired(&stored, 10, None, 10 + 2 * 86_400 - 1));
        assert!(is_expired(&stored, 10, None, 10 + 2 * 86_400));
        assert!(!is_expired(&read, 10, None, i64::MAX));
        assert!(!is_expired(&read, 10, Some(20), 20 + 2 * 86_400 - 1));
        assert!(is_expired(&read, 10, Some(20), 20 + 2 * 86_400));
        assert!(!is_expired(
            &RetentionPolicy::Forever,
            i64::MIN,
            Some(i64::MIN),
            i64::MAX
        ));
        assert!(!is_expired(&stored, i64::MAX, None, i64::MAX));
    }
}
