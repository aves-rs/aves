use aves::utils::database::Migration;

/// Migration ledger for the Feeds domain.
pub(super) const FEEDS_MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "feeds_store",
        sql: include_str!("../../migrations/0002_feeds_store.sql"),
    },
    Migration {
        version: 2,
        name: "feed_item_embedded_text",
        sql: include_str!("../../migrations/0003_feed_item_embedded_text.sql"),
    },
    Migration {
        version: 3,
        name: "feed_title",
        sql: include_str!("../../migrations/0004_feed_title.sql"),
    },
];
