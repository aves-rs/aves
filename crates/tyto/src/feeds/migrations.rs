use aves::utils::database::Migration;

/// Migration ledger for the Feeds domain.
pub(super) const FEEDS_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    name: "feeds_store",
    sql: include_str!("../../migrations/0002_feeds_store.sql"),
}];
