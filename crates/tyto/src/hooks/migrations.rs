use aves::utils::database::Migration;

pub(super) const HOOKS_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    name: "hooks_store",
    sql: include_str!("../../migrations/0005_hooks_store.sql"),
}];
