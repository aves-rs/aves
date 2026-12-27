use aves::utils::database::Migration;

pub(super) const MIGRATIONS: &[Migration] = &[Migration {
    version: 4,
    name: "reading",
    sql: include_str!("../../migrations/0004_reading.sql"),
}];
