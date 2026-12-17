use aves::utils::database::{Migration, MigrationRunner};

pub(super) const DEBATE_MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "debate_rooms_participants_ledger",
        sql: include_str!("../../migrations/debate_0001_rooms_participants_ledger.sql"),
    },
    Migration {
        version: 2,
        name: "debate_proposals_votes_queue_mic",
        sql: include_str!("../../migrations/debate_0002_proposals_votes_queue_mic.sql"),
    },
];

pub(super) const DEBATE_MIGRATION_RUNNER: MigrationRunner<'static> =
    MigrationRunner::new("__debate_migrations", DEBATE_MIGRATIONS);
