use thiserror::Error;

#[derive(Debug, Error)]
pub enum MigrationError {
    #[error(
        "[RedbStorage] format v5 requires an upgrade to v6. Run gluesql --storage redb --path <source> --upgrade"
    )]
    MigrationRequired,

    #[error(
        "[RedbStorage] format v{0} requires the GlueSQL 0.21.0 CLI first. Upgrade a copy to v5 before migrating to v6"
    )]
    LegacyFormat(u32),

    #[error("[RedbStorage] unsupported format version v{0}")]
    UnsupportedFormatVersion(u32),

    #[error("[RedbStorage] unsupported newer format version v{0}")]
    UnsupportedNewerFormatVersion(u32),

    #[error("[RedbStorage] invalid storage format metadata: missing format version key")]
    MissingFormatVersionMetadata,
}
