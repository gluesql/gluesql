use {
    gluesql_core::{
        error::Error,
        store::{AlterTableError, IndexError},
    },
    std::path::PathBuf,
    thiserror::Error as ThisError,
    varaq::io::devices::Refusal,
};

#[derive(ThisError, Debug)]
pub enum StorageError {
    #[error("nested transaction is not supported")]
    NestedTransactionNotSupported,

    #[error("transaction not found")]
    TransactionNotFound,

    /// Another connection held the writer lock for the whole busy timeout.
    #[error("database is locked: another connection is writing")]
    Busy,

    /// This transaction read a snapshot that another connection has since written past, so its
    /// writes could rest on stale reads. Roll back and run it again.
    #[error("database changed since this transaction began: roll back and retry")]
    BusySnapshot,

    /// Under snapshot isolation, two transactions wrote the same key and this one was second.
    /// Roll back and run it again.
    #[error("write conflict: another transaction wrote the same key first: roll back and retry")]
    WriteConflict,

    #[error("all {0} connections are in use")]
    NoFreeConnection(usize),

    #[error("the store in {0} is open in another database")]
    Locked(PathBuf),

    #[error("a store needs at least one worker")]
    NoWorkers,

    #[error("a buffer pool of {requested} pages is below the minimum of {minimum}")]
    PoolTooSmall { requested: usize, minimum: usize },

    #[error(
        "the store was created with {stored} workers, not {requested}: \
         a store keeps the worker count it was created with"
    )]
    WorkersMismatch { stored: usize, requested: usize },

    #[error(
        "the store was created with a log ring of {stored} bytes per worker, not {requested}: \
         a store keeps the log ring it was created with"
    )]
    LogRingMismatch { stored: u64, requested: u64 },

    #[error("the store is in format version {stored}; this version reads format {supported}")]
    UnsupportedFormatVersion { stored: u32, supported: u32 },

    #[error("table not found: {0}")]
    TableNotFound(String),

    #[error("cannot rename to {0}: a table with that name exists")]
    RenameTargetTableExists(String),

    #[error("unreachable - a new store already has a checkpointer")]
    UnreachableCheckpointerAttached,

    #[error("conflict - stored format version has {0} bytes, not 4")]
    ConflictFormatVersionLength(usize),

    #[error("conflict - stored table entry has {0} bytes, fewer than its 4-byte id")]
    ConflictTableEntryTooShort(usize),

    #[error("conflict - stored next table id has {0} bytes, not 4")]
    ConflictNextTableIdLength(usize),

    #[error("conflict - an index entry names a row that does not exist")]
    ConflictDanglingIndexEntry,

    #[error("conflict - row has no column at position {0}")]
    ConflictDroppingColumnIndex(usize),

    #[error("conflict - unsupported stored index expression during column rename")]
    ConflictRenamingIndexExpression,

    #[error(transparent)]
    AlterTable(#[from] AlterTableError),

    #[error(transparent)]
    Index(#[from] IndexError),

    #[error(transparent)]
    Glue(#[from] Error),

    #[error(transparent)]
    Varaq(varaq::Error),

    #[error(transparent)]
    Refusal(Refusal),

    #[error(transparent)]
    Io(#[from] std::io::Error),

    #[error(transparent)]
    Bincode(#[from] bincode::Error),
}

impl From<varaq::Error> for StorageError {
    fn from(e: varaq::Error) -> Self {
        match e {
            varaq::Error::Conflict => Self::WriteConflict,
            e => Self::Varaq(e),
        }
    }
}

impl From<Refusal> for StorageError {
    fn from(refusal: Refusal) -> Self {
        match refusal {
            Refusal::Engine(e) => e.into(),
            refusal => Self::Refusal(refusal),
        }
    }
}

impl From<StorageError> for Error {
    fn from(e: StorageError) -> Error {
        match e {
            StorageError::AlterTable(e) => e.into(),
            StorageError::Index(e) => e.into(),
            StorageError::Glue(e) => e,
            e => Error::StorageMsg(e.to_string()),
        }
    }
}
