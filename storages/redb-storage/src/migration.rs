mod error;

pub(super) use error::MigrationError;

use {
    crate::{
        core::{SCHEMA_TABLE, STORAGE_META_TABLE_NAME},
        error::StorageError,
    },
    gluesql_core::error::Result,
    redb::{
        ConcurrencyMode, Database, DatabaseError, ReadOnlyDatabase, ReadableDatabase,
        ReadableTable, ReadableTableMetadata, TableDefinition, TableError, backends::FileBackend,
    },
    std::{
        fs::File,
        io::{self, Seek},
        path::Path,
    },
    tempfile::NamedTempFile,
};

/// V6 marks the explicit switch to redb 5. Schema, row and index bytes are
/// unchanged from v5. Both versions use redb file format v3.
pub const REDB_STORAGE_FORMAT_VERSION: u32 = 6;

const META: TableDefinition<&str, u32> = TableDefinition::new(STORAGE_META_TABLE_NAME);
const VERSION_KEY: &str = "storage_format_version";

type StorageResult<T> = std::result::Result<T, StorageError>;

#[derive(PartialEq, Eq)]
enum StorageFormat {
    V5,
    Current,
}

pub(super) fn open_database(path: &Path) -> StorageResult<Database> {
    if !path.try_exists()? {
        let file = File::create_new(path)?;
        let db = Database::builder().create_with_backend(FileBackend::new(file))?;
        write_current_version(&db)?;

        return Ok(db);
    }

    // Even a writable open without SQL writes can prevent redb 2 from reopening
    // a v5 file. Check the same file handle before handing it to the writer.
    let file = File::options().read(true).write(true).open(path)?;

    if let Some(db) = open_read_only(&file)? {
        ensure_current_version(&db)?;
        db.close()?;
    } else {
        // Recover a disposable copy to inspect the version without changing the original.
        let copy = temporary_copy(&file, path)?;
        let recovered = Database::open(copy.path())?;
        ensure_current_version(&recovered)?;
    }

    Ok(Database::builder().create_with_backend(FileBackend::new(file))?)
}

pub(super) fn ensure_current_version(db: &impl ReadableDatabase) -> StorageResult<()> {
    match read_format(db)? {
        StorageFormat::V5 => Err(MigrationError::MigrationRequired.into()),
        StorageFormat::Current => Ok(()),
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MigrationReport {
    pub migrated_tables: usize,
    pub unchanged_tables: usize,
    pub rewritten_rows: usize,
}

/// Upgrade a closed v5 database in place. Stop all processes using the file
/// and verify a backup first. Only a successful upgrade replaces the file.
pub fn migrate_to_latest<P: AsRef<Path>>(path: P) -> Result<MigrationReport> {
    migrate(path.as_ref()).map_err(Into::into)
}

fn migrate(path: &Path) -> StorageResult<MigrationReport> {
    // Replace the database itself, preserving any symlink used to reach it.
    let path = path.canonicalize()?;
    let file = File::options().read(true).write(true).open(&path)?;

    if let Some(db) = open_read_only(&file)?
        && read_format(&db)? == StorageFormat::Current
    {
        return migration_report(&db);
    }

    // Keep older writers out from the start of the copy through the rename.
    file.try_lock().map_err(io::Error::from)?;
    let copy = temporary_copy(&file, &path)?;

    let mut builder = Database::builder();
    builder.set_check_integrity_on_open(true);
    let db = builder.open(copy.path())?;

    let format = read_format(&db)?;
    let report = migration_report(&db)?;

    // Recovery may have revealed a current database. Leave the original alone.
    if format == StorageFormat::Current {
        return Ok(report);
    }

    write_current_version(&db)?;
    db.close()?;

    let checked = builder.open_read_only(copy.path())?;
    ensure_current_version(&checked)?;
    checked.close()?;

    copy_permissions(&file, copy.as_file())?;
    copy.as_file().sync_all()?;
    copy.persist(path).map_err(|err| err.error)?;

    Ok(report)
}

fn copy_permissions(source: &File, target: &File) -> io::Result<()> {
    let original = source.metadata()?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, fchown};

        let current = target.metadata()?;
        let uid = (current.uid() != original.uid()).then_some(original.uid());
        let gid = (current.gid() != original.gid()).then_some(original.gid());

        // Changing ownership can clear the setuid and setgid bits.
        if uid.is_some() || gid.is_some() {
            fchown(target, uid, gid)?;
        }
    }

    target.set_permissions(original.permissions())
}

fn migration_report(db: &impl ReadableDatabase) -> StorageResult<MigrationReport> {
    let unchanged_tables = match db.begin_read()?.open_table(SCHEMA_TABLE) {
        Ok(table) => table.len()? as usize,
        Err(TableError::TableDoesNotExist(_)) => 0,
        Err(error) => return Err(error.into()),
    };

    Ok(MigrationReport {
        unchanged_tables,
        ..MigrationReport::default()
    })
}

fn open_read_only(file: &File) -> StorageResult<Option<ReadOnlyDatabase>> {
    // SingleWriter skips redb 2 allocator metadata, avoiding a copy of clean v5 files.
    let backend = FileBackend::new(file.try_clone()?);
    let mut builder = Database::builder();
    builder.set_concurrency_mode(ConcurrencyMode::SingleWriter);

    let result = match builder.open_read_only_with_backend(backend) {
        // Retry with whole-file locking on platforms without byte-range locks.
        Err(DatabaseError::Storage(redb::StorageError::Unsupported)) => {
            let backend = FileBackend::new(file.try_clone()?);
            Database::builder().open_read_only_with_backend(backend)
        }
        result => result,
    };

    match result {
        Ok(db) => Ok(Some(db)),
        Err(DatabaseError::RepairAborted) => Ok(None),
        Err(err) => Err(err.into()),
    }
}

fn temporary_copy(mut source: &File, path: &Path) -> StorageResult<NamedTempFile> {
    let directory = path.parent().unwrap_or(Path::new("."));
    let mut copy = NamedTempFile::new_in(directory)?;

    source.rewind()?;
    io::copy(&mut source, &mut copy)?;

    Ok(copy)
}

fn read_format(db: &impl ReadableDatabase) -> StorageResult<StorageFormat> {
    let txn = db.begin_read()?;
    let table = match txn.open_table(META) {
        Ok(table) => table,
        Err(TableError::TableDoesNotExist(_)) => return Err(MigrationError::LegacyFormat(1).into()),
        Err(err) => return Err(err.into()),
    };

    let version = table
        .get(VERSION_KEY)?
        .ok_or(MigrationError::MissingFormatVersionMetadata)?
        .value();

    match version {
        REDB_STORAGE_FORMAT_VERSION => Ok(StorageFormat::Current),
        5 => Ok(StorageFormat::V5),
        2..=4 => Err(MigrationError::LegacyFormat(version).into()),
        0 | 1 => Err(MigrationError::UnsupportedFormatVersion(version).into()),
        _ => Err(MigrationError::UnsupportedNewerFormatVersion(version).into()),
    }
}

fn write_current_version(db: &Database) -> StorageResult<()> {
    let txn = db.begin_write()?;
    txn.open_table(META)?
        .insert(VERSION_KEY, REDB_STORAGE_FORMAT_VERSION)?;
    txn.commit()?;

    Ok(())
}
