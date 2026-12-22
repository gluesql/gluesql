//! File admission and migration through the public storage API.
#[path = "migration/database.rs"]
pub mod database;

use {
    database::{META, TestFile, VERSION_KEY},
    gluesql_core::error::Error,
    gluesql_redb_storage::{
        MigrationReport, REDB_STORAGE_FORMAT_VERSION, RedbStorage, migrate_to_latest,
    },
    redb::{Database, TableDefinition},
    std::fs,
};

#[test]
fn new_storage_records_v6_and_admits_both_constructors() {
    let file = TestFile::empty();
    drop(RedbStorage::new(&file.0).unwrap());

    assert_eq!(REDB_STORAGE_FORMAT_VERSION, 6);
    assert_eq!(file.version(), 6);

    let mut db = Database::open(&file.0).unwrap();
    assert!(db.check_integrity().unwrap());
    RedbStorage::from_database(db).unwrap();
}

#[test]
fn upgrading_a_current_file_leaves_it_unchanged() {
    let file = TestFile::empty();
    drop(RedbStorage::new(&file.0).unwrap());
    let before = fs::read(&file.0).unwrap();

    assert_eq!(
        migrate_to_latest(&file.0).unwrap(),
        MigrationReport::default()
    );
    assert!(fs::read(&file.0).unwrap() == before);
}

#[test]
fn opening_v5_requires_an_explicit_upgrade_and_leaves_the_file_unchanged() {
    let file = TestFile::fixture("v5/indexed.redb");
    let before = fs::read(&file.0).unwrap();

    assert_eq!(
        RedbStorage::new(&file.0).err(),
        Some(Error::StorageMsg(
            "[RedbStorage] format v5 requires an upgrade to v6. \
             Run gluesql --storage redb --path <source> --upgrade"
                .into()
        ))
    );
    assert!(fs::read(&file.0).unwrap() == before);
}

#[test]
fn empty_v5_database_can_be_upgraded_without_a_schema_table() {
    let file = TestFile::empty();
    file.write(|txn| {
        txn.open_table(META)
            .unwrap()
            .insert(VERSION_KEY, 5)
            .unwrap();
    });

    assert_eq!(
        migrate_to_latest(&file.0).unwrap(),
        MigrationReport::default()
    );
    assert_eq!(file.version(), 6);
}

#[cfg(unix)]
#[test]
fn upgrade_via_symlink_preserves_target_ownership_and_permissions() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

    let file = TestFile::fixture("v5/indexed.redb");
    fs::set_permissions(&file.0, fs::Permissions::from_mode(0o640)).unwrap();
    let original = fs::metadata(&file.0).unwrap();

    let link = TestFile::empty();
    symlink(&file.0, &link.0).unwrap();
    migrate_to_latest(&link.0).unwrap();

    assert_eq!(fs::read_link(&link.0).unwrap(), file.0);
    let replaced = fs::metadata(&file.0).unwrap();
    assert_ne!(original.ino(), replaced.ino());
    assert_eq!(replaced.uid(), original.uid());
    assert_eq!(replaced.gid(), original.gid());
    assert_eq!(replaced.permissions().mode(), original.permissions().mode());
    assert_eq!(file.version(), 6);
}

#[test]
fn schema_error_on_the_copy_keeps_the_original_and_removes_the_temporary_file() {
    let dir = tempfile::tempdir().unwrap();
    let file = TestFile(dir.path().join("data.redb"));
    let invalid_schema = TableDefinition::<&[u8], Vec<u8>>::new("__SCHEMA__");

    file.write(|txn| {
        txn.open_table(META)
            .unwrap()
            .insert(VERSION_KEY, 5)
            .unwrap();
        txn.open_table(invalid_schema).unwrap();
    });

    let before = fs::read(&file.0).unwrap();
    assert_eq!(
        migrate_to_latest(&file.0),
        Err(Error::StorageMsg(
            "__SCHEMA__ has key type &[u8] and value type Vec<u8>, \
             but was opened with key type &str and value type Vec<u8>"
                .into()
        ))
    );
    assert!(fs::read(&file.0).unwrap() == before);
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn missing_input_never_creates_a_database() {
    let file = TestFile::empty();
    assert!(migrate_to_latest(&file.0).is_err());
    assert!(!file.0.exists());
}

#[test]
fn physical_v2_is_rejected_without_modifying_the_file() {
    assert_unchanged_on_rejection(
        &TestFile::fixture("v1/defaults.redb"),
        "[RedbStorage] unsupported redb file format v2. \
         Use the GlueSQL 0.21.0 CLI on a copy of a GlueSQL 0.19 file first",
    );
}

#[test]
fn gluesql_v3_is_rejected_without_modifying_the_file() {
    assert_unchanged_on_rejection(
        &TestFile::fixture("v3/current_ambiguous.redb"),
        "[RedbStorage] format v3 requires the GlueSQL 0.21.0 CLI first. \
         Upgrade a copy to v5 before migrating to v6",
    );
}

#[test]
fn older_and_unknown_metadata_are_rejected_by_both_constructors_and_migration() {
    for (version, message) in [
        (
            None,
            "[RedbStorage] format v1 requires the GlueSQL 0.21.0 CLI first. \
             Upgrade a copy to v5 before migrating to v6",
        ),
        (
            Some(2),
            "[RedbStorage] format v2 requires the GlueSQL 0.21.0 CLI first. \
             Upgrade a copy to v5 before migrating to v6",
        ),
        (
            Some(4),
            "[RedbStorage] format v4 requires the GlueSQL 0.21.0 CLI first. \
             Upgrade a copy to v5 before migrating to v6",
        ),
        (Some(0), "[RedbStorage] unsupported format version v0"),
        (Some(1), "[RedbStorage] unsupported format version v1"),
        (Some(7), "[RedbStorage] unsupported newer format version v7"),
    ] {
        let file = TestFile::empty();
        file.write(|txn| {
            if let Some(version) = version {
                txn.open_table(META)
                    .unwrap()
                    .insert(VERSION_KEY, version)
                    .unwrap();
            }
        });

        assert_unchanged_on_rejection(&file, message);

        let db = Database::open(&file.0).unwrap();
        assert_eq!(
            RedbStorage::from_database(db).err(),
            Some(Error::StorageMsg(message.into()))
        );
    }
}

#[test]
fn missing_version_key_is_rejected_without_changes() {
    let file = TestFile::empty();
    file.write(|txn| {
        txn.open_table(META).unwrap();
    });

    assert_unchanged_on_rejection(
        &file,
        "[RedbStorage] invalid storage format metadata: missing format version key",
    );
}

#[test]
fn wrong_metadata_type_is_rejected_without_changes() {
    let file = TestFile::empty();
    let invalid_meta = TableDefinition::<&str, Vec<u8>>::new("__GLUESQL_META__");
    file.write(|txn| {
        txn.open_table(invalid_meta).unwrap();
    });

    assert_unchanged_on_rejection(
        &file,
        "__GLUESQL_META__ has key type &str and value type Vec<u8>, \
         but was opened with key type &str and value type u32",
    );
}

fn assert_unchanged_on_rejection(file: &TestFile, message: &str) {
    let before = fs::read(&file.0).unwrap();

    assert_eq!(
        RedbStorage::new(&file.0).err(),
        Some(Error::StorageMsg(message.into()))
    );
    assert!(fs::read(&file.0).unwrap() == before);

    assert_eq!(
        migrate_to_latest(&file.0),
        Err(Error::StorageMsg(message.into()))
    );
    assert!(fs::read(&file.0).unwrap() == before);
}
