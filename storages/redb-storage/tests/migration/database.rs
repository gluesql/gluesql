//! File and raw-table operations for migration integration tests.
//! Version policy and expected migration results belong to the calling test.

use {
    redb::{
        Database, ReadOnlyDatabase, ReadableDatabase, ReadableTable, TableDefinition,
        WriteTransaction,
    },
    std::{fs, path::PathBuf},
    uuid::Uuid,
};

pub const META: TableDefinition<&str, u32> = TableDefinition::new("__GLUESQL_META__");
pub const VERSION_KEY: &str = "storage_format_version";

pub struct TestFile(pub PathBuf);

impl TestFile {
    pub fn empty() -> Self {
        Self(std::env::temp_dir().join(format!("gluesql-redb-migration-{}.redb", Uuid::now_v7())))
    }

    pub fn fixture(relative: &str) -> Self {
        let file = Self::empty();

        let source = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(relative);
        fs::copy(source, &file.0).expect("copy historical fixture");

        file
    }

    pub fn write(&self, write: impl FnOnce(&WriteTransaction)) {
        let db = Database::create(&self.0).unwrap();
        let txn = db.begin_write().unwrap();

        write(&txn);
        txn.commit().unwrap();
    }

    pub fn version(&self) -> u32 {
        let db = ReadOnlyDatabase::open(&self.0).unwrap();
        let txn = db.begin_read().unwrap();
        let meta = txn.open_table(META).unwrap();

        meta.get(VERSION_KEY).unwrap().unwrap().value()
    }

    pub fn assert_integrity(&self) {
        let mut db = Database::open(&self.0).unwrap();
        assert!(db.check_integrity().unwrap());
    }
}

impl Drop for TestFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}
