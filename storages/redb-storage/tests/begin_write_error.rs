use {
    gluesql_core::{error::Error, store::Transaction},
    gluesql_redb_storage::{REDB_STORAGE_FORMAT_VERSION, RedbStorage},
    redb::{BackendError, Database, StorageBackend, TableDefinition, backends::FileBackend},
    std::{
        fs::{OpenOptions, create_dir, remove_file},
        io::ErrorKind,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
    },
};

#[derive(Debug)]
struct FailingBackend {
    inner: FileBackend,
    fail_flag: Arc<AtomicBool>,
}

impl FailingBackend {
    fn new(inner: FileBackend, fail_flag: Arc<AtomicBool>) -> Self {
        Self { inner, fail_flag }
    }
}

impl StorageBackend for FailingBackend {
    fn len(&self) -> Result<u64, BackendError> {
        self.inner.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        self.inner.read(offset, out)
    }

    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        self.inner.set_len(len)
    }

    fn sync_data(&self) -> Result<(), BackendError> {
        if self.fail_flag.load(Ordering::SeqCst) {
            Err(std::io::Error::from(ErrorKind::Other).into())
        } else {
            self.inner.sync_data()
        }
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        self.inner.write(offset, data)
    }
}

#[test]
fn begin_write_and_close_report_a_previous_io_error() {
    const TABLE: TableDefinition<u64, u64> = TableDefinition::new("x");
    const META_TABLE: TableDefinition<&str, u32> = TableDefinition::new("__GLUESQL_META__");

    let _ = create_dir("tmp");
    let path = "tmp/redb_prev_io";
    let _ = remove_file(path);

    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)
        .expect("create file");
    let fail_flag = Arc::new(AtomicBool::new(false));
    let backend = FailingBackend::new(FileBackend::new(file), fail_flag.clone());
    let db = Database::builder()
        .create_with_backend(backend)
        .expect("create database");

    {
        let txn = db.begin_write().expect("begin write for metadata");
        let mut table = txn.open_table(META_TABLE).expect("open metadata table");
        table
            .insert("storage_format_version", &REDB_STORAGE_FORMAT_VERSION)
            .expect("insert storage format version");
        drop(table);
        txn.commit().expect("commit metadata");
    }

    fail_flag.store(true, Ordering::SeqCst);
    let txn = db.begin_write().expect("begin write");
    {
        let mut table = txn.open_table(TABLE).expect("open table");
        table.insert(&0, &0).expect("insert");
    }
    let _ = txn.commit().expect_err("commit should fail");

    let mut storage = RedbStorage::from_database(db).expect("from_database should validate format");
    let message = "Previous I/O error occurred. Please close and re-open the database.";
    assert_eq!(storage.begin(true), Err(Error::StorageMsg(message.into())));
    assert_eq!(storage.close(), Err(Error::StorageMsg(message.into())));
}
