#[path = "migration/database.rs"]
pub mod database;

use {
    database::TestFile,
    gluesql_core::{
        data::{Key, Schema, Value},
        prelude::{Error, Glue},
        store::{ScanColumns, Store, StoreMut, Transaction},
    },
    gluesql_redb_storage::RedbStorage,
    redb::TableDefinition,
};

#[test]
fn catalog_reads_follow_the_active_transaction() {
    let file = TestFile::empty();
    let mut storage = RedbStorage::new(&file.0).unwrap();
    let item = Schema::from_ddl("CREATE TABLE Item (id INT)").unwrap();
    let pending = Schema::from_ddl("CREATE TABLE Pending (id INT)").unwrap();

    storage.begin(false).unwrap();
    storage.insert_schema(&item).unwrap();
    storage.commit().unwrap();

    assert_eq!(storage.fetch_all_schemas(), Ok(vec![item.clone()]));
    assert_eq!(storage.begin(true), Ok(true));
    storage.rollback().unwrap();

    storage.begin(false).unwrap();
    storage.insert_schema(&pending).unwrap();

    assert_eq!(storage.fetch_schema("Pending"), Ok(Some(pending.clone())));
    assert_eq!(storage.fetch_all_schemas(), Ok(vec![item.clone(), pending]));

    storage.rollback().unwrap();

    assert_eq!(storage.fetch_schema("Pending"), Ok(None));
    assert_eq!(storage.fetch_all_schemas(), Ok(vec![item]));
    assert_eq!(storage.begin(true), Ok(true));
    storage.rollback().unwrap();
}

#[test]
fn scan_decodes_rows_only_as_the_iterator_reaches_them() {
    let file = TestFile::empty();
    let mut glue = Glue::new(RedbStorage::new(&file.0).unwrap());
    glue.execute("CREATE TABLE Items (id INT PRIMARY KEY); INSERT INTO Items VALUES (1), (2)")
        .unwrap();
    drop(glue);

    // Corrupt only the second row so creating the iterator and reading the first can succeed.
    file.write(|txn| {
        let mut items = txn
            .open_table(TableDefinition::<&[u8], Vec<u8>>::new("Items"))
            .unwrap();
        let key = Key::I64(2).to_cmp_be_bytes().unwrap();
        items.insert(key.as_slice(), Vec::new()).unwrap();
    });

    let storage = RedbStorage::new(&file.0).unwrap();
    let mut rows = storage.scan_data("Items", ScanColumns::All).unwrap();

    assert_eq!(rows.next(), Some(Ok((Key::I64(1), vec![Value::I64(1)]))));
    assert_eq!(
        rows.next(),
        Some(Err(Error::StorageMsg(
            "io error: unexpected end of file".into()
        )))
    );
    assert_eq!(rows.next(), None);
}
