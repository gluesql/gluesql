//! Callers of the storage traits, including calls `GlueSQL`'s executor does not make, and the
//! errors they get.

use {
    gluesql_core::{
        data::{Key, Schema, Value},
        error::Error,
        prelude::{Glue, Payload},
        store::{ScanColumns, Store, StoreMut, Transaction},
    },
    gluesql_varaq_storage::{Database, Options, StorageError},
};

fn database() -> Database {
    Database::in_memory(Options {
        workers: 1,
        pool_pages: 64,
        ..Options::default()
    })
    .unwrap()
}

fn storage_error(error: &StorageError) -> Error {
    Error::StorageMsg(error.to_string())
}

#[test]
fn a_write_outside_a_transaction_is_refused() {
    let database = database();
    let mut storage = database.connect().unwrap();
    let schema = Schema {
        table_name: "item".to_owned(),
        column_defs: None,
        indexes: Vec::new(),
        engine: None,
        foreign_keys: Vec::new(),
        comment: None,
    };
    assert_eq!(
        storage.insert_schema(&schema),
        Err(storage_error(&StorageError::TransactionNotFound))
    );
}

#[test]
fn writing_rows_of_a_missing_table_is_refused() {
    let database = database();
    let mut storage = database.connect().unwrap();
    storage.begin(false).unwrap();
    let missing = || storage_error(&StorageError::TableNotFound("missing".to_owned()));
    assert_eq!(
        storage.append_data("missing", vec![vec![Value::I64(1)]]),
        Err(missing())
    );
    assert_eq!(
        storage.insert_data("missing", vec![(Key::I64(1), vec![Value::I64(1)])]),
        Err(missing())
    );
    assert_eq!(
        storage.delete_data("missing", vec![Key::I64(1)]),
        Err(missing())
    );
}

#[test]
fn a_nested_begin_is_refused() {
    let database = database();
    let mut glue = Glue::new(database.connect().unwrap());
    glue.execute("BEGIN").unwrap();
    assert_eq!(
        glue.execute("BEGIN"),
        Err(storage_error(&StorageError::NestedTransactionNotSupported))
    );
    glue.execute("COMMIT").unwrap();
}

#[test]
fn renaming_a_table_onto_another_is_refused() {
    let database = database();
    let mut glue = Glue::new(database.connect().unwrap());
    glue.execute(
        "CREATE TABLE a (id INTEGER PRIMARY KEY); CREATE TABLE b (id INTEGER PRIMARY KEY);",
    )
    .unwrap();
    glue.execute("INSERT INTO a VALUES (1); INSERT INTO b VALUES (2);")
        .unwrap();

    assert_eq!(
        glue.execute("ALTER TABLE a RENAME TO b"),
        Err(storage_error(&StorageError::RenameTargetTableExists(
            "b".to_owned()
        )))
    );
    assert_eq!(
        glue.execute("SELECT id FROM b").unwrap(),
        vec![Payload::Select {
            labels: vec!["id".to_owned()],
            rows: vec![vec![Value::I64(2)]],
        }]
    );
}

#[test]
fn a_scan_outside_a_transaction_leaves_the_connection_free() {
    let database = database();
    let mut glue = Glue::new(database.connect().unwrap());
    glue.execute("CREATE TABLE item (id INTEGER PRIMARY KEY); INSERT INTO item VALUES (1), (2);")
        .unwrap();

    // Each read outside a transaction uses the connection's one worker.
    let storage = &glue.storage;
    let mut rows = storage.scan_data("item", ScanColumns::All).unwrap();
    assert_eq!(rows.next().unwrap().unwrap().0, Key::I64(1));
    assert!(storage.fetch_schema("item").unwrap().is_some());
    assert_eq!(
        storage.scan_data("item", ScanColumns::All).unwrap().count(),
        2
    );
    assert_eq!(rows.next().unwrap().unwrap().0, Key::I64(2));
}
