#[path = "migration/database.rs"]
pub mod database;

use {
    database::TestFile,
    gluesql_core::{
        data::{Key, Schema, Value},
        parse_sql::parse_expr,
        prelude::{Error, Glue, Payload},
        store::{AlterTable, Store, StoreMut, Transaction},
        translate::translate_expr,
    },
    gluesql_redb_storage::RedbStorage,
};

#[test]
fn failed_drop_column_keeps_schema_and_previous_rows() {
    let file = TestFile::empty();
    let mut glue = Glue::new(RedbStorage::new(&file.0).unwrap());
    glue.execute("CREATE TABLE Items (n INT)").unwrap();
    let schema = glue.storage.fetch_schema("Items").unwrap();
    glue.storage.begin(false).unwrap();
    glue.storage
        .insert_data(
            "Items",
            vec![(Key::I64(1), vec![Value::I64(10)]), (Key::I64(2), vec![])],
        )
        .unwrap();

    assert_eq!(
        glue.storage.drop_column("Items", "n", false),
        Err(Error::StorageMsg(
            "conflict - row has no column at position 0".into()
        ))
    );
    assert_eq!(glue.storage.fetch_schema("Items").unwrap(), schema);
    assert_eq!(
        glue.storage.fetch_data("Items", &Key::I64(1)).unwrap(),
        Some(vec![Value::I64(10)])
    );
    assert_eq!(
        glue.storage.fetch_data("Items", &Key::I64(2)).unwrap(),
        Some(vec![])
    );
    glue.storage.rollback().unwrap();
}

#[test]
fn failed_rename_column_keeps_the_stored_index_definition() {
    let file = TestFile::empty();
    let mut glue = Glue::new(RedbStorage::new(&file.0).unwrap());
    glue.execute("CREATE TABLE Items (n INT); CREATE INDEX by_n ON Items (n)")
        .unwrap();
    let mut schema = glue.storage.fetch_schema("Items").unwrap().unwrap();
    // Store an unsupported expression after creating a valid index.
    schema.indexes[0].expr = translate_expr(&parse_expr("n + ABS(n)").unwrap(), &[]).unwrap();
    glue.storage.begin(false).unwrap();
    glue.storage.insert_schema(&schema).unwrap();

    assert_eq!(
        glue.storage.rename_column("Items", "n", "renamed"),
        Err(Error::StorageMsg(
            "conflict - unsupported stored index expression during column rename".into()
        ))
    );
    assert_eq!(glue.storage.fetch_schema("Items").unwrap(), Some(schema));
    glue.storage.rollback().unwrap();
}

#[test]
fn cascade_metadata_and_child_rows_survive_reopening() {
    let file = TestFile::empty();
    let mut glue = Glue::new(RedbStorage::new(&file.0).unwrap());

    glue.execute(
        "
        CREATE TABLE P1 (id INT PRIMARY KEY);
        CREATE TABLE P2 (id INT PRIMARY KEY);
        CREATE TABLE Child (
            a INT,
            b INT,
            FOREIGN KEY (a) REFERENCES P1(id),
            FOREIGN KEY (b) REFERENCES P2(id)
        );
        INSERT INTO P1 VALUES (1);
        INSERT INTO P2 VALUES (2);
        INSERT INTO Child VALUES (1, 2);
    ",
    )
    .unwrap();

    assert_eq!(
        glue.execute("DROP TABLE P1, P2 CASCADE"),
        Ok(vec![Payload::DropTable(2)])
    );

    drop(glue);
    let mut glue = Glue::new(RedbStorage::new(&file.0).unwrap());

    assert_eq!(
        glue.storage.fetch_all_schemas(),
        Ok(vec![
            Schema::from_ddl("CREATE TABLE Child (a INT, b INT)").unwrap()
        ])
    );
    assert_eq!(
        glue.execute("SELECT * FROM Child"),
        Ok(vec![Payload::Select {
            labels: vec!["a".to_owned(), "b".to_owned()],
            rows: vec![vec![Value::I64(1), Value::I64(2)]],
        }])
    );
}

#[test]
fn replacing_a_table_in_one_transaction_preserves_page_checksums() {
    let file = TestFile::empty();
    let mut glue = Glue::new(RedbStorage::new(&file.0).unwrap());

    // Span multiple leaf pages. A normal read alone can miss unfinalized
    // checksums after renaming a freshly written table (redb #1126).
    glue.execute(
        "CREATE TABLE Items (id INT PRIMARY KEY);
         INSERT INTO Items SELECT N FROM SERIES(256);
         BEGIN;
         CREATE TABLE Replacement (id INT PRIMARY KEY);
         INSERT INTO Replacement SELECT id FROM Items;
         DROP TABLE Items;
         ALTER TABLE Replacement RENAME TO Items;
         COMMIT;",
    )
    .unwrap();
    drop(glue);

    let mut reopened = Glue::new(RedbStorage::new(&file.0).unwrap());
    assert_eq!(
        reopened
            .execute("SELECT id FROM Items ORDER BY id")
            .unwrap(),
        vec![Payload::Select {
            labels: vec!["id".into()],
            rows: (1..=256).map(|id| vec![Value::I64(id)]).collect(),
        }]
    );
    drop(reopened);

    file.assert_integrity();
}

#[test]
fn dropping_a_freshly_written_table_releases_its_pages() {
    let file = TestFile::empty();
    let mut glue = Glue::new(RedbStorage::new(&file.0).unwrap());

    glue.execute(
        "BEGIN;
         CREATE TABLE Scratch (id INT PRIMARY KEY);
         INSERT INTO Scratch SELECT N FROM SERIES(256);
         DROP TABLE Scratch;
         COMMIT;",
    )
    .unwrap();
    drop(glue);

    let storage = RedbStorage::new(&file.0).unwrap();
    assert_eq!(storage.fetch_schema("Scratch").unwrap(), None);
    drop(storage);

    file.assert_integrity();
}
