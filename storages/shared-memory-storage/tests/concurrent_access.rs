use {
    gluesql_core::{
        error::AlterTableError,
        prelude::{DataType, Error, Glue, Payload, Value},
        store::{Store, StoreMut},
    },
    gluesql_shared_memory_storage::SharedMemoryStorage,
    std::thread,
};

#[test]
fn concurrent_access() {
    let storage = SharedMemoryStorage::new();

    let mut glue = Glue::new(storage.clone());
    glue.execute("CREATE TABLE Thread (id INTEGER);").unwrap();

    let thread_1 = thread::spawn({
        let storage = storage.clone();
        move || {
            let mut glue = Glue::new(storage);
            glue.execute("INSERT INTO Thread VALUES(1)").unwrap();
        }
    });

    let thread_2 = thread::spawn({
        let storage = storage.clone();
        move || {
            let mut glue = Glue::new(storage);
            glue.execute("INSERT INTO Thread VALUES(2)").unwrap();
        }
    });

    thread_1.join().unwrap();
    thread_2.join().unwrap();

    let actual = glue.execute("SELECT * FROM Thread ORDER BY id").unwrap();
    let expected = vec![Payload::Select {
        labels: vec!["id".to_owned()],
        rows: vec![vec![Value::I64(1)], vec![Value::I64(2)]],
    }];
    assert_eq!(actual, expected);
}

#[test]
fn poisoned_lock_returns_storage_error() {
    let mut storage = SharedMemoryStorage::new();
    let database = storage.database.clone();

    let handle = thread::spawn(move || {
        let _guard = database.write().unwrap();
        panic!("poison shared memory lock");
    });

    assert!(handle.join().is_err());

    let expected = Err(Error::StorageMsg(
        "[Shared MemoryStorage] lock poisoned".to_owned(),
    ));
    assert_eq!(storage.fetch_all_schemas(), expected);

    let expected = Err(Error::StorageMsg(
        "[Shared MemoryStorage] lock poisoned".to_owned(),
    ));
    assert_eq!(storage.delete_schema("Foo"), expected);
}

#[test]
fn add_foreign_key_and_concurrent_insert_cannot_leave_orphan() {
    for _ in 0..50 {
        let storage = SharedMemoryStorage::new();
        let mut glue = Glue::new(storage.clone());
        glue.execute("CREATE TABLE Parent (id INT PRIMARY KEY)")
            .unwrap();
        glue.execute("CREATE TABLE Child (parent_id INT)").unwrap();

        let alter = thread::spawn({
            let storage = storage.clone();
            move || {
                let mut glue = Glue::new(storage);
                glue.execute(
                    "ALTER TABLE Child ADD CONSTRAINT child_parent_fk \
                     FOREIGN KEY (parent_id) REFERENCES Parent (id)",
                )
                .is_ok()
            }
        });
        let insert = thread::spawn({
            let storage = storage.clone();
            move || {
                let mut glue = Glue::new(storage);
                glue.execute("INSERT INTO Child VALUES (99)").is_ok()
            }
        });

        let alter_ok = alter.join().unwrap();
        let insert_ok = insert.join().unwrap();

        assert!(
            !(alter_ok && insert_ok),
            "the constraint and the orphan row cannot both be installed"
        );
    }
}

#[test]
fn prepared_insert_planned_before_add_foreign_key_is_rejected() {
    let storage = SharedMemoryStorage::new();
    let mut glue = Glue::new(storage);
    glue.execute("CREATE TABLE Parent (id INT PRIMARY KEY)")
        .unwrap();
    glue.execute("CREATE TABLE Child (parent_id INT)").unwrap();

    let prepared = glue.plan("INSERT INTO Child VALUES (99)").unwrap();

    glue.execute(
        "ALTER TABLE Child ADD CONSTRAINT child_parent_fk \
         FOREIGN KEY (parent_id) REFERENCES Parent (id)",
    )
    .unwrap();

    assert!(glue.execute_prepared(&prepared[0]).is_err());

    let actual = glue.execute("SELECT * FROM Child").unwrap();
    let expected = vec![Payload::Select {
        labels: vec!["parent_id".to_owned()],
        rows: vec![],
    }];
    assert_eq!(actual, expected);
}

fn planned_add_foreign_key() -> Glue<SharedMemoryStorage> {
    let storage = SharedMemoryStorage::new();
    let mut glue = Glue::new(storage);
    glue.execute("CREATE TABLE Parent (id INT PRIMARY KEY)")
        .unwrap();
    glue.execute("INSERT INTO Parent VALUES (1)").unwrap();
    glue.execute("CREATE TABLE Child (parent_id INT)").unwrap();
    glue.execute("INSERT INTO Child VALUES (1)").unwrap();

    glue
}

const ADD_FOREIGN_KEY: &str = "ALTER TABLE Child ADD CONSTRAINT child_parent_fk \
                               FOREIGN KEY (parent_id) REFERENCES Parent (id)";

#[test]
fn prepared_add_foreign_key_rejects_renamed_referenced_column() {
    let mut glue = planned_add_foreign_key();
    let prepared = glue.plan(ADD_FOREIGN_KEY).unwrap();

    glue.execute("ALTER TABLE Parent RENAME COLUMN id TO parent_id")
        .unwrap();

    assert_eq!(
        glue.execute_prepared(&prepared[0]),
        Err(Error::AlterTable(
            AlterTableError::ReferencedColumnNotFound("id".to_owned())
        ))
    );
    // The constraint was not installed over the changed schema.
    glue.execute("INSERT INTO Child VALUES (99)").unwrap();
}

#[test]
fn prepared_add_foreign_key_rejects_renamed_referencing_column() {
    let mut glue = planned_add_foreign_key();
    let prepared = glue.plan(ADD_FOREIGN_KEY).unwrap();

    glue.execute("ALTER TABLE Child RENAME COLUMN parent_id TO pid")
        .unwrap();

    assert_eq!(
        glue.execute_prepared(&prepared[0]),
        Err(Error::AlterTable(
            AlterTableError::ReferencingColumnNotFound("parent_id".to_owned())
        ))
    );
}

#[test]
fn prepared_add_foreign_key_rejects_changed_referenced_type() {
    let mut glue = planned_add_foreign_key();
    let prepared = glue.plan(ADD_FOREIGN_KEY).unwrap();

    glue.execute("DROP TABLE Parent").unwrap();
    glue.execute("CREATE TABLE Parent (id TEXT PRIMARY KEY)")
        .unwrap();

    assert_eq!(
        glue.execute_prepared(&prepared[0]),
        Err(Error::AlterTable(
            AlterTableError::ForeignKeyDataTypeMismatch {
                referencing_column: "parent_id".to_owned(),
                referencing_column_type: DataType::Int,
                referenced_column: "id".to_owned(),
                referenced_column_type: DataType::Text,
            }
        ))
    );
    glue.execute("INSERT INTO Child VALUES (99)").unwrap();
}

#[test]
fn prepared_add_foreign_key_rejects_referenced_column_without_primary_key() {
    let mut glue = planned_add_foreign_key();
    let prepared = glue.plan(ADD_FOREIGN_KEY).unwrap();

    glue.execute("DROP TABLE Parent").unwrap();
    glue.execute("CREATE TABLE Parent (id INT)").unwrap();
    glue.execute("INSERT INTO Parent VALUES (1)").unwrap();

    assert_eq!(
        glue.execute_prepared(&prepared[0]),
        Err(Error::AlterTable(AlterTableError::ReferencingNonPKColumn {
            referenced_table: "Parent".to_owned(),
            referenced_column: "id".to_owned(),
        }))
    );
    glue.execute("INSERT INTO Child VALUES (99)").unwrap();
}

#[test]
fn prepared_add_foreign_key_rejects_dropped_referenced_table() {
    let mut glue = planned_add_foreign_key();
    let prepared = glue.plan(ADD_FOREIGN_KEY).unwrap();

    glue.execute("DROP TABLE Parent").unwrap();

    assert_eq!(
        glue.execute_prepared(&prepared[0]),
        Err(Error::AlterTable(AlterTableError::ReferencedTableNotFound(
            "Parent".to_owned()
        )))
    );
}
