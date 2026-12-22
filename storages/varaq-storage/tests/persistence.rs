//! A store on files: what a reopen finds, and who may open it.

use {
    gluesql_core::prelude::{Glue, Payload, Value},
    gluesql_varaq_storage::{
        Checkpointer, Database, Durability, FileOptions, Options, StorageError, VaraqStorage,
    },
    std::path::PathBuf,
};

fn scratch(name: &str) -> PathBuf {
    let dir = PathBuf::from("tmp/persistence").join(name);
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn options() -> Options {
    Options {
        workers: 2,
        pool_pages: 256,
        ..Options::default()
    }
}

fn files(checkpointer: Checkpointer, durability: Durability) -> FileOptions {
    FileOptions {
        log_ring_bytes: 1 << 20,
        durability,
        checkpointer,
    }
}

fn select(glue: &mut Glue<VaraqStorage<'_>>, sql: &str) -> Vec<Vec<Value>> {
    match glue.execute(sql).unwrap().pop() {
        Some(Payload::Select { rows, .. }) => rows,
        other => panic!("{sql}: expected rows, got {other:?}"),
    }
}

#[test]
fn a_reopened_store_has_what_was_committed() {
    let dir = scratch("reopen");
    let files = files(Checkpointer::Background, Durability::Durable);
    {
        let database = Database::open(&dir, options(), files).unwrap();
        let mut glue = database.glue().unwrap();
        glue.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();
        glue.execute("CREATE INDEX item_name ON item (name)")
            .unwrap();
        glue.execute("INSERT INTO item VALUES (1, 'one'), (2, 'two')")
            .unwrap();
        glue.execute("BEGIN; INSERT INTO item VALUES (3, 'three'); ROLLBACK;")
            .unwrap();
    }

    let database = Database::open(&dir, options(), files).unwrap();
    let mut glue = database.glue().unwrap();
    assert_eq!(
        select(&mut glue, "SELECT id FROM item WHERE name = 'two'"),
        vec![vec![Value::I64(2)]]
    );
    assert_eq!(
        select(&mut glue, "SELECT COUNT(*) FROM item"),
        vec![vec![Value::I64(2)]]
    );
}

#[test]
fn writes_far_past_the_log_ring_survive_a_reopen() {
    // About 6 MiB of rows through a 1 MiB log ring: each checkpointer must write pages back so
    // the ring can be reused.
    let body = "x".repeat(1_000);
    for (name, files) in [
        (
            "past-ring-background",
            files(Checkpointer::Background, Durability::Durable),
        ),
        (
            "past-ring-on-commit",
            files(Checkpointer::OnCommit, Durability::Eventual),
        ),
    ] {
        let dir = scratch(name);
        {
            let database = Database::open(&dir, options(), files).unwrap();
            let mut glue = database.glue().unwrap();
            glue.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, body TEXT)")
                .unwrap();
            for batch in 0..600 {
                let rows: Vec<String> = (0..10)
                    .map(|i| format!("({}, '{body}')", batch * 10 + i))
                    .collect();
                glue.execute(format!("INSERT INTO item VALUES {}", rows.join(", ")))
                    .unwrap();
            }
        }

        let database = Database::open(&dir, options(), files).unwrap();
        assert_eq!(
            select(&mut database.glue().unwrap(), "SELECT COUNT(*) FROM item"),
            vec![vec![Value::I64(6_000)]],
            "{name}"
        );
    }
}

#[test]
fn a_row_larger_than_a_page_survives_a_reopen() {
    let dir = scratch("large-row");
    let files = files(Checkpointer::Background, Durability::Durable);
    let body = "x".repeat(100_000);
    {
        let database = Database::open(&dir, options(), files).unwrap();
        let mut glue = database.glue().unwrap();
        glue.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        glue.execute(format!("INSERT INTO item VALUES (1, '{body}')"))
            .unwrap();
    }

    let database = Database::open(&dir, options(), files).unwrap();
    assert_eq!(
        select(
            &mut database.glue().unwrap(),
            "SELECT body FROM item WHERE id = 1"
        ),
        vec![vec![Value::Str(body)]]
    );
}

#[test]
fn a_second_database_on_the_same_directory_is_refused() {
    let dir = scratch("second-open");
    let files = files(Checkpointer::Background, Durability::Durable);
    let first = Database::open(&dir, options(), files).unwrap();
    assert!(matches!(
        Database::open(&dir, options(), files),
        Err(StorageError::Locked(locked)) if locked == dir
    ));

    drop(first);
    assert!(Database::open(&dir, options(), files).is_ok());
}
