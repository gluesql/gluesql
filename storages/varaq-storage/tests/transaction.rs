//! How concurrent transactions behave under each isolation mode.

use {
    gluesql_core::{
        error::Error,
        prelude::{Glue, Payload, Value},
    },
    gluesql_varaq_storage::{Database, Isolation, Options, StorageError, VaraqStorage},
    std::{thread, time::Duration},
};

const SERIALIZABLE: Isolation = Isolation::Serializable {
    busy_timeout: Duration::from_millis(100),
};

fn database(isolation: Isolation) -> Database {
    Database::in_memory(Options {
        workers: 4,
        pool_pages: 512,
        isolation,
    })
    .unwrap()
}

fn select(glue: &mut Glue<VaraqStorage<'_>>, sql: &str) -> Vec<Vec<Value>> {
    match glue.execute(sql).unwrap().pop() {
        Some(Payload::Select { rows, .. }) => rows,
        other => panic!("{sql}: expected rows, got {other:?}"),
    }
}

fn storage_error(error: &StorageError) -> Error {
    Error::StorageMsg(error.to_string())
}

#[test]
fn readers_keep_their_snapshot_while_a_writer_holds_the_lock() {
    let database = database(SERIALIZABLE);
    let (mut writer, mut reader) = (database.glue().unwrap(), database.glue().unwrap());
    writer
        .execute("CREATE TABLE item (id INTEGER PRIMARY KEY)")
        .unwrap();
    writer.execute("INSERT INTO item VALUES (1)").unwrap();

    writer
        .execute("BEGIN; INSERT INTO item VALUES (2);")
        .unwrap();
    // The reader does not wait for the open write transaction, and does not see it.
    assert_eq!(
        select(&mut reader, "SELECT id FROM item"),
        vec![vec![Value::I64(1)]]
    );
    writer.execute("COMMIT").unwrap();
    assert_eq!(
        select(&mut reader, "SELECT id FROM item"),
        vec![vec![Value::I64(1)], vec![Value::I64(2)]]
    );
}

#[test]
fn a_serializable_writer_waits_for_the_busy_timeout() {
    let database = database(SERIALIZABLE);
    let (mut a, mut b) = (database.glue().unwrap(), database.glue().unwrap());
    a.execute("CREATE TABLE item (id INTEGER PRIMARY KEY)")
        .unwrap();

    a.execute("BEGIN; INSERT INTO item VALUES (1);").unwrap();
    assert_eq!(
        b.execute("INSERT INTO item VALUES (2)"),
        Err(storage_error(&StorageError::Busy))
    );
    a.execute("COMMIT").unwrap();
    b.execute("INSERT INTO item VALUES (2)").unwrap();
}

#[test]
fn a_serializable_write_on_a_stale_snapshot_is_refused() {
    let database = database(SERIALIZABLE);
    let (mut a, mut b) = (database.glue().unwrap(), database.glue().unwrap());
    a.execute("CREATE TABLE account (id INTEGER PRIMARY KEY, balance INTEGER)")
        .unwrap();
    a.execute("INSERT INTO account VALUES (1, 100), (2, 100)")
        .unwrap();

    // a reads, b commits a write, then a writes on what it read.
    a.execute("BEGIN").unwrap();
    select(&mut a, "SELECT SUM(balance) FROM account");
    b.execute("UPDATE account SET balance = 0 WHERE id = 1")
        .unwrap();
    assert_eq!(
        a.execute("UPDATE account SET balance = 50 WHERE id = 2"),
        Err(storage_error(&StorageError::BusySnapshot))
    );
    a.execute("ROLLBACK").unwrap();

    // Run again, the transaction reads b's write, and its own write is accepted.
    a.execute("BEGIN; UPDATE account SET balance = 50 WHERE id = 2; COMMIT;")
        .unwrap();
    assert_eq!(
        select(&mut b, "SELECT SUM(balance) FROM account"),
        vec![vec![Value::I64(50)]]
    );
}

#[test]
fn serializable_keeps_a_unique_column_unique() {
    let database = database(SERIALIZABLE);
    let (mut a, mut b) = (database.glue().unwrap(), database.glue().unwrap());
    a.execute("CREATE TABLE person (name TEXT, email TEXT UNIQUE)")
        .unwrap();

    a.execute("BEGIN").unwrap();
    b.execute("BEGIN").unwrap();
    a.execute("INSERT INTO person VALUES ('a', 'x@example.com')")
        .unwrap();
    // b's check reads a snapshot without a's row; b's write then waits for a and gives up.
    assert_eq!(
        b.execute("INSERT INTO person VALUES ('b', 'x@example.com')"),
        Err(storage_error(&StorageError::Busy))
    );
    a.execute("COMMIT").unwrap();
    b.execute("ROLLBACK").unwrap();
    assert!(
        b.execute("INSERT INTO person VALUES ('b', 'x@example.com')")
            .is_err()
    );
    assert_eq!(
        select(&mut a, "SELECT name FROM person"),
        vec![vec![Value::Str("a".to_owned())]]
    );
}

#[test]
fn begin_immediate_takes_the_lock_before_its_snapshot() {
    let database = database(SERIALIZABLE);
    let (mut a, mut b) = (database.glue().unwrap(), database.glue().unwrap());
    a.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, n INTEGER)")
        .unwrap();
    a.execute("INSERT INTO item VALUES (1, 0)").unwrap();

    a.storage.begin_immediate().unwrap();
    assert!(matches!(
        a.storage.begin_immediate(),
        Err(StorageError::NestedTransactionNotSupported)
    ));
    assert!(matches!(
        b.storage.begin_immediate(),
        Err(StorageError::Busy)
    ));
    a.execute("UPDATE item SET n = 1 WHERE id = 1; COMMIT;")
        .unwrap();

    // b's snapshot follows the lock, so it reads a's write and its own write is accepted.
    b.storage.begin_immediate().unwrap();
    assert_eq!(
        select(&mut b, "SELECT n FROM item"),
        vec![vec![Value::I64(1)]]
    );
    b.execute("UPDATE item SET n = 2 WHERE id = 1; COMMIT;")
        .unwrap();
    assert_eq!(
        select(&mut a, "SELECT n FROM item"),
        vec![vec![Value::I64(2)]]
    );
}

#[test]
fn a_transaction_that_wrote_nothing_leaves_other_snapshots_current() {
    let database = database(SERIALIZABLE);
    let (mut a, mut b) = (database.glue().unwrap(), database.glue().unwrap());
    a.execute("CREATE TABLE item (id INTEGER PRIMARY KEY)")
        .unwrap();

    a.execute("BEGIN").unwrap();
    select(&mut a, "SELECT id FROM item");
    b.storage.begin_immediate().unwrap();
    b.execute("COMMIT").unwrap();
    a.execute("INSERT INTO item VALUES (1); COMMIT;").unwrap();
}

#[test]
fn a_busy_timeout_too_long_for_the_clock_waits_without_a_deadline() {
    let database = database(Isolation::Serializable {
        busy_timeout: Duration::MAX,
    });
    let (mut a, mut b) = (database.glue().unwrap(), database.glue().unwrap());
    a.execute("CREATE TABLE item (id INTEGER PRIMARY KEY)")
        .unwrap();

    // b waits for the lock with no deadline, and takes it when a commits.
    a.storage.begin_immediate().unwrap();
    thread::scope(|scope| {
        let waiter = scope.spawn(move || {
            b.storage.begin_immediate()?;
            b.execute("INSERT INTO item VALUES (2); COMMIT;")
                .map_err(StorageError::Glue)?;
            Ok::<_, StorageError>(())
        });
        thread::sleep(Duration::from_millis(50));
        a.execute("INSERT INTO item VALUES (1); COMMIT;").unwrap();
        assert!(waiter.join().unwrap().is_ok());
    });
    assert_eq!(
        select(&mut a, "SELECT id FROM item"),
        vec![vec![Value::I64(1)], vec![Value::I64(2)]]
    );
}

#[test]
fn snapshot_isolation_refuses_the_second_writer_of_a_key() {
    let database = database(Isolation::Snapshot);
    let (mut a, mut b) = (database.glue().unwrap(), database.glue().unwrap());
    a.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, n INTEGER)")
        .unwrap();
    a.execute("INSERT INTO item VALUES (1, 0)").unwrap();

    a.execute("BEGIN; UPDATE item SET n = 1 WHERE id = 1;")
        .unwrap();
    b.execute("BEGIN").unwrap();
    assert_eq!(
        b.execute("UPDATE item SET n = 2 WHERE id = 1"),
        Err(storage_error(&StorageError::WriteConflict))
    );
    b.execute("ROLLBACK").unwrap();
    a.execute("COMMIT").unwrap();
    assert_eq!(
        select(&mut b, "SELECT n FROM item"),
        vec![vec![Value::I64(1)]]
    );
}

#[test]
fn snapshot_isolation_allows_write_skew_on_a_unique_column() {
    // The hazard Isolation::Snapshot documents: two snapshots can each miss the other's row.
    let database = database(Isolation::Snapshot);
    let (mut a, mut b) = (database.glue().unwrap(), database.glue().unwrap());
    a.execute("CREATE TABLE person (name TEXT, email TEXT UNIQUE)")
        .unwrap();

    a.execute("BEGIN").unwrap();
    b.execute("BEGIN").unwrap();
    a.execute("INSERT INTO person VALUES ('a', 'x@example.com')")
        .unwrap();
    b.execute("INSERT INTO person VALUES ('b', 'x@example.com')")
        .unwrap();
    a.execute("COMMIT").unwrap();
    b.execute("COMMIT").unwrap();
    assert_eq!(
        select(&mut a, "SELECT COUNT(*) FROM person"),
        vec![vec![Value::I64(2)]]
    );
}

#[test]
fn under_snapshot_isolation_a_writer_older_than_a_new_index_cannot_commit() {
    let database = database(Isolation::Snapshot);
    let (mut a, mut b) = (database.glue().unwrap(), database.glue().unwrap());
    a.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, n INTEGER)")
        .unwrap();
    a.execute("INSERT INTO item VALUES (1, 10)").unwrap();

    // b's snapshot predates the index, so the index could never hold b's row.
    b.execute("BEGIN").unwrap();
    select(&mut b, "SELECT id FROM item");
    a.execute("CREATE INDEX item_n ON item (n)").unwrap();
    assert_eq!(
        b.execute("INSERT INTO item VALUES (2, 20)"),
        Err(storage_error(&StorageError::WriteConflict))
    );
    b.execute("ROLLBACK").unwrap();

    b.execute("INSERT INTO item VALUES (2, 20)").unwrap();
    assert_eq!(
        select(&mut a, "SELECT id FROM item WHERE n = 20"),
        vec![vec![Value::I64(2)]]
    );
}

#[test]
fn under_snapshot_isolation_a_schema_change_conflicts_with_an_open_writer() {
    let database = database(Isolation::Snapshot);
    let (mut a, mut b) = (database.glue().unwrap(), database.glue().unwrap());
    a.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, n INTEGER)")
        .unwrap();

    b.execute("BEGIN; INSERT INTO item VALUES (1, 10);")
        .unwrap();
    assert_eq!(
        a.execute("CREATE INDEX item_n ON item (n)"),
        Err(storage_error(&StorageError::WriteConflict))
    );
    b.execute("COMMIT").unwrap();

    a.execute("CREATE INDEX item_n ON item (n)").unwrap();
    assert_eq!(
        select(&mut a, "SELECT id FROM item WHERE n = 10"),
        vec![vec![Value::I64(1)]]
    );
}

#[test]
fn under_snapshot_isolation_a_writer_older_than_a_dropped_column_cannot_commit() {
    let database = database(Isolation::Snapshot);
    let (mut a, mut b) = (database.glue().unwrap(), database.glue().unwrap());
    a.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, gone TEXT, kept TEXT)")
        .unwrap();

    // b would write a row laid out for three columns into a table that has two.
    b.execute("BEGIN").unwrap();
    select(&mut b, "SELECT id FROM item");
    a.execute("ALTER TABLE item DROP COLUMN gone").unwrap();
    assert_eq!(
        b.execute("INSERT INTO item VALUES (1, 'gone', 'kept')"),
        Err(storage_error(&StorageError::WriteConflict))
    );
    b.execute("ROLLBACK").unwrap();
    assert_eq!(
        select(&mut a, "SELECT * FROM item"),
        Vec::<Vec<Value>>::new()
    );
}

#[test]
fn begin_immediate_under_snapshot_isolation_is_a_plain_begin() {
    let database = database(Isolation::Snapshot);
    let (mut a, mut b) = (database.glue().unwrap(), database.glue().unwrap());
    a.execute("CREATE TABLE item (id INTEGER PRIMARY KEY)")
        .unwrap();

    a.storage.begin_immediate().unwrap();
    b.storage.begin_immediate().unwrap();
    a.execute("INSERT INTO item VALUES (1); COMMIT;").unwrap();
    b.execute("INSERT INTO item VALUES (2); COMMIT;").unwrap();
    assert_eq!(
        select(&mut a, "SELECT COUNT(*) FROM item"),
        vec![vec![Value::I64(2)]]
    );
}

#[test]
fn connections_are_limited_to_the_store_workers() {
    let database = Database::in_memory(Options {
        workers: 2,
        pool_pages: 64,
        ..Options::default()
    })
    .unwrap();
    let first = database.connect().unwrap();
    let _second = database.connect().unwrap();
    assert!(matches!(
        database.connect(),
        Err(StorageError::NoFreeConnection(2))
    ));
    drop(first);
    assert!(database.connect().is_ok());
}

#[test]
fn threads_share_a_database() {
    let database = database(SERIALIZABLE);
    database
        .glue()
        .unwrap()
        .execute("CREATE TABLE item (id INTEGER PRIMARY KEY, thread INTEGER)")
        .unwrap();
    std::thread::scope(|scope| {
        for thread in 0..4 {
            let database = &database;
            scope.spawn(move || {
                let mut glue = database.glue().unwrap();
                for i in 0..100 {
                    let sql = format!("INSERT INTO item VALUES ({}, {thread})", thread * 100 + i);
                    // A writer can wait out the busy timeout; it then runs the statement again.
                    while glue.execute(&sql).is_err() {}
                }
            });
        }
    });
    assert_eq!(
        select(&mut database.glue().unwrap(), "SELECT COUNT(*) FROM item"),
        vec![vec![Value::I64(400)]]
    );
}
