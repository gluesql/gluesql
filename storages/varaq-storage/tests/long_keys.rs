//! Varaq stores keys of at most 955 bytes. A row's key is the table's tag and id, then its primary
//! key's bytes; an index entry's key also holds the index name and the row's key. A key over the
//! limit is refused with an error, and the store stays usable.

use {
    gluesql_core::{
        error::Error,
        prelude::{Glue, Payload, Value},
    },
    gluesql_varaq_storage::{Database, Options, VaraqStorage},
};

fn setup(database: &Database) -> Glue<VaraqStorage<'_>> {
    let mut glue = database.glue().unwrap();
    glue.execute(
        "CREATE TABLE keyed (id TEXT PRIMARY KEY);
         CREATE TABLE indexed (id INTEGER PRIMARY KEY, v TEXT);
         CREATE INDEX indexed_v ON indexed (v);",
    )
    .unwrap();
    glue
}

fn refused(result: Result<Vec<Payload>, Error>, len: usize) {
    match result {
        Err(Error::StorageMsg(message)) => assert_eq!(
            message,
            format!("a key of {len} bytes is longer than the 955 a tree stores")
        ),
        other => panic!("expected the key to be refused, got {other:?}"),
    }
}

fn count(glue: &mut Glue<VaraqStorage<'_>>, table: &str) -> Value {
    match glue
        .execute(format!("SELECT COUNT(*) FROM {table}"))
        .unwrap()
        .pop()
    {
        Some(Payload::Select { mut rows, .. }) => rows.remove(0).remove(0),
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn a_primary_key_over_the_limit_is_refused() {
    let database = Database::in_memory(Options::default()).unwrap();
    let mut glue = setup(&database);

    // The row's key is 1 tag byte, the 4-byte table id, 1 type byte and the text.
    let longest = "x".repeat(949);
    glue.execute(format!("INSERT INTO keyed VALUES ('{longest}')"))
        .unwrap();
    let over = "y".repeat(950);
    refused(
        glue.execute(format!("INSERT INTO keyed VALUES ('{over}')")),
        956,
    );

    glue.execute("INSERT INTO keyed VALUES ('short')").unwrap();
    assert_eq!(count(&mut glue, "keyed"), Value::I64(2));
}

#[test]
fn an_indexed_value_over_the_limit_is_refused() {
    let database = Database::in_memory(Options::default()).unwrap();
    let mut glue = setup(&database);

    let over = "x".repeat(1_000);
    refused(
        glue.execute(format!("INSERT INTO indexed VALUES (1, '{over}')")),
        1_030,
    );

    glue.execute("INSERT INTO indexed VALUES (2, 'short')")
        .unwrap();
    assert_eq!(count(&mut glue, "indexed"), Value::I64(1));
    assert_eq!(
        glue.execute("SELECT id FROM indexed WHERE v = 'short'")
            .unwrap(),
        glue.execute("SELECT id FROM indexed WHERE id = 2").unwrap()
    );
}
