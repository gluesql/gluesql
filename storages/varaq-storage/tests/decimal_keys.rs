//! `DECIMAL` keys and indexed values sort and compare by value, whatever their scale. The storage
//! encodes them itself: `Key::to_cmp_be_bytes` writes a `DECIMAL`'s fraction without its scale, so
//! there `1.1` and `1.01` encode alike and `0.25` sorts after `0.5`.
//!
//! Each query runs on a keyed or indexed table and on the same rows in a table without key or
//! index, which `GlueSQL` reads in full and sorts itself, and the two must agree. Bounds are written
//! as `CAST(.. AS DECIMAL)`, which both paths compare as a `DECIMAL`.

use {
    gluesql_core::prelude::Glue,
    gluesql_varaq_storage::{Database, Options, VaraqStorage},
};

const VALUES: &str = "(1.1), (1.01), (0.5), (0.25), (-0.5), (-1.5), (-0.25), (0), (3000), (-3000)";

fn setup(database: &Database) -> Glue<VaraqStorage<'_>> {
    let mut glue = database.glue().unwrap();
    glue.execute(format!(
        "CREATE TABLE keyed (n DECIMAL PRIMARY KEY);
         CREATE TABLE indexed (n DECIMAL);
         CREATE INDEX indexed_n ON indexed (n);
         CREATE TABLE plain (n DECIMAL);
         INSERT INTO keyed VALUES {VALUES};
         INSERT INTO indexed VALUES {VALUES};
         INSERT INTO plain VALUES {VALUES};"
    ))
    .unwrap();
    glue
}

fn reads_an_index(glue: &mut Glue<VaraqStorage<'_>>, sql: &str) -> bool {
    format!("{:?}", glue.plan(sql).unwrap()).contains("Index {")
}

#[test]
fn primary_keys_are_distinct_and_ordered_by_value() {
    let database = Database::in_memory(Options::default()).unwrap();
    let mut glue = setup(&database);

    assert!(
        glue.execute("INSERT INTO keyed VALUES (1.10)").is_err(),
        "1.10 is the key 1.1 already holds"
    );
    assert_eq!(
        glue.execute("SELECT n FROM keyed").unwrap(),
        glue.execute("SELECT n FROM plain ORDER BY n").unwrap(),
        "a scan reads keys in order of value"
    );
    for value in ["1.10", "1.01", "0.250", "-1.5", "2"] {
        let where_ = format!("WHERE n = CAST('{value}' AS DECIMAL)");
        assert_eq!(
            glue.execute(format!("SELECT n FROM keyed {where_}"))
                .unwrap(),
            glue.execute(format!("SELECT n FROM plain {where_}"))
                .unwrap(),
            "{where_}"
        );
    }
}

#[test]
fn an_index_reads_values_in_order() {
    let database = Database::in_memory(Options::default()).unwrap();
    let mut glue = setup(&database);

    for order in ["ASC", "DESC"] {
        let indexed = format!("SELECT n FROM indexed ORDER BY n {order}");
        assert!(
            reads_an_index(&mut glue, &indexed),
            "{indexed} reads an index"
        );
        assert_eq!(
            glue.execute(&indexed).unwrap(),
            glue.execute(format!("SELECT n FROM plain ORDER BY n {order}"))
                .unwrap(),
            "ORDER BY n {order}"
        );
    }
}

#[test]
fn an_index_lookup_reads_the_rows_a_scan_would() {
    let database = Database::in_memory(Options::default()).unwrap();
    let mut glue = setup(&database);

    for operator in ["=", "<", "<=", ">", ">="] {
        for value in ["1.10", "1.01", "0.5", "-0.25", "0"] {
            let where_ = format!("WHERE n {operator} CAST('{value}' AS DECIMAL)");
            let indexed = format!("SELECT n FROM indexed {where_} ORDER BY n");
            let plain = format!("SELECT n FROM plain {where_} ORDER BY n");
            assert!(reads_an_index(
                &mut glue,
                &format!("SELECT n FROM indexed {where_}")
            ));
            assert_eq!(
                glue.execute(&indexed).unwrap(),
                glue.execute(&plain).unwrap(),
                "{where_}"
            );
        }
    }
}
