use {
    gluesql_composite_storage::CompositeStorage, gluesql_core::prelude::Glue,
    gluesql_memory_storage::MemoryStorage,
};

fn cross_engine_glue() -> Glue<CompositeStorage> {
    let mut storage = CompositeStorage::new();
    storage.push("PARENT_ENGINE", MemoryStorage::default());
    storage.push("CHILD_ENGINE", MemoryStorage::default());
    storage.set_default("PARENT_ENGINE");

    let mut glue = Glue::new(storage);
    glue.execute("CREATE TABLE Parent (id INT PRIMARY KEY) ENGINE = PARENT_ENGINE")
        .unwrap();
    glue.execute("INSERT INTO Parent VALUES (1)").unwrap();
    glue.execute("CREATE TABLE Child (parent_id INT) ENGINE = CHILD_ENGINE")
        .unwrap();
    glue.execute("INSERT INTO Child VALUES (1), (NULL)")
        .unwrap();

    glue
}

const ADD_FOREIGN_KEY: &str = "ALTER TABLE Child ADD CONSTRAINT child_parent_fk \
                               FOREIGN KEY (parent_id) REFERENCES Parent (id)";

#[test]
fn add_foreign_key_across_engines() {
    let mut glue = cross_engine_glue();

    glue.execute(ADD_FOREIGN_KEY).unwrap();

    assert!(glue.execute("INSERT INTO Child VALUES (99)").is_err());
    glue.execute("INSERT INTO Child VALUES (1)").unwrap();
}

#[test]
fn prepared_add_foreign_key_across_engines_revalidates_live_schema() {
    let mut glue = cross_engine_glue();
    let prepared = glue.plan(ADD_FOREIGN_KEY).unwrap();

    glue.execute("ALTER TABLE Parent RENAME COLUMN id TO parent_id")
        .unwrap();

    assert!(glue.execute_prepared(&prepared[0]).is_err());
    // The constraint was not installed over the changed schema.
    glue.execute("INSERT INTO Child VALUES (99)").unwrap();
}
