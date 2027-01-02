use {
    gluesql_core::prelude::{Glue, Payload, Value},
    gluesql_json_storage::JsonStorage,
    std::{fs, path::PathBuf},
};

fn test_dir(name: &str) -> PathBuf {
    let path = PathBuf::from(format!("tmp/{name}"));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).unwrap();
    path
}

#[test]
fn add_foreign_key_preserves_json_data_file() {
    let path = test_dir("json_add_foreign_key_preserves_json");
    fs::write(
        path.join("Parent.sql"),
        "CREATE TABLE Parent (id INT PRIMARY KEY);",
    )
    .unwrap();
    fs::write(path.join("Parent.json"), "[{\"id\": 1}]").unwrap();
    fs::write(
        path.join("Child.sql"),
        "CREATE TABLE Child (id INT, parent_id INT);",
    )
    .unwrap();
    let child_json = "[{\"id\": 1, \"parent_id\": 1}, {\"id\": 2, \"parent_id\": null}]";
    fs::write(path.join("Child.json"), child_json).unwrap();

    let storage = JsonStorage::new(&path).unwrap();
    let mut glue = Glue::new(storage);
    glue.execute(
        "ALTER TABLE Child ADD CONSTRAINT child_parent_fk \
         FOREIGN KEY (parent_id) REFERENCES Parent (id)",
    )
    .unwrap();

    assert!(!path.join("Child.jsonl").exists());
    assert_eq!(
        fs::read_to_string(path.join("Child.json")).unwrap(),
        child_json
    );
    assert!(
        fs::read_to_string(path.join("Child.sql"))
            .unwrap()
            .contains("child_parent_fk")
    );

    let actual = glue
        .execute("SELECT id, parent_id FROM Child ORDER BY id")
        .unwrap();
    let expected = vec![Payload::Select {
        labels: vec!["id".to_owned(), "parent_id".to_owned()],
        rows: vec![
            vec![Value::I64(1), Value::I64(1)],
            vec![Value::I64(2), Value::Null],
        ],
    }];
    assert_eq!(actual, expected);

    assert!(
        glue.execute("INSERT INTO Child VALUES (3, 99)").is_err(),
        "the added foreign key should reject a missing referenced row"
    );
}
