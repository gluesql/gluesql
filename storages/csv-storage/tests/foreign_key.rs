use {
    gluesql_core::prelude::{Glue, Payload, Value},
    gluesql_csv_storage::CsvStorage,
    std::{fs, path::PathBuf},
};

#[test]
fn add_foreign_key_does_not_rewrite_csv_data_file() {
    let path = PathBuf::from("tmp/csv_add_foreign_key_preserves_data");
    let _ = fs::remove_dir_all(&path);
    let storage = CsvStorage::new(&path).unwrap();
    let mut glue = Glue::new(storage);

    glue.execute("CREATE TABLE Parent (id INT PRIMARY KEY)")
        .unwrap();
    glue.execute("INSERT INTO Parent VALUES (1)").unwrap();
    glue.execute("CREATE TABLE Child (id INT, parent_id INT)")
        .unwrap();
    glue.execute("INSERT INTO Child VALUES (1, 1), (2, NULL)")
        .unwrap();

    let data_before = fs::read_to_string(path.join("Child.csv")).unwrap();

    glue.execute(
        "ALTER TABLE Child ADD CONSTRAINT child_parent_fk \
         FOREIGN KEY (parent_id) REFERENCES Parent (id)",
    )
    .unwrap();

    assert_eq!(
        fs::read_to_string(path.join("Child.csv")).unwrap(),
        data_before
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
}
