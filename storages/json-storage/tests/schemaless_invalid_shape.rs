use {
    gluesql_core::{
        data::{Key, Value},
        prelude::Error,
        store::StoreMut,
    },
    gluesql_json_storage::{JsonStorage, error::JsonStorageError},
    std::{
        collections::BTreeMap,
        fs::{create_dir_all, read_to_string, remove_dir_all, write},
    },
};

// A schemaless row must be a single `Value::Map` (#1878). Any other row is
// rejected, and the rows already in the file stay as they are.
#[test]
fn schemaless_write_rejects_invalid_row() {
    let path = "./tests/schemaless_invalid_shape/";
    let error = Err(Error::StorageMsg(
        JsonStorageError::JsonObjectTypeRequired.to_string(),
    ));
    let map = || Value::Map(BTreeMap::from([("id".to_owned(), Value::I64(2))]));

    for (file_name, content) in [
        ("Schemaless.json", r#"[{"id":1}]"#),
        ("Schemaless.jsonl", "{\"id\":1}\n"),
    ] {
        let _ = remove_dir_all(path);
        create_dir_all(path).unwrap();
        let file = format!("{path}{file_name}");
        write(&file, content).unwrap();
        let mut storage = JsonStorage::new(path).unwrap();

        for row in [vec![], vec![Value::I64(1)], vec![map(), Value::I64(1)]] {
            let context = format!("{row:?} in {file_name}");

            let actual = storage.append_data("Schemaless", vec![vec![map()], row.clone()]);
            assert_eq!(actual, error, "append {context}");
            assert_eq!(read_to_string(&file).unwrap(), content, "append {context}");

            let actual = storage.insert_data("Schemaless", vec![(Key::I64(2), row)]);
            assert_eq!(actual, error, "insert {context}");
            assert_eq!(read_to_string(&file).unwrap(), content, "insert {context}");
        }
    }

    remove_dir_all(path).unwrap();
}
