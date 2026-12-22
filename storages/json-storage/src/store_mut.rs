use {
    crate::{
        JsonStorage,
        error::{JsonStorageError, OptionExt, ResultExt},
    },
    gluesql_core::{
        data::{Key, Schema, Value},
        error::Result,
        store::{Store, StoreMut},
    },
    serde_json::{Map, Value as JsonValue, to_string_pretty},
    std::{
        cmp::Ordering,
        fs::{File, OpenOptions, remove_file},
        io::Write as IoWrite,
        iter::Peekable,
        vec::IntoIter,
    },
};

impl StoreMut for JsonStorage {
    fn insert_schema(&mut self, schema: &Schema) -> Result<()> {
        let data_path = self.jsonl_path(schema.table_name.as_str());
        File::create(data_path).map_storage_err()?;

        let schema_path = self.schema_path(schema.table_name.as_str());
        let ddl = schema.to_ddl();
        let mut file = File::create(schema_path).map_storage_err()?;

        file.write_all(ddl.as_bytes()).map_storage_err()?;

        Ok(())
    }

    fn delete_schema(&mut self, table_name: &str) -> Result<()> {
        let json_path = self.json_path(table_name);
        let jsonl_path = self.jsonl_path(table_name);

        match (json_path.exists(), jsonl_path.exists()) {
            (true, false) => remove_file(json_path).map_storage_err()?,
            (false, true) => remove_file(jsonl_path).map_storage_err()?,
            _ => {}
        }

        let schema_path = self.schema_path(table_name);
        if schema_path.exists() {
            remove_file(schema_path).map_storage_err()?;
        }

        Ok(())
    }

    fn append_data(&mut self, table_name: &str, rows: Vec<Vec<Value>>) -> Result<()> {
        let json_path = self.json_path(table_name);
        if json_path.exists() {
            let (prev_rows, schema) = self.scan_data(table_name)?;

            let rows = prev_rows
                .map(|item| Ok(item?.1))
                .chain(rows.into_iter().map(Ok))
                .collect::<Result<Vec<_>>>()?;
            let rows = Self::to_json_rows(&schema, rows)?;

            let file = File::create(&json_path).map_storage_err()?;

            Self::write(rows, file, true)
        } else {
            let schema = self
                .fetch_schema(table_name)?
                .map_storage_err(JsonStorageError::TableDoesNotExist)?;
            let rows = Self::to_json_rows(&schema, rows)?;

            let file = OpenOptions::new()
                .append(true)
                .open(self.jsonl_path(&schema.table_name))
                .map_storage_err()?;

            Self::write(rows, file, false)
        }
    }

    fn insert_data(&mut self, table_name: &str, mut rows: Vec<(Key, Vec<Value>)>) -> Result<()> {
        let (prev_rows, schema) = self.scan_data(table_name)?;
        rows.sort_by(|(key_a, _), (key_b, _)| key_a.cmp(key_b));

        let sort_merge = SortMerge::new(prev_rows, rows.into_iter());
        let merged = sort_merge.collect::<Result<Vec<_>>>()?;

        self.rewrite(&schema, merged)
    }

    fn delete_data(&mut self, table_name: &str, keys: Vec<Key>) -> Result<()> {
        let (prev_rows, schema) = self.scan_data(table_name)?;
        let rows = prev_rows
            .filter_map(|result| {
                result
                    .map(|(key, data_row)| {
                        let preservable = !keys.iter().any(|target_key| target_key == &key);

                        preservable.then_some(data_row)
                    })
                    .transpose()
            })
            .collect::<Result<Vec<_>>>()?;

        self.rewrite(&schema, rows)
    }
}

struct SortMerge<T: Iterator<Item = Result<(Key, Vec<Value>)>>> {
    left_rows: Peekable<T>,
    right_rows: Peekable<IntoIter<(Key, Vec<Value>)>>,
}

impl<T> SortMerge<T>
where
    T: Iterator<Item = Result<(Key, Vec<Value>)>>,
{
    fn new(left_rows: T, right_rows: IntoIter<(Key, Vec<Value>)>) -> Self {
        let left_rows = left_rows.peekable();
        let right_rows = right_rows.peekable();

        Self {
            left_rows,
            right_rows,
        }
    }
}
impl<T> Iterator for SortMerge<T>
where
    T: Iterator<Item = Result<(Key, Vec<Value>)>>,
{
    type Item = Result<Vec<Value>>;

    fn next(&mut self) -> Option<Self::Item> {
        let left = self.left_rows.peek();
        let right = self.right_rows.peek();

        match (left, right) {
            (Some(Ok((left_key, _))), Some((right_key, _))) => match left_key.cmp(right_key) {
                Ordering::Less => self.left_rows.next(),
                Ordering::Greater => self.right_rows.next().map(Ok),
                Ordering::Equal => {
                    self.left_rows.next();
                    self.right_rows.next().map(Ok)
                }
            }
            .map(|item| Ok(item?.1)),
            (Some(_), _) => self.left_rows.next().map(|item| Ok(item?.1)),
            (None, Some(_)) => self.right_rows.next().map(|item| Ok(item.1)),
            (None, None) => None,
        }
    }
}

impl JsonStorage {
    fn rewrite(&mut self, schema: &Schema, rows: Vec<Vec<Value>>) -> Result<()> {
        // Convert first: `File::create` empties the file, and a rejected row must not cost the stored ones
        let rows = Self::to_json_rows(schema, rows)?;

        let json_path = self.json_path(&schema.table_name);
        let (path, is_json) = if json_path.exists() {
            (json_path, true)
        } else {
            let jsonl_path = self.jsonl_path(&schema.table_name);

            (jsonl_path, false)
        };
        let file = File::create(path).map_storage_err()?;

        Self::write(rows, file, is_json)
    }

    fn to_json_rows(schema: &Schema, rows: Vec<Vec<Value>>) -> Result<Vec<JsonValue>> {
        if let Some(column_defs) = &schema.column_defs {
            // Schema table: zip labels with values
            let labels = column_defs
                .iter()
                .map(|column_def| column_def.name.as_str())
                .collect::<Vec<_>>();

            rows.into_iter()
                .map(|values| {
                    labels
                        .iter()
                        .zip(values)
                        .map(|(key, value)| Ok(((*key).to_string(), value.try_into()?)))
                        .collect::<Result<Map<String, JsonValue>>>()
                        .map(JsonValue::Object)
                })
                .collect()
        } else {
            // Schemaless table: each row is a single Map
            rows.into_iter()
                .map(|values| {
                    let mut values = values.into_iter();
                    let map = match (values.next(), values.next()) {
                        (Some(Value::Map(map)), None) => Some(map),
                        _ => None,
                    }
                    .map_storage_err(JsonStorageError::UnexpectedNonMapRowForSchemalessTable)?;

                    map.into_iter()
                        .map(|(key, value)| Ok((key, value.try_into()?)))
                        .collect::<Result<Map<String, JsonValue>>>()
                        .map(JsonValue::Object)
                })
                .collect()
        }
    }

    fn write(rows: Vec<JsonValue>, mut file: File, is_json: bool) -> Result<()> {
        if is_json {
            let json_str = to_string_pretty(&JsonValue::Array(rows)).map_storage_err()?;
            file.write_all(json_str.as_bytes()).map_storage_err()?;
        } else {
            for row in rows {
                writeln!(file, "{row}").map_storage_err()?;
            }
        }

        Ok(())
    }
}
