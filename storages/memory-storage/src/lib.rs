#![deny(clippy::str_to_string)]

mod alter_table;
mod index;
mod metadata;
mod transaction;

use {
    gluesql_core::{
        chrono::Utc,
        data::{CustomFunction as StructCustomFunction, Key, Schema, Value},
        error::{AlterTableError, DeleteError, Result},
        store::{
            CustomFunction, CustomFunctionMut, NativeQuery, Planner, RowIter, ScanColumns, Store,
            StoreMut,
        },
    },
    serde::{Deserialize, Serialize},
    std::collections::{BTreeMap, HashMap},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Item {
    pub schema: Schema,
    pub rows: BTreeMap<Key, Vec<Value>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MemoryStorage {
    pub id_counter: i64,
    pub items: HashMap<String, Item>,
    pub metadata: HashMap<String, BTreeMap<String, Value>>,
    pub functions: HashMap<String, StructCustomFunction>,
}

impl MemoryStorage {
    pub fn scan_data(&self, table_name: &str, columns: ScanColumns<'_>) -> Vec<(Key, Vec<Value>)> {
        match self.items.get(table_name) {
            Some(item) => item
                .rows
                .iter()
                .map(|(key, row)| {
                    let row = match columns {
                        ScanColumns::Selected(columns) => columns
                            .iter()
                            .map(|(_, index)| row[*index].clone())
                            .collect(),
                        ScanColumns::All => row.clone(),
                    };

                    (key.clone(), row)
                })
                .collect(),
            None => vec![],
        }
    }
}

impl MemoryStorage {
    /// Checks rows being written against the foreign keys in the current
    /// schema. The executor checks the schema from the statement plan, so
    /// this second check is what stops a write planned before a foreign
    /// key was added, or racing with it on a shared storage, from storing
    /// a row the new constraint would reject. Foreign keys referencing a
    /// table this storage does not hold are left to the caller, which is
    /// how composite storage routes cross engine references.
    fn validate_foreign_keys<'a>(
        &self,
        table_name: &str,
        rows: impl Iterator<Item = &'a Vec<Value>>,
    ) -> Result<()> {
        let Some(item) = self.items.get(table_name) else {
            return Ok(());
        };

        if item.schema.foreign_keys.is_empty() {
            return Ok(());
        }

        let Some(column_defs) = &item.schema.column_defs else {
            return Ok(());
        };

        let rows = rows.collect::<Vec<_>>();

        for foreign_key in &item.schema.foreign_keys {
            let Some(referenced) = self.items.get(&foreign_key.referenced_table_name) else {
                continue;
            };

            let referencing_index = column_defs
                .iter()
                .position(|column_def| column_def.name == foreign_key.referencing_column_name)
                .ok_or_else(|| {
                    AlterTableError::ReferencingColumnNotFound(
                        foreign_key.referencing_column_name.clone(),
                    )
                })?;

            for row in &rows {
                let Some(value) = row.get(referencing_index) else {
                    continue;
                };

                if value == &Value::Null {
                    continue;
                }

                if !referenced.rows.contains_key(&Key::try_from(value)?) {
                    return Err(AlterTableError::CannotFindReferencedValue {
                        table_name: foreign_key.referenced_table_name.clone(),
                        column_name: foreign_key.referenced_column_name.clone(),
                        referenced_value: String::from(value),
                    }
                    .into());
                }
            }
        }

        Ok(())
    }

    fn validate_delete_foreign_keys(&self, table_name: &str, keys: &[Key]) -> Result<()> {
        for (child_table_name, item) in &self.items {
            let Some(column_defs) = &item.schema.column_defs else {
                continue;
            };

            for foreign_key in &item.schema.foreign_keys {
                if foreign_key.referenced_table_name != table_name {
                    continue;
                }

                let Some(referencing_index) = column_defs
                    .iter()
                    .position(|column_def| column_def.name == foreign_key.referencing_column_name)
                else {
                    continue;
                };

                let referenced = item.rows.values().any(|row| {
                    row.get(referencing_index)
                        .filter(|value| *value != &Value::Null)
                        .and_then(|value| Key::try_from(value).ok())
                        .is_some_and(|key| keys.contains(&key))
                });

                if referenced {
                    return Err(DeleteError::ReferencingColumnExists(format!(
                        "{child_table_name}.{}",
                        foreign_key.referencing_column_name
                    ))
                    .into());
                }
            }
        }

        Ok(())
    }
}

impl CustomFunction for MemoryStorage {
    fn fetch_function<'a>(&'a self, func_name: &str) -> Result<Option<&'a StructCustomFunction>> {
        Ok(self.functions.get(&func_name.to_uppercase()))
    }
    fn fetch_all_functions(&self) -> Result<Vec<&StructCustomFunction>> {
        Ok(self.functions.values().collect())
    }
}

impl CustomFunctionMut for MemoryStorage {
    fn insert_function(&mut self, func: StructCustomFunction) -> Result<()> {
        self.functions.insert(func.func_name.to_uppercase(), func);
        Ok(())
    }

    fn delete_function(&mut self, func_name: &str) -> Result<()> {
        self.functions.remove(&func_name.to_uppercase());
        Ok(())
    }
}

impl Store for MemoryStorage {
    fn fetch_all_schemas(&self) -> Result<Vec<Schema>> {
        let mut schemas = self
            .items
            .values()
            .map(|item| item.schema.clone())
            .collect::<Vec<_>>();
        schemas.sort_by(|a, b| a.table_name.cmp(&b.table_name));

        Ok(schemas)
    }
    fn fetch_schema(&self, table_name: &str) -> Result<Option<Schema>> {
        self.items
            .get(table_name)
            .map(|item| Ok(item.schema.clone()))
            .transpose()
    }

    fn fetch_data(&self, table_name: &str, key: &Key) -> Result<Option<Vec<Value>>> {
        let row = self
            .items
            .get(table_name)
            .and_then(|item| item.rows.get(key).cloned());

        Ok(row)
    }

    fn scan_data<'a>(&'a self, table_name: &str, columns: ScanColumns<'_>) -> Result<RowIter<'a>> {
        let rows = MemoryStorage::scan_data(self, table_name, columns)
            .into_iter()
            .map(Ok);

        Ok(Box::new(rows))
    }
}

impl StoreMut for MemoryStorage {
    fn insert_schema(&mut self, schema: &Schema) -> Result<()> {
        let created = BTreeMap::from([(
            "CREATED".to_owned(),
            Value::Timestamp(Utc::now().naive_utc()),
        )]);
        let meta = HashMap::from([(schema.table_name.clone(), created)]);
        self.metadata.extend(meta);

        let table_name = schema.table_name.clone();
        let item = Item {
            schema: schema.clone(),
            rows: BTreeMap::new(),
        };
        self.items.insert(table_name, item);

        Ok(())
    }

    fn delete_schema(&mut self, table_name: &str) -> Result<()> {
        self.items.remove(table_name);
        self.metadata.remove(table_name);

        Ok(())
    }

    fn append_data(&mut self, table_name: &str, rows: Vec<Vec<Value>>) -> Result<()> {
        self.validate_foreign_keys(table_name, rows.iter())?;

        if let Some(item) = self.items.get_mut(table_name) {
            for row in rows {
                self.id_counter += 1;

                item.rows.insert(Key::I64(self.id_counter), row);
            }
        }

        Ok(())
    }

    fn insert_data(&mut self, table_name: &str, rows: Vec<(Key, Vec<Value>)>) -> Result<()> {
        self.validate_foreign_keys(table_name, rows.iter().map(|(_, row)| row))?;

        if let Some(item) = self.items.get_mut(table_name) {
            for (key, row) in rows {
                item.rows.insert(key, row);
            }
        }

        Ok(())
    }

    fn delete_data(&mut self, table_name: &str, keys: Vec<Key>) -> Result<()> {
        self.validate_delete_foreign_keys(table_name, &keys)?;

        if let Some(item) = self.items.get_mut(table_name) {
            for key in keys {
                item.rows.remove(&key);
            }
        }

        Ok(())
    }
}

impl Planner for MemoryStorage {}
impl NativeQuery for MemoryStorage {}
