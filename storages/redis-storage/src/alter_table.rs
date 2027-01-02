use {
    super::{ROW_ID_KEY, RedisStorage, mutex::MutexExt},
    gluesql_core::{
        ast::ColumnDef,
        data::{Key, Schema, Value},
        error::{AlterTableError, Error, Result},
        store::{AlterTable, Store},
    },
    redis::Commands,
    std::collections::BTreeMap,
};

impl AlterTable for RedisStorage {
    fn rename_schema(&mut self, table_name: &str, new_table_name: &str) -> Result<()> {
        if let Some(mut schema) = self.fetch_schema(table_name)? {
            // Which should be done first? deleting or storing?
            self.redis_delete_schema(table_name)?;

            new_table_name.clone_into(&mut schema.table_name);
            self.redis_store_schema(&schema)?;

            let redis_key_iter: Vec<String> = self.redis_execute_scan(table_name)?;

            for redis_key in redis_key_iter {
                if let Some(value) = self.redis_execute_get(&redis_key)? {
                    let key = Self::redis_parse_key(&redis_key)?;
                    let new_key = Self::redis_generate_key(&self.namespace, new_table_name, &key)?;

                    self.redis_execute_set(&new_key, &value)?;
                    self.redis_execute_del(&redis_key)?;
                }
            }
        } else {
            return Err(AlterTableError::TableNotFound(table_name.to_owned()).into());
        }

        Ok(())
    }

    fn rename_column(
        &mut self,
        table_name: &str,
        old_column_name: &str,
        new_column_name: &str,
    ) -> Result<()> {
        if let Some(mut schema) = self.fetch_schema(table_name)? {
            let column_defs = schema
                .column_defs
                .as_mut()
                .ok_or_else(|| AlterTableError::SchemalessTableFound(table_name.to_owned()))?;

            if column_defs
                .iter()
                .any(|ColumnDef { name, .. }| name == new_column_name)
            {
                return Err(
                    AlterTableError::AlreadyExistingColumn(new_column_name.to_owned()).into(),
                );
            }

            let column_def = column_defs
                .iter_mut()
                .find(|column_def| column_def.name == old_column_name)
                .ok_or(AlterTableError::RenamingColumnNotFound)?;

            new_column_name.clone_into(&mut column_def.name);

            self.redis_delete_schema(table_name)?;
            self.redis_store_schema(&schema)?;
        } else {
            return Err(AlterTableError::TableNotFound(table_name.to_owned()).into());
        }

        Ok(())
    }

    fn add_column(
        &mut self,
        table_name: &str,
        column_def: &ColumnDef,
        default_value: Value,
    ) -> Result<()> {
        if let Some(mut schema) = self.fetch_schema(table_name)? {
            let column_defs = schema
                .column_defs
                .as_mut()
                .ok_or_else(|| AlterTableError::SchemalessTableFound(table_name.to_owned()))?;

            if column_defs
                .iter()
                .any(|ColumnDef { name, .. }| name == &column_def.name)
            {
                let adding_column = column_def.name.clone();

                return Err(AlterTableError::AlreadyExistingColumn(adding_column).into());
            }

            let new_value_of_new_column = default_value;

            // NOTE: It cannot call self.redis_execute_scan/get/set methods directly.
            // column_defs has a reference to item and the item has a reference to self.
            // Therefore it cannot call self.redis_execute_scan method because
            // it needs to use the mutable reference of self.
            // Otherwise, it will cause a mutable reference conflict.
            let scan_key = Self::redis_generate_scankey(&self.namespace, table_name);
            let key_iter: Vec<String> = {
                let mut conn = self.conn.lock_err()?;
                conn.scan_match(&scan_key)
                    .map(Iterator::collect::<Vec<String>>)
                    .map_err(|_| {
                        Error::StorageMsg(format!(
                            "[RedisStorage] failed to execute SCAN: key={scan_key}"
                        ))
                    })?
            };

            for key in key_iter {
                let value = {
                    let mut conn = self.conn.lock_err()?;
                    redis::cmd("GET")
                        .arg(&key)
                        .query::<String>(&mut *conn)
                        .map_err(|_| {
                            Error::StorageMsg(format!(
                                "[RedisStorage] failed to execute GET: key={key}"
                            ))
                        })?
                };

                let mut row: Vec<Value> = serde_json::from_str(&value).map_err(|e| {
                    Error::StorageMsg(format!(
                        "[RedisStorage] failed to deserialize value={value} error={e}"
                    ))
                })?;
                row.push(new_value_of_new_column.clone());

                let new_value = serde_json::to_string(&row).map_err(|e| {
                    Error::StorageMsg(format!(
                        "[RedisStorage] failed to serialize row={row:?} error={e}"
                    ))
                })?;
                let _: () = {
                    let mut conn = self.conn.lock_err()?;
                    redis::cmd("SET")
                        .arg(&key)
                        .arg(new_value)
                        .query::<()>(&mut *conn)
                        .map_err(|_| {
                            Error::StorageMsg(format!(
                                "[RedisStorage] add_column: failed to execute SET for row={row:?}"
                            ))
                        })?;
                };
            }

            column_defs.push(column_def.clone());
            self.redis_delete_schema(table_name)?; // No problem yet, finally it's ok to delete the old schema
            self.redis_store_schema(&schema)?;
        } else {
            return Err(AlterTableError::TableNotFound(table_name.to_owned()).into());
        }

        Ok(())
    }

    fn drop_column(&mut self, table_name: &str, column_name: &str, if_exists: bool) -> Result<()> {
        if let Some(mut schema) = self.fetch_schema(table_name)? {
            let column_defs = schema
                .column_defs
                .as_mut()
                .ok_or_else(|| AlterTableError::SchemalessTableFound(table_name.to_owned()))?;

            let column_index = column_defs
                .iter()
                .position(|column_def| column_def.name == column_name);

            match column_index {
                Some(column_index) => {
                    let removed = column_defs.remove(column_index);
                    let rekey = removed.unique.is_some_and(|unique| unique.is_primary)
                        && !column_defs.iter().any(|column| {
                            column
                                .unique
                                .as_ref()
                                .is_some_and(|unique| unique.is_primary)
                        });

                    let keys = self.redis_execute_scan(table_name)?;
                    // Keyed by the parsed primary key, so rows keep the order scan_data
                    // returns them in and duplicate scan results collapse.
                    let mut rows = BTreeMap::new();

                    for key in keys {
                        if let Some(value) = self.redis_execute_get(&key)? {
                            let mut row: Vec<Value> = serde_json::from_str(&value).map_err(|e| {
                                Error::StorageMsg(format!(
                                    "[RedisStorage] failed to deserialize value={value} error={e}"
                                ))
                            })?;
                            if column_index >= row.len() {
                                return Err(Error::StorageMsg(format!(
                                    "[RedisStorage] conflict - drop_column failed: row too short for column index row_len={} column_index={column_index}",
                                    row.len(),
                                )));
                            }
                            row.remove(column_index);

                            let new_value = serde_json::to_string(&row).map_err(|e| {
                                Error::StorageMsg(format!(
                                    "[RedisStorage] failed to serialize row={row:?} error={e}"
                                ))
                            })?;
                            if rekey {
                                rows.insert(Self::redis_parse_key(&key)?, (key, new_value));
                            } else {
                                self.redis_execute_set(&key, &new_value)?;
                            }
                        }
                    }

                    if rekey {
                        let rows = rows.into_values().collect();

                        return self.replace_rows_with_generated_ids(&schema, rows);
                    }
                }
                None if if_exists => return Ok(()),
                None => {
                    return Err(
                        AlterTableError::DroppingColumnNotFound(column_name.to_owned()).into(),
                    );
                }
            }

            self.redis_delete_schema(table_name)?; // No problem yet, finally it's ok to delete the old schema
            self.redis_store_schema(&schema)?;
        } else {
            return Err(AlterTableError::TableNotFound(table_name.to_owned()).into());
        }

        Ok(())
    }
}

impl RedisStorage {
    // NOTE: Only the final delete and rewrite is atomic. Like the other ALTER TABLE
    // operations here, the drop is not coordinated with concurrent writers of the table.
    fn replace_rows_with_generated_ids(
        &self,
        schema: &Schema,
        rows: Vec<(String, String)>,
    ) -> Result<()> {
        let table_name = &schema.table_name;
        let schema_key = Self::redis_generate_schema_key(&self.namespace, table_name);
        let schema_value = serde_json::to_string(schema).map_err(|e| {
            Error::StorageMsg(format!(
                "[RedisStorage] failed to serialize schema={schema:?} error={e}"
            ))
        })?;
        let mut conn = self.conn.lock_err()?;
        let mut pipeline = redis::pipe();
        pipeline.atomic();

        if !rows.is_empty() {
            let count = rows.len() as i64;
            let last_id: i64 = redis::cmd("INCRBY")
                .arg(ROW_ID_KEY)
                .arg(count)
                .query(&mut *conn)
                .map_err(|_| {
                    Error::StorageMsg("[RedisStorage] failed to execute INCRBY".to_owned())
                })?;

            for (key, _) in &rows {
                pipeline.del(key).ignore();
            }

            for (id, (_, value)) in ((last_id - count + 1)..=last_id).zip(rows) {
                let key = Self::redis_generate_key(&self.namespace, table_name, &Key::I64(id))?;
                pipeline.set(key, value).ignore();
            }
        }

        pipeline.set(schema_key, schema_value).ignore();
        pipeline.query(&mut *conn).map_err(|e| {
            Error::StorageMsg(format!(
                "[RedisStorage] failed to replace rows when dropping primary key from {table_name}: {e}"
            ))
        })
    }
}
