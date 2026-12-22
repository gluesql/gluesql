//! A `GlueSQL` storage over [Varaq](https://crates.io/crates/varaq), an embedded transactional
//! key-value store.
//!
//! A [`Database`] is one Varaq store, in memory or in a directory. Each connection
//! ([`Database::connect`] or [`Database::glue`]) runs on one of the store's workers. Tables,
//! rows and indexes share the store's one ordered keyspace, and every statement runs in a
//! Varaq transaction.
//!
//! ```
//! use gluesql_varaq_storage::{Database, Options};
//!
//! let database = Database::in_memory(Options::default()).unwrap();
//! let mut glue = database.glue().unwrap();
//! glue.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, name TEXT)")
//!     .unwrap();
//! glue.execute("INSERT INTO item VALUES (1, 'one'), (2, 'two')")
//!     .unwrap();
//! ```

mod alter;
mod core;
mod database;
mod error;
mod index;
mod keys;
mod planner;

pub use {
    crate::core::VaraqStorage,
    database::{Checkpointer, Database, Durability, FileOptions, Isolation, Options},
    error::StorageError,
};

use gluesql_core::{
    ast::{ColumnDef, IndexOperator, OrderByExpr},
    data::{Key, Schema, Value},
    error::Result,
    store::{
        AlterTable, CustomFunction, CustomFunctionMut, Index, IndexMut, Metadata, NativeQuery,
        RowIter, ScanColumns, Store, StoreMut, Transaction,
    },
};

impl Store for VaraqStorage<'_> {
    fn fetch_schema(&self, table_name: &str) -> Result<Option<Schema>> {
        Ok(self.table(table_name)?.map(|entry| entry.schema.clone()))
    }

    fn fetch_all_schemas(&self) -> Result<Vec<Schema>> {
        Ok(self
            .tables()?
            .into_iter()
            .map(|entry| entry.schema)
            .collect())
    }

    fn fetch_data(&self, table_name: &str, key: &Key) -> Result<Option<Vec<Value>>> {
        let Some(entry) = self.table(table_name)? else {
            return Ok(None);
        };
        Ok(self.fetch_row(entry.id, key)?.map(|(_, row)| row))
    }

    fn scan_data<'a>(&'a self, table_name: &str, columns: ScanColumns<'_>) -> Result<RowIter<'a>> {
        let Some(entry) = self.table(table_name)? else {
            return Ok(Box::new(std::iter::empty()));
        };
        let rows = core::Range::prefix(self.reader()?, &keys::rows(entry.id)).map(|stored| {
            let (_, bytes) = stored?;
            Ok(core::decode_row(&bytes)?)
        });
        let ScanColumns::Selected(selected) = columns else {
            return Ok(self.finish_if_idle(Box::new(rows)));
        };
        let positions: Vec<usize> = selected.iter().map(|(_, position)| *position).collect();
        let rows = rows.map(move |row: Result<(Key, Vec<Value>)>| {
            let (key, row) = row?;
            let mut wanted = positions.iter().copied().peekable();
            let row = row
                .into_iter()
                .enumerate()
                .filter_map(|(i, value)| wanted.next_if_eq(&i).map(|_| value))
                .collect();
            Ok((key, row))
        });
        Ok(self.finish_if_idle(Box::new(rows)))
    }
}

impl StoreMut for VaraqStorage<'_> {
    fn insert_schema(&mut self, schema: &Schema) -> Result<()> {
        let id = match self.table(&schema.table_name)? {
            Some(entry) => entry.id,
            None => self.next_table_id()?,
        };
        Ok(self.put_table(id, schema)?)
    }

    fn delete_schema(&mut self, table_name: &str) -> Result<()> {
        let Some(entry) = self.table(table_name)? else {
            return Ok(());
        };
        self.remove_under(&keys::rows(entry.id))?;
        self.remove_under(&keys::table_indexes(entry.id))?;
        Ok(self.remove_table(table_name)?)
    }

    fn append_data(&mut self, table_name: &str, rows: Vec<Vec<Value>>) -> Result<()> {
        let entry = self.require_table(table_name)?;
        let rows = rows
            .into_iter()
            .map(|row| (VaraqStorage::generated_key(), row))
            .collect();
        Ok(self.write_rows(&entry, rows)?)
    }

    fn insert_data(&mut self, table_name: &str, rows: Vec<(Key, Vec<Value>)>) -> Result<()> {
        let entry = self.require_table(table_name)?;
        Ok(self.write_rows(&entry, rows)?)
    }

    fn delete_data(&mut self, table_name: &str, keys: Vec<Key>) -> Result<()> {
        let entry = self.require_table(table_name)?;
        Ok(self.remove_rows(&entry, keys)?)
    }
}

impl Transaction for VaraqStorage<'_> {
    fn begin(&mut self, autocommit: bool) -> Result<bool> {
        Ok(self.begin_txn(autocommit)?)
    }

    fn rollback(&mut self) -> Result<()> {
        Ok(self.rollback_txn()?)
    }

    fn commit(&mut self) -> Result<()> {
        Ok(self.commit_txn()?)
    }
}

impl Index for VaraqStorage<'_> {
    fn scan_indexed_data<'a>(
        &'a self,
        table_name: &str,
        index_name: &str,
        asc: Option<bool>,
        cmp_value: Option<(&IndexOperator, Value)>,
    ) -> Result<RowIter<'a>> {
        let rows = self.scan_index(table_name, index_name, asc, cmp_value)?;
        Ok(self.finish_if_idle(Box::new(rows.map(|row| row.map_err(Into::into)))))
    }
}

impl IndexMut for VaraqStorage<'_> {
    fn create_index(
        &mut self,
        table_name: &str,
        index_name: &str,
        column: &OrderByExpr,
    ) -> Result<()> {
        Ok(self.create_index_on(table_name, index_name, column)?)
    }

    fn drop_index(&mut self, table_name: &str, index_name: &str) -> Result<()> {
        Ok(self.drop_index_on(table_name, index_name)?)
    }
}

impl AlterTable for VaraqStorage<'_> {
    fn rename_schema(&mut self, table_name: &str, new_table_name: &str) -> Result<()> {
        Ok(self.rename_table(table_name, new_table_name)?)
    }

    fn rename_column(
        &mut self,
        table_name: &str,
        old_column_name: &str,
        new_column_name: &str,
    ) -> Result<()> {
        Ok(self.rename_table_column(table_name, old_column_name, new_column_name)?)
    }

    fn add_column(
        &mut self,
        table_name: &str,
        column_def: &ColumnDef,
        default_value: Value,
    ) -> Result<()> {
        Ok(self.add_table_column(table_name, column_def, &default_value)?)
    }

    fn drop_column(&mut self, table_name: &str, column_name: &str, if_exists: bool) -> Result<()> {
        Ok(self.drop_table_column(table_name, column_name, if_exists)?)
    }
}

impl Metadata for VaraqStorage<'_> {}
impl CustomFunction for VaraqStorage<'_> {}
impl CustomFunctionMut for VaraqStorage<'_> {}
impl NativeQuery for VaraqStorage<'_> {}
