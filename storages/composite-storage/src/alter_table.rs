use {
    super::CompositeStorage,
    gluesql_core::{
        ast::ForeignKey,
        data::{Key, Schema, Value},
        error::Result,
        store::{AlterTable, RowIter, ScanColumns, Store, StoreMut},
    },
};

impl AlterTable for CompositeStorage {
    fn add_foreign_key(&mut self, table_name: &str, foreign_key: &ForeignKey) -> Result<()> {
        // When both tables live in the same storage, delegate the whole
        // call so that storage can hold its own lock across validation
        // and installation. Delegating only the schema write would let
        // a concurrent write through another handle to that storage
        // slip between the checks here and the install there.
        if self.same_engine(table_name, &foreign_key.referenced_table_name)? {
            return self
                .fetch_storage_mut(table_name)?
                .add_foreign_key(table_name, foreign_key);
        }

        // A cross engine reference has no single lock to hold. Run the
        // default validation against the routed live schemas and rows;
        // the schema write still delegates to the owning storage.
        RoutedStorage(self).add_foreign_key(table_name, foreign_key)
    }

    fn insert_schema_with_foreign_key(&mut self, schema: &Schema) -> Result<()> {
        self.fetch_storage_mut(&schema.table_name)?
            .insert_schema_with_foreign_key(schema)
    }
}

impl CompositeStorage {
    fn same_engine(&self, table_name: &str, referenced_table_name: &str) -> Result<bool> {
        let engine = |schema: Option<Schema>| {
            schema.and_then(|schema| schema.engine.or_else(|| self.default_engine.clone()))
        };

        let referencing = engine(self.fetch_schema(table_name)?);
        let referenced = engine(self.fetch_schema(referenced_table_name)?);

        Ok(referencing.is_some() && referencing == referenced)
    }
}

/// Borrows the composite storage so the default `AlterTable`
/// implementation can run against its routed `Store` and `StoreMut`
/// methods without recursing into the override above.
struct RoutedStorage<'a>(&'a mut CompositeStorage);

impl Store for RoutedStorage<'_> {
    fn fetch_schema(&self, table_name: &str) -> Result<Option<Schema>> {
        self.0.fetch_schema(table_name)
    }

    fn fetch_all_schemas(&self) -> Result<Vec<Schema>> {
        self.0.fetch_all_schemas()
    }

    fn fetch_data(&self, table_name: &str, key: &Key) -> Result<Option<Vec<Value>>> {
        self.0.fetch_data(table_name, key)
    }

    fn scan_data<'a>(&'a self, table_name: &str, columns: ScanColumns<'_>) -> Result<RowIter<'a>> {
        self.0.scan_data(table_name, columns)
    }
}

impl StoreMut for RoutedStorage<'_> {
    fn insert_schema(&mut self, schema: &Schema) -> Result<()> {
        self.0.insert_schema(schema)
    }

    fn delete_schema(&mut self, table_name: &str) -> Result<()> {
        self.0.delete_schema(table_name)
    }

    fn append_data(&mut self, table_name: &str, rows: Vec<Vec<Value>>) -> Result<()> {
        self.0.append_data(table_name, rows)
    }

    fn insert_data(&mut self, table_name: &str, rows: Vec<(Key, Vec<Value>)>) -> Result<()> {
        self.0.insert_data(table_name, rows)
    }

    fn delete_data(&mut self, table_name: &str, keys: Vec<Key>) -> Result<()> {
        self.0.delete_data(table_name, keys)
    }
}

impl AlterTable for RoutedStorage<'_> {
    fn insert_schema_with_foreign_key(&mut self, schema: &Schema) -> Result<()> {
        self.0.insert_schema_with_foreign_key(schema)
    }
}
