use {
    super::{SharedMemoryStorage, lock_error},
    gluesql_core::{
        ast::{ColumnDef, ForeignKey},
        data::{Schema, Value},
        error::Result,
        store::AlterTable,
    },
};

impl AlterTable for SharedMemoryStorage {
    fn rename_schema(&mut self, table_name: &str, new_table_name: &str) -> Result<()> {
        let mut database = self.database.write().map_err(lock_error)?;

        database.rename_schema(table_name, new_table_name)
    }

    fn rename_column(
        &mut self,
        table_name: &str,
        old_column_name: &str,
        new_column_name: &str,
    ) -> Result<()> {
        let mut database = self.database.write().map_err(lock_error)?;

        database.rename_column(table_name, old_column_name, new_column_name)
    }

    fn add_column(
        &mut self,
        table_name: &str,
        column_def: &ColumnDef,
        default_value: Value,
    ) -> Result<()> {
        let mut database = self.database.write().map_err(lock_error)?;

        database.add_column(table_name, column_def, default_value)
    }

    fn drop_column(&mut self, table_name: &str, column_name: &str, if_exists: bool) -> Result<()> {
        let mut database = self.database.write().map_err(lock_error)?;

        database.drop_column(table_name, column_name, if_exists)
    }

    fn add_foreign_key(&mut self, table_name: &str, foreign_key: &ForeignKey) -> Result<()> {
        // Hold the write lock across validation and installation so a
        // concurrent write through another handle cannot slip an orphan
        // row in between the two.
        let mut database = self.database.write().map_err(lock_error)?;

        database.add_foreign_key(table_name, foreign_key)
    }

    fn insert_schema_with_foreign_key(&mut self, schema: &Schema) -> Result<()> {
        let mut database = self.database.write().map_err(lock_error)?;

        database.insert_schema_with_foreign_key(schema)
    }
}
