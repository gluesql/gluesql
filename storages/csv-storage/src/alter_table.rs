use {
    crate::{CsvStorage, error::ResultExt},
    gluesql_core::{data::Schema, error::Result, store::AlterTable},
    std::{fs::File, io::Write},
};

impl AlterTable for CsvStorage {
    fn insert_schema_with_foreign_key(&mut self, schema: &Schema) -> Result<()> {
        // Only the schema file changes. Rewriting the data file here would
        // truncate the existing rows and depend on restoring them.
        let schema_path = self.schema_path(schema.table_name.as_str());
        let ddl = schema.to_ddl();
        let mut file = File::create(schema_path).map_storage_err()?;
        file.write_all(ddl.as_bytes()).map_storage_err()
    }
}
