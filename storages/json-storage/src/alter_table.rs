use {
    crate::{JsonStorage, error::ResultExt},
    gluesql_core::{data::Schema, error::Result, store::AlterTable},
    std::{fs::File, io::Write},
};

impl AlterTable for JsonStorage {
    fn insert_schema_with_foreign_key(&mut self, schema: &Schema) -> Result<()> {
        // Only the schema file changes. Creating a data file here would
        // truncate a .jsonl table or leave a .json table with a conflicting
        // .jsonl file beside it.
        let schema_path = self.schema_path(schema.table_name.as_str());
        let ddl = schema.to_ddl();
        let mut file = File::create(schema_path).map_storage_err()?;
        file.write_all(ddl.as_bytes()).map_storage_err()
    }
}
