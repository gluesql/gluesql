use {
    crate::{ParquetStorage, error::ResultExt},
    gluesql_core::{
        data::Schema,
        error::Result,
        store::{AlterTable, ScanColumns, Store},
    },
    std::fs::{File, rename},
};

impl AlterTable for ParquetStorage {
    fn insert_schema_with_foreign_key(&mut self, schema: &Schema) -> Result<()> {
        let rows = <Self as Store>::scan_data(self, &schema.table_name, ScanColumns::All)?
            .map(|row| row.map(|(_, values)| values))
            .collect::<Result<Vec<_>>>()?;

        let data_path = self.data_path(schema.table_name.as_str());
        let tmp_path = self.path_by(schema.table_name.as_str(), "tmp.parquet");
        let file = File::create(&tmp_path).map_storage_err()?;
        Self::write(schema, &rows, file)?;
        rename(tmp_path, data_path).map_storage_err()
    }
}
