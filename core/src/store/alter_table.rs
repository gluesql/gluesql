use {
    super::{ScanColumns, Store, StoreMut},
    crate::{
        ast::{ColumnDef, ColumnUniqueOption, DataType, ForeignKey},
        data::{Key, Schema, Value},
        result::Result,
    },
    serde::Serialize,
    std::fmt::Debug,
    thiserror::Error,
};

#[derive(Error, Serialize, Debug, PartialEq, Eq)]
pub enum AlterTableError {
    #[error("Table not found: {0}")]
    TableNotFound(String),

    #[error("Renaming column not found")]
    RenamingColumnNotFound,

    #[error("Already existing column: {0}")]
    AlreadyExistingColumn(String),

    #[error("Dropping column not found: {0}")]
    DroppingColumnNotFound(String),

    #[error("Schemaless table does not support ALTER TABLE: {0}")]
    SchemalessTableFound(String),

    #[error("Already existing constraint: {0}")]
    AlreadyExistingConstraint(String),

    #[error("Referenced table not found: {0}")]
    ReferencedTableNotFound(String),

    #[error("Referencing column not found: {0}")]
    ReferencingColumnNotFound(String),

    #[error("referenced column not found: {0}")]
    ReferencedColumnNotFound(String),

    #[error(
        "referencing column '{referencing_column}' of data type '{referencing_column_type}' does not match referenced column '{referenced_column}' of data type '{referenced_column_type}'"
    )]
    ForeignKeyDataTypeMismatch {
        referencing_column: String,
        referencing_column_type: DataType,
        referenced_column: String,
        referenced_column_type: DataType,
    },

    #[error(
        "referenced column '{referenced_table}.{referenced_column}' is not unique, cannot be used as foreign key"
    )]
    ReferencingNonPKColumn {
        referenced_table: String,
        referenced_column: String,
    },

    #[error(
        "cannot find referenced value on {table_name}.{column_name} with value {referenced_value:?}"
    )]
    CannotFindReferencedValue {
        table_name: String,
        column_name: String,
        referenced_value: String,
    },

    #[error("conflict! storage row has no column on index {0}")]
    ConflictOnStorageColumnIndex(usize),
}

pub trait AlterTable: Store + StoreMut {
    fn rename_schema(&mut self, table_name: &str, new_table_name: &str) -> Result<()> {
        let mut schema = self
            .fetch_schema(table_name)?
            .ok_or_else(|| AlterTableError::TableNotFound(table_name.to_owned()))?;
        new_table_name.clone_into(&mut schema.table_name);
        self.insert_schema(&schema)?;

        let rows = self
            .scan_data(table_name, ScanColumns::All)?
            .collect::<Result<Vec<_>>>()?;

        self.insert_data(new_table_name, rows)?;
        self.delete_schema(table_name)
    }

    fn rename_column(
        &mut self,
        table_name: &str,
        old_column_name: &str,
        new_column_name: &str,
    ) -> Result<()> {
        let mut schema = self
            .fetch_schema(table_name)?
            .ok_or_else(|| AlterTableError::TableNotFound(table_name.to_owned()))?;

        let column_defs = schema
            .column_defs
            .as_mut()
            .ok_or_else(|| AlterTableError::SchemalessTableFound(table_name.to_owned()))?;

        if column_defs
            .iter()
            .any(|column_def| column_def.name == new_column_name)
        {
            return Err(AlterTableError::AlreadyExistingColumn(new_column_name.to_owned()).into());
        }

        new_column_name.clone_into(
            &mut column_defs
                .iter_mut()
                .find(|column_def| column_def.name == old_column_name)
                .ok_or(AlterTableError::RenamingColumnNotFound)?
                .name,
        );

        let rows = self
            .scan_data(table_name, ScanColumns::All)?
            .collect::<Result<Vec<_>>>()?;

        self.insert_schema(&schema)?;
        self.insert_data(table_name, rows)
    }

    fn add_column(
        &mut self,
        table_name: &str,
        column_def: &ColumnDef,
        default_value: Value,
    ) -> Result<()> {
        let mut schema = self
            .fetch_schema(table_name)?
            .ok_or_else(|| AlterTableError::TableNotFound(table_name.to_owned()))?;

        let column_defs = schema
            .column_defs
            .as_mut()
            .ok_or_else(|| AlterTableError::SchemalessTableFound(table_name.to_owned()))?;

        if column_defs.iter().any(|def| def.name == column_def.name) {
            return Err(AlterTableError::AlreadyExistingColumn(column_def.name.clone()).into());
        }

        column_defs.push(column_def.clone());

        let rows = self
            .scan_data(table_name, ScanColumns::All)?
            .map(|row| {
                let (key, mut values) = row?;
                let default_value = default_value.clone();

                values.push(default_value);
                Ok((key, values))
            })
            .collect::<Result<Vec<_>>>()?;

        self.insert_schema(&schema)?;
        self.insert_data(table_name, rows)
    }

    fn drop_column(&mut self, table_name: &str, column_name: &str, if_exists: bool) -> Result<()> {
        let mut schema = self
            .fetch_schema(table_name)?
            .ok_or_else(|| AlterTableError::TableNotFound(table_name.to_owned()))?;

        let column_defs = schema
            .column_defs
            .as_mut()
            .ok_or_else(|| AlterTableError::SchemalessTableFound(table_name.to_owned()))?;

        let i = match column_defs
            .iter()
            .position(|column_def| column_def.name == column_name)
        {
            Some(i) => i,
            None if if_exists => return Ok(()),
            None => {
                return Err(AlterTableError::DroppingColumnNotFound(column_name.to_owned()).into());
            }
        };

        column_defs.retain(|column_def| column_def.name != column_name);

        let rows = self
            .scan_data(table_name, ScanColumns::All)?
            .map(|row| {
                let (key, mut values) = row?;
                values.remove(i);
                Ok((key, values))
            })
            .collect::<Result<Vec<_>>>()?;

        self.insert_schema(&schema)?;
        self.insert_data(table_name, rows)
    }

    /// Validates the foreign key against the live schemas and the
    /// existing rows, then installs it.
    ///
    /// The schemas are fetched again here instead of trusting the ones
    /// from statement planning, because a prepared statement can be
    /// executed after the referencing or referenced table changed: the
    /// referenced column may have been renamed, its type may no longer
    /// match the referencing column, or it may no longer be the primary
    /// key. Validation and installation happen in this single storage
    /// call so a storage that serializes calls, such as a shared in
    /// memory storage holding its write lock, cannot install the
    /// constraint over a schema or row written between the check and
    /// the schema update. The executor also checks the planned schemas
    /// first so a fresh statement reports the usual alter errors.
    fn add_foreign_key(&mut self, table_name: &str, foreign_key: &ForeignKey) -> Result<()> {
        let mut schema = self
            .fetch_schema(table_name)?
            .ok_or_else(|| AlterTableError::TableNotFound(table_name.to_owned()))?;

        let (referencing_index, referencing_data_type) = schema
            .column_defs
            .as_ref()
            .ok_or_else(|| AlterTableError::SchemalessTableFound(table_name.to_owned()))?
            .iter()
            .enumerate()
            .find(|(_, column_def)| column_def.name == foreign_key.referencing_column_name)
            .map(|(index, column_def)| (index, column_def.data_type.clone()))
            .ok_or_else(|| {
                AlterTableError::ReferencingColumnNotFound(
                    foreign_key.referencing_column_name.clone(),
                )
            })?;

        if schema
            .foreign_keys
            .iter()
            .any(|existing| existing.name == foreign_key.name)
        {
            return Err(
                AlterTableError::AlreadyExistingConstraint(foreign_key.name.clone()).into(),
            );
        }

        let referenced_schema = self
            .fetch_schema(&foreign_key.referenced_table_name)?
            .ok_or_else(|| {
                AlterTableError::ReferencedTableNotFound(foreign_key.referenced_table_name.clone())
            })?;

        let referenced_column_defs = referenced_schema.column_defs.as_deref();

        let referenced_column_def = referenced_column_defs
            .and_then(|column_defs| {
                column_defs
                    .iter()
                    .find(|column_def| column_def.name == foreign_key.referenced_column_name)
            })
            .ok_or_else(|| {
                AlterTableError::ReferencedColumnNotFound(
                    foreign_key.referenced_column_name.clone(),
                )
            })?;

        if referencing_data_type != referenced_column_def.data_type {
            return Err(AlterTableError::ForeignKeyDataTypeMismatch {
                referencing_column: foreign_key.referencing_column_name.clone(),
                referencing_column_type: referencing_data_type,
                referenced_column: foreign_key.referenced_column_name.clone(),
                referenced_column_type: referenced_column_def.data_type.clone(),
            }
            .into());
        }

        // Referenced rows are looked up by storage key, which is built
        // from the first primary key column. A later primary key column
        // cannot be used as the referenced column.
        let is_storage_key = referenced_column_defs
            .and_then(|column_defs| {
                column_defs.iter().find(|column_def| {
                    column_def.unique == Some(ColumnUniqueOption { is_primary: true })
                })
            })
            .is_some_and(|primary| primary.name == foreign_key.referenced_column_name);

        if !is_storage_key {
            return Err(AlterTableError::ReferencingNonPKColumn {
                referenced_table: foreign_key.referenced_table_name.clone(),
                referenced_column: foreign_key.referenced_column_name.clone(),
            }
            .into());
        }

        for row in self.scan_data(table_name, ScanColumns::All)? {
            let (_, values) = row?;
            let value = values.get(referencing_index).ok_or(
                AlterTableError::ConflictOnStorageColumnIndex(referencing_index),
            )?;

            if value == &Value::Null {
                continue;
            }

            let no_referenced = self
                .fetch_data(&foreign_key.referenced_table_name, &Key::try_from(value)?)?
                .is_none();

            if no_referenced {
                return Err(AlterTableError::CannotFindReferencedValue {
                    table_name: foreign_key.referenced_table_name.clone(),
                    column_name: foreign_key.referenced_column_name.clone(),
                    referenced_value: String::from(value),
                }
                .into());
            }
        }

        schema.foreign_keys.push(foreign_key.clone());
        self.insert_schema_with_foreign_key(&schema)
    }

    /// Persists a schema whose only change is an added foreign key.
    ///
    /// The default implementation restores the existing rows after
    /// `insert_schema`, because some storages discard rows when a schema is
    /// inserted. Storages where `insert_schema` truncates a data file,
    /// changes the on disk data format, or resets table metadata should
    /// override this method to update the schema without touching the rows.
    fn insert_schema_with_foreign_key(&mut self, schema: &Schema) -> Result<()> {
        let rows = self
            .scan_data(&schema.table_name, ScanColumns::All)?
            .collect::<Result<Vec<_>>>()?;

        self.insert_schema(schema)?;
        self.insert_data(&schema.table_name, rows)
    }
}
