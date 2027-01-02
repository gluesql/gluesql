---
sidebar_position: 3
---

# AlterTable

`AlterTable` handles SQL ALTER TABLE statements. Its default methods use `Store` and `StoreMut`. Override them for storage-specific schema changes, such as updating secondary indexes.

It provides six methods:

1. `rename_schema`: Corresponds to the SQL statement `ALTER TABLE {table-name} RENAME TO {other-name};`. This method renames a schema.

2. `rename_column`: Corresponds to the SQL statement `ALTER TABLE {table-name} RENAME COLUMN {col1} TO {col2};`. This method renames a column within a table.

3. `add_column`: Corresponds to the SQL statement `ALTER TABLE {table-name} ADD COLUMN {col} {data-type} {constraints}`. This method adds a new column to a table with specified data type and constraints.

4. `drop_column`: Corresponds to the SQL statement `ALTER TABLE {table-name} DROP COLUMN {col}`. This method removes a column from a table.

5. `add_foreign_key`: Corresponds to the SQL statement `ALTER TABLE {table-name} ADD CONSTRAINT {constraint-name} FOREIGN KEY ({col}) REFERENCES {referenced-table} ({referenced-col});`. This method adds a foreign key constraint to a schema. The executor checks the planned schemas before calling it, and the default implementation revalidates the referencing and referenced columns against the live schemas and validates the existing rows before installing the constraint, so validation and installation happen in a single storage call. A storage that serializes calls, such as one holding a write lock, should keep that lock across the whole call.

6. `insert_schema_with_foreign_key`: Persists a schema whose only change is an added foreign key. The default implementation restores the existing rows after `insert_schema`. Override it when `insert_schema` truncates a data file, changes the on disk data format, or resets table metadata, so the schema is updated without touching the rows.

```rust
pub trait AlterTable: Store + StoreMut {
    fn rename_schema(&mut self, table_name: &str, new_table_name: &str) -> Result<()>;

    fn rename_column(
        &mut self,
        table_name: &str,
        old_column_name: &str,
        new_column_name: &str,
    ) -> Result<()>;

    fn add_column(&mut self, table_name: &str, column_def: &ColumnDef) -> Result<()>;

    fn drop_column(
        &mut self,
        table_name: &str,
        column_name: &str,
        if_exists: bool,
    ) -> Result<()>;

    fn add_foreign_key(&mut self, table_name: &str, foreign_key: &ForeignKey) -> Result<()>;

    fn insert_schema_with_foreign_key(&mut self, schema: &Schema) -> Result<()>;
}
```
