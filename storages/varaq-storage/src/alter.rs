//! `ALTER TABLE`. Renames touch only the schema entry: rows are filed under the table's id and
//! hold their values by position. Adding or dropping a column rewrites every row.

use {
    crate::{
        VaraqStorage,
        core::{Result, encode_row},
        error::StorageError,
    },
    gluesql_core::{
        ast::{ColumnDef, Expr, Function},
        data::Value,
        store::AlterTableError,
    },
};

impl VaraqStorage<'_> {
    pub(crate) fn rename_table(&mut self, table_name: &str, new_table_name: &str) -> Result<()> {
        let entry = self
            .table(table_name)?
            .ok_or_else(|| AlterTableError::TableNotFound(table_name.to_owned()))?;
        // GlueSQL does not check the new name; taking it would orphan the other table's rows.
        if self.table(new_table_name)?.is_some() {
            return Err(StorageError::RenameTargetTableExists(
                new_table_name.to_owned(),
            ));
        }
        let mut schema = entry.schema.clone();
        new_table_name.clone_into(&mut schema.table_name);
        self.remove_table(table_name)?;
        self.put_table(entry.id, &schema)
    }

    pub(crate) fn rename_table_column(
        &mut self,
        table_name: &str,
        old_name: &str,
        new_name: &str,
    ) -> Result<()> {
        let entry = self
            .table(table_name)?
            .ok_or_else(|| AlterTableError::TableNotFound(table_name.to_owned()))?;
        let mut schema = entry.schema.clone();
        let columns = schema
            .column_defs
            .as_mut()
            .ok_or_else(|| AlterTableError::SchemalessTableFound(table_name.to_owned()))?;
        if columns.iter().any(|column| column.name == new_name) {
            return Err(AlterTableError::AlreadyExistingColumn(new_name.to_owned()).into());
        }
        let column = columns
            .iter_mut()
            .find(|column| column.name == old_name)
            .ok_or(AlterTableError::RenamingColumnNotFound)?;
        new_name.clone_into(&mut column.name);
        for index in &mut schema.indexes {
            rename_in_expr(&mut index.expr, old_name, new_name)?;
        }
        self.put_table(entry.id, &schema)
    }

    pub(crate) fn add_table_column(
        &mut self,
        table_name: &str,
        column: &ColumnDef,
        default: &Value,
    ) -> Result<()> {
        let entry = self
            .table(table_name)?
            .ok_or_else(|| AlterTableError::TableNotFound(table_name.to_owned()))?;
        let mut schema = entry.schema.clone();
        let columns = schema
            .column_defs
            .as_mut()
            .ok_or_else(|| AlterTableError::SchemalessTableFound(table_name.to_owned()))?;
        if columns.iter().any(|existing| existing.name == column.name) {
            return Err(AlterTableError::AlreadyExistingColumn(column.name.clone()).into());
        }
        columns.push(column.clone());
        self.rewrite_rows(entry.id, |row| {
            row.push(default.clone());
            Ok(())
        })?;
        self.put_table(entry.id, &schema)
    }

    pub(crate) fn drop_table_column(
        &mut self,
        table_name: &str,
        column_name: &str,
        if_exists: bool,
    ) -> Result<()> {
        let entry = self
            .table(table_name)?
            .ok_or_else(|| AlterTableError::TableNotFound(table_name.to_owned()))?;
        let mut schema = entry.schema.clone();
        let columns = schema
            .column_defs
            .as_mut()
            .ok_or_else(|| AlterTableError::SchemalessTableFound(table_name.to_owned()))?;
        let Some(position) = columns.iter().position(|column| column.name == column_name) else {
            if if_exists {
                return Ok(());
            }
            return Err(AlterTableError::DroppingColumnNotFound(column_name.to_owned()).into());
        };
        columns.remove(position);
        self.rewrite_rows(entry.id, |row| {
            if position >= row.len() {
                return Err(StorageError::ConflictDroppingColumnIndex(position));
            }
            row.remove(position);
            Ok(())
        })?;
        self.put_table(entry.id, &schema)
    }

    fn rewrite_rows(
        &mut self,
        table: u32,
        mut change: impl FnMut(&mut Vec<Value>) -> Result<()>,
    ) -> Result<()> {
        let rows = self.rows_of(table)?;
        let tx = self.writer()?;
        for (stored_key, (key, mut row)) in rows {
            change(&mut row)?;
            tx.insert(&stored_key, &encode_row(&key, &row)?)?;
        }
        Ok(())
    }
}

/// Renames a column where an index expression names it. Refuses expressions that `GlueSQL`'s
/// planner does not accept in an index.
fn rename_in_expr(expr: &mut Expr, old_name: &str, new_name: &str) -> Result<()> {
    match expr {
        Expr::Identifier(name) if name == old_name => new_name.clone_into(name),
        Expr::Identifier(_) | Expr::Literal(_) | Expr::TypedString { .. } => {}
        Expr::Nested(inner) | Expr::UnaryOp { expr: inner, .. } => {
            rename_in_expr(inner, old_name, new_name)?;
        }
        Expr::BinaryOp { left, right, .. } => {
            rename_in_expr(left, old_name, new_name)?;
            rename_in_expr(right, old_name, new_name)?;
        }
        Expr::Function(function) => match function.as_mut() {
            Function::Cast { expr: inner, .. } => rename_in_expr(inner, old_name, new_name)?,
            _ => return Err(StorageError::ConflictRenamingIndexExpression),
        },
        _ => return Err(StorageError::ConflictRenamingIndexExpression),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use {
        crate::{Database, Options, StorageError, core::encode_row, keys},
        gluesql_core::{
            ast::{Expr, OrderByExpr},
            data::{Key, Value},
            prelude::Glue,
            store::{IndexMut, Transaction},
        },
    };

    fn database() -> Database {
        Database::in_memory(Options {
            workers: 1,
            pool_pages: 64,
            ..Options::default()
        })
        .unwrap()
    }

    #[test]
    fn dropping_a_column_a_row_does_not_have_is_a_conflict() {
        let database = database();
        let mut glue = Glue::new(database.connect().unwrap());
        glue.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)")
            .unwrap();

        // A row with one value where the schema has three.
        let storage = &mut glue.storage;
        let table = storage.table("item").unwrap().unwrap().id;
        let key = Key::I64(1);
        let row = encode_row(&key, &[Value::I64(1)]).unwrap();
        storage.begin(false).unwrap();
        storage
            .writer()
            .unwrap()
            .insert(&keys::row(table, &key.to_cmp_be_bytes().unwrap()), &row)
            .unwrap();

        assert!(matches!(
            storage.drop_table_column("item", "b", false),
            Err(StorageError::ConflictDroppingColumnIndex(2))
        ));
    }

    #[test]
    fn renaming_a_column_in_an_unsupported_index_expression_is_a_conflict() {
        let database = database();
        let mut glue = Glue::new(database.connect().unwrap());
        glue.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();

        // GlueSQL's planner refuses a function other than CAST in an index; a direct call does not.
        let storage = &mut glue.storage;
        let upper = OrderByExpr {
            expr: Expr::Function(Box::new(gluesql_core::ast::Function::Upper(
                Expr::Identifier("name".to_owned()),
            ))),
            asc: None,
        };
        storage.begin(false).unwrap();
        storage.create_index("item", "item_upper", &upper).unwrap();

        assert!(matches!(
            storage.rename_table_column("item", "name", "title"),
            Err(StorageError::ConflictRenamingIndexExpression)
        ));
    }
}
