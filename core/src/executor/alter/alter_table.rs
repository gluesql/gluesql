use {
    super::{AlterError, Referencing, table::validate_foreign_key, validate_column_def},
    crate::{
        ast::{Expr, ForeignKey, Function},
        data::{SchemaIndex, Value},
        executor::{context::StatementContext, evaluate_stateless, fetch::fetch_referencings},
        plan::{AlterTableOperationPlan, SchemaPlan},
        result::Result,
        store::{GStore, GStoreMut},
    },
};

pub fn alter_table<T: GStore + GStoreMut>(
    storage: &mut T,
    stmt_context: StatementContext<'_>,
    table_name: &str,
    operation: &AlterTableOperationPlan,
) -> Result<()> {
    if let AlterTableOperationPlan::RenameColumn {
        old_column_name: column_name,
        ..
    }
    | AlterTableOperationPlan::DropColumn { column_name, .. } = operation
    {
        if let Some(schema) = stmt_context.schema_map.get(table_name) {
            let referencing_foreign_key = schema
                .foreign_keys
                .iter()
                .find(|foreign_key| column_name == &foreign_key.referencing_column_name)
                .cloned();

            if let Some(foreign_key) = referencing_foreign_key {
                return Err(AlterError::CannotAlterReferencingColumn {
                    referencing: Referencing {
                        table_name: table_name.to_owned(),
                        foreign_key,
                    },
                }
                .into());
            }
        }

        let referencings = fetch_referencings(stmt_context.schema_map, table_name);
        let referencing = referencings
            .into_iter()
            .find(|Referencing { foreign_key, .. }| {
                column_name == &foreign_key.referenced_column_name
            });

        if let Some(referencing) = referencing {
            return Err(AlterError::CannotAlterReferencedColumn { referencing }.into());
        }
    }

    match operation {
        AlterTableOperationPlan::RenameTable {
            table_name: new_table_name,
        } => storage.rename_schema(table_name, new_table_name),
        AlterTableOperationPlan::RenameColumn {
            old_column_name,
            new_column_name,
        } => storage.rename_column(table_name, old_column_name, new_column_name),
        AlterTableOperationPlan::AddColumn { column_def } => {
            validate_column_def(column_def)?;

            let default_value = match (&column_def.default, column_def.nullable) {
                (Some(default), _) => evaluate_stateless(None, default.planned())?
                    .try_into_value(&column_def.data_type, column_def.nullable)?,
                (None, true) => Value::Null,
                (None, false) => {
                    return Err(AlterError::DefaultValueRequired(column_def.to_column_def()).into());
                }
            };

            storage.add_column(table_name, &column_def.to_column_def(), default_value)
        }
        AlterTableOperationPlan::DropColumn {
            column_name,
            if_exists,
        } => {
            let Some(SchemaPlan { indexes, .. }) = stmt_context.schema_map.get(table_name) else {
                return Err(AlterError::TableNotFound(table_name.to_owned()).into());
            };

            let indexes = indexes
                .iter()
                .filter(|SchemaIndex { expr, .. }| find_column(expr, column_name))
                .map(|SchemaIndex { name, .. }| name);

            for index_name in indexes {
                storage.drop_index(table_name, index_name)?;
            }

            storage.drop_column(table_name, column_name, *if_exists)
        }
        AlterTableOperationPlan::AddForeignKey { foreign_key } => {
            add_foreign_key(storage, stmt_context, table_name, foreign_key)
        }
    }
}

fn add_foreign_key<T: GStore + GStoreMut>(
    storage: &mut T,
    stmt_context: StatementContext<'_>,
    table_name: &str,
    foreign_key: &ForeignKey,
) -> Result<()> {
    let schema = stmt_context
        .schema_map
        .get(table_name)
        .ok_or_else(|| AlterError::TableNotFound(table_name.to_owned()))?;

    let referenced_schema = stmt_context
        .schema_map
        .get(&foreign_key.referenced_table_name)
        .ok_or_else(|| {
            AlterError::ReferencedTableNotFound(foreign_key.referenced_table_name.clone())
        })?;

    validate_foreign_key(
        foreign_key,
        schema.column_defs.as_deref(),
        referenced_schema.column_defs.as_deref(),
    )?;

    // The check above uses the planned schemas. The storage call
    // revalidates against the live schemas and the existing rows, so a
    // prepared statement executed after a schema change, or a write
    // racing on a storage that serializes calls, cannot install a
    // constraint the current tables would reject.
    storage.add_foreign_key(table_name, foreign_key)
}

fn find_column(expr: &Expr, column_name: &str) -> bool {
    let find = |expr| find_column(expr, column_name);

    match expr {
        Expr::Identifier(ident) => ident == column_name,
        Expr::Nested(expr) | Expr::UnaryOp { expr, .. } => find(expr),
        Expr::BinaryOp { left, right, .. } => find(left) || find(right),
        Expr::Function(func) => match func.as_ref() {
            Function::Cast { expr, .. } => find(expr),
            _ => false,
        },
        _ => false,
    }
}
