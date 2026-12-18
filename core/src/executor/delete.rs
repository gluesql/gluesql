use {
    super::{
        Payload, Referencing,
        fetch::{fetch, fetch_columns, fetch_referencings},
    },
    crate::{
        ast::{BinaryOperator, ForeignKey, ReferentialAction},
        data::Key,
        executor::context::StatementContext,
        plan::ExprPlan,
        result::Result,
        store::{GStore, GStoreMut},
    },
    serde::Serialize,
    std::rc::Rc,
    thiserror::Error as ThisError,
};

#[derive(ThisError, Serialize, Debug, PartialEq, Eq)]
pub enum DeleteError {
    #[error("referencing column exists: {0}")]
    ReferencingColumnExists(String),

    #[error("Value not found on column: {0}")]
    ValueNotFound(String),
}

pub fn delete<T: GStore + GStoreMut>(
    storage: &mut T,
    stmt_context: StatementContext<'_>,
    table_name: &str,
    selection: Option<&ExprPlan>,
    primary_key: Option<&Key>,
) -> Result<Payload> {
    let columns = Rc::from(fetch_columns(stmt_context, table_name)?);
    let referencings = fetch_referencings(stmt_context.schema_map, table_name)
        .into_iter()
        .map(|referencing| {
            fetch_columns(stmt_context, &referencing.table_name)
                .map(Rc::from)
                .map(|columns| (referencing, columns))
        })
        .collect::<Result<Vec<_>>>()?;

    let mut keys = Vec::new();
    for item in fetch(
        storage,
        stmt_context,
        table_name,
        columns,
        selection,
        primary_key,
    )? {
        let (key, row) = item?;

        for (referencing, columns) in &referencings {
            let Referencing {
                table_name: referencing_table_name,
                foreign_key:
                    ForeignKey {
                        referencing_column_name,
                        referenced_column_name,
                        on_delete,
                        ..
                    },
            } = referencing;

            let value = row
                .get_value(referenced_column_name)
                .ok_or(DeleteError::ValueNotFound(referenced_column_name.clone()))?
                .clone();

            let expr = &ExprPlan::BinaryOp {
                left: Box::new(ExprPlan::Identifier(referencing_column_name.clone())),
                op: BinaryOperator::Eq,
                right: Box::new(ExprPlan::Value(value)),
            };

            let mut referencing_rows = fetch(
                storage,
                stmt_context,
                referencing_table_name,
                Rc::clone(columns),
                Some(expr),
                None,
            )?;

            let referencing_row_exists = referencing_rows.next().transpose()?.is_some();
            if referencing_row_exists && on_delete == &ReferentialAction::NoAction {
                return Err(DeleteError::ReferencingColumnExists(format!(
                    "{referencing_table_name}.{referencing_column_name}"
                ))
                .into());
            }
        }

        keys.push(key);
    }
    let num_keys = keys.len();

    storage
        .delete_data(table_name, keys)
        .map(|()| Payload::Delete(num_keys))
}
