use {
    super::{
        Payload, Referencing,
        fetch::{fetch, fetch_columns, fetch_referencings},
    },
    crate::{
        ast::{BinaryOperator, ForeignKey, ReferentialAction},
        data::{Key, Row, Value},
        executor::context::StatementContext,
        plan::ExprPlan,
        result::Result,
        store::{GStore, GStoreMut},
    },
    serde::Serialize,
    std::{collections::HashSet, rc::Rc},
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
    // Self-references are checked after every row to delete is known, so a referencing row
    // deleted by the same statement doesn't block it. Only the referenced values are kept.
    let mut self_references = referencings
        .iter()
        .filter(|(referencing, _)| referencing.table_name == table_name)
        .map(|(referencing, columns)| (referencing, columns, Vec::new()))
        .collect::<Vec<_>>();
    for item in fetch(storage, stmt_context, table_name, columns, selection)? {
        let (key, row) = item?;

        for (referencing, columns) in &referencings {
            if referencing.table_name != table_name {
                let value = referenced_value(&row, referencing)?;
                check_referencing(storage, stmt_context, referencing, columns, value)?;
            }
        }
        for (referencing, _, values) in &mut self_references {
            values.push(referenced_value(&row, referencing)?);
        }

        keys.push(key);
    }

    if !self_references.is_empty() {
        let deleting = keys.iter().collect::<HashSet<_>>();
        for (referencing, columns, values) in self_references {
            check_self_referencing(
                storage,
                stmt_context,
                referencing,
                columns,
                values,
                &deleting,
            )?;
        }
    }
    let num_keys = keys.len();

    storage
        .delete_data(table_name, keys)
        .map(|()| Payload::Delete(num_keys))
}

fn referenced_value(row: &Row, referencing: &Referencing) -> Result<Value> {
    let referenced_column_name = &referencing.foreign_key.referenced_column_name;

    row.get_value(referenced_column_name)
        .cloned()
        .ok_or_else(|| DeleteError::ValueNotFound(referenced_column_name.clone()).into())
}

fn check_referencing<T: GStore>(
    storage: &T,
    stmt_context: StatementContext<'_>,
    referencing: &Referencing,
    columns: &Rc<[String]>,
    value: Value,
) -> Result<()> {
    let Referencing {
        table_name,
        foreign_key,
    } = referencing;
    let expr = &ExprPlan::BinaryOp {
        left: Box::new(ExprPlan::Identifier(
            foreign_key.referencing_column_name.clone(),
        )),
        op: BinaryOperator::Eq,
        right: Box::new(ExprPlan::Value(value)),
    };

    let referencing_row = fetch(
        storage,
        stmt_context,
        table_name,
        Rc::clone(columns),
        Some(expr),
    )?
    .next()
    .transpose()?;

    match referencing_row {
        Some(_) => reject_referenced(referencing),
        None => Ok(()),
    }
}

/// Checks all the deleted values against the surviving rows of the same table in a single scan.
fn check_self_referencing<T: GStore>(
    storage: &T,
    stmt_context: StatementContext<'_>,
    referencing: &Referencing,
    columns: &Rc<[String]>,
    values: Vec<Value>,
    deleting: &HashSet<&Key>,
) -> Result<()> {
    // Both columns of a foreign key have the same data type, so equal values have equal keys.
    let values = values
        .into_iter()
        .filter(|value| !value.is_null())
        .map(Key::try_from)
        .collect::<Result<HashSet<_>>>()?;
    if values.is_empty() {
        return Ok(());
    }

    let referencing_column_name = &referencing.foreign_key.referencing_column_name;

    for item in fetch(
        storage,
        stmt_context,
        &referencing.table_name,
        Rc::clone(columns),
        None,
    )? {
        let (key, row) = item?;
        if deleting.contains(&key) {
            continue;
        }

        let value = row
            .get_value(referencing_column_name)
            .ok_or_else(|| DeleteError::ValueNotFound(referencing_column_name.clone()))?;
        if !value.is_null() && values.contains(&Key::try_from(value)?) {
            return reject_referenced(referencing);
        }
    }

    Ok(())
}

fn reject_referenced(referencing: &Referencing) -> Result<()> {
    let Referencing {
        table_name,
        foreign_key:
            ForeignKey {
                referencing_column_name,
                on_delete,
                ..
            },
    } = referencing;

    match on_delete {
        ReferentialAction::NoAction => Err(DeleteError::ReferencingColumnExists(format!(
            "{table_name}.{referencing_column_name}"
        ))
        .into()),
    }
}
