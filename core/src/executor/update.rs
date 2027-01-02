use {
    super::{
        context::{RowContext, StatementContext},
        evaluate::evaluate,
        unique::create_unique_constraints,
    },
    crate::{
        ast::{ColumnUniqueOption, ForeignKey},
        data::{Key, Row, Value},
        plan::{AssignmentPlan, ColumnDefPlan},
        result::Result,
        store::{GStore, ScanColumns},
    },
    serde::Serialize,
    std::{borrow::Cow, collections::HashSet, fmt::Debug, rc::Rc},
    thiserror::Error,
};

#[derive(Error, Serialize, Debug, PartialEq, Eq)]
pub enum UpdateError {
    #[error("column not found {0}")]
    ColumnNotFound(String),

    #[error("update on primary key is not supported: {0}")]
    UpdateOnPrimaryKeyNotSupported(String),

    #[error("conflict on schema, row data does not fit to schema")]
    ConflictOnSchema,

    #[error("conflict on schemaless row, expected first value to be map")]
    ConflictOnNonMapSchemalessRow,

    #[error(
        "cannot find referenced value on {table_name}.{column_name} with value {referenced_value:?}"
    )]
    CannotFindReferencedValue {
        table_name: String,
        column_name: String,
        referenced_value: String,
    },
}

pub struct Update<'a, T: GStore> {
    storage: &'a T,
    stmt_context: StatementContext<'a>,
    table_name: &'a str,
    fields: &'a [AssignmentPlan],
    column_defs: Option<&'a [ColumnDefPlan]>,
}

impl<'a, T: GStore> Update<'a, T> {
    pub fn new(
        storage: &'a T,
        stmt_context: StatementContext<'a>,
        table_name: &'a str,
        fields: &'a [AssignmentPlan],
        column_defs: Option<&'a [ColumnDefPlan]>,
    ) -> Result<Self> {
        if let Some(column_defs) = column_defs {
            for assignment in fields {
                let AssignmentPlan { id, .. } = assignment;

                if column_defs.iter().all(|col_def| &col_def.name != id) {
                    return Err(UpdateError::ColumnNotFound(id.to_owned()).into());
                } else if column_defs
                    .iter()
                    .any(|ColumnDefPlan { name, unique, .. }| {
                        name == id
                            && matches!(unique, Some(ColumnUniqueOption { is_primary: true }))
                    })
                {
                    return Err(UpdateError::UpdateOnPrimaryKeyNotSupported(id.to_owned()).into());
                }
            }
        }

        Ok(Self {
            storage,
            stmt_context,
            table_name,
            fields,
            column_defs,
        })
    }

    pub fn apply(&self, row: Row, foreign_keys: &[ForeignKey]) -> Result<Row> {
        let context = RowContext::new(self.table_name, Cow::Borrowed(&row), None);
        let context = Some(Rc::new(context));

        let mut assignments = Vec::with_capacity(self.fields.len());
        for assignment in self.fields {
            let AssignmentPlan {
                id,
                value: value_expr,
            } = assignment;
            let evaluated = evaluate(
                self.storage,
                self.stmt_context,
                context.as_ref(),
                None,
                value_expr,
            )?;
            let value = match self.column_defs {
                Some(column_defs) => {
                    let ColumnDefPlan {
                        data_type,
                        nullable,
                        ..
                    } = column_defs
                        .iter()
                        .find(|column_def| id == &column_def.name)
                        .ok_or(UpdateError::ConflictOnSchema)?;

                    evaluated.try_into_value(data_type, *nullable)?
                }
                None => evaluated.try_into()?,
            };

            if value != Value::Null {
                for foreign_key in foreign_keys {
                    let ForeignKey {
                        referencing_column_name,
                        referenced_table_name,
                        referenced_column_name,
                        ..
                    } = foreign_key;

                    if referencing_column_name != id {
                        continue;
                    }

                    let no_referenced = self
                        .storage
                        .fetch_data(referenced_table_name, &Key::try_from(&value)?)?
                        .is_none();

                    if no_referenced {
                        return Err(UpdateError::CannotFindReferencedValue {
                            table_name: referenced_table_name.to_owned(),
                            column_name: referenced_column_name.to_owned(),
                            referenced_value: String::from(value),
                        }
                        .into());
                    }
                }
            }

            assignments.push((id.as_str(), value));
        }

        let Row { columns, values } = row;

        let values = if self.column_defs.is_none() {
            // Schemaless table: update fields inside the _doc Map
            let mut values = values;
            let Some(Value::Map(map)) = values.first_mut() else {
                return Err(UpdateError::ConflictOnNonMapSchemalessRow.into());
            };

            for (id, value) in assignments {
                map.insert(id.to_owned(), value);
            }
            values
        } else {
            columns
                .iter()
                .zip(values)
                .map(|(column, value)| {
                    assignments
                        .iter()
                        .find_map(|(id, new_value)| (column == id).then_some(new_value.clone()))
                        .unwrap_or(value)
                })
                .collect()
        };

        Ok(Row { columns, values })
    }

    pub(super) fn validate_unique(&self, rows: &[(Key, Row)]) -> Result<()> {
        let Some(column_defs) = self.column_defs else {
            return Ok(());
        };

        let unique_columns = column_defs
            .iter()
            .enumerate()
            .filter(|(_, column)| {
                column.unique.is_some() && self.fields.iter().any(|field| field.id == column.name)
            })
            .map(|(index, column)| (index, column.name.clone()))
            .collect();

        let values = rows.iter().map(|(_, row)| row.values.as_slice());
        let constraints = create_unique_constraints(unique_columns, &values)?;
        if constraints.is_empty() {
            return Ok(());
        }

        // The constraints already hold every target row's final values, so
        // duplicates among the targets are rejected while building them.
        // A target row's old values must not be checked against that set:
        // they are being replaced, and another target row may legitimately
        // take one over (for example, two rows swapping UNIQUE values).
        // Only rows outside the update can still conflict.
        let updated_keys: HashSet<_> = rows.iter().map(|(key, _)| key).collect();
        for stored in self.storage.scan_data(self.table_name, ScanColumns::All)? {
            let (row_key, stored_values) = stored?;
            if updated_keys.contains(&row_key) {
                continue;
            }

            for constraint in &constraints {
                let stored_value = constraint.key_from_row(&stored_values)?;
                constraint.check_duplicate(&stored_value)?;
            }
        }

        Ok(())
    }
}
