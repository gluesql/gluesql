use {
    super::{
        context::{RowContext, StatementContext},
        filter::check_expr,
    },
    crate::{
        data::{Key, Row, SCHEMALESS_DOC_COLUMN},
        executor::Referencing,
        plan::{ExprPlan, SchemaMap},
        result::Result,
        store::{GStore, RowIter, ScanColumns},
    },
    serde::Serialize,
    std::{borrow::Cow, fmt::Debug, rc::Rc},
    thiserror::Error as ThisError,
};

pub type KeyedRows<'a> = Box<dyn Iterator<Item = Result<(Key, Row)>> + 'a>;

#[derive(ThisError, Serialize, Debug, PartialEq, Eq)]
pub enum FetchError {
    #[error("table not found: {0}")]
    TableNotFound(String),
}

pub fn fetch<'a, T: GStore>(
    storage: &'a T,
    stmt_context: StatementContext<'a>,
    table_name: &'a str,
    columns: Rc<[String]>,
    where_clause: Option<&'a ExprPlan>,
    primary_key: Option<&Key>,
) -> Result<KeyedRows<'a>> {
    let rows: RowIter<'a> = match primary_key {
        None => storage.scan_data(table_name, ScanColumns::All)?,
        Some(key) => {
            let row = storage
                .fetch_data(table_name, key)?
                .map(|values| (key.clone(), values));
            Box::new(row.into_iter().map(Ok))
        }
    };
    let rows = rows.filter_map(move |row| {
        let (key, values) = match row {
            Ok(row) => row,
            Err(error) => return Some(Err(error)),
        };
        let row = Row {
            columns: Rc::clone(&columns),
            values,
        };

        match where_clause {
            Some(expr) => {
                let context = RowContext::new(table_name, Cow::Borrowed(&row), None);
                let context = Rc::new(context);
                match check_expr(storage, stmt_context, Some(&context), None, expr) {
                    Ok(true) => Some(Ok((key, row))),
                    Ok(false) => None,
                    Err(error) => Some(Err(error)),
                }
            }
            None => Some(Ok((key, row))),
        }
    });

    Ok(Box::new(rows))
}

pub fn fetch_columns(stmt_context: StatementContext<'_>, table_name: &str) -> Result<Vec<String>> {
    let columns = stmt_context
        .schema_map
        .get(table_name)
        .ok_or_else(|| FetchError::TableNotFound(table_name.to_owned()))?
        .column_defs
        .as_ref()
        .map_or_else(
            || vec![SCHEMALESS_DOC_COLUMN.to_owned()],
            |column_defs| {
                column_defs
                    .iter()
                    .map(|column_def| column_def.name.clone())
                    .collect()
            },
        );

    Ok(columns)
}

pub fn fetch_referencings(schema_map: &SchemaMap, table_name: &str) -> Vec<Referencing> {
    schema_map
        .iter()
        .flat_map(|(name, schema)| {
            schema
                .foreign_keys
                .iter()
                .filter(move |foreign_key| {
                    foreign_key.referenced_table_name == table_name && name != table_name
                })
                .map(move |foreign_key| Referencing {
                    table_name: name.clone(),
                    foreign_key: foreign_key.clone(),
                })
        })
        .collect()
}
