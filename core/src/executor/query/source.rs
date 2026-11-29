mod derived;
mod dictionary;
mod native;
mod series;
mod table;

use {
    super::{QueryError, SelectedRows, SelectedSources, SourceColumns},
    crate::{
        data::Row,
        executor::context::{RowContext, StatementContext},
        plan::SourcePlan,
        result::Result,
        store::GStore,
    },
    std::{borrow::Cow, rc::Rc},
};

pub(super) struct PreparedSource<'a> {
    pub(super) output: SourceColumns<'a>,
    rows: Box<dyn Fn(Option<Rc<RowContext<'a>>>) -> Result<SourceRows<'a>> + 'a>,
}

pub(super) struct SourceRows<'a> {
    source: SourceColumns<'a>,
    pub(super) rows: Box<dyn Iterator<Item = Result<Row>> + 'a>,
}

fn apply_column_aliases(
    alias_name: &str,
    original_names: &[String],
    alias_columns: &[String],
) -> Result<Vec<String>> {
    if alias_columns.len() > original_names.len() {
        return Err(QueryError::TooManyColumnAliases(
            alias_name.to_owned(),
            original_names.len(),
            alias_columns.len(),
        )
        .into());
    }

    Ok(alias_columns
        .iter()
        .chain(&original_names[alias_columns.len()..])
        .cloned()
        .collect())
}

pub(super) fn execute<'a, T: GStore>(
    storage: &'a T,
    stmt_context: StatementContext<'a>,
    source: &'a SourcePlan,
) -> Result<PreparedSource<'a>> {
    match source {
        SourcePlan::Native(native) => Ok(native::execute(storage, native)),
        SourcePlan::Table(table) => table::execute(storage, stmt_context, table),
        SourcePlan::Derived(derived) => derived::execute(storage, stmt_context, derived),
        SourcePlan::Series(series) => series::execute(storage, stmt_context, series),
        SourcePlan::Dictionary(dictionary) => dictionary::execute(storage, dictionary),
    }
}

impl<'a> PreparedSource<'a> {
    pub(super) fn rows(
        &self,
        evaluation_context: Option<Rc<RowContext<'a>>>,
    ) -> Result<SourceRows<'a>> {
        (self.rows)(evaluation_context)
    }
}

impl<'a> SourceRows<'a> {
    pub(super) fn into_selected(
        self,
        next_context: Option<Rc<RowContext<'a>>>,
    ) -> SelectedRows<'a> {
        let Self { source, rows } = self;
        let alias = source.alias;
        let names = Rc::clone(&source.names);
        let rows = rows.map(move |row| {
            row.map(|mut row| {
                row.columns = Rc::clone(&names);
                Rc::new(RowContext::new(
                    alias,
                    Cow::Owned(row),
                    next_context.as_ref().map(Rc::clone),
                ))
            })
        });

        SelectedRows {
            sources: SelectedSources {
                base: source,
                joined: Vec::new(),
            },
            rows: Box::new(rows),
        }
    }
}
