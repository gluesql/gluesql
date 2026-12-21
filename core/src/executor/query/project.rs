mod labels;

use {
    super::{
        SelectedRows, SelectedSources,
        aggregation::{self, AggregatedRows},
        filter, having,
        join::{inner, left_outer},
        source, window,
    },
    crate::{
        data::{Row, SCHEMALESS_DOC_COLUMN, Value},
        executor::{
            context::{
                AggregateContext, AggregateValues, RowContext, StatementContext, WindowValues,
            },
            evaluate::evaluate,
        },
        plan::{ProjectInputPlan, ProjectPlan, ProjectionPlan, SelectItemPlan},
        result::Result,
        store::GStore,
    },
    std::rc::Rc,
};

type ProjectedRow<'a> = (Option<Rc<AggregateValues>>, Option<Rc<RowContext<'a>>>, Row);
type ProjectedIter<'a> = Box<dyn Iterator<Item = Result<ProjectedRow<'a>>> + 'a>;
type ProjectInputIter<'a> =
    Box<dyn Iterator<Item = Result<(AggregateContext<'a>, Option<Rc<WindowValues>>)>> + 'a>;

pub(super) struct ProjectedRows<'a> {
    pub(super) labels: Vec<String>,
    pub(super) rows: ProjectedIter<'a>,
    pub(super) table_alias: &'a str,
}

pub(super) fn execute<'a, T>(
    storage: &'a T,
    stmt_context: StatementContext<'a>,
    filter_context: Option<Rc<RowContext<'a>>>,
    plan: &'a ProjectPlan,
) -> Result<ProjectedRows<'a>>
where
    T: GStore,
{
    let ProjectPlan { input, projection } = plan;
    let (sources, rows): (SelectedSources<'a>, ProjectInputIter<'a>) = match input {
        ProjectInputPlan::Source(source) => {
            let SelectedRows { sources, rows } = source::execute(storage, stmt_context, source)?
                .rows(filter_context.as_ref().map(Rc::clone))?
                .into_selected(None);
            let rows = rows.map(|context| {
                context.map(|context| {
                    (
                        AggregateContext {
                            aggregated: None,
                            next: Some(context),
                        },
                        None,
                    )
                })
            });

            (sources, Box::new(rows))
        }
        ProjectInputPlan::InnerJoin(join) => {
            let SelectedRows { sources, rows } =
                inner::execute(storage, stmt_context, filter_context.as_ref(), join)?;
            let rows = rows.map(|context| {
                context.map(|context| {
                    (
                        AggregateContext {
                            aggregated: None,
                            next: Some(context),
                        },
                        None,
                    )
                })
            });

            (sources, Box::new(rows))
        }
        ProjectInputPlan::LeftOuterJoin(join) => {
            let SelectedRows { sources, rows } =
                left_outer::execute(storage, stmt_context, filter_context.as_ref(), join)?;
            let rows = rows.map(|context| {
                context.map(|context| {
                    (
                        AggregateContext {
                            aggregated: None,
                            next: Some(context),
                        },
                        None,
                    )
                })
            });

            (sources, Box::new(rows))
        }
        ProjectInputPlan::Filter(filter) => {
            let SelectedRows { sources, rows } =
                filter::execute(storage, stmt_context, filter_context.as_ref(), filter)?;
            let rows = rows.map(|context| {
                context.map(|context| {
                    (
                        AggregateContext {
                            aggregated: None,
                            next: Some(context),
                        },
                        None,
                    )
                })
            });

            (sources, Box::new(rows))
        }
        ProjectInputPlan::Aggregation(aggregation) => {
            let AggregatedRows { sources, rows } =
                aggregation::execute(storage, stmt_context, filter_context.as_ref(), aggregation)?;
            let rows = rows.into_iter().map(|context| Ok((context, None)));

            (sources, Box::new(rows))
        }
        ProjectInputPlan::Having(having) => {
            let AggregatedRows { sources, rows } =
                having::execute(storage, stmt_context, filter_context.as_ref(), having)?;
            let rows = rows.into_iter().map(|context| Ok((context, None)));

            (sources, Box::new(rows))
        }
        ProjectInputPlan::Window(window) => {
            let window::WindowedRows { sources, rows } =
                window::execute(storage, stmt_context, filter_context.as_ref(), window)?;
            let rows = rows.into_iter().map(Ok);

            (sources, Box::new(rows))
        }
    };
    let labels = resolve_labels(&sources, projection)?;
    let table_alias = sources.base.alias;
    let labels = Rc::from(labels);
    let project_labels = Rc::clone(&labels);
    let has_wildcard = matches!(
        projection,
        ProjectionPlan::SelectItems(items)
            if items.iter().any(|item| matches!(
                item,
                SelectItemPlan::Wildcard | SelectItemPlan::QualifiedWildcard(_)
            ))
    );
    let rows = rows.filter_map(move |row| match row {
        Ok((AggregateContext { next: None, .. }, _)) if has_wildcard => None,
        Ok(row) => Some(Ok(row)),
        Err(error) => Some(Err(error)),
    });
    let rows = rows.map(move |row| {
        let (AggregateContext { aggregated, next }, windowed) = row?;
        let context = match (&next, &filter_context) {
            (Some(context), Some(filter_context)) => Some(Rc::new(RowContext::concat(
                Rc::clone(context),
                Rc::clone(filter_context),
            ))),
            (Some(context), None) => Some(Rc::clone(context)),
            (None, Some(filter_context)) => Some(Rc::clone(filter_context)),
            (None, None) => None,
        };

        let values = match projection {
            ProjectionPlan::SelectItems(fields) => {
                let mut entries = Vec::new();
                for item in fields {
                    match item {
                        SelectItemPlan::Wildcard => {
                            entries.extend(
                                next.as_ref()
                                    .map_or_else(Vec::new, |context| context.get_all_entries()),
                            );
                        }
                        SelectItemPlan::QualifiedWildcard(table_alias) => {
                            entries.extend(
                                next.as_ref()
                                    .and_then(|context| context.get_alias_entries(table_alias))
                                    .unwrap_or_default(),
                            );
                        }
                        SelectItemPlan::Expr { expr, label } => {
                            let value: Value = evaluate(
                                storage,
                                stmt_context,
                                context.as_ref(),
                                aggregated.as_ref(),
                                windowed.as_ref(),
                                expr,
                            )?
                            .try_into()?;

                            entries.push((label, value));
                        }
                    }
                }

                entries.into_iter().map(|(_, value)| value).collect()
            }
            ProjectionPlan::SchemalessMap => {
                let value = next
                    .as_ref()
                    .and_then(|context| context.get_value(SCHEMALESS_DOC_COLUMN))
                    .cloned()
                    .unwrap_or(Value::Null);

                vec![value]
            }
        };
        let row = Row {
            columns: Rc::clone(&project_labels),
            values,
        };

        Ok((aggregated, next, row))
    });
    let labels = labels.iter().cloned().collect();

    Ok(ProjectedRows {
        labels,
        rows: Box::new(rows),
        table_alias,
    })
}

pub(super) fn resolve_labels(
    sources: &SelectedSources<'_>,
    projection: &ProjectionPlan,
) -> Result<Vec<String>> {
    labels::resolve(sources, projection)
}
