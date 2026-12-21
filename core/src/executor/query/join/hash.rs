use {
    super::super::{SelectedRows, SourceColumns, source},
    super::{JoinCandidateGroup, JoinCandidates, inner, left_outer},
    crate::{
        data::{Key, Row},
        executor::{
            context::{RowContext, StatementContext},
            evaluate::evaluate,
            filter::check_expr,
        },
        plan::{ExprPlan, HashJoinInputPlan, HashJoinPlan},
        result::Result,
        store::GStore,
    },
    itertools::Itertools,
    std::{borrow::Cow, collections::HashMap, iter, rc::Rc},
};

pub(super) fn execute<'a, T: GStore>(
    storage: &'a T,
    stmt_context: StatementContext<'a>,
    filter_context: Option<&Rc<RowContext<'a>>>,
    plan: &'a HashJoinPlan,
) -> Result<JoinCandidates<'a>> {
    let HashJoinPlan {
        input,
        right,
        input_key,
        right_key,
        right_filter,
    } = plan;
    let SelectedRows { mut sources, rows } = match input {
        HashJoinInputPlan::Source(source_plan) => {
            source::execute(storage, stmt_context, source_plan)?
                .rows(filter_context.map(Rc::clone))?
                .into_selected(None)
        }
        HashJoinInputPlan::InnerJoin(join) => {
            inner::execute(storage, stmt_context, filter_context, join)?
        }
        HashJoinInputPlan::LeftOuterJoin(join) => {
            left_outer::execute(storage, stmt_context, filter_context, join)?
        }
    };
    let right = source::execute(storage, stmt_context, right)?;
    let (rows_map, right_source) = build_rows(
        storage,
        stmt_context,
        right,
        filter_context,
        right_key,
        right_filter.as_ref(),
    )?;
    sources.joined.push(SourceColumns {
        alias: right_source.alias,
        names: Rc::clone(&right_source.names),
    });
    let right_alias = right_source.alias;
    let filter_context = filter_context.map(Rc::clone);
    let groups = rows.map(move |left| {
        let left = left?;
        let evaluation_context = match &filter_context {
            Some(filter_context) => Some(Rc::new(RowContext::concat(
                Rc::clone(&left),
                Rc::clone(filter_context),
            ))),
            None => Some(Rc::clone(&left)),
        };
        let rows = evaluate(
            storage,
            stmt_context,
            evaluation_context.as_ref(),
            None,
            None,
            input_key,
        )
        .and_then(|evaluated| Key::try_from(evaluated).map(|key| rows_map.get(&key).cloned()));
        let rows: Box<dyn Iterator<Item = Result<Row>> + 'a> = match rows {
            Ok(Some(rows)) => Box::new(rows.into_iter().map(Ok)),
            Ok(None) => Box::new(iter::empty()),
            Err(error) => Box::new(iter::once(Err(error))),
        };

        Ok(candidate_group(left, right_alias, rows))
    });

    Ok(JoinCandidates {
        sources,
        right: right_source,
        groups: Box::new(groups),
    })
}

fn build_rows<'a, T: GStore>(
    storage: &'a T,
    stmt_context: StatementContext<'a>,
    source: source::PreparedSource<'a>,
    filter_context: Option<&Rc<RowContext<'a>>>,
    right_key: &'a ExprPlan,
    right_filter: Option<&'a ExprPlan>,
) -> Result<(HashMap<Key, Vec<Row>>, SourceColumns<'a>)> {
    let mut rows = Vec::new();
    for row in source.rows(filter_context.map(Rc::clone))?.rows {
        let row = row?;
        let context = Rc::new(RowContext::new(
            source.output.alias,
            Cow::Borrowed(&row),
            filter_context.map(Rc::clone),
        ));
        let key: Key =
            evaluate(storage, stmt_context, Some(&context), None, None, right_key)?.try_into()?;
        if matches!(key, Key::None) {
            continue;
        }
        let pass = match right_filter {
            Some(expr) => check_expr(storage, stmt_context, Some(&context), None, expr)?,
            None => true,
        };
        if pass {
            rows.push((key, row));
        }
    }

    Ok((rows.into_iter().into_group_map(), source.output))
}

fn candidate_group<'a>(
    left: Rc<RowContext<'a>>,
    right_alias: &'a str,
    rows: impl Iterator<Item = Result<Row>> + 'a,
) -> JoinCandidateGroup<'a> {
    let left_context = Rc::clone(&left);
    let rows = rows.map(move |row| {
        row.map(|row| {
            Rc::new(RowContext::new(
                right_alias,
                Cow::Owned(row),
                Some(Rc::clone(&left_context)),
            ))
        })
    });

    JoinCandidateGroup {
        left,
        rows: Box::new(rows),
    }
}
