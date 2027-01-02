use {
    super::{
        JoinConstraintReason, JoinOperatorReason, ParamLiteral, QueryBodyKind, QueryOption,
        SelectOption, SetOperator, TranslateError, function::translate_function_arg_exprs,
        translate_expr, translate_idents, translate_object_name, translate_order_by_expr,
    },
    crate::{
        ast::{
            Dictionary, Expr, Join, JoinConstraint, JoinOperator, Literal, Projection, Query,
            Select, SelectItem, SetExpr, TableAlias, TableFactor, TableWithJoins, Values,
        },
        result::Result,
    },
    sqlparser::ast::{
        Distinct as SqlDistinct, Expr as SqlExpr, FunctionArg as SqlFunctionArg,
        GroupByExpr as SqlGroupByExpr, Join as SqlJoin, JoinConstraint as SqlJoinConstraint,
        JoinOperator as SqlJoinOperator, Query as SqlQuery, Select as SqlSelect,
        SelectItem as SqlSelectItem, SetExpr as SqlSetExpr, SetOperator as SqlSetOperator,
        TableAlias as SqlTableAlias, TableFactor as SqlTableFactor,
        TableFunctionArgs as SqlTableFunctionArgs, TableWithJoins as SqlTableWithJoins,
    },
};

/// Translates a [`SqlQuery`] into `GlueSQL`'s [`Query`] using the supplied parameters.
///
/// # Errors
///
/// Returns an error when the SQL query uses clauses `GlueSQL` does not support or when translating
/// any expression within the query fails.
pub fn translate_query(sql_query: &SqlQuery, params: &[ParamLiteral]) -> Result<Query> {
    let SqlQuery {
        with,
        body,
        order_by,
        limit,
        offset,
        fetch,
        locks,
        ..
    } = sql_query;

    let violation = if with.is_some() {
        Some(QueryOption::With)
    } else if fetch.is_some() {
        Some(QueryOption::Fetch)
    } else if !locks.is_empty() {
        Some(QueryOption::Lock)
    } else {
        None
    };

    if let Some(reason) = violation {
        return Err(TranslateError::UnsupportedQueryOption(reason).into());
    }

    let body = translate_set_expr(body, params)?;
    let mut order_by_exprs = Vec::new();
    if let Some(order_by) = order_by {
        for expr in &order_by.exprs {
            order_by_exprs.push(translate_order_by_expr(expr, params)?);
        }
    }
    let limit = limit
        .as_ref()
        .map(|limit| translate_expr(limit, params))
        .transpose()?;
    let offset = offset
        .as_ref()
        .map(|offset| translate_expr(&offset.value, params))
        .transpose()?;

    Ok(Query {
        body,
        order_by: order_by_exprs,
        limit,
        offset,
    })
}

fn translate_set_expr(sql_set_expr: &SqlSetExpr, params: &[ParamLiteral]) -> Result<SetExpr> {
    let unsupported_body = |kind| Err(TranslateError::UnsupportedQueryBody(kind).into());

    match sql_set_expr {
        SqlSetExpr::Select(select) => translate_select(select, params)
            .map(Box::new)
            .map(SetExpr::Select),
        SqlSetExpr::Values(sqlparser::ast::Values { rows, .. }) => rows
            .iter()
            .map(|items| {
                items
                    .iter()
                    .map(|expr| translate_expr(expr, params))
                    .collect::<Result<_>>()
            })
            .collect::<Result<_>>()
            .map(Values)
            .map(SetExpr::Values),
        SqlSetExpr::SetOperation { op, .. } => {
            let operator = match op {
                SqlSetOperator::Union => SetOperator::Union,
                SqlSetOperator::Intersect => SetOperator::Intersect,
                SqlSetOperator::Except => SetOperator::Except,
            };

            Err(TranslateError::UnsupportedSetOperator(operator).into())
        }
        SqlSetExpr::Query(_) => Err(TranslateError::UnsupportedParenthesizedQuery.into()),
        SqlSetExpr::Insert(_) => unsupported_body(QueryBodyKind::Insert),
        SqlSetExpr::Update(_) => unsupported_body(QueryBodyKind::Update),
        SqlSetExpr::Table(_) => unsupported_body(QueryBodyKind::Table),
    }
}

fn translate_select(sql_select: &SqlSelect, params: &[ParamLiteral]) -> Result<Select> {
    let SqlSelect {
        projection,
        from,
        selection,
        group_by,
        having,
        distinct,
        into,
        named_window,
        ..
    } = sql_select;

    if into.is_some() {
        return Err(TranslateError::UnsupportedSelectOption(SelectOption::Into).into());
    } else if !named_window.is_empty() {
        return Err(TranslateError::UnsupportedSelectOption(SelectOption::Window).into());
    }

    if from.len() > 1 {
        return Err(TranslateError::TooManyTables.into());
    }

    let distinct = match distinct {
        Some(SqlDistinct::Distinct) => true,
        Some(SqlDistinct::On(_)) => {
            return Err(TranslateError::SelectDistinctOnNotSupported.into());
        }
        None => false,
    };

    let from = match from.first() {
        Some(sql_table_with_joins) => translate_table_with_joins(params, sql_table_with_joins)?,
        None => TableWithJoins {
            relation: TableFactor::Series {
                alias: TableAlias {
                    name: "Series".to_owned(),
                    columns: Vec::new(),
                },
                size: Expr::Literal(Literal::Number(1.into())),
            },
            joins: vec![],
        },
    };

    let group_by = match group_by {
        SqlGroupByExpr::Expressions(group_by, _group_by_with_modifiers) => group_by,
        SqlGroupByExpr::All(_group_by_with_modifiers) => {
            return Err(TranslateError::UnsupportedGroupByAll.into());
        }
    };

    Ok(Select {
        distinct,
        projection: Projection::SelectItems(
            projection
                .iter()
                .map(|item| translate_select_item(item, params))
                .collect::<Result<_>>()?,
        ),
        from,
        selection: selection
            .as_ref()
            .map(|expr| translate_expr(expr, params))
            .transpose()?,
        group_by: group_by
            .iter()
            .map(|expr| translate_expr(expr, params))
            .collect::<Result<_>>()?,
        having: having
            .as_ref()
            .map(|expr| translate_expr(expr, params))
            .transpose()?,
    })
}

/// Translates a [`SqlSelectItem`] into `GlueSQL`'s [`SelectItem`].
///
/// # Errors
///
/// Returns an error when converting the underlying expression fails or when a
/// qualified wildcard references an unsupported object name.
pub fn translate_select_item(
    sql_select_item: &SqlSelectItem,
    params: &[ParamLiteral],
) -> Result<SelectItem> {
    match sql_select_item {
        SqlSelectItem::UnnamedExpr(expr) => {
            let label = match expr {
                SqlExpr::CompoundIdentifier(idents) => idents
                    .last()
                    .map_or_else(|| expr.to_string(), |ident| ident.value.clone()),
                _ => expr.to_string(),
            };

            Ok(SelectItem::Expr {
                expr: translate_expr(expr, params)?,
                label,
            })
        }
        SqlSelectItem::ExprWithAlias { expr, alias } => {
            translate_expr(expr, params).map(|expr| SelectItem::Expr {
                expr,
                label: alias.value.clone(),
            })
        }
        SqlSelectItem::QualifiedWildcard(object_name, _) => Ok(SelectItem::QualifiedWildcard(
            translate_object_name(object_name)?,
        )),
        SqlSelectItem::Wildcard(_) => Ok(SelectItem::Wildcard),
    }
}

fn translate_table_with_joins(
    params: &[ParamLiteral],
    sql_table_with_joins: &SqlTableWithJoins,
) -> Result<TableWithJoins> {
    let SqlTableWithJoins { relation, joins } = sql_table_with_joins;

    Ok(TableWithJoins {
        relation: translate_table_factor(params, relation)?,
        joins: joins
            .iter()
            .map(|join| translate_join(params, join))
            .collect::<Result<_>>()?,
    })
}

fn translate_table_alias(alias: Option<&SqlTableAlias>) -> Option<TableAlias> {
    alias.map(|SqlTableAlias { name, columns }| TableAlias {
        name: name.value.clone(),
        columns: translate_idents(columns),
    })
}

fn translate_table_factor(
    params: &[ParamLiteral],
    sql_table_factor: &SqlTableFactor,
) -> Result<TableFactor> {
    let translate_table_args = |args: &Vec<SqlFunctionArg>| -> Result<Expr> {
        let function_arg_exprs = args
            .iter()
            .map(|arg| match arg {
                SqlFunctionArg::Named { .. } => {
                    Err(TranslateError::NamedFunctionArgNotSupported.into())
                }
                SqlFunctionArg::Unnamed(arg_expr) => Ok(arg_expr),
            })
            .collect::<Result<Vec<_>>>()?;

        match translate_function_arg_exprs(function_arg_exprs)?.first() {
            Some(expr) => Ok(translate_expr(expr, params)?),
            None => Err(TranslateError::LackOfArgs.into()),
        }
    };

    match sql_table_factor {
        SqlTableFactor::Table {
            name, alias, args, ..
        } => {
            let object_name = translate_object_name(name)?.to_uppercase();
            let alias = translate_table_alias(alias.as_ref());

            match (object_name.as_str(), args) {
                ("SERIES", Some(SqlTableFunctionArgs { args, .. })) => {
                    if args.len() > 1 {
                        return Err(TranslateError::UnsupportedQueryTableFactor(
                            sql_table_factor.to_string(),
                        )
                        .into());
                    }
                    Ok(TableFactor::Series {
                        alias: alias_or_name(alias, object_name),
                        size: translate_table_args(args)?,
                    })
                }
                ("GLUE_OBJECTS", None) => Ok(TableFactor::Dictionary {
                    dict: Dictionary::GlueObjects,
                    alias: alias_or_name(alias, object_name),
                }),
                ("GLUE_TABLES", None) => Ok(TableFactor::Dictionary {
                    dict: Dictionary::GlueTables,
                    alias: alias_or_name(alias, object_name),
                }),
                ("GLUE_INDEXES", None) => Ok(TableFactor::Dictionary {
                    dict: Dictionary::GlueIndexes,
                    alias: alias_or_name(alias, object_name),
                }),
                ("GLUE_TABLE_COLUMNS", None) => Ok(TableFactor::Dictionary {
                    dict: Dictionary::GlueTableColumns,
                    alias: alias_or_name(alias, object_name),
                }),
                (_, Some(_)) => Err(TranslateError::UnsupportedQueryTableFactor(
                    sql_table_factor.to_string(),
                )
                .into()),
                _ => Ok(TableFactor::Table {
                    name: translate_object_name(name)?,
                    alias,
                }),
            }
        }
        SqlTableFactor::Derived {
            subquery, alias, ..
        } => {
            if let Some(alias) = alias {
                Ok(TableFactor::Derived {
                    subquery: translate_query(subquery, params)?,
                    alias: TableAlias {
                        name: alias.name.value.clone(),
                        columns: translate_idents(&alias.columns),
                    },
                })
            } else {
                Err(TranslateError::LackOfAlias.into())
            }
        }
        _ => Err(TranslateError::UnsupportedQueryTableFactor(sql_table_factor.to_string()).into()),
    }
}

pub fn alias_or_name(alias: Option<TableAlias>, name: String) -> TableAlias {
    alias.unwrap_or_else(|| TableAlias {
        name,
        columns: Vec::new(),
    })
}

fn translate_join(params: &[ParamLiteral], sql_join: &SqlJoin) -> Result<Join> {
    let SqlJoin {
        relation,
        join_operator: sql_join_operator,
        ..
    } = sql_join;

    let translate_constraint = |sql_join_constraint: &SqlJoinConstraint| match sql_join_constraint {
        SqlJoinConstraint::On(expr) => translate_expr(expr, params).map(JoinConstraint::On),
        SqlJoinConstraint::None => Ok(JoinConstraint::None),
        SqlJoinConstraint::Using(_) => {
            Err(TranslateError::UnsupportedJoinConstraint(JoinConstraintReason::Using).into())
        }
        SqlJoinConstraint::Natural => {
            Err(TranslateError::UnsupportedJoinConstraint(JoinConstraintReason::Natural).into())
        }
    };

    let unsupported = |reason| Err(TranslateError::UnsupportedJoinOperator(reason).into());

    let join_operator = match sql_join_operator {
        SqlJoinOperator::Inner(sql_join_constraint) => {
            translate_constraint(sql_join_constraint).map(JoinOperator::Inner)
        }
        SqlJoinOperator::LeftOuter(sql_join_constraint) => {
            translate_constraint(sql_join_constraint).map(JoinOperator::LeftOuter)
        }
        SqlJoinOperator::RightOuter(_) => unsupported(JoinOperatorReason::RightOuter),
        SqlJoinOperator::FullOuter(_) => unsupported(JoinOperatorReason::FullOuter),
        SqlJoinOperator::CrossJoin => unsupported(JoinOperatorReason::Cross),
        SqlJoinOperator::LeftSemi(_) => unsupported(JoinOperatorReason::LeftSemi),
        SqlJoinOperator::RightSemi(_) => unsupported(JoinOperatorReason::RightSemi),
        SqlJoinOperator::LeftAnti(_) => unsupported(JoinOperatorReason::LeftAnti),
        SqlJoinOperator::RightAnti(_) => unsupported(JoinOperatorReason::RightAnti),
        SqlJoinOperator::CrossApply => unsupported(JoinOperatorReason::CrossApply),
        SqlJoinOperator::OuterApply => unsupported(JoinOperatorReason::OuterApply),
        SqlJoinOperator::AsOf { .. } => unsupported(JoinOperatorReason::AsOf),
    }?;

    Ok(Join {
        relation: translate_table_factor(params, relation)?,
        join_operator,
    })
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            ast::{Expr, Literal, Query, Select, SelectItem, SetExpr, TableFactor, TableWithJoins},
            data::Value,
            parse_sql::{parse, parse_query},
            result::Error,
            translate::{IntoParamLiteral, NO_PARAMS},
        },
        sqlparser::ast::Statement as SqlStatement,
    };

    fn assert_query_error(sql: &str, expected: TranslateError) {
        let mut parsed = parse(sql).expect("parse");
        let statement = parsed.remove(0);
        let SqlStatement::Query(query) = statement else {
            panic!("expected query statement: {sql}");
        };

        let actual = translate_query(&query, NO_PARAMS);
        let expected = Err::<Query, Error>(Error::Translate(expected));
        assert_eq!(actual, expected, "translate_query mismatch for `{sql}`");
    }

    #[test]
    fn unsupported_table_function_args_rejected() {
        assert_query_error(
            "SELECT * FROM GLUE_TABLES(1)",
            TranslateError::UnsupportedQueryTableFactor("GLUE_TABLES(1)".into()),
        );
        assert_query_error(
            "SELECT * FROM GLUE_INDEXES(1)",
            TranslateError::UnsupportedQueryTableFactor("GLUE_INDEXES(1)".into()),
        );
        assert_query_error(
            "SELECT * FROM Foo(1)",
            TranslateError::UnsupportedQueryTableFactor("Foo(1)".into()),
        );
        assert_query_error(
            "SELECT * FROM SERIES(1, 2)",
            TranslateError::UnsupportedQueryTableFactor("SERIES(1, 2)".into()),
        );
    }

    #[test]
    fn query_options_rejected() {
        assert_query_error(
            "WITH t AS (SELECT 1) SELECT * FROM t",
            TranslateError::UnsupportedQueryOption(QueryOption::With),
        );
        assert_query_error(
            "SELECT * FROM Foo FETCH FIRST 1 ROW ONLY",
            TranslateError::UnsupportedQueryOption(QueryOption::Fetch),
        );
        assert_query_error(
            "SELECT * FROM Foo FOR UPDATE",
            TranslateError::UnsupportedQueryOption(QueryOption::Lock),
        );
    }

    #[test]
    fn select_options_rejected() {
        assert_query_error(
            "SELECT * INTO Foo FROM Bar",
            TranslateError::UnsupportedSelectOption(SelectOption::Into),
        );
        assert_query_error(
            "SELECT * FROM Foo WINDOW w AS (PARTITION BY id)",
            TranslateError::UnsupportedSelectOption(SelectOption::Window),
        );
    }

    #[test]
    fn translate_set_expr() {
        use TranslateError::{
            UnsupportedParenthesizedQuery, UnsupportedQueryBody, UnsupportedSetOperator,
        };

        let test = |sql: &str, expected| {
            // Use parse_query so INSERT and UPDATE are parsed as query bodies.
            let query = parse_query(sql).expect(sql);
            let actual = super::translate_set_expr(&query.body, NO_PARAMS).unwrap_err();

            assert_eq!(actual, Error::Translate(expected), "{sql}");
        };

        test(
            "SELECT 1 UNION ALL SELECT 2",
            UnsupportedSetOperator(SetOperator::Union),
        );
        test(
            "SELECT 1 INTERSECT SELECT 2",
            UnsupportedSetOperator(SetOperator::Intersect),
        );
        test(
            "SELECT 1 EXCEPT SELECT 2",
            UnsupportedSetOperator(SetOperator::Except),
        );

        test("(SELECT 1)", UnsupportedParenthesizedQuery);

        test(
            "INSERT INTO t VALUES (1)",
            UnsupportedQueryBody(QueryBodyKind::Insert),
        );
        test(
            "UPDATE t SET id = 1",
            UnsupportedQueryBody(QueryBodyKind::Update),
        );
        test("TABLE t", UnsupportedQueryBody(QueryBodyKind::Table));
    }

    #[test]
    fn translate_join() {
        use JoinOperatorReason::*;

        let test = |join: &str, reason| {
            let sql = format!("SELECT * FROM a AS x {join}");
            let query = parse_query(&sql).expect(&sql);
            let join = &query.body.as_select().unwrap().from[0].joins[0];
            let actual = super::translate_join(NO_PARAMS, join).unwrap_err();
            let expected = TranslateError::UnsupportedJoinOperator(reason);

            assert_eq!(actual, Error::Translate(expected), "{sql}");
        };

        test("RIGHT JOIN b ON x.id = b.id", RightOuter);
        test("FULL OUTER JOIN b", FullOuter);
        test("CROSS JOIN b", Cross);
        test("LEFT SEMI JOIN b ON x.id = b.id", LeftSemi);
        test("RIGHT SEMI JOIN b", RightSemi);
        test("LEFT ANTI JOIN b", LeftAnti);
        test("RIGHT ANTI JOIN b", RightAnti);
        test("CROSS APPLY b", CrossApply);
        test("OUTER APPLY b", OuterApply);
        test("ASOF JOIN b AS y MATCH_CONDITION (x.t >= y.t)", AsOf);
    }

    #[test]
    fn join_constraint_not_supported() {
        assert_query_error(
            "SELECT * FROM TableA JOIN TableB USING (id)",
            TranslateError::UnsupportedJoinConstraint(JoinConstraintReason::Using),
        );
        assert_query_error(
            "SELECT * FROM TableA NATURAL JOIN TableB",
            TranslateError::UnsupportedJoinConstraint(JoinConstraintReason::Natural),
        );
    }

    #[test]
    fn group_by_all_rejected() {
        assert_query_error(
            "SELECT a FROM Foo GROUP BY ALL",
            TranslateError::UnsupportedGroupByAll,
        );
    }

    #[test]
    fn nested_join_table_factor_rejected() {
        assert_query_error(
            "SELECT * FROM (Foo JOIN Bar ON 1 = 1)",
            TranslateError::UnsupportedQueryTableFactor("(Foo JOIN Bar ON 1 = 1)".to_owned()),
        );
    }

    #[test]
    #[should_panic(expected = "expected query statement")]
    fn query_option_helper_panics_on_non_query() {
        assert_query_error(
            "INSERT INTO Foo VALUES (1)",
            TranslateError::UnsupportedQueryOption(QueryOption::With),
        );
    }

    #[test]
    fn translate_binds_indexed_placeholders() {
        let query = parse_query("SELECT $1, $2").expect("parse placeholder query");
        let params = [1_i64.into_param_literal(), "GlueSQL".into_param_literal()];
        let translated = translate_query(query.as_ref(), &params).expect("translate");

        let expected = Query {
            body: SetExpr::Select(Box::new(Select {
                distinct: false,
                projection: Projection::SelectItems(vec![
                    SelectItem::Expr {
                        expr: Expr::Value(Value::I64(1)),
                        label: "$1".to_owned(),
                    },
                    SelectItem::Expr {
                        expr: Expr::Value(Value::Str("GlueSQL".to_owned())),
                        label: "$2".to_owned(),
                    },
                ]),
                from: TableWithJoins {
                    relation: TableFactor::Series {
                        alias: TableAlias {
                            name: "Series".to_owned(),
                            columns: Vec::new(),
                        },
                        size: Expr::Literal(Literal::Number(1.into())),
                    },
                    joins: Vec::new(),
                },
                selection: None,
                group_by: Vec::new(),
                having: None,
            })),
            order_by: Vec::new(),
            limit: None,
            offset: None,
        };

        assert_eq!(translated, expected);
    }
}
