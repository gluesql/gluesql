use {
    super::{
        ParamLiteral, TranslateError, bind_placeholder,
        data_type::translate_data_type,
        function::{
            translate_cast, translate_ceil, translate_extract, translate_floor, translate_function,
            translate_position, translate_trim,
        },
        literal::{translate_datetime_field, translate_literal},
        operator::{translate_binary_operator, translate_unary_operator},
        translate_idents, translate_query,
    },
    crate::{
        ast::{Expr, OrderByExpr},
        result::Result,
    },
    sqlparser::ast::{
        Array, BinaryOperator as SqlBinaryOperator, CeilFloorKind as SqlCeilFloorKind,
        DateTimeField as SqlDateTimeField, Expr as SqlExpr, Interval as SqlInterval,
        OrderByExpr as SqlOrderByExpr, Subscript as SqlSubscript, Value as SqlValue,
    },
};

/// Translates a [`SqlExpr`] into `GlueSQL`'s [`Expr`] using the supplied parameters.
///
/// Among them, there are functions that are translated to a lower level of [`Expr`] rather than
/// [`Expr::Function`] (for example `CAST`, `EXTRACT`). This mirrors the parse tree of
/// `sqlparser-rs`, so the resulting shape aligns with `GlueSQL`'s execution types.
///
/// # Errors
///
/// Returns an error when the SQL expression cannot be represented in `GlueSQL`, such as when it
/// contains unsupported syntax or literals.
pub fn translate_expr(sql_expr: &SqlExpr, params: &[ParamLiteral]) -> Result<Expr> {
    match sql_expr {
        SqlExpr::Identifier(ident) => Ok(Expr::Identifier(ident.value.clone())),
        SqlExpr::CompoundIdentifier(idents) => (idents.len() == 2)
            .then(|| Expr::CompoundIdentifier {
                alias: idents[0].value.clone(),
                ident: idents[1].value.clone(),
            })
            .ok_or_else(|| {
                TranslateError::UnsupportedExpr(translate_idents(idents).join(".")).into()
            }),
        SqlExpr::IsNull(expr) => translate_expr(expr, params).map(Box::new).map(Expr::IsNull),
        SqlExpr::IsNotNull(expr) => translate_expr(expr, params)
            .map(Box::new)
            .map(Expr::IsNotNull),
        SqlExpr::InList {
            expr,
            list,
            negated,
        } => Ok(Expr::InList {
            expr: translate_expr(expr, params).map(Box::new)?,
            list: list
                .iter()
                .map(|expr| translate_expr(expr, params))
                .collect::<Result<_>>()?,
            negated: *negated,
        }),
        SqlExpr::InSubquery {
            expr,
            subquery,
            negated,
        } => Ok(Expr::InSubquery {
            expr: translate_expr(expr, params).map(Box::new)?,
            subquery: translate_query(subquery, params).map(Box::new)?,
            negated: *negated,
        }),
        SqlExpr::Between {
            expr,
            negated,
            low,
            high,
        } => Ok(Expr::Between {
            expr: translate_expr(expr, params).map(Box::new)?,
            negated: *negated,
            low: translate_expr(low, params).map(Box::new)?,
            high: translate_expr(high, params).map(Box::new)?,
        }),
        SqlExpr::Like {
            expr,
            negated,
            pattern,
            escape_char,
            ..
        }
        | SqlExpr::ILike {
            expr,
            negated,
            pattern,
            escape_char,
            ..
        } => {
            let expr = Box::new(translate_expr(expr, params)?);
            let pattern = Box::new(translate_expr(pattern, params)?);
            let negated = *negated;
            let case_sensitive = matches!(sql_expr, SqlExpr::Like { .. });
            match translate_escape_string(escape_char.as_deref())? {
                Some(escape) => Ok(Expr::EscapedLike {
                    expr,
                    negated,
                    pattern,
                    case_sensitive,
                    escape,
                }),
                None if case_sensitive => Ok(Expr::Like {
                    expr,
                    negated,
                    pattern,
                }),
                None => Ok(Expr::ILike {
                    expr,
                    negated,
                    pattern,
                }),
            }
        }
        SqlExpr::BinaryOp { left, op, right } => {
            let (negated, case_sensitive) = match op {
                SqlBinaryOperator::PGRegexMatch => (false, true),
                SqlBinaryOperator::PGRegexIMatch => (false, false),
                SqlBinaryOperator::PGRegexNotMatch => (true, true),
                SqlBinaryOperator::PGRegexNotIMatch => (true, false),
                _ => {
                    return Ok(Expr::BinaryOp {
                        left: translate_expr(left, params).map(Box::new)?,
                        op: translate_binary_operator(op)?,
                        right: translate_expr(right, params).map(Box::new)?,
                    });
                }
            };

            Ok(Expr::Regex {
                expr: translate_expr(left, params).map(Box::new)?,
                negated,
                pattern: translate_expr(right, params).map(Box::new)?,
                case_sensitive,
            })
        }
        SqlExpr::UnaryOp { op, expr } => Ok(Expr::UnaryOp {
            op: translate_unary_operator(*op)?,
            expr: translate_expr(expr, params).map(Box::new)?,
        }),
        SqlExpr::Extract { field, expr, .. } => translate_extract(params, field, expr),
        SqlExpr::Nested(expr) => translate_expr(expr, params).map(Box::new).map(Expr::Nested),
        SqlExpr::Value(value) => match value {
            SqlValue::Placeholder(placeholder) => bind_placeholder(params, placeholder),
            _ => translate_literal(value),
        },
        SqlExpr::TypedString { data_type, value } => Ok(Expr::TypedString {
            data_type: translate_data_type(data_type)?,
            value: value.to_owned(),
        }),
        SqlExpr::Function(function) => translate_function(params, function),
        SqlExpr::Trim {
            expr,
            trim_where,
            trim_what,
            trim_characters,
        } => {
            if trim_characters.is_some() {
                return Err(TranslateError::UnsupportedTrimChars.into());
            }

            translate_trim(params, expr, trim_where.as_ref(), trim_what.as_deref())
        }
        SqlExpr::Floor { expr, field } => {
            if !matches!(
                field,
                SqlCeilFloorKind::DateTimeField(SqlDateTimeField::NoDateTime)
            ) {
                return Err(TranslateError::UnsupportedExpr(sql_expr.to_string()).into());
            }

            translate_floor(params, expr)
        }
        SqlExpr::Ceil { expr, field } => {
            if !matches!(
                field,
                SqlCeilFloorKind::DateTimeField(SqlDateTimeField::NoDateTime)
            ) {
                return Err(TranslateError::UnsupportedExpr(sql_expr.to_string()).into());
            }

            translate_ceil(params, expr)
        }
        SqlExpr::Exists { subquery, negated } => Ok(Expr::Exists {
            subquery: translate_query(subquery, params).map(Box::new)?,
            negated: *negated,
        }),
        SqlExpr::Subquery(query) => translate_query(query, params)
            .map(Box::new)
            .map(Expr::Subquery),
        SqlExpr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => Ok(Expr::Case {
            operand: operand
                .as_ref()
                .map(|expr| translate_expr(expr.as_ref(), params).map(Box::new))
                .transpose()?,
            when_then: conditions
                .iter()
                .zip(results)
                .map(|(when, then)| {
                    let when = translate_expr(when, params)?;
                    let then = translate_expr(then, params)?;

                    Ok((when, then))
                })
                .collect::<Result<Vec<_>>>()?,
            else_result: else_result
                .as_ref()
                .map(|expr| translate_expr(expr.as_ref(), params).map(Box::new))
                .transpose()?,
        }),
        SqlExpr::Subscript { expr, subscript } => match subscript.as_ref() {
            SqlSubscript::Index { index } => Ok(Expr::ArrayIndex {
                obj: translate_expr(expr, params).map(Box::new)?,
                indexes: vec![translate_expr(index, params)?],
            }),
            SqlSubscript::Slice { .. } => {
                Err(TranslateError::UnsupportedExpr(sql_expr.to_string()).into())
            }
        },
        SqlExpr::Array(Array { elem, .. }) => Ok(Expr::Array {
            elem: elem
                .iter()
                .map(|expr| translate_expr(expr, params))
                .collect::<Result<_>>()?,
        }),
        SqlExpr::Position { expr, r#in } => translate_position(params, expr, r#in),
        SqlExpr::Interval(SqlInterval {
            value,
            leading_field,
            last_field,
            ..
        }) => Ok(Expr::Interval {
            expr: translate_expr(value, params).map(Box::new)?,
            leading_field: leading_field
                .as_ref()
                .map(translate_datetime_field)
                .transpose()?,
            last_field: last_field
                .as_ref()
                .map(translate_datetime_field)
                .transpose()?,
        }),
        SqlExpr::Cast {
            expr,
            data_type,
            format,
            kind,
        } => translate_cast(params, kind, expr, data_type, format.as_ref()),

        _ => Err(TranslateError::UnsupportedExpr(sql_expr.to_string()).into()),
    }
}

/// Translates a [`SqlOrderByExpr`] into `GlueSQL`'s [`OrderByExpr`] using the supplied parameters.
///
/// # Errors
///
/// Returns an error when the order-by expression uses syntax `GlueSQL` does not support
/// (for example `NULLS FIRST`/`NULLS LAST`) or when translating its sub-expressions fails.
pub fn translate_order_by_expr(
    sql_order_by_expr: &SqlOrderByExpr,
    params: &[ParamLiteral],
) -> Result<OrderByExpr> {
    let SqlOrderByExpr {
        expr,
        asc,
        nulls_first,
        ..
    } = sql_order_by_expr;

    if nulls_first.is_some() {
        return Err(TranslateError::OrderByNullsFirstOrLastNotSupported.into());
    }

    Ok(OrderByExpr {
        expr: translate_expr(expr, params)?,
        asc: *asc,
    })
}

fn translate_escape_string(escape_char: Option<&str>) -> Result<Option<char>, TranslateError> {
    match escape_char {
        None => Ok(None),
        Some(escape) => {
            let mut chars = escape.chars();
            match (chars.next(), chars.next()) {
                (None, _) => Ok(None),
                (Some(escape), None) => Ok(Some(escape)),
                _ => Err(TranslateError::InvalidEscapeString(escape.to_owned())),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::translate_expr,
        crate::{
            ast::{Expr, ToSqlUnquoted},
            parse_sql::parse_expr,
            translate::NO_PARAMS,
        },
    };

    #[test]
    fn like_escape_sql() {
        for (sql, expected) in [
            ("name LIKE 'a#_' ESCAPE '#'", "name LIKE 'a#_' ESCAPE '#'"),
            (
                "name NOT ILIKE 'x' ESCAPE ''''",
                "name NOT ILIKE 'x' ESCAPE ''''",
            ),
            ("name LIKE '_' ESCAPE ''", "name LIKE '_'"),
        ] {
            let parsed = parse_expr(sql).expect(sql);
            let expr = translate_expr(&parsed, NO_PARAMS).expect(sql);
            assert_eq!(expr.to_sql_unquoted(), expected);
        }
    }

    #[test]
    fn regex_operators() {
        for (sql, negated, case_sensitive) in [
            ("name ~ 'abc'", false, true),
            ("name ~* 'abc'", false, false),
            ("name !~ 'abc'", true, true),
            ("name !~* 'abc'", true, false),
        ] {
            let parsed = parse_expr(sql).expect(sql);
            assert!(matches!(
                translate_expr(&parsed, NO_PARAMS).expect(sql),
                Expr::Regex { negated: actual_negated, case_sensitive: actual_case_sensitive, .. }
                    if actual_negated == negated && actual_case_sensitive == case_sensitive
            ));
        }
    }
}
