use {
    super::{
        ParamLiteral, TranslateError, WindowOption,
        expr::{translate_expr, translate_order_by_expr},
        literal::{translate_datetime_field, translate_trim_where_field},
        translate_data_type, translate_object_name,
    },
    crate::{
        ast::{
            Aggregate, CountArgExpr, Expr, Function, Literal, ToSql, Window, WindowFunction,
            WindowSpec,
        },
        result::Result,
    },
    bigdecimal::BigDecimal,
    sqlparser::ast::{
        CastFormat as SqlCastFormat, CastKind as SqlCastKind, DataType as SqlDataType,
        DateTimeField as SqlDateTimeField, DuplicateTreatment as SqlDuplicateTreatment,
        Expr as SqlExpr, Function as SqlFunction, FunctionArg as SqlFunctionArg,
        FunctionArgExpr as SqlFunctionArgExpr, FunctionArguments as SqlFunctionArguments,
        TrimWhereField as SqlTrimWhereField, WindowType as SqlWindowType,
    },
};

pub(crate) fn translate_trim(
    params: &[ParamLiteral],
    expr: &SqlExpr,
    trim_where: Option<&SqlTrimWhereField>,
    trim_what: Option<&SqlExpr>,
) -> Result<Expr> {
    let expr = translate_expr(expr, params)?;
    let trim_where_field = trim_where.copied().map(translate_trim_where_field);
    let filter_chars = trim_what
        .map(|expr| translate_expr(expr, params))
        .transpose()?;

    Ok(Expr::Function(Box::new(Function::Trim {
        expr,
        filter_chars,
        trim_where_field,
    })))
}

pub(crate) fn translate_floor(params: &[ParamLiteral], expr: &SqlExpr) -> Result<Expr> {
    let expr = translate_expr(expr, params)?;

    Ok(Expr::Function(Box::new(Function::Floor(expr))))
}

pub(crate) fn translate_ceil(params: &[ParamLiteral], expr: &SqlExpr) -> Result<Expr> {
    let expr = translate_expr(expr, params)?;

    Ok(Expr::Function(Box::new(Function::Ceil(expr))))
}

pub(crate) fn translate_position(
    params: &[ParamLiteral],
    sub_expr: &SqlExpr,
    from_expr: &SqlExpr,
) -> Result<Expr> {
    let from_expr = translate_expr(from_expr, params)?;
    let sub_expr = translate_expr(sub_expr, params)?;
    Ok(Expr::Function(Box::new(Function::Position {
        from_expr,
        sub_expr,
    })))
}

pub(crate) fn translate_cast(
    params: &[ParamLiteral],
    kind: &SqlCastKind,
    expr: &SqlExpr,
    data_type: &SqlDataType,
    format: Option<&SqlCastFormat>,
) -> Result<Expr> {
    if kind == &SqlCastKind::TryCast {
        return Err(TranslateError::TryCastNotSupported.into());
    } else if kind == &SqlCastKind::SafeCast {
        return Err(TranslateError::SafeCastNotSupported.into());
    } else if let Some(format) = format {
        return Err(TranslateError::UnsupportedCastFormat(format.to_string()).into());
    }

    let expr = translate_expr(expr, params)?;
    let data_type = translate_data_type(data_type)?;
    Ok(Expr::Function(Box::new(Function::Cast { expr, data_type })))
}

pub(crate) fn translate_extract(
    params: &[ParamLiteral],
    field: &SqlDateTimeField,
    expr: &SqlExpr,
) -> Result<Expr> {
    let field = translate_datetime_field(field)?;
    let expr = translate_expr(expr, params)?;
    Ok(Expr::Function(Box::new(Function::Extract { field, expr })))
}

fn check_len(name: String, found: usize, expected: usize) -> Result<()> {
    if found == expected {
        Ok(())
    } else {
        Err(TranslateError::FunctionArgsLengthNotMatching {
            name,
            found,
            expected,
        }
        .into())
    }
}

fn check_len_range(
    name: String,
    found: usize,
    expected_minimum: usize,
    expected_maximum: usize,
) -> Result<()> {
    if found >= expected_minimum && found <= expected_maximum {
        Ok(())
    } else {
        Err(TranslateError::FunctionArgsLengthNotWithinRange {
            name,
            expected_minimum,
            expected_maximum,
            found,
        }
        .into())
    }
}

fn check_len_min(name: String, found: usize, expected_minimum: usize) -> Result<()> {
    if found >= expected_minimum {
        Ok(())
    } else {
        Err(TranslateError::FunctionArgsLengthNotMatchingMin {
            name,
            expected_minimum,
            found,
        }
        .into())
    }
}

fn translate_function_zero_arg(func: Function, args: &[&SqlExpr], name: String) -> Result<Expr> {
    check_len(name, args.len(), 0)?;

    Ok(Expr::Function(Box::new(func)))
}

fn translate_function_one_arg<T: FnOnce(Expr) -> Function>(
    params: &[ParamLiteral],
    func: T,
    args: &[&SqlExpr],
    name: String,
) -> Result<Expr> {
    check_len(name, args.len(), 1)?;

    translate_expr(args[0], params)
        .map(func)
        .map(Box::new)
        .map(Expr::Function)
}

fn translate_function_trim<T: FnOnce(Expr, Option<Expr>) -> Function>(
    params: &[ParamLiteral],
    func: T,
    args: &[&SqlExpr],
    name: String,
) -> Result<Expr> {
    check_len_range(name, args.len(), 1, 2)?;

    let expr = translate_expr(args[0], params)?;
    let chars = if args.len() == 1 {
        None
    } else {
        Some(translate_expr(args[1], params)?)
    };

    let result = func(expr, chars);

    Ok(Expr::Function(Box::new(result)))
}

pub fn translate_function_arg_exprs(
    function_arg_exprs: Vec<&SqlFunctionArgExpr>,
) -> Result<Vec<&SqlExpr>> {
    function_arg_exprs
        .into_iter()
        .map(|function_arg| match function_arg {
            SqlFunctionArgExpr::Expr(expr) => Ok(expr),
            SqlFunctionArgExpr::Wildcard | SqlFunctionArgExpr::QualifiedWildcard(_) => {
                Err(TranslateError::WildcardFunctionArgNotAccepted.into())
            }
        })
        .collect::<Result<Vec<_>>>()
}

fn translate_window_offset(sql_expr: &SqlExpr, params: &[ParamLiteral]) -> Result<Expr> {
    let expr = translate_expr(sql_expr, params)?;

    let is_valid = matches!(&expr, Expr::Literal(Literal::Number(n))
        if n.is_integer() && n >= &BigDecimal::from(0) && n <= &BigDecimal::from(i64::MAX));

    if is_valid {
        Ok(expr)
    } else {
        Err(TranslateError::InvalidWindowOffset(expr.to_sql()).into())
    }
}

/// Extracts a call's raw argument list and its `DISTINCT` flag, the part of
/// `SqlFunctionArguments` handling shared by every function call, window or
/// not.
fn translate_call_args(args: &SqlFunctionArguments) -> Result<(Vec<&SqlFunctionArg>, bool)> {
    match args {
        SqlFunctionArguments::None => Ok((Vec::new(), false)),
        SqlFunctionArguments::Subquery(_) => {
            Err(TranslateError::UnreachableSubqueryFunctionArgNotSupported.into())
        }
        SqlFunctionArguments::List(list) => {
            let distinct = list
                .duplicate_treatment
                .is_some_and(|dt| matches!(dt, SqlDuplicateTreatment::Distinct));

            Ok((list.args.iter().collect(), distinct))
        }
    }
}

/// Rejects `name => value` named arguments, which `GlueSQL` does not support
/// for any function, window or not.
fn reject_named_function_args<'a>(
    args: &[&'a SqlFunctionArg],
) -> Result<Vec<&'a SqlFunctionArgExpr>> {
    args.iter()
        .map(|arg| match arg {
            SqlFunctionArg::Named { .. } => {
                Err(TranslateError::NamedFunctionArgNotSupported.into())
            }
            SqlFunctionArg::Unnamed(arg_expr) => Ok(arg_expr),
        })
        .collect::<Result<Vec<_>>>()
}

/// Builds an [`Aggregate`] from a resolved aggregate function name and its
/// (already named-arg-checked) argument list. Shared by the plain
/// `SELECT`-list aggregate path and the window-aggregate path in
/// [`translate_window_function`]. The only difference between the two is
/// which names are allowed to reach this function at all: window functions
/// deliberately keep `VARIANCE`/`STDEV` out of scope (checked by the caller,
/// not here), while the plain path allows every name below.
fn translate_aggregate_call(
    params: &[ParamLiteral],
    name: &str,
    function_arg_exprs: Vec<&SqlFunctionArgExpr>,
    distinct: bool,
) -> Result<Aggregate> {
    if name == "COUNT" {
        check_len(name.to_owned(), function_arg_exprs.len(), 1)?;

        let count_arg = match function_arg_exprs[0] {
            SqlFunctionArgExpr::Expr(expr) => CountArgExpr::Expr(translate_expr(expr, params)?),
            SqlFunctionArgExpr::QualifiedWildcard(idents) => {
                let table_name = translate_object_name(idents)?;
                let idents = format!("{table_name}.*");

                return Err(TranslateError::QualifiedWildcardInCountNotSupported(idents).into());
            }
            SqlFunctionArgExpr::Wildcard => CountArgExpr::Wildcard,
        };

        return Ok(Aggregate::count(count_arg, distinct));
    }

    check_len(name.to_owned(), function_arg_exprs.len(), 1)?;
    let args = translate_function_arg_exprs(function_arg_exprs)?;
    let expr = translate_expr(args[0], params)?;

    Ok(match name {
        "SUM" => Aggregate::sum(expr, distinct),
        "MIN" => Aggregate::min(expr, distinct),
        "MAX" => Aggregate::max(expr, distinct),
        "AVG" => Aggregate::avg(expr, distinct),
        "VARIANCE" => Aggregate::variance(expr, distinct),
        "STDEV" => Aggregate::stdev(expr, distinct),
        _ => unreachable!("caller only reaches here for a name it has already recognized"),
    })
}

/// The aggregate functions usable as window aggregates, `<func>(...) OVER
/// (...)`. `VARIANCE`/`STDEV` are regular aggregates but are deliberately
/// out of scope for window functions.
const WINDOW_AGGREGATE_FUNCTION_NAMES: [&str; 5] = ["COUNT", "SUM", "MIN", "MAX", "AVG"];

/// Every function name `GlueSQL` recognizes as an aggregate, used for the
/// plain `SELECT`-list aggregate path (a superset of
/// [`WINDOW_AGGREGATE_FUNCTION_NAMES`], since `VARIANCE`/`STDEV` are regular
/// aggregates but stay out of scope for window functions).
const AGGREGATE_FUNCTION_NAMES: [&str; 7] =
    ["COUNT", "SUM", "MIN", "MAX", "AVG", "VARIANCE", "STDEV"];

fn translate_window_function(
    params: &[ParamLiteral],
    name: String,
    args: &SqlFunctionArguments,
    over: &SqlWindowType,
) -> Result<Expr> {
    let (args, distinct) = translate_call_args(args)?;

    if distinct {
        return Err(TranslateError::DistinctNotSupportedInWindowFunction.into());
    }

    let sql_window_spec = match over {
        SqlWindowType::WindowSpec(spec) => spec,
        SqlWindowType::NamedWindow(_) => {
            return Err(TranslateError::UnsupportedWindowOption(WindowOption::NamedWindow).into());
        }
    };

    if sql_window_spec.window_frame.is_some() {
        return Err(TranslateError::UnsupportedWindowOption(WindowOption::Frame).into());
    }

    let partition_by = sql_window_spec
        .partition_by
        .iter()
        .map(|expr| translate_expr(expr, params))
        .collect::<Result<Vec<_>>>()?;
    let order_by = sql_window_spec
        .order_by
        .iter()
        .map(|expr| translate_order_by_expr(expr, params))
        .collect::<Result<Vec<_>>>()?;
    let window_spec = WindowSpec {
        partition_by,
        order_by,
    };

    let function_arg_exprs = reject_named_function_args(&args)?;

    let func = match name.as_str() {
        "ROW_NUMBER" => {
            check_len(name, args.len(), 0)?;
            WindowFunction::RowNumber
        }
        "RANK" => {
            check_len(name, args.len(), 0)?;
            WindowFunction::Rank
        }
        "DENSE_RANK" => {
            check_len(name, args.len(), 0)?;
            WindowFunction::DenseRank
        }
        "LAG" | "LEAD" => {
            check_len_range(name.clone(), args.len(), 1, 3)?;

            let raw_args = translate_function_arg_exprs(function_arg_exprs)?;
            let expr = translate_expr(raw_args[0], params)?;
            let offset = raw_args
                .get(1)
                .map(|offset| translate_window_offset(offset, params))
                .transpose()?
                .unwrap_or_else(|| Expr::Literal(Literal::Number(BigDecimal::from(1))));
            let default = raw_args
                .get(2)
                .map(|default| translate_expr(default, params))
                .transpose()?;

            if name == "LAG" {
                WindowFunction::Lag {
                    expr,
                    offset,
                    default,
                }
            } else {
                WindowFunction::Lead {
                    expr,
                    offset,
                    default,
                }
            }
        }
        _ if WINDOW_AGGREGATE_FUNCTION_NAMES.contains(&name.as_str()) => {
            let aggregate = translate_aggregate_call(params, &name, function_arg_exprs, false)?;

            WindowFunction::Aggregate(aggregate)
        }
        _ => return Err(TranslateError::UnsupportedWindowFunction(name).into()),
    };

    Ok(Expr::Window(Box::new(Window {
        func,
        over: window_spec,
    })))
}

pub(crate) fn translate_function(
    params: &[ParamLiteral],
    sql_function: &SqlFunction,
) -> Result<Expr> {
    let SqlFunction {
        name,
        args,
        filter,
        null_treatment,
        over,
        within_group,
        ..
    } = sql_function;

    let name = translate_object_name(name)?.to_uppercase();

    if let Some(over) = over {
        if filter.is_some() {
            return Err(TranslateError::UnsupportedWindowOption(WindowOption::Filter).into());
        }

        if null_treatment.is_some() {
            return Err(
                TranslateError::UnsupportedWindowOption(WindowOption::NullTreatment).into(),
            );
        }

        if !within_group.is_empty() {
            return Err(TranslateError::UnsupportedWindowOption(WindowOption::WithinGroup).into());
        }

        return translate_window_function(params, name, args, over);
    }

    let (args, distinct) = translate_call_args(args)?;
    let function_arg_exprs = reject_named_function_args(&args)?;

    if AGGREGATE_FUNCTION_NAMES.contains(&name.as_str()) {
        let aggregate = translate_aggregate_call(params, &name, function_arg_exprs, distinct)?;

        return Ok(Expr::Aggregate(Box::new(aggregate)));
    }

    let args = translate_function_arg_exprs(function_arg_exprs)?;

    match name.as_str() {
        "COALESCE" => {
            let exprs = args
                .into_iter()
                .map(|expr| translate_expr(expr, params))
                .collect::<Result<Vec<_>>>()?;
            Ok(Expr::Function(Box::new(Function::Coalesce(exprs))))
        }
        "CONCAT" => {
            let exprs = args
                .into_iter()
                .map(|expr| translate_expr(expr, params))
                .collect::<Result<Vec<_>>>()?;
            Ok(Expr::Function(Box::new(Function::Concat(exprs))))
        }
        "CONCAT_WS" => {
            check_len_min(name, args.len(), 2)?;
            let separator = translate_expr(args[0], params)?;
            let exprs = args
                .into_iter()
                .skip(1)
                .map(|expr| translate_expr(expr, params))
                .collect::<Result<Vec<_>>>()?;
            Ok(Expr::Function(Box::new(Function::ConcatWs {
                separator,
                exprs,
            })))
        }
        "FIND_IDX" => {
            check_len_range(name, args.len(), 2, 3)?;

            let from_expr = translate_expr(args[0], params)?;
            let sub_expr = translate_expr(args[1], params)?;
            let start = (args.len() > 2)
                .then(|| translate_expr(args[2], params))
                .transpose()?;

            Ok(Expr::Function(Box::new(Function::FindIdx {
                from_expr,
                sub_expr,
                start,
            })))
        }
        "LOWER" => translate_function_one_arg(params, Function::Lower, &args, name),
        "INITCAP" => translate_function_one_arg(params, Function::Initcap, &args, name),
        "UPPER" => translate_function_one_arg(params, Function::Upper, &args, name),
        "LEFT" => {
            check_len(name, args.len(), 2)?;

            let expr = translate_expr(args[0], params)?;
            let size = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::Left { expr, size })))
        }
        "IFNULL" => {
            check_len(name, args.len(), 2)?;
            let expr = translate_expr(args[0], params)?;
            let then = translate_expr(args[1], params)?;
            Ok(Expr::Function(Box::new(Function::IfNull { expr, then })))
        }
        "NULLIF" => {
            check_len(name, args.len(), 2)?;
            let expr1 = translate_expr(args[0], params)?;
            let expr2 = translate_expr(args[1], params)?;
            Ok(Expr::Function(Box::new(Function::NullIf { expr1, expr2 })))
        }
        "RIGHT" => {
            check_len(name, args.len(), 2)?;

            let expr = translate_expr(args[0], params)?;
            let size = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::Right { expr, size })))
        }
        "SQRT" => {
            check_len(name, args.len(), 1)?;

            translate_expr(args[0], params)
                .map(Function::Sqrt)
                .map(Box::new)
                .map(Expr::Function)
        }
        "POWER" => {
            check_len(name, args.len(), 2)?;

            let expr = translate_expr(args[0], params)?;
            let power = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::Power { expr, power })))
        }
        "LPAD" => {
            check_len_range(name, args.len(), 2, 3)?;

            let expr = translate_expr(args[0], params)?;
            let size = translate_expr(args[1], params)?;
            let fill = if args.len() == 2 {
                None
            } else {
                Some(translate_expr(args[2], params)?)
            };

            Ok(Expr::Function(Box::new(Function::Lpad {
                expr,
                size,
                fill,
            })))
        }
        "RPAD" => {
            check_len_range(name, args.len(), 2, 3)?;

            let expr = translate_expr(args[0], params)?;
            let size = translate_expr(args[1], params)?;
            let fill = if args.len() == 2 {
                None
            } else {
                Some(translate_expr(args[2], params)?)
            };

            Ok(Expr::Function(Box::new(Function::Rpad {
                expr,
                size,
                fill,
            })))
        }
        "RAND" => {
            check_len_range(name, args.len(), 0, 1)?;
            let v = if args.is_empty() {
                None
            } else {
                Some(translate_expr(args[0], params)?)
            };
            Ok(Expr::Function(Box::new(Function::Rand(v))))
        }
        "ROUND" => translate_function_one_arg(params, Function::Round, &args, name),
        "TRUNC" => translate_function_one_arg(params, Function::Trunc, &args, name),
        "EXP" => translate_function_one_arg(params, Function::Exp, &args, name),
        "LN" => translate_function_one_arg(params, Function::Ln, &args, name),
        "LOG" => {
            check_len(name, args.len(), 2)?;

            let antilog = translate_expr(args[0], params)?;
            let base = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::Log { antilog, base })))
        }
        "LOG2" => translate_function_one_arg(params, Function::Log2, &args, name),
        "LOG10" => translate_function_one_arg(params, Function::Log10, &args, name),
        "SIN" => translate_function_one_arg(params, Function::Sin, &args, name),
        "COS" => translate_function_one_arg(params, Function::Cos, &args, name),
        "TAN" => translate_function_one_arg(params, Function::Tan, &args, name),
        "ASIN" => translate_function_one_arg(params, Function::Asin, &args, name),
        "ACOS" => translate_function_one_arg(params, Function::Acos, &args, name),
        "ATAN" => translate_function_one_arg(params, Function::Atan, &args, name),
        "RADIANS" => translate_function_one_arg(params, Function::Radians, &args, name),
        "DEGREES" => translate_function_one_arg(params, Function::Degrees, &args, name),
        "PI" => translate_function_zero_arg(Function::Pi(), &args, name),
        "NOW" => translate_function_zero_arg(Function::Now(), &args, name),
        "CURRENT_DATE" => translate_function_zero_arg(Function::CurrentDate(), &args, name),
        "CURRENT_TIME" => translate_function_zero_arg(Function::CurrentTime(), &args, name),
        "CURRENT_TIMESTAMP" => {
            translate_function_zero_arg(Function::CurrentTimestamp(), &args, name)
        }
        "GCD" => {
            check_len(name, args.len(), 2)?;

            let left = translate_expr(args[0], params)?;
            let right = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::Gcd { left, right })))
        }
        "LAST_DAY" => {
            check_len(name, args.len(), 1)?;

            let expr = translate_expr(args[0], params)?;

            Ok(Expr::Function(Box::new(Function::LastDay(expr))))
        }
        "LCM" => {
            check_len(name, args.len(), 2)?;

            let left = translate_expr(args[0], params)?;
            let right = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::Lcm { left, right })))
        }
        "LTRIM" => translate_function_trim(
            params,
            |expr, chars| Function::Ltrim { expr, chars },
            &args,
            name,
        ),
        "RTRIM" => translate_function_trim(
            params,
            |expr, chars| Function::Rtrim { expr, chars },
            &args,
            name,
        ),
        "DIV" => {
            check_len(name, args.len(), 2)?;

            let dividend = translate_expr(args[0], params)?;
            let divisor = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::Div {
                dividend,
                divisor,
            })))
        }
        "MOD" => {
            check_len(name, args.len(), 2)?;

            let dividend = translate_expr(args[0], params)?;
            let divisor = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::Mod {
                dividend,
                divisor,
            })))
        }
        "REVERSE" => translate_function_one_arg(params, Function::Reverse, &args, name),
        "REPLACE" => {
            check_len(name, args.len(), 3)?;
            let expr = translate_expr(args[0], params)?;
            let old = translate_expr(args[1], params)?;
            let new = translate_expr(args[2], params)?;

            Ok(Expr::Function(Box::new(Function::Replace {
                expr,
                old,
                new,
            })))
        }
        "REPEAT" => {
            check_len(name, args.len(), 2)?;

            let expr = translate_expr(args[0], params)?;
            let num = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::Repeat { expr, num })))
        }
        "SUBSTR" => {
            check_len_range(name, args.len(), 2, 3)?;

            let expr = translate_expr(args[0], params)?;
            let start = translate_expr(args[1], params)?;
            let count = (args.len() > 2)
                .then(|| translate_expr(args[2], params))
                .transpose()?;

            Ok(Expr::Function(Box::new(Function::Substr {
                expr,
                start,
                count,
            })))
        }
        "UNWRAP" => {
            check_len(name, args.len(), 2)?;

            let expr = translate_expr(args[0], params)?;
            let selector = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::Unwrap {
                expr,
                selector,
            })))
        }
        "ABS" => translate_function_one_arg(params, Function::Abs, &args, name),
        "SIGN" => translate_function_one_arg(params, Function::Sign, &args, name),
        "GENERATE_UUID" => translate_function_zero_arg(Function::GenerateUuid(), &args, name),
        "FORMAT" => {
            check_len(name, args.len(), 2)?;

            let expr = translate_expr(args[0], params)?;
            let format = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::Format { expr, format })))
        }
        "TO_DATE" => {
            check_len(name, args.len(), 2)?;

            let expr = translate_expr(args[0], params)?;
            let format = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::ToDate { expr, format })))
        }

        "TO_TIMESTAMP" => {
            check_len(name, args.len(), 2)?;

            let expr = translate_expr(args[0], params)?;
            let format = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::ToTimestamp {
                expr,
                format,
            })))
        }
        "TO_TIME" => {
            check_len(name, args.len(), 2)?;

            let expr = translate_expr(args[0], params)?;
            let format = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::ToTime { expr, format })))
        }
        "ADD_MONTH" => {
            check_len(name, args.len(), 2)?;

            let expr = translate_expr(args[0], params)?;
            let size = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::AddMonth { expr, size })))
        }
        "ASCII" => {
            check_len(name, args.len(), 1)?;

            let expr = translate_expr(args[0], params)?;
            Ok(Expr::Function(Box::new(Function::Ascii(expr))))
        }
        "CHR" => {
            check_len(name, args.len(), 1)?;

            let expr = translate_expr(args[0], params)?;
            Ok(Expr::Function(Box::new(Function::Chr(expr))))
        }
        "MD5" => {
            check_len(name, args.len(), 1)?;

            let expr = translate_expr(args[0], params)?;
            Ok(Expr::Function(Box::new(Function::Md5(expr))))
        }
        "HEX" => {
            check_len(name, args.len(), 1)?;

            let expr = translate_expr(args[0], params)?;
            Ok(Expr::Function(Box::new(Function::Hex(expr))))
        }
        "LENGTH" => {
            check_len(name, args.len(), 1)?;

            let expr = translate_expr(args[0], params)?;
            Ok(Expr::Function(Box::new(Function::Length(expr))))
        }
        "APPEND" => {
            check_len(name, args.len(), 2)?;
            let expr = translate_expr(args[0], params)?;
            let value = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::Append { expr, value })))
        }
        "PREPEND" => {
            check_len(name, args.len(), 2)?;
            let expr = translate_expr(args[0], params)?;
            let value = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::Prepend { expr, value })))
        }
        "SKIP" => {
            check_len(name, args.len(), 2)?;
            let expr = translate_expr(args[0], params)?;
            let size = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::Skip { expr, size })))
        }
        "SORT" => {
            check_len_range(name, args.len(), 1, 2)?;
            let expr = translate_expr(args[0], params)?;
            let order = (args.len() > 1)
                .then(|| translate_expr(args[1], params))
                .transpose()?;

            Ok(Expr::Function(Box::new(Function::Sort { expr, order })))
        }
        "TAKE" => {
            check_len(name, args.len(), 2)?;
            let expr = translate_expr(args[0], params)?;
            let size = translate_expr(args[1], params)?;

            Ok(Expr::Function(Box::new(Function::Take { expr, size })))
        }
        "POINT" => {
            check_len(name, args.len(), 2)?;
            let x = translate_expr(args[0], params)?;
            let y = translate_expr(args[1], params)?;
            Ok(Expr::Function(Box::new(Function::Point { x, y })))
        }
        "GET_X" => {
            check_len(name, args.len(), 1)?;

            let expr = translate_expr(args[0], params)?;
            Ok(Expr::Function(Box::new(Function::GetX(expr))))
        }
        "GET_Y" => {
            check_len(name, args.len(), 1)?;

            let expr = translate_expr(args[0], params)?;
            Ok(Expr::Function(Box::new(Function::GetY(expr))))
        }
        "CALC_DISTANCE" => {
            check_len(name, args.len(), 2)?;

            let geometry1 = translate_expr(args[0], params)?;
            let geometry2 = translate_expr(args[1], params)?;
            Ok(Expr::Function(Box::new(Function::CalcDistance {
                geometry1,
                geometry2,
            })))
        }
        "IS_EMPTY" => {
            check_len(name, args.len(), 1)?;

            let expr = translate_expr(args[0], params)?;
            Ok(Expr::Function(Box::new(Function::IsEmpty(expr))))
        }
        "SLICE" => {
            check_len(name, args.len(), 3)?;
            let expr = translate_expr(args[0], params)?;
            let start = translate_expr(args[1], params)?;
            let length = translate_expr(args[2], params)?;

            Ok(Expr::Function(Box::new(Function::Slice {
                expr,
                start,
                length,
            })))
        }
        "GREATEST" => {
            check_len_min(name, args.len(), 2)?;
            let exprs = args
                .into_iter()
                .map(|expr| translate_expr(expr, params))
                .collect::<Result<Vec<_>>>()?;
            Ok(Expr::Function(Box::new(Function::Greatest(exprs))))
        }
        "ENTRIES" => {
            check_len(name, args.len(), 1)?;

            let expr = translate_expr(args[0], params)?;
            Ok(Expr::Function(Box::new(Function::Entries(expr))))
        }
        "KEYS" => {
            check_len(name, args.len(), 1)?;

            let expr = translate_expr(args[0], params)?;
            Ok(Expr::Function(Box::new(Function::Keys(expr))))
        }
        "VALUES" => {
            check_len(name, args.len(), 1)?;

            let expr = translate_expr(args[0], params)?;
            Ok(Expr::Function(Box::new(Function::Values(expr))))
        }
        "SPLICE" => {
            check_len_range(name, args.len(), 3, 4)?;
            let list_data = translate_expr(args[0], params)?;
            let begin_index = translate_expr(args[1], params)?;
            let end_index = translate_expr(args[2], params)?;
            let values = if args.len() == 4 {
                Some(translate_expr(args[3], params)?)
            } else {
                None
            };
            Ok(Expr::Function(Box::new(Function::Splice {
                list_data,
                begin_index,
                end_index,
                values,
            })))
        }
        "DEDUP" => {
            check_len(name, args.len(), 1)?;
            let list = translate_expr(args[0], params)?;
            Ok(Expr::Function(Box::new(Function::Dedup(list))))
        }
        _ => {
            let exprs = args
                .into_iter()
                .map(|expr| translate_expr(expr, params))
                .collect::<Result<Vec<_>>>()?;
            Ok(Expr::Function(Box::new(Function::Custom { name, exprs })))
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{ast::DataType, parse_sql::parse_expr, translate::translate_expr},
    };

    #[test]
    fn cast() {
        use crate::translate::NO_PARAMS;

        let expr = |sql| parse_expr(sql).and_then(|parsed| translate_expr(&parsed, NO_PARAMS));

        let actual = expr("CAST(name AS TEXT)");
        let expected = Ok(Expr::Function(Box::new(Function::Cast {
            expr: Expr::Identifier("name".to_owned()),
            data_type: DataType::Text,
        })));
        assert_eq!(actual, expected);

        let actual = expr("name::TEXT");
        let expected = Ok(Expr::Function(Box::new(Function::Cast {
            expr: Expr::Identifier("name".to_owned()),
            data_type: DataType::Text,
        })));
        assert_eq!(actual, expected);

        let actual = expr("TRY_CAST(id AS BOOLEAN)");
        let expected = Err(TranslateError::TryCastNotSupported.into());
        assert_eq!(actual, expected);

        let actual = expr("SAFE_CAST(id AS UINT8)");
        let expected = Err(TranslateError::SafeCastNotSupported.into());
        assert_eq!(actual, expected);
    }
}
