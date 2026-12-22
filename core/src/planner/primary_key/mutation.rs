use crate::{
    ast::{BinaryOperator, DataType, Literal},
    data::{BigDecimalExt, Key},
    executor::evaluate_stateless,
    plan::{ColumnDefPlan, ExprPlan, SchemaPlan},
};

/// A write may skip other rows only if evaluating the filter there cannot raise
/// a SQL error (AND evaluates both sides). Keep the original predicate on the
/// candidate row, including its original literal/equality semantics.
pub(super) fn mutation_key(schema: &SchemaPlan, table: &str, filter: &ExprPlan) -> Option<Key> {
    let columns = schema.column_defs.as_deref()?;
    // INSERT builds storage keys from the first declared primary column.
    let primary_key = columns
        .iter()
        .find(|column| column.unique.is_some_and(|unique| unique.is_primary))?;
    let column = |expr: &ExprPlan| {
        let name = match expr {
            ExprPlan::Identifier(name) => name,
            ExprPlan::CompoundIdentifier { alias, ident } if alias == table => ident,
            _ => return None,
        };
        columns.iter().find(|column| &column.name == name)
    };
    let is_scalar = |expr: &ExprPlan| column(expr).is_some() || literal(expr).is_some();
    let mut key = None;
    let mut terms = vec![filter];
    while let Some(expr) = terms.pop() {
        match expr {
            ExprPlan::Nested(expr) => terms.push(expr),
            ExprPlan::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } => {
                terms.extend([right.as_ref(), left.as_ref()]);
            }
            ExprPlan::BinaryOp { left, op, right }
                if matches!(
                    op,
                    BinaryOperator::Eq
                        | BinaryOperator::NotEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq
                        | BinaryOperator::Lt
                        | BinaryOperator::LtEq
                ) && is_scalar(left)
                    && is_scalar(right) =>
            {
                if key.is_none() && *op == BinaryOperator::Eq {
                    key = [(left, right), (right, left)]
                        .into_iter()
                        .find_map(|(lhs, rhs)| {
                            if column(lhs)?.name != primary_key.name {
                                return None;
                            }
                            literal_key(primary_key, rhs)
                        });
                }
            }
            _ => return None,
        }
    }
    key
}

// Do not move arithmetic or scaled-number conversions into planning.
fn literal(mut expr: &ExprPlan) -> Option<&ExprPlan> {
    while let ExprPlan::Nested(inner) = expr {
        expr = inner;
    }
    match expr {
        ExprPlan::Literal(Literal::Number(number)) if !number.is_integer_representation() => None,
        ExprPlan::Literal(_) | ExprPlan::Value(_) => Some(expr),
        _ => None,
    }
}

fn literal_key(column: &ColumnDefPlan, expr: &ExprPlan) -> Option<Key> {
    // Floating-point equality can match several physical keys (epsilon), and
    // decimal storage keys need not normalize equivalent scales. SQL text
    // equality does not parse intervals, unlike assignment coercion.
    if matches!(
        column.data_type,
        DataType::Float32 | DataType::Float | DataType::Decimal | DataType::Interval
    ) {
        return None;
    }
    let literal = evaluate_stateless(None, literal(expr)?).ok()?;
    let value = literal.try_into_value(&column.data_type, false).ok()?;
    Key::try_from(value).ok()
}
