use {
    super::{super::VisitorMut, walk_aggregate_mut},
    crate::plan::{WindowExprPlan, WindowFunctionPlan},
};

// Visits the expressions owned by the window: PARTITION BY, then ORDER BY, then the
// function arguments. A window aggregate contributes its argument expression.
pub fn walk_window_mut<V: VisitorMut + ?Sized>(
    visitor: &mut V,
    window: &mut WindowExprPlan,
) -> Result<(), V::Error> {
    for expr in &mut window.over.partition_by {
        visitor.visit_expr(expr)?;
    }
    for order_by in &mut window.over.order_by {
        visitor.visit_expr(&mut order_by.expr)?;
    }

    match &mut window.func {
        WindowFunctionPlan::RowNumber
        | WindowFunctionPlan::Rank
        | WindowFunctionPlan::DenseRank => {}
        WindowFunctionPlan::Lag {
            expr,
            offset,
            default,
        }
        | WindowFunctionPlan::Lead {
            expr,
            offset,
            default,
        } => {
            visitor.visit_expr(expr)?;
            visitor.visit_expr(offset)?;
            if let Some(default) = default {
                visitor.visit_expr(default)?;
            }
        }
        WindowFunctionPlan::Aggregate(aggregate) => walk_aggregate_mut(visitor, aggregate)?,
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use {
        super::super::{try_visit_mut_expr, visit_mut_expr, visit_mut_window},
        crate::{
            parse_sql::parse_expr,
            plan::ExprPlan,
            translate::{NO_PARAMS, translate_expr},
        },
    };

    fn expr(sql: &str) -> ExprPlan {
        ExprPlan::from(translate_expr(&parse_expr(sql).expect(sql), NO_PARAMS).expect(sql))
    }

    fn rename(expr: &mut ExprPlan) {
        if let ExprPlan::Identifier(name) = expr {
            *expr = ExprPlan::Identifier(format!("__{name}__"));
        }
    }

    #[test]
    fn visit_mut_window_variants() {
        let test = |input: &str, expected: &str| {
            let mut actual = expr(input);
            visit_mut_expr(&mut actual, &mut rename);
            assert_eq!(actual, expr(expected), "{input}");
        };

        test("ROW_NUMBER() OVER ()", "ROW_NUMBER() OVER ()");
        test(
            "ROW_NUMBER() OVER (PARTITION BY a, b ORDER BY c)",
            "ROW_NUMBER() OVER (PARTITION BY __a__, __b__ ORDER BY __c__)",
        );
        test(
            "RANK() OVER (ORDER BY a DESC, b)",
            "RANK() OVER (ORDER BY __a__ DESC, __b__)",
        );
        test(
            "DENSE_RANK() OVER (PARTITION BY a)",
            "DENSE_RANK() OVER (PARTITION BY __a__)",
        );
        test(
            "LAG(x) OVER (ORDER BY o)",
            "LAG(__x__) OVER (ORDER BY __o__)",
        );
        test(
            "LEAD(x, 2, d) OVER (PARTITION BY p ORDER BY o)",
            "LEAD(__x__, 2, __d__) OVER (PARTITION BY __p__ ORDER BY __o__)",
        );
        test(
            "SUM(x) OVER (PARTITION BY p ORDER BY o)",
            "SUM(__x__) OVER (PARTITION BY __p__ ORDER BY __o__)",
        );
    }

    #[test]
    fn visit_mut_window_skips_the_window_itself() {
        let mut input = expr("SUM(x) OVER (PARTITION BY p)");
        let ExprPlan::Window(window) = &mut input else {
            panic!("expected a window expression");
        };
        let mut visited = Vec::new();
        visit_mut_window(window, &mut |expr| visited.push(expr.clone()));

        assert_eq!(visited, vec![expr("p"), expr("x")]);
    }

    #[test]
    fn try_visit_mut_window_children_stop_at_the_first_error() {
        let input = expr("LAG(x, 1, d) OVER (PARTITION BY p ORDER BY o)");
        let order = ["p", "o", "x", "d"];

        for stop in order {
            let mut input = input.clone();
            let mut visited = Vec::new();
            let actual = try_visit_mut_expr(&mut input, &mut |expr| {
                let ExprPlan::Identifier(name) = expr else {
                    return Ok(());
                };
                visited.push(name.clone());
                if name == stop { Err("stop") } else { Ok(()) }
            });

            let end = order.iter().position(|name| *name == stop).unwrap();
            assert_eq!(actual, Err("stop"), "{stop}");
            assert_eq!(visited, order[..=end], "{stop}");
        }
    }
}
