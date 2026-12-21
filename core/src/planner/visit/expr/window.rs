use {
    super::{super::Visitor, walk_aggregate},
    crate::plan::{WindowExprPlan, WindowFunctionPlan},
};

// Visits the expressions owned by the window: PARTITION BY, then ORDER BY, then the
// function arguments. A window aggregate contributes its argument expression.
pub fn walk_window<V: Visitor + ?Sized>(
    visitor: &mut V,
    window: &WindowExprPlan,
) -> Result<(), V::Error> {
    for expr in &window.over.partition_by {
        visitor.visit_expr(expr)?;
    }
    for order_by in &window.over.order_by {
        visitor.visit_expr(&order_by.expr)?;
    }

    match &window.func {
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
        WindowFunctionPlan::Aggregate(aggregate) => walk_aggregate(visitor, aggregate)?,
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use {
        super::super::{try_visit_expr, try_visit_window},
        crate::{
            parse_sql::parse_expr,
            plan::ExprPlan,
            translate::{NO_PARAMS, translate_expr},
        },
    };

    fn expr(sql: &str) -> ExprPlan {
        ExprPlan::from(translate_expr(&parse_expr(sql).expect(sql), NO_PARAMS).expect(sql))
    }

    fn identifiers(expr: &ExprPlan) -> Vec<String> {
        let mut visited = Vec::new();
        let result: Result<(), &str> = try_visit_expr(expr, &mut |expr| {
            if let ExprPlan::Identifier(name) = expr {
                visited.push(name.clone());
            }
            Ok(())
        });
        assert_eq!(result, Ok(()));
        visited
    }

    #[test]
    fn visit_window_variants() {
        let test = |input: &str, expected: &[&str]| {
            assert_eq!(identifiers(&expr(input)), expected, "{input}");
        };

        test("ROW_NUMBER() OVER ()", &[]);
        test(
            "ROW_NUMBER() OVER (PARTITION BY a, b ORDER BY c)",
            &["a", "b", "c"],
        );
        test("RANK() OVER (ORDER BY a DESC, b)", &["a", "b"]);
        test("DENSE_RANK() OVER (PARTITION BY a)", &["a"]);
        test("LAG(x) OVER (ORDER BY o)", &["o", "x"]);
        test(
            "LEAD(x, 2, d) OVER (PARTITION BY p ORDER BY o)",
            &["p", "o", "x", "d"],
        );
        test("SUM(x) OVER (PARTITION BY p ORDER BY o)", &["p", "o", "x"]);
        test("COUNT(*) OVER (PARTITION BY p)", &["p"]);
    }

    #[test]
    fn try_visit_window_stops_at_the_first_error() {
        let ExprPlan::Window(window) = expr("LAG(x, 1, d) OVER (PARTITION BY p ORDER BY o)") else {
            panic!("expected a window expression");
        };
        let order = ["p", "o", "x", "d"];

        for stop in order {
            let mut visited = Vec::new();
            let actual = try_visit_window(&window, &mut |expr| {
                let ExprPlan::Identifier(name) = expr else {
                    return Ok(());
                };
                visited.push(name.as_str().to_owned());
                if name == stop { Err("stop") } else { Ok(()) }
            });

            let end = order.iter().position(|name| *name == stop).unwrap();
            assert_eq!(actual, Err("stop"), "{stop}");
            assert_eq!(visited, order[..=end], "{stop}");
        }
    }
}
