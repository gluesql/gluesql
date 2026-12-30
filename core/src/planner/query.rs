use {
    super::context::Context,
    crate::plan::{ExprPlan, FunctionPlan, QueryPlan, SchemaPlan, SourcePlan},
    std::{borrow::Cow, rc::Rc},
};

pub trait Planner<'a> {
    fn get_schema(&self, name: &str) -> Option<&'a SchemaPlan>;

    fn query(&self, outer_context: Option<Rc<Context<'a>>>, query: QueryPlan) -> QueryPlan;

    fn subquery_expr(&self, outer_context: Option<Rc<Context<'a>>>, expr: ExprPlan) -> ExprPlan {
        match expr {
            ExprPlan::IsNull(expr) => {
                ExprPlan::IsNull(Box::new(self.subquery_expr(outer_context, *expr)))
            }
            ExprPlan::IsNotNull(expr) => {
                ExprPlan::IsNotNull(Box::new(self.subquery_expr(outer_context, *expr)))
            }
            ExprPlan::InList {
                expr,
                list,
                negated,
            } => {
                let list = list
                    .into_iter()
                    .map(|expr| self.subquery_expr(outer_context.as_ref().map(Rc::clone), expr))
                    .collect();
                let expr = Box::new(self.subquery_expr(outer_context, *expr));

                ExprPlan::InList {
                    expr,
                    list,
                    negated,
                }
            }
            ExprPlan::Subquery(query) => {
                ExprPlan::Subquery(Box::new(self.query(outer_context, *query)))
            }
            ExprPlan::Exists { subquery, negated } => ExprPlan::Exists {
                subquery: Box::new(self.query(outer_context, *subquery)),
                negated,
            },
            ExprPlan::InSubquery {
                expr,
                subquery,
                negated,
            } => {
                let expr =
                    Box::new(self.subquery_expr(outer_context.as_ref().map(Rc::clone), *expr));
                let subquery = Box::new(self.query(outer_context, *subquery));

                ExprPlan::InSubquery {
                    expr,
                    subquery,
                    negated,
                }
            }
            ExprPlan::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let expr =
                    Box::new(self.subquery_expr(outer_context.as_ref().map(Rc::clone), *expr));
                let low = Box::new(self.subquery_expr(outer_context.as_ref().map(Rc::clone), *low));
                let high = Box::new(self.subquery_expr(outer_context, *high));

                ExprPlan::Between {
                    expr,
                    negated,
                    low,
                    high,
                }
            }
            ExprPlan::Like {
                expr,
                negated,
                pattern,
                escape,
            } => {
                let expr =
                    Box::new(self.subquery_expr(outer_context.as_ref().map(Rc::clone), *expr));
                let pattern =
                    Box::new(self.subquery_expr(outer_context.as_ref().map(Rc::clone), *pattern));

                ExprPlan::Like {
                    expr,
                    negated,
                    pattern,
                    escape,
                }
            }
            ExprPlan::ILike {
                expr,
                negated,
                pattern,
                escape,
            } => {
                let expr =
                    Box::new(self.subquery_expr(outer_context.as_ref().map(Rc::clone), *expr));
                let pattern =
                    Box::new(self.subquery_expr(outer_context.as_ref().map(Rc::clone), *pattern));

                ExprPlan::ILike {
                    expr,
                    negated,
                    pattern,
                    escape,
                }
            }
            ExprPlan::Regex {
                expr,
                negated,
                pattern,
                case_sensitive,
            } => {
                let expr =
                    Box::new(self.subquery_expr(outer_context.as_ref().map(Rc::clone), *expr));
                let pattern =
                    Box::new(self.subquery_expr(outer_context.as_ref().map(Rc::clone), *pattern));

                ExprPlan::Regex {
                    expr,
                    negated,
                    pattern,
                    case_sensitive,
                }
            }
            ExprPlan::BinaryOp { left, op, right } => ExprPlan::BinaryOp {
                left: Box::new(self.subquery_expr(outer_context.as_ref().map(Rc::clone), *left)),
                op,
                right: Box::new(self.subquery_expr(outer_context, *right)),
            },
            ExprPlan::UnaryOp { op, expr } => ExprPlan::UnaryOp {
                op,
                expr: Box::new(self.subquery_expr(outer_context, *expr)),
            },
            ExprPlan::Nested(expr) => {
                ExprPlan::Nested(Box::new(self.subquery_expr(outer_context, *expr)))
            }
            ExprPlan::Case {
                operand,
                when_then,
                else_result,
            } => {
                let operand = operand.map(|expr| {
                    Box::new(self.subquery_expr(outer_context.as_ref().map(Rc::clone), *expr))
                });
                let when_then = when_then
                    .into_iter()
                    .map(|(when, then)| {
                        let when = self.subquery_expr(outer_context.as_ref().map(Rc::clone), when);
                        let then = self.subquery_expr(outer_context.as_ref().map(Rc::clone), then);

                        (when, then)
                    })
                    .collect();
                let else_result =
                    else_result.map(|expr| Box::new(self.subquery_expr(outer_context, *expr)));

                ExprPlan::Case {
                    operand,
                    when_then,
                    else_result,
                }
            }
            ExprPlan::ArrayIndex { obj, indexes } => {
                let indexes = indexes
                    .into_iter()
                    .map(|expr| self.subquery_expr(outer_context.as_ref().map(Rc::clone), expr))
                    .collect();
                let obj = Box::new(self.subquery_expr(outer_context, *obj));
                ExprPlan::ArrayIndex { obj, indexes }
            }
            ExprPlan::Array { elem } => {
                let elem = elem
                    .into_iter()
                    .map(|expr| self.subquery_expr(outer_context.as_ref().map(Rc::clone), expr))
                    .collect();
                ExprPlan::Array { elem }
            }
            ExprPlan::Interval {
                expr,
                leading_field,
                last_field,
            } => ExprPlan::Interval {
                expr: Box::new(self.subquery_expr(outer_context, *expr)),
                leading_field,
                last_field,
            },
            ExprPlan::Function(func) => match *func {
                FunctionPlan::Cast { expr, data_type } => {
                    ExprPlan::Function(Box::new(FunctionPlan::Cast {
                        expr: self.subquery_expr(outer_context, expr),
                        data_type,
                    }))
                }
                FunctionPlan::Extract { field, expr } => {
                    ExprPlan::Function(Box::new(FunctionPlan::Extract {
                        field,
                        expr: self.subquery_expr(outer_context, expr),
                    }))
                }
                _ => ExprPlan::Function(func),
            },
            ExprPlan::Identifier(_)
            | ExprPlan::CompoundIdentifier { .. }
            | ExprPlan::Literal(_)
            | ExprPlan::Value(_)
            | ExprPlan::TypedString { .. }
            | ExprPlan::Aggregate(_) => expr,
        }
    }

    fn update_context(
        &self,
        next: Option<Rc<Context<'a>>>,
        source: &SourcePlan,
    ) -> Option<Rc<Context<'a>>> {
        let columns = match source {
            SourcePlan::Table(table) => {
                let Some(SchemaPlan {
                    column_defs: Some(column_defs),
                    ..
                }) = self.get_schema(&table.name)
                else {
                    return next;
                };

                column_defs
                    .iter()
                    .map(|column| Cow::Borrowed(column.name.as_str()))
                    .collect()
            }
            SourcePlan::Native(native) => native
                .columns
                .iter()
                .map(|column| Cow::Owned(column.name.clone()))
                .collect(),
            SourcePlan::Derived(_) | SourcePlan::Series(_) | SourcePlan::Dictionary(_) => {
                return next;
            }
        };

        let context = Context::new(source.alias_name().to_owned(), columns, next);
        Some(Rc::new(context))
    }
}
