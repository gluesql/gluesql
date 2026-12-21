use {
    super::FilterPlan,
    crate::plan::{InnerJoinPlan, LeftOuterJoinPlan, SourcePlan, WindowExprPlan},
    serde::{Deserialize, Serialize},
};

/// The stages that may sit directly below a [`WindowPlan`].
///
/// `GROUP BY`, `HAVING`, `SELECT DISTINCT`, and a plain (non-window)
/// aggregate anywhere in the same projection are all rejected outright when
/// a window function is present (see `planner::window`), so `Aggregation`
/// and `Having` can never reach this stage.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum WindowInputPlan {
    Source(SourcePlan),
    InnerJoin(Box<InnerJoinPlan>),
    LeftOuterJoin(Box<LeftOuterJoinPlan>),
    Filter(FilterPlan),
}

impl WindowInputPlan {
    pub(crate) fn base_source(&self) -> &SourcePlan {
        match self {
            Self::Source(source) => source,
            Self::InnerJoin(join) => join.base_source(),
            Self::LeftOuterJoin(join) => join.base_source(),
            Self::Filter(filter) => filter.input.base_source(),
        }
    }

    pub(crate) fn joined_sources(&self) -> Vec<&SourcePlan> {
        match self {
            Self::Source(_) => Vec::new(),
            Self::InnerJoin(join) => join.joined_sources(),
            Self::LeftOuterJoin(join) => join.joined_sources(),
            Self::Filter(filter) => filter.input.joined_sources(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WindowPlan {
    pub input: WindowInputPlan,
    pub window_slots: Vec<WindowExprPlan>,
}

#[cfg(test)]
mod tests {
    use {
        super::{WindowInputPlan, WindowPlan},
        crate::{
            data::Value,
            plan::{
                ExprPlan, FilterInputPlan, FilterPlan, InnerJoinInputPlan, InnerJoinPlan,
                LeftOuterJoinInputPlan, LeftOuterJoinPlan, NestedLoopJoinInputPlan,
                NestedLoopJoinPlan, ProjectInputPlan, SourcePlan, TableAccessPlan, TableSourcePlan,
            },
        },
        pretty_assertions::assert_eq,
    };

    fn table(name: &str) -> SourcePlan {
        SourcePlan::Table(TableSourcePlan {
            name: name.to_owned(),
            alias: None,
            access: TableAccessPlan::FullScan,
        })
    }

    fn nested_loop() -> NestedLoopJoinPlan {
        NestedLoopJoinPlan {
            input: NestedLoopJoinInputPlan::Source(table("A")),
            right: table("B"),
        }
    }

    #[test]
    fn sources_of_each_input() {
        let inner_join = InnerJoinPlan {
            input: InnerJoinInputPlan::NestedLoop(nested_loop()),
        };
        let left_outer_join = LeftOuterJoinPlan {
            input: LeftOuterJoinInputPlan::NestedLoop(nested_loop()),
        };
        let filter = FilterPlan {
            input: FilterInputPlan::InnerJoin(Box::new(inner_join.clone())),
            expr: ExprPlan::Value(Value::Bool(true)),
        };

        let test = |input: WindowInputPlan, joined: &[SourcePlan]| {
            let project = ProjectInputPlan::Window(WindowPlan {
                input: input.clone(),
                window_slots: Vec::new(),
            });

            assert_eq!(input.base_source(), &table("A"));
            assert_eq!(project.base_source(), &table("A"));
            assert_eq!(input.joined_sources(), joined.iter().collect::<Vec<_>>());
            assert_eq!(project.joined_sources(), joined.iter().collect::<Vec<_>>());
        };

        test(WindowInputPlan::Source(table("A")), &[]);
        test(
            WindowInputPlan::InnerJoin(Box::new(inner_join)),
            &[table("B")],
        );
        test(
            WindowInputPlan::LeftOuterJoin(Box::new(left_outer_join)),
            &[table("B")],
        );
        test(WindowInputPlan::Filter(filter), &[table("B")]);
    }
}
