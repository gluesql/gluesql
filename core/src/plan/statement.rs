mod ddl;
mod expr;
mod function;
mod projection;
mod query;
mod schema;

pub use {
    ddl::{
        AlterTableOperationPlan, ColumnDefPlan, CreateTableColumnsPlan, DefaultExpr,
        OperateFunctionArgPlan,
    },
    expr::{
        AggregateExprPlan, AggregateFunctionPlan, CountArgExprPlan, ExprPlan, plan_scalar_expr,
    },
    function::{CustomFunctionPlan, FunctionPlan},
    projection::{ProjectionPlan, SelectItemPlan},
    query::{
        AggregationInputPlan, AggregationPlan, DerivedSourcePlan, DictionarySourcePlan,
        DistinctInputPlan, DistinctPlan, FilterInputPlan, FilterPlan, HashJoinInputPlan,
        HashJoinPlan, HavingPlan, IndexPredicatePlan, InnerJoinInputPlan, InnerJoinPlan,
        JoinConditionInputPlan, JoinConditionPlan, LeftOuterJoinInputPlan, LeftOuterJoinPlan,
        LimitInputPlan, LimitPlan, NativeColumnPlan, NativeSourcePlan, NestedLoopJoinInputPlan,
        NestedLoopJoinPlan, OffsetInputPlan, OffsetPlan, OrderByExprPlan, ProjectInputPlan,
        ProjectPlan, QueryPlan, SelectOrderByPlan, SeriesSourcePlan, SourcePlan, TableAccessPlan,
        TableAliasPlan, TableSourcePlan, ValuesOrderByPlan, ValuesPlan,
    },
    schema::{SchemaMap, SchemaMapPlan, SchemaPlan},
};

use {
    crate::ast::{self, ForeignKey, Variable},
    crate::data::Key,
    serde::{Deserialize, Serialize},
};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct StatementPlan {
    pub kind: StatementPlanKind,
    pub functions: Vec<CustomFunctionPlan>,
    pub schema_map: SchemaMapPlan,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum StatementPlanKind {
    ShowColumns {
        table_name: String,
    },
    Query(QueryPlan),
    Insert {
        table_name: String,
        columns: Vec<String>,
        source: QueryPlan,
    },
    Update {
        table_name: String,
        assignments: Vec<AssignmentPlan>,
        selection: Option<ExprPlan>,
        #[serde(default)]
        primary_key: Option<Key>,
    },
    Delete {
        table_name: String,
        selection: Option<ExprPlan>,
        #[serde(default)]
        primary_key: Option<Key>,
    },
    CreateTable {
        if_not_exists: bool,
        name: String,
        columns: CreateTableColumnsPlan,
        source: Option<Box<QueryPlan>>,
        engine: Option<String>,
        foreign_keys: Vec<ForeignKey>,
        comment: Option<String>,
    },
    CreateFunction {
        or_replace: bool,
        name: String,
        args: Vec<ast::OperateFunctionArg>,
        return_: ast::Expr,
    },
    AlterTable {
        name: String,
        operation: AlterTableOperationPlan,
    },
    DropTable {
        if_exists: bool,
        names: Vec<String>,
        cascade: bool,
    },
    DropFunction {
        if_exists: bool,
        names: Vec<String>,
    },
    CreateIndex {
        name: String,
        table_name: String,
        column: ast::OrderByExpr,
    },
    DropIndex {
        name: String,
        table_name: String,
    },
    StartTransaction,
    Commit,
    Rollback,
    ShowVariable(Variable),
    ShowIndexes(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AssignmentPlan {
    pub id: String,
    pub value: ExprPlan,
}

impl From<ast::Statement> for StatementPlanKind {
    fn from(statement: ast::Statement) -> Self {
        match statement {
            ast::Statement::ShowColumns { table_name } => Self::ShowColumns { table_name },
            ast::Statement::Query(query) => Self::Query(query.into()),
            ast::Statement::Insert {
                table_name,
                columns,
                source,
            } => Self::Insert {
                table_name,
                columns,
                source: source.into(),
            },
            ast::Statement::Update {
                table_name,
                assignments,
                selection,
            } => Self::Update {
                table_name,
                assignments: assignments.into_iter().map(Into::into).collect(),
                selection: selection.map(Into::into),
                primary_key: None,
            },
            ast::Statement::Delete {
                table_name,
                selection,
            } => Self::Delete {
                table_name,
                selection: selection.map(Into::into),
                primary_key: None,
            },
            ast::Statement::CreateTable {
                if_not_exists,
                name,
                columns,
                source,
                engine,
                foreign_keys,
                comment,
            } => {
                let columns = columns.map(|columns| columns.into_iter().map(Into::into).collect());
                let columns = if source.is_some() {
                    CreateTableColumnsPlan::Unplanned { columns }
                } else {
                    columns.map_or(
                        CreateTableColumnsPlan::Schemaless,
                        CreateTableColumnsPlan::Columns,
                    )
                };

                Self::CreateTable {
                    if_not_exists,
                    name,
                    columns,
                    source: source.map(|query| Box::new((*query).into())),
                    engine,
                    foreign_keys,
                    comment,
                }
            }
            ast::Statement::CreateFunction {
                or_replace,
                name,
                args,
                return_,
            } => Self::CreateFunction {
                or_replace,
                name,
                args,
                return_,
            },
            ast::Statement::AlterTable { name, operation } => Self::AlterTable {
                name,
                operation: operation.into(),
            },
            ast::Statement::DropTable {
                if_exists,
                names,
                cascade,
            } => Self::DropTable {
                if_exists,
                names,
                cascade,
            },
            ast::Statement::DropFunction { if_exists, names } => {
                Self::DropFunction { if_exists, names }
            }
            ast::Statement::CreateIndex {
                name,
                table_name,
                column,
            } => Self::CreateIndex {
                name,
                table_name,
                column,
            },
            ast::Statement::DropIndex { name, table_name } => Self::DropIndex { name, table_name },
            ast::Statement::StartTransaction => Self::StartTransaction,
            ast::Statement::Commit => Self::Commit,
            ast::Statement::Rollback => Self::Rollback,
            ast::Statement::ShowVariable(variable) => Self::ShowVariable(variable),
            ast::Statement::ShowIndexes(table_name) => Self::ShowIndexes(table_name),
        }
    }
}

impl From<ast::Assignment> for AssignmentPlan {
    fn from(assignment: ast::Assignment) -> Self {
        let ast::Assignment { id, value } = assignment;

        Self {
            id,
            value: value.into(),
        }
    }
}

impl From<StatementPlanKind> for StatementPlan {
    fn from(kind: StatementPlanKind) -> Self {
        Self {
            kind,
            functions: Vec::new(),
            schema_map: SchemaMapPlan::Unplanned,
        }
    }
}

impl From<ast::Statement> for StatementPlan {
    fn from(statement: ast::Statement) -> Self {
        StatementPlanKind::from(statement).into()
    }
}

#[cfg(test)]
mod tests {
    use {
        super::{CreateTableColumnsPlan, StatementPlanKind},
        crate::{
            ast::{DataType, Literal},
            parse_sql::parse,
            plan::{ColumnDefPlan, ExprPlan, QueryPlan, ValuesPlan},
            translate::translate,
        },
    };

    #[test]
    fn create_table_columns() {
        let test = |sql: &str, columns, source: Option<QueryPlan>| {
            let parsed = parse(sql).expect(sql);
            let actual = StatementPlanKind::from(translate(&parsed[0]).expect(sql));
            let expected = StatementPlanKind::CreateTable {
                if_not_exists: false,
                name: "Item".to_owned(),
                columns,
                source: source.map(Box::new),
                engine: None,
                foreign_keys: Vec::new(),
                comment: None,
            };
            assert_eq!(actual, expected, "{sql}");
        };
        let columns = vec![ColumnDefPlan {
            name: "id".to_owned(),
            data_type: DataType::Int,
            nullable: true,
            default: None,
            unique: None,
            comment: None,
        }];
        let source = QueryPlan::Values(ValuesPlan(vec![vec![ExprPlan::Literal(Literal::Number(
            1.into(),
        ))]]));

        test(
            "CREATE TABLE Item",
            CreateTableColumnsPlan::Schemaless,
            None,
        );
        test(
            "CREATE TABLE Item (id INT)",
            CreateTableColumnsPlan::Columns(columns.clone()),
            None,
        );
        test(
            "CREATE TABLE Item AS VALUES (1)",
            CreateTableColumnsPlan::Unplanned { columns: None },
            Some(source.clone()),
        );
        test(
            "CREATE TABLE Item (id INT) AS VALUES (1)",
            CreateTableColumnsPlan::Unplanned {
                columns: Some(columns),
            },
            Some(source),
        );
    }
}
