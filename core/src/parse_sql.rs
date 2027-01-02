use {
    crate::result::{Error, Result},
    sqlparser::{
        ast::{
            Assignment as SqlAssignment, ColumnDef as SqlColumnDef, DataType as SqlDataType,
            Expr as SqlExpr, Ident as SqlIdent, OrderByExpr as SqlOrderByExpr, Query as SqlQuery,
            SelectItem as SqlSelectItem, Statement as SqlStatement,
        },
        dialect::PostgreSqlDialect,
        parser::{Parser, ParserError},
    },
};

const DIALECT: PostgreSqlDialect = PostgreSqlDialect {};

pub fn parse<Sql: AsRef<str>>(sql: Sql) -> Result<Vec<SqlStatement>> {
    Parser::parse_sql(&DIALECT, sql.as_ref()).map_err(parser_error)
}

fn parser_error(error: ParserError) -> Error {
    // GlueSQL's Error::Parser already supplies the prefix.
    Error::Parser(match error {
        ParserError::ParserError(message) | ParserError::TokenizerError(message) => message,
        ParserError::RecursionLimitExceeded => "recursion limit exceeded".to_owned(),
    })
}

macro_rules! generate_parse_fn {
    ($fn_name: ident, $output_type: ty) => {
        generate_parse_fn!($fn_name, $fn_name(), $output_type);
    };
    ($fn_name: ident, $parse_fn_name: ident($($arg:expr)?), $output_type: ty) => {
        pub fn $fn_name<Sql: AsRef<str>>(sql_expr: Sql) -> Result<$output_type> {
            Parser::new(&DIALECT)
                .try_with_sql(sql_expr.as_ref())
                .and_then(|mut parser| parser.$parse_fn_name($($arg)?))
                .map_err(parser_error)
        }
    };
}

generate_parse_fn!(parse_query, Box<SqlQuery>);
generate_parse_fn!(parse_expr, SqlExpr);
generate_parse_fn!(
    parse_comma_separated_exprs,
    parse_comma_separated(Parser::parse_expr),
    Vec<SqlExpr>
);
generate_parse_fn!(parse_select_item, SqlSelectItem);
generate_parse_fn!(
    parse_select_items,
    parse_comma_separated(Parser::parse_select_item),
    Vec<SqlSelectItem>
);
generate_parse_fn!(parse_interval, SqlExpr);
generate_parse_fn!(parse_order_by_expr, SqlOrderByExpr);
generate_parse_fn!(
    parse_order_by_exprs,
    parse_comma_separated(Parser::parse_order_by_expr),
    Vec<SqlOrderByExpr>
);
generate_parse_fn!(parse_column_def, SqlColumnDef);
generate_parse_fn!(parse_data_type, SqlDataType);
generate_parse_fn!(parse_assignment, SqlAssignment);
generate_parse_fn!(parse_identifiers, Vec<SqlIdent>);

#[cfg(test)]
mod tests {
    use super::Error;

    #[test]
    fn parse() {
        let actual = super::parse("SELEC 1");
        let expected = Err(Error::Parser(
            "Expected: an SQL statement, found: SELEC at Line: 1, Column: 1".to_owned(),
        ));
        assert_eq!(actual, expected);

        let actual = super::parse("SELECT 'hello");
        let expected = Err(Error::Parser(
            "Unterminated string literal at Line: 1, Column: 8".to_owned(),
        ));
        assert_eq!(actual, expected);

        let sql = format!("{}SELECT 1{}", "(".repeat(64), ")".repeat(64));
        let actual = super::parse(sql);
        let expected = Err(Error::Parser("recursion limit exceeded".to_owned()));
        assert_eq!(actual, expected);
    }

    #[test]
    fn parse_expr() {
        let actual = super::parse_expr("'oops");
        let expected = Err(Error::Parser(
            "Unterminated string literal at Line: 1, Column: 1".to_owned(),
        ));
        assert_eq!(actual, expected);
    }

    #[test]
    fn parse_comma_separated_exprs() {
        let actual = super::parse_comma_separated_exprs("1, )");
        let expected = Err(Error::Parser(
            "Expected: an expression, found: ) at Line: 1, Column: 4".to_owned(),
        ));
        assert_eq!(actual, expected);
    }
}
