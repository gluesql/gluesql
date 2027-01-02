use {
    super::{
        ParamLiteral, TranslateError, data_type::translate_data_type, expr::translate_expr,
        translate_foreign_key, translate_object_name,
    },
    crate::{
        ast::{AlterTableOperation, ColumnDef, ColumnUniqueOption, OperateFunctionArg},
        result::Result,
    },
    sqlparser::ast::{
        AlterTableOperation as SqlAlterTableOperation, ColumnDef as SqlColumnDef,
        ColumnOption as SqlColumnOption, ColumnOptionDef as SqlColumnOptionDef,
        OperateFunctionArg as SqlOperateFunctionArg, TableConstraint as SqlTableConstraint,
    },
};

pub(crate) fn translate_alter_table_operation(
    sql_alter_table_operation: &SqlAlterTableOperation,
    params: &[ParamLiteral],
) -> Result<AlterTableOperation> {
    match sql_alter_table_operation {
        SqlAlterTableOperation::AddColumn { column_def, .. } => {
            Ok(AlterTableOperation::AddColumn {
                column_def: translate_column_def(column_def, params)?,
            })
        }
        SqlAlterTableOperation::DropColumn {
            column_name,
            if_exists,
            ..
        } => Ok(AlterTableOperation::DropColumn {
            column_name: column_name.value.clone(),
            if_exists: *if_exists,
        }),
        SqlAlterTableOperation::RenameColumn {
            old_column_name,
            new_column_name,
        } => Ok(AlterTableOperation::RenameColumn {
            old_column_name: old_column_name.value.clone(),
            new_column_name: new_column_name.value.clone(),
        }),
        SqlAlterTableOperation::RenameTable { table_name } => {
            Ok(AlterTableOperation::RenameTable {
                table_name: translate_object_name(table_name)?,
            })
        }
        SqlAlterTableOperation::AddConstraint(
            constraint @ SqlTableConstraint::ForeignKey {
                columns,
                referred_columns,
                ..
            },
        ) => {
            // Only ALTER rejects multi column foreign keys here. The
            // shared translate path also reads stored schemas, and
            // rejecting there would make existing schema files with a
            // multi column constraint unreadable.
            if columns.len() > 1 || referred_columns.len() > 1 {
                return Err(TranslateError::UnsupportedConstraint(constraint.to_string()).into());
            }

            Ok(AlterTableOperation::AddForeignKey {
                foreign_key: translate_foreign_key(constraint)?,
            })
        }
        _ => Err(TranslateError::UnsupportedAlterTableOperation(
            sql_alter_table_operation.to_string(),
        )
        .into()),
    }
}

/// Translates a [`SqlColumnDef`] into `GlueSQL`'s [`ColumnDef`] using the supplied parameters.
///
/// # Errors
///
/// Returns an error when the column definition uses data types, default expressions,
/// or column options (for example `COLLATE`, unsupported constraints) that `GlueSQL` does not
/// support.
pub fn translate_column_def(
    sql_column_def: &SqlColumnDef,
    params: &[ParamLiteral],
) -> Result<ColumnDef> {
    let SqlColumnDef {
        name,
        data_type,
        options,
        ..
    } = sql_column_def;

    let (nullable, default, unique, comment) = options.iter().try_fold(
        (true, None, None, None),
        |(nullable, default, unique, comment), SqlColumnOptionDef { option, .. }| -> Result<_> {
            match option {
                SqlColumnOption::Null => Ok((nullable, default, unique, comment)),
                SqlColumnOption::NotNull => Ok((false, default, unique, comment)),
                SqlColumnOption::Default(default) => {
                    let default = translate_expr(default, params).map(Some)?;

                    Ok((nullable, default, unique, comment))
                }
                SqlColumnOption::Unique { is_primary, .. } => {
                    let nullable = if *is_primary { false } else { nullable };
                    let unique = Some(ColumnUniqueOption {
                        is_primary: *is_primary,
                    });

                    Ok((nullable, default, unique, comment))
                }
                SqlColumnOption::Comment(comment) => {
                    Ok((nullable, default, unique, Some(comment.clone())))
                }
                _ => Err(TranslateError::UnsupportedColumnOption(option.to_string()).into()),
            }
        },
    )?;

    Ok(ColumnDef {
        name: name.value.clone(),
        data_type: translate_data_type(data_type)?,
        nullable,
        default,
        unique,
        comment,
    })
}

/// Translates a [`SqlOperateFunctionArg`] into `GlueSQL`'s [`OperateFunctionArg`] using the supplied parameters.
///
/// # Errors
///
/// Returns an error when converting the argument's data type fails or when its default
/// expression uses syntax `GlueSQL` does not support.
pub(crate) fn translate_operate_function_arg(
    arg: &SqlOperateFunctionArg,
    params: &[ParamLiteral],
) -> Result<OperateFunctionArg> {
    let name = arg
        .name
        .as_ref()
        .map(|v| v.value.clone())
        .ok_or(TranslateError::UnNamedFunctionArgNotSupported)?;
    let data_type = translate_data_type(&arg.data_type)?;
    let default = arg
        .default_expr
        .as_ref()
        .map(|expr| translate_expr(expr, params))
        .transpose()?;
    Ok(OperateFunctionArg {
        name,
        data_type,
        default,
    })
}
