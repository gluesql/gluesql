# REPEAT

The `REPEAT` function in SQL is used to repeat a string for a specified number of times.

## Syntax

```sql
REPEAT(string, number)
```

## Parameters

- `string`: The string to be repeated.
- `number`: The number of times to repeat the string. 

## Return Value

The function returns a string which is the concatenation of the input string repeated the specified number of times.

## Errors

- If the argument count is not exactly two, `REPEAT` returns `TranslateError::FunctionArgsLengthNotMatching`.
- If `string` is neither a string nor `NULL`, `REPEAT` returns `EvaluateError::FunctionRequiresStringValue`.
- If `number` is neither a 64-bit `INTEGER` nor `NULL`, `REPEAT` returns `EvaluateError::FunctionRequiresIntegerValue`. This includes other integer types such as `INT32`.
- If `number` is a negative `INTEGER`, `REPEAT` returns `EvaluateError::RepeatCountOutOfRange` with the original count.

## Examples

Consider a table `Item` created and filled with the following data:

```sql
CREATE TABLE Item (name TEXT);
INSERT INTO Item VALUES ('hello');
```

You can use the `REPEAT` function to repeat the `name` values:

```sql
SELECT REPEAT(name, 2) AS test FROM Item;
```

This will return:

```
hellohello
```

The 'hello' string is repeated twice as specified by the second parameter to the `REPEAT` function.