# SUBSTR

The `SUBSTR` function in SQL is used to extract a substring from a string.

## Syntax

```sql
SUBSTR(string, start_position[, length])
```

## Parameters

- `string`: The original string.
- `start_position`: The first character is at position 1. Positions count Unicode characters (code points).
- `length` (optional): The number of character positions to include, starting at `start_position`. Positions before the first character count toward this length. If omitted, the substring extends to the end of the input.

## Return Value

Only characters within the input string are returned. If the requested range does not overlap the input, the result is an empty string.

For example, `SUBSTR('ABC', 0, 3)` requests positions 0 through 2 and returns `'AB'`. With no length, `SUBSTR('ABC', 0)` returns `'ABC'`.

## Errors

- If the `string` parameter is not a string value, a `EvaluateError::FunctionRequiresStringValue` error will be returned.
- If the `start_position` or `length` parameters are not integer values, a `EvaluateError::FunctionRequiresIntegerValue` error will be returned.
- If the `length` parameter is negative, a `EvaluateError::NegativeSubstrLenNotAllowed` error will be returned.

## Examples

Consider a table `Item` created and filled with the following data:

```sql
CREATE TABLE Item (name TEXT);
INSERT INTO Item VALUES ('Blop mc blee'), ('B'), ('Steven the &long named$ folken!');
```

You can use the `SUBSTR` function to get a substring from the `name` values:

```sql
SELECT SUBSTR(name, 2) AS test FROM Item;
```

This will return:

```
lop mc blee
(empty string)
teven the &long named$ folken!
```

The function takes the substring starting from the second character until the end for each `name` value.
