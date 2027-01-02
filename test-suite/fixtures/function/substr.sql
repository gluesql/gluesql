CREATE TABLE Item (name TEXT DEFAULT SUBSTR('abc', 0, 2))
-- @expect: payload Create

INSERT INTO Item VALUES ('Blop mc blee'), ('B'), ('Steven the &long named$ folken!')
-- @expect: payload Insert
-- @json: 3

-- @name: Omitted length - read from the start position to the end
SELECT
    SUBSTR(name, 2) AS suffix,
    SUBSTR(name, 999) AS past_end
FROM Item
-- @expect:
-- | suffix: Str                      | past_end: Str |
-- | -------------------------------- | ------------- |
-- | "lop mc blee"                    | ""            |
-- | ""                               | ""            |
-- | "teven the &long named$ folken!" | ""            |

-- @name: Omitted length - a start before position 1 returns the entire input slice
SELECT
    SUBSTR('ABC', 0) AS at_zero,
    SUBSTR(SUBSTR('a가나다z', 2, 3), -1) AS before_start
-- @expect:
-- | at_zero: Str | before_start: Str |
-- | ------------ | ----------------- |
-- | "ABC"        | "가나다"             |

-- @name: Explicit length - positions before the first character count toward the length
SELECT
    SUBSTR('ABC', 1, 3) AS at_one,
    SUBSTR('ABC', 0, 3) AS at_zero,
    SUBSTR('ABC', -1, 3) AS at_minus_one
-- @expect:
-- | at_one: Str | at_zero: Str | at_minus_one: Str |
-- | ----------- | ------------ | ----------------- |
-- | "ABC"       | "AB"         | "A"               |

-- @name: Explicit length - only the part overlapping the input is returned
SELECT
    SUBSTR('ABC', -1, 4) AS early_start,
    SUBSTR('ABC', -1000, 1003) AS far_before,
    SUBSTR('ABC', 1, 999) AS past_end
-- @expect:
-- | early_start: Str | far_before: Str | past_end: Str |
-- | ---------------- | --------------- | ------------- |
-- | "AB"             | "AB"            | "ABC"         |

-- @name: Empty ranges - zero length or no overlap with the input
SELECT
    SUBSTR('가나다', -1, 1) AS before_start,
    SUBSTR('ABC', -3, 0) AS zero_before,
    SUBSTR('가나다', 2, 0) AS zero_inside
-- @expect:
-- | before_start: Str | zero_before: Str | zero_inside: Str |
-- | ----------------- | ---------------- | ---------------- |
-- | ""                | ""               | ""               |

-- @name: Extreme positions - both i64 limits return an empty string
SELECT
    SUBSTR('ABC', -9223372036854775808, 2) AS min_start,
    SUBSTR('ABC', 9223372036854775807, 2) AS max_start
-- @expect:
-- | min_start: Str | max_start: Str |
-- | -------------- | -------------- |
-- | ""             | ""             |

-- @name: Unicode - count characters in both the start position and length
SELECT
    SUBSTR('가나다', 2, 1) AS middle,
    SUBSTR('héllo', 2) AS suffix,
    SUBSTR('가나다', 0, 2) AS overlap
-- @expect:
-- | middle: Str | suffix: Str | overlap: Str |
-- | ----------- | ----------- | ------------ |
-- | "나"         | "éllo"      | "가"          |

-- @name: Nested slices - starting at position 1 preserves each input row
SELECT SUBSTR(SUBSTR(name, 1), 1) AS test FROM Item
-- @expect:
-- | test: Str                         |
-- | --------------------------------- |
-- | "Blop mc blee"                    |
-- | "B"                               |
-- | "Steven the &long named$ folken!" |

-- @name: Nested slices - count from the start of the inner slice
SELECT
    SUBSTR(SUBSTR('ABC', 2, 3), 1, 1) AS ascii_text,
    SUBSTR(SUBSTR('가나다라', 2), 2, 1) AS unicode_text
-- @expect:
-- | ascii_text: Str | unicode_text: Str |
-- | --------------- | ----------------- |
-- | "B"             | "다"               |

-- @name: Nested slices - neither end can extend beyond the inner slice
SELECT
    SUBSTR(SUBSTR('ABCDEF', 3), -1, 3) AS before_start,
    SUBSTR(SUBSTR('ABCDEF', 1, 3), 2, 10) AS past_end
-- @expect:
-- | before_start: Str | past_end: Str |
-- | ----------------- | ------------- |
-- | "C"               | "BC"          |

-- @name: Equality - column and substring
SELECT * FROM Item WHERE name = SUBSTR('ABC', 2, 1)
-- @expect:
-- | name: Str |
-- | --------- |
-- | "B"       |

-- @name: Equality - substring and literal
SELECT * FROM Item WHERE SUBSTR(name, 1, 1) = 'B'
-- @expect:
-- | name: Str      |
-- | -------------- |
-- | "Blop mc blee" |
-- | "B"            |

-- @name: Equality - literal and substring
SELECT * FROM Item WHERE 'B' = SUBSTR(name, 1, 1)
-- @expect:
-- | name: Str      |
-- | -------------- |
-- | "Blop mc blee" |
-- | "B"            |

-- @name: Equality - substring and function result
SELECT * FROM Item WHERE SUBSTR(name, 1, 1) = UPPER('b')
-- @expect:
-- | name: Str      |
-- | -------------- |
-- | "Blop mc blee" |
-- | "B"            |

-- @name: Equality - two substrings
SELECT * FROM Item WHERE SUBSTR(name, 1, 4) = SUBSTR('Blop', 1)
-- @expect:
-- | name: Str      |
-- | -------------- |
-- | "Blop mc blee" |

-- @name: Ordering - two substrings
SELECT * FROM Item WHERE SUBSTR(name, 1, 4) > SUBSTR('Blop', 1)
-- @expect:
-- | name: Str                         |
-- | --------------------------------- |
-- | "Steven the &long named$ folken!" |

-- @name: Ordering - substring and literal
SELECT * FROM Item WHERE SUBSTR(name, 1, 4) > 'B'
-- @expect:
-- | name: Str                         |
-- | --------------------------------- |
-- | "Blop mc blee"                    |
-- | "Steven the &long named$ folken!" |

-- @name: Ordering - literal and substring
SELECT * FROM Item WHERE 'B' < SUBSTR(name, 1, 4)
-- @expect:
-- | name: Str                         |
-- | --------------------------------- |
-- | "Blop mc blee"                    |
-- | "Steven the &long named$ folken!" |

-- @name: Ordering - substring and function result
SELECT * FROM Item WHERE SUBSTR(name, 1, 4) > UPPER('b')
-- @expect:
-- | name: Str                         |
-- | --------------------------------- |
-- | "Blop mc blee"                    |
-- | "Steven the &long named$ folken!" |

-- @name: Ordering - function result and substring
SELECT * FROM Item WHERE UPPER('b') < SUBSTR(name, 1, 4)
-- @expect:
-- | name: Str                         |
-- | --------------------------------- |
-- | "Blop mc blee"                    |
-- | "Steven the &long named$ folken!" |

CREATE TABLE NullableItem (name TEXT NULL, number INTEGER NULL)
-- @expect: payload Create

INSERT INTO NullableItem VALUES (NULL, NULL)
-- @expect: payload Insert
-- @json: 1

-- @name: NULL arguments - a NULL string, start or length returns NULL
SELECT
    SUBSTR(name, 3) AS null_string,
    SUBSTR('Words', number) AS null_start,
    SUBSTR('ABC', -1, NULL) AS null_length
FROM NullableItem
-- @expect:
-- | null_string | null_start | null_length |
-- | ----------- | ---------- | ----------- |
-- | NULL        | NULL       | NULL        |

-- @name: Invalid arguments - the input must be a string
SELECT SUBSTR(1, 1)
-- @expect: error Evaluate.FunctionRequiresStringValue
-- @json: "SUBSTR"

-- @name: Invalid arguments - the start must be an integer
SELECT SUBSTR('Words', 1.1)
-- @expect: error Evaluate.FunctionRequiresIntegerValue
-- @json: "SUBSTR"

-- @name: Invalid arguments - the length must be an integer even past the end
SELECT SUBSTR('ABC', 4, 1.5)
-- @expect: error Evaluate.FunctionRequiresIntegerValue
-- @json: "SUBSTR"

-- @name: Invalid arguments - a negative length is rejected
SELECT SUBSTR('Words', 1, -4)
-- @expect: error Evaluate.NegativeSubstrLenNotAllowed

-- @name: Numeric conversion - the start exceeds the finite float range
SELECT SUBSTR('ABC', 1e400)
-- @expect: error Evaluate.NumberParseFailed
-- @json:
-- {
--   "data_type": "Float",
--   "literal": "1e+400"
-- }

-- @name: Numeric conversion - the length exceeds the finite float range
SELECT SUBSTR('ABC', 1, 1e400)
-- @expect: error Evaluate.NumberParseFailed
-- @json:
-- {
--   "data_type": "Float",
--   "literal": "1e+400"
-- }

-- @name: Invalid operations - a substring cannot be used as a boolean
SELECT 1 WHERE TRUE AND SUBSTR('wine', 2, 3)
-- @expect: error Evaluate.BooleanTypeRequired
-- @json: "ine"

-- @name: Invalid operations - subtraction
SELECT SUBSTR('123', 2, 3) - '3'
-- @expect: error Evaluate.UnsupportedBinaryOperation
-- @json:
-- {
--   "left": "23",
--   "op": "Minus",
--   "right": "3"
-- }

-- @name: Invalid operations - unary plus
SELECT +SUBSTR('123', 2, 3)
-- @expect: error Evaluate.UnsupportedUnaryPlus
-- @json: "23"

-- @name: Invalid operations - unary minus
SELECT -SUBSTR('123', 2, 3)
-- @expect: error Evaluate.UnsupportedUnaryMinus
-- @json: "23"

-- @name: Invalid operations - factorial
SELECT SUBSTR('123', 2, 3)!
-- @expect: error Evaluate.UnaryFactorialRequiresNumericLiteral
-- @json: "23"

-- @name: Invalid operations - bitwise NOT
SELECT ~SUBSTR('123', 2, 3)
-- @expect: error Evaluate.UnaryBitwiseNotRequiresIntegerLiteral
-- @json: "23"
