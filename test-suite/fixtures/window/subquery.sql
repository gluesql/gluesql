CREATE TABLE T (
    id INTEGER,
    v INTEGER
);
-- @expect: ok

INSERT INTO T (id, v) VALUES (1, 10), (2, 20), (3, 30);
-- @expect: ok

CREATE TABLE U (
    x INTEGER
);
-- @expect: ok

INSERT INTO U (x) VALUES (4), (7);
-- @expect: ok

-- A subquery with an aggregate inside PARTITION BY is planned like any other expression.
SELECT id, SUM(v) OVER (PARTITION BY (SELECT MAX(x) FROM U)) AS total FROM T ORDER BY id
-- @expect:
-- | id: I64 | total: I64 |
-- | ------- | ---------- |
-- | 1       | 60         |
-- | 2       | 60         |
-- | 3       | 60         |

-- The same applies to ORDER BY inside the window.
SELECT id, ROW_NUMBER() OVER (ORDER BY (SELECT COUNT(*) FROM U) + id DESC) AS rn FROM T ORDER BY id
-- @expect:
-- | id: I64 | rn: I64 |
-- | ------- | ------- |
-- | 1       | 3       |
-- | 2       | 2       |
-- | 3       | 1       |

-- And to the argument of a window function.
SELECT id, SUM(v + (SELECT MIN(x) FROM U)) OVER () AS total FROM T ORDER BY id
-- @expect:
-- | id: I64 | total: I64 |
-- | ------- | ---------- |
-- | 1       | 72         |
-- | 2       | 72         |
-- | 3       | 72         |

SELECT id, LAG(v, 1, (SELECT SUM(x) FROM U)) OVER (ORDER BY id) AS prev FROM T ORDER BY id
-- @expect:
-- | id: I64 | prev: I64 |
-- | ------- | --------- |
-- | 1       | 11        |
-- | 2       | 10        |
-- | 3       | 20        |
