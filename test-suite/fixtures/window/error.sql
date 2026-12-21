CREATE TABLE T (
    id INTEGER,
    region TEXT,
    v INTEGER
);
-- @expect: ok

INSERT INTO T (id, region, v) VALUES (1, 'a', 10), (2, 'b', 20);
-- @expect: ok

SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM T
-- @expect:
-- | id: I64 | rn: I64 |
-- | ------- | ------- |
-- | 1       | 1       |
-- | 2       | 2       |

SELECT id FROM T WHERE ROW_NUMBER() OVER () = 1
-- @expect: error Planner.WindowFunctionNotAllowedInClause
-- @json: "WHERE"

SELECT id FROM T ORDER BY ROW_NUMBER() OVER ()
-- @expect: error Planner.WindowFunctionNotAllowedInClause
-- @json: "ORDER BY"

SELECT region, COUNT(*) FROM T GROUP BY region HAVING SUM(v) OVER () > 0
-- @expect: error Planner.WindowFunctionNotAllowedInClause
-- @json: "HAVING"

SELECT v FROM T GROUP BY ROW_NUMBER() OVER ()
-- @expect: error Planner.WindowFunctionNotAllowedInClause
-- @json: "GROUP BY"

SELECT a.id FROM T a JOIN T b ON ROW_NUMBER() OVER () = b.id
-- @expect: error Planner.WindowFunctionNotAllowedInClause
-- @json: "JOIN"

SELECT SUM(v) OVER () FROM T GROUP BY region
-- @expect: error Planner.WindowWithGroupByHavingOrDistinctNotSupported

SELECT DISTINCT ROW_NUMBER() OVER () FROM T
-- @expect: error Planner.WindowWithGroupByHavingOrDistinctNotSupported

SELECT COUNT(*), ROW_NUMBER() OVER () FROM T
-- @expect: error Planner.WindowWithGroupByHavingOrDistinctNotSupported

SELECT COUNT(v), SUM(v) OVER () FROM T
-- @expect: error Planner.WindowWithGroupByHavingOrDistinctNotSupported

SELECT SUM(ROW_NUMBER() OVER ()) FROM T
-- @expect: error Planner.WindowNestedInAggregate

SELECT SUM(ROW_NUMBER() OVER ()) OVER () FROM T
-- @expect: error Planner.WindowNestedInWindow

SELECT ROW_NUMBER() OVER (PARTITION BY SUM(v)) FROM T
-- @expect: error Planner.AggregateNestedInWindow

SELECT LAG(v, 1, SUM(v)) OVER (ORDER BY id) FROM T
-- @expect: error Planner.AggregateNestedInWindow

SELECT LAG(v, -1) OVER (ORDER BY id) FROM T
-- @expect: error Translate.InvalidWindowOffset

SELECT LAG(v, 1.5) OVER (ORDER BY id) FROM T
-- @expect: error Translate.InvalidWindowOffset

SELECT LAG(v, id) OVER (ORDER BY id) FROM T
-- @expect: error Translate.InvalidWindowOffset

SELECT LAG(v, 10000000000000000000) OVER (ORDER BY id) FROM T
-- @expect: error Translate.InvalidWindowOffset

SELECT SUM(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM T
-- @expect: error Translate.UnsupportedWindowOption
-- @json: "window frame clause"

SELECT SUM(DISTINCT v) OVER () FROM T
-- @expect: error Translate.DistinctNotSupportedInWindowFunction

SELECT LAG(DISTINCT v) OVER (ORDER BY id) FROM T
-- @expect: error Translate.DistinctNotSupportedInWindowFunction

SELECT SUM(v) FILTER (WHERE v > 10) OVER () FROM T
-- @expect: error Translate.UnsupportedWindowOption
-- @json: "FILTER clause"

SELECT LAG(v) IGNORE NULLS OVER (ORDER BY id) FROM T
-- @expect: error Translate.UnsupportedWindowOption
-- @json: "IGNORE/RESPECT NULLS clause"

SELECT ROW_NUMBER() OVER () FROM T ORDER BY COUNT(*)
-- @expect: error Planner.WindowWithGroupByHavingOrDistinctNotSupported
