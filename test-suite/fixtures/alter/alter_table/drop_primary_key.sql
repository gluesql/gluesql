CREATE TABLE Items (id INTEGER PRIMARY KEY, quantity INTEGER);
-- @expect: payload Create

INSERT INTO Items VALUES (1, 10), (3, 20);
-- @expect: payload Insert
-- @json: 2

-- @name: Dropping a primary key preserves existing rows
ALTER TABLE Items DROP COLUMN id;
-- @expect: payload AlterTable

SELECT quantity FROM Items ORDER BY quantity;
-- @expect:
-- | quantity: I64 |
-- | ------------- |
-- | 10            |
-- | 20            |

-- @name: Inserts after dropping a primary key do not overwrite existing rows
INSERT INTO Items VALUES (30), (40);
-- @expect: payload Insert
-- @json: 2

SELECT quantity FROM Items ORDER BY quantity;
-- @expect:
-- | quantity: I64 |
-- | ------------- |
-- | 10            |
-- | 20            |
-- | 30            |
-- | 40            |
