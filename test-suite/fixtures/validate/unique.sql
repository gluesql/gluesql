CREATE TABLE TestA (
    id INTEGER UNIQUE,
    num INT
)
-- @expect: ok

CREATE TABLE TestB (
    id INTEGER UNIQUE,
    num INT UNIQUE
)
-- @expect: ok

CREATE TABLE TestC (
    id INTEGER NULL UNIQUE,
    num INT
)
-- @expect: ok

INSERT INTO TestA VALUES (1, 1)
-- @expect: ok

INSERT INTO TestA VALUES (2, 1), (3, 1)
-- @expect: ok

INSERT INTO TestB VALUES (1, 1)
-- @expect: ok

INSERT INTO TestB VALUES (2, 2), (3, 3)
-- @expect: ok

INSERT INTO TestC VALUES (NULL, 1)
-- @expect: ok

INSERT INTO TestC VALUES (2, 2), (NULL, 3)
-- @expect: ok

UPDATE TestC SET id = 1 WHERE num = 1
-- @expect: ok

UPDATE TestC SET id = NULL WHERE num = 1
-- @expect: ok

INSERT INTO TestA VALUES (2, 2)
-- @expect: error Unique.DuplicateEntryOnUniqueField
-- @json:
-- [
--   {
--     "I64": 2
--   },
--   "id"
-- ]

INSERT INTO TestA VALUES (4, 4), (4, 5)
-- @expect: error Unique.DuplicateEntryOnUniqueField
-- @json:
-- [
--   {
--     "I64": 4
--   },
--   "id"
-- ]

UPDATE TestA SET id = 2 WHERE id = 1
-- @expect: error Unique.DuplicateEntryOnUniqueField
-- @json:
-- [
--   {
--     "I64": 2
--   },
--   "id"
-- ]

INSERT INTO TestB VALUES (1, 3)
-- @expect: error Unique.DuplicateEntryOnUniqueField
-- @json:
-- [
--   {
--     "I64": 1
--   },
--   "id"
-- ]

INSERT INTO TestB VALUES (4, 2)
-- @expect: error Unique.DuplicateEntryOnUniqueField
-- @json:
-- [
--   {
--     "I64": 2
--   },
--   "num"
-- ]

INSERT INTO TestB VALUES (5, 5), (6, 5)
-- @expect: error Unique.DuplicateEntryOnUniqueField
-- @json:
-- [
--   {
--     "I64": 5
--   },
--   "num"
-- ]

-- @name: keeping one UNIQUE value still checks changes to another UNIQUE column
UPDATE TestB SET id = 1, num = 2 WHERE id = 1
-- @expect: error Unique.DuplicateEntryOnUniqueField
-- @json:
-- [
--   {
--     "I64": 2
--   },
--   "num"
-- ]

SELECT id, num FROM TestB WHERE id = 1;
-- @expect:
-- | id: I64 | num: I64 |
-- | ------- | -------- |
-- | 1       | 1        |

INSERT INTO TestC VALUES (2, 4)
-- @expect: error Unique.DuplicateEntryOnUniqueField
-- @json:
-- [
--   {
--     "I64": 2
--   },
--   "id"
-- ]

INSERT INTO TestC VALUES (NULL, 5), (3, 5), (3, 6)
-- @expect: error Unique.DuplicateEntryOnUniqueField
-- @json:
-- [
--   {
--     "I64": 3
--   },
--   "id"
-- ]

UPDATE TestC SET id = 1
-- @expect: error Unique.DuplicateEntryOnUniqueField
-- @json:
-- [
--   {
--     "I64": 1
--   },
--   "id"
-- ]

-- @name: UPDATE checks only the unique columns assigned in SET
UPDATE TestA SET num = 9 WHERE id = 2;
-- @expect: payload Update
-- @json: 1

SELECT id, num FROM TestA WHERE id = 2;
-- @expect:
-- | id: I64 | num: I64 |
-- | ------- | -------- |
-- | 2       | 9        |

-- @name: UPDATE can keep a row's own UNIQUE value while changing another column
UPDATE TestA SET id = 2, num = 10 WHERE id = 2;
-- @expect: payload Update
-- @json: 1

SELECT id, num FROM TestA WHERE id = 2;
-- @expect:
-- | id: I64 | num: I64 |
-- | ------- | -------- |
-- | 2       | 10       |

CREATE TABLE WithPrimaryKey (id INTEGER PRIMARY KEY, email TEXT UNIQUE);
-- @expect: ok

INSERT INTO WithPrimaryKey VALUES (1, 'a');
-- @expect: payload Insert
-- @json: 1

-- @name: INSERT checks non-primary unique columns even when a primary key exists
INSERT INTO WithPrimaryKey VALUES (2, 'a');
-- @expect: error Unique.DuplicateEntryOnUniqueField
-- @json: [{"Str": "a"}, "email"]

SELECT id, email FROM WithPrimaryKey ORDER BY id;
-- @expect:
-- | id: I64 | email: Str |
-- | ------- | ---------- |
-- | 1       | "a"        |

CREATE TABLE SwapUnique (id INTEGER PRIMARY KEY, code INT UNIQUE);
-- @expect: ok

INSERT INTO SwapUnique VALUES (1, 10), (2, 20), (3, 30);
-- @expect: payload Insert
-- @json: 3

-- @name: UPDATE can swap UNIQUE values between target rows
UPDATE SwapUnique SET code = 30 - code WHERE id IN (1, 2);
-- @expect: payload Update
-- @json: 2

SELECT id, code FROM SwapUnique ORDER BY id;
-- @expect:
-- | id: I64 | code: I64 |
-- | ------- | --------- |
-- | 1       | 20        |
-- | 2       | 10        |
-- | 3       | 30        |

-- @name: UPDATE still rejects duplicate final UNIQUE values among target rows
UPDATE SwapUnique SET code = 10 WHERE id IN (1, 2);
-- @expect: error Unique.DuplicateEntryOnUniqueField
-- @json: [{"I64": 10}, "code"]

-- @name: UPDATE still rejects a final UNIQUE value held by a row outside the update
UPDATE SwapUnique SET code = 30 WHERE id = 1;
-- @expect: error Unique.DuplicateEntryOnUniqueField
-- @json: [{"I64": 30}, "code"]

SELECT id, code FROM SwapUnique ORDER BY id;
-- @expect:
-- | id: I64 | code: I64 |
-- | ------- | --------- |
-- | 1       | 20        |
-- | 2       | 10        |
-- | 3       | 30        |
