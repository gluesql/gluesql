CREATE TABLE User (
    id INTEGER,
    num INTEGER,
    name TEXT
);
-- @expect: ok

INSERT INTO User (id, num, name)
VALUES
    (1, 2, 'Hello'),
    (2, 4, 'World'),
    (3, 9, 'Office'),
    (4, 1, 'Origin'),
    (5, 2, 'Builder');
-- @expect: ok

CREATE INDEX idx_id ON User (id);
-- @expect: payload CreateIndex

SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM User WHERE id > 2;
-- @expect-index: idx_id > 2
-- @expect:
-- | id: I64 | rn: I64 |
-- | ------- | ------- |
-- | 3       | 1       |
-- | 4       | 2       |
-- | 5       | 3       |

SELECT id, SUM(num) OVER () AS total FROM User
WHERE id IN (
    SELECT id FROM User WHERE id = 1
);
-- @expect-index: idx_id = 1
-- @expect:
-- | id: I64 | total: I64 |
-- | ------- | ---------- |
-- | 1       | 2          |
