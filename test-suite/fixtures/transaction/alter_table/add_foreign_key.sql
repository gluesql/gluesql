CREATE TABLE TxParent (id INT PRIMARY KEY);
-- @expect: ok

INSERT INTO TxParent VALUES (1);
-- @expect: ok

CREATE TABLE TxChild (id INT, parent_id INT);
-- @expect: ok

INSERT INTO TxChild VALUES (1, 1);
-- @expect: ok

BEGIN;
-- @expect: ok

ALTER TABLE TxChild
    ADD CONSTRAINT tx_child_fk
    FOREIGN KEY (parent_id) REFERENCES TxParent (id);
-- @expect: ok

-- @name: The foreign key applies inside the transaction
INSERT INTO TxChild VALUES (2, 99);
-- @expect: error Insert.CannotFindReferencedValue
-- @json:
-- {
--   "column_name": "id",
--   "referenced_value": "99",
--   "table_name": "TxParent"
-- }

ROLLBACK;
-- @expect: ok

-- @name: ROLLBACK removes the added foreign key
INSERT INTO TxChild VALUES (2, 99);
-- @expect: payload Insert
-- @json: 1

DELETE FROM TxChild WHERE id = 2;
-- @expect: ok

BEGIN;
-- @expect: ok

ALTER TABLE TxChild
    ADD CONSTRAINT tx_child_fk
    FOREIGN KEY (parent_id) REFERENCES TxParent (id);
-- @expect: ok

COMMIT;
-- @expect: ok

-- @name: COMMIT keeps the added foreign key
INSERT INTO TxChild VALUES (3, 99);
-- @expect: error Insert.CannotFindReferencedValue
-- @json:
-- {
--   "column_name": "id",
--   "referenced_value": "99",
--   "table_name": "TxParent"
-- }
