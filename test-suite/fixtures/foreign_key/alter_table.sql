CREATE TABLE Employee (id INT PRIMARY KEY, manager_id INT);
-- @expect: ok

INSERT INTO Employee VALUES (1, 101);
-- @expect: ok

INSERT INTO Employee VALUES (101, NULL);
-- @expect: ok

-- @name: ADD CONSTRAINT validates existing self referencing rows and succeeds
ALTER TABLE Employee
    ADD CONSTRAINT employee_manager_fk
    FOREIGN KEY (manager_id) REFERENCES Employee (id);
-- @expect: payload AlterTable

-- @name: ADD CONSTRAINT preserves the existing rows
SELECT * FROM Employee ORDER BY id;
-- @expect:
-- | id: I64 | manager_id: I64 |
-- | ------- | --------------- |
-- | 1       | 101             |
-- | 101     | NULL            |

-- @name: INSERT rejects a missing referenced value after ADD CONSTRAINT
INSERT INTO Employee VALUES (2, 999);
-- @expect: error Insert.CannotFindReferencedValue
-- @json:
-- {
--   "column_name": "id",
--   "referenced_value": "999",
--   "table_name": "Employee"
-- }

-- @name: INSERT accepts an existing referenced value after ADD CONSTRAINT
INSERT INTO Employee VALUES (2, 1);
-- @expect: payload Insert
-- @json: 1

-- @name: INSERT accepts NULL after ADD CONSTRAINT
INSERT INTO Employee VALUES (3, NULL);
-- @expect: payload Insert
-- @json: 1

-- @name: UPDATE rejects a missing referenced value after ADD CONSTRAINT
UPDATE Employee SET manager_id = 999 WHERE id = 2;
-- @expect: error Update.CannotFindReferencedValue
-- @json:
-- {
--   "column_name": "id",
--   "referenced_value": "999",
--   "table_name": "Employee"
-- }

-- @name: A constraint name cannot be added twice
ALTER TABLE Employee
    ADD CONSTRAINT employee_manager_fk
    FOREIGN KEY (manager_id) REFERENCES Employee (id);
-- @expect: error AlterTable.AlreadyExistingConstraint
-- @json: "employee_manager_fk"

CREATE TABLE Parent (id INT PRIMARY KEY);
-- @expect: ok

INSERT INTO Parent VALUES (1);
-- @expect: ok

CREATE TABLE Child (id INT, parent_id INT);
-- @expect: ok

INSERT INTO Child VALUES (1, 2), (2, NULL);
-- @expect: ok

-- @name: ADD CONSTRAINT fails when an existing row has no referenced row
ALTER TABLE Child
    ADD CONSTRAINT child_parent_fk
    FOREIGN KEY (parent_id) REFERENCES Parent (id);
-- @expect: error AlterTable.CannotFindReferencedValue
-- @json:
-- {
--   "column_name": "id",
--   "referenced_value": "2",
--   "table_name": "Parent"
-- }

-- @name: A failed ADD CONSTRAINT does not install the foreign key
INSERT INTO Child VALUES (3, 3);
-- @expect: payload Insert
-- @json: 1

DELETE FROM Child WHERE id = 3;
-- @expect: ok

INSERT INTO Parent VALUES (2);
-- @expect: ok

-- @name: ADD CONSTRAINT succeeds once every existing row is referenced
ALTER TABLE Child
    ADD CONSTRAINT child_parent_fk
    FOREIGN KEY (parent_id) REFERENCES Parent (id);
-- @expect: payload AlterTable

-- @name: INSERT rejects a missing referenced value for the added foreign key
INSERT INTO Child VALUES (4, 99);
-- @expect: error Insert.CannotFindReferencedValue
-- @json:
-- {
--   "column_name": "id",
--   "referenced_value": "99",
--   "table_name": "Parent"
-- }

-- @name: UPDATE rejects a missing referenced value for the added foreign key
UPDATE Child SET parent_id = 99 WHERE id = 1;
-- @expect: error Update.CannotFindReferencedValue
-- @json:
-- {
--   "column_name": "id",
--   "referenced_value": "99",
--   "table_name": "Parent"
-- }

CREATE TABLE Team (id INT PRIMARY KEY);
-- @expect: ok

CREATE TABLE Member (id INT, team_id INT);
-- @expect: ok

INSERT INTO Team VALUES (1);
-- @expect: ok

INSERT INTO Member VALUES (1, 1);
-- @expect: ok

-- @name: ADD FOREIGN KEY without a constraint name is supported
ALTER TABLE Member ADD FOREIGN KEY (team_id) REFERENCES Team (id);
-- @expect: payload AlterTable

-- @name: The unnamed foreign key applies to later inserts
INSERT INTO Member VALUES (2, 2);
-- @expect: error Insert.CannotFindReferencedValue
-- @json:
-- {
--   "column_name": "id",
--   "referenced_value": "2",
--   "table_name": "Team"
-- }

CREATE TABLE ReferencedWithoutPK (id INT);
-- @expect: ok

CREATE TABLE Referencing (id INT, referenced_id INT, label TEXT);
-- @expect: ok

-- @name: ADD CONSTRAINT requires the altered table to exist
ALTER TABLE MissingTable
    ADD CONSTRAINT missing_table_fk
    FOREIGN KEY (referenced_id) REFERENCES Parent (id);
-- @expect: error Alter.TableNotFound
-- @json: "MissingTable"

-- @name: ADD CONSTRAINT requires the referenced table to exist
ALTER TABLE Referencing
    ADD CONSTRAINT referencing_fk
    FOREIGN KEY (referenced_id) REFERENCES MissingParent (id);
-- @expect: error Alter.ReferencedTableNotFound
-- @json: "MissingParent"

-- @name: ADD CONSTRAINT requires the referenced column to exist
ALTER TABLE Referencing
    ADD CONSTRAINT referencing_fk
    FOREIGN KEY (referenced_id) REFERENCES Parent (wrong_column);
-- @expect: error Alter.ReferencedColumnNotFound
-- @json: "wrong_column"

-- @name: ADD CONSTRAINT requires the referencing column to exist
ALTER TABLE Referencing
    ADD CONSTRAINT referencing_fk
    FOREIGN KEY (wrong_column) REFERENCES Parent (id);
-- @expect: error Alter.ReferencingColumnNotFound
-- @json: "wrong_column"

-- @name: ADD CONSTRAINT requires matching column types
ALTER TABLE Referencing
    ADD CONSTRAINT referencing_fk
    FOREIGN KEY (label) REFERENCES Parent (id);
-- @expect: error Alter.ForeignKeyDataTypeMismatch
-- @json:
-- {
--   "referenced_column": "id",
--   "referenced_column_type": "Int",
--   "referencing_column": "label",
--   "referencing_column_type": "Text"
-- }

-- @name: ADD CONSTRAINT requires the referenced column to be a primary key
ALTER TABLE Referencing
    ADD CONSTRAINT referencing_fk
    FOREIGN KEY (referenced_id) REFERENCES ReferencedWithoutPK (id);
-- @expect: error Alter.ReferencingNonPKColumn
-- @json:
-- {
--   "referenced_column": "id",
--   "referenced_table": "ReferencedWithoutPK"
-- }

CREATE TABLE Schemaless;
-- @expect: ok

-- @name: ADD CONSTRAINT requires a referencing column on a schemaless table
ALTER TABLE Schemaless
    ADD CONSTRAINT schemaless_fk
    FOREIGN KEY (referenced_id) REFERENCES Parent (id);
-- @expect: error Alter.ReferencingColumnNotFound
-- @json: "referenced_id"

-- @name: ON DELETE CASCADE is unsupported for ADD CONSTRAINT
ALTER TABLE Referencing
    ADD CONSTRAINT referencing_fk
    FOREIGN KEY (referenced_id) REFERENCES Parent (id) ON DELETE CASCADE;
-- @expect: error Translate.UnsupportedConstraint
-- @json: "CASCADE"

CREATE TABLE MultiColumn (a INT, b INT);
-- @expect: ok

-- @name: Multi column foreign keys are unsupported
ALTER TABLE MultiColumn
    ADD CONSTRAINT multi_column_fk
    FOREIGN KEY (a, b) REFERENCES Parent (id, id);
-- @expect: error Translate.UnsupportedConstraint
-- @json: "CONSTRAINT multi_column_fk FOREIGN KEY (a, b) REFERENCES Parent(id, id)"
