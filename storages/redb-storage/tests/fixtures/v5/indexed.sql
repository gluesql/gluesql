-- GlueSQL format v5, redb file format v3, redb 2.6.0.
-- Generated with GlueSQL 40f0b84fd7bb27d41def2a90f7bba0adccd9fc2e.
-- Open a new file via RedbStorage::new, execute the SQL below via Glue,
-- close Glue, then reopen with redb 2.6.0 and call check_integrity().
-- SHA-256: 0540741094bf2be539bb436eee9c9407652862cade83c6731a5f9ecff271fe49

CREATE TABLE Items (id INT PRIMARY KEY, n INT, tag TEXT);
INSERT INTO Items VALUES (1, 30, 'abc'), (2, 10, NULL), (3, 10, 'x');
CREATE INDEX by_n ON Items (n);
