# Redb Storage

`RedbStorage` keeps tables and indexes in a single local file using
[redb](https://github.com/cberner/redb). It runs inside your application and
supports ACID transactions. The `gluesql` crate enables the
`gluesql-redb-storage` feature by default.

## Open a database

`RedbStorage::new` creates the file on the first run and opens it on later
runs. This example records one visit each time you run it.

```rust
use gluesql::prelude::{Glue, RedbStorage};

fn main() -> gluesql::core::error::Result<()> {
    let storage = RedbStorage::new("visits.redb")?;
    let mut glue = Glue::new(storage);

    glue.execute("CREATE TABLE IF NOT EXISTS Visits (path TEXT)")?;
    glue.execute("INSERT INTO Visits VALUES ('/docs')")?;

    let result = glue.execute("SELECT COUNT(*) AS visits FROM Visits")?;
    println!("{result:#?}");

    glue.storage.close()
}
```

Run the program twice in the same directory. The count goes from 1 to 2.
`close()` rolls back any uncommitted changes and reports errors when closing
the database. You can then open the same file in the
[GlueSQL CLI](../../getting-started/cli.md).

```shell
gluesql --storage redb --path visits.redb
```

## Indexes

Use [`CREATE INDEX`](../../sql-syntax/statements/data-definition/create-index.md)
to look up visits by path. GlueSQL updates the index as rows change.

```sql
CREATE INDEX by_path ON Visits (path);
SELECT COUNT(*) FROM Visits WHERE path = '/docs';
```

You can also index expressions. The planner can use an index for range
queries and for `ORDER BY` in either direction.

## Transactions and naming

- Use `BEGIN` and `COMMIT` to group writes, or `ROLLBACK` to discard them.
  Transactions cannot be nested.
- Open a file with one `RedbStorage` instance at a time.
- Table names cannot contain `/`. GlueSQL reserves `__SCHEMA__`,
  `__GLUESQL_META__` and names starting with `__GLUESQL_INDEX__`.

## File format migration

New files use GlueSQL format v6. To upgrade a v5 file from GlueSQL 0.21.0,
**close all applications using the file and verify a backup first**.
Do not switch between redb 2.6 and 5.x on the same file. Opening it for
writing with redb 5 can make redb 2.6 panic even if you run no SQL.
To roll back, restore the backup.

```shell
gluesql --storage redb --path visits.redb --upgrade
```

The CLI and `gluesql_redb_storage::migrate_to_latest(path)` verify a temporary
copy before replacing the original. Allow space for one copy in the same
directory. The upgrade requires redb file format v3 and preserves the row
encoding.

For GlueSQL formats v1–v4, first [upgrade a separate copy to v5 with
GlueSQL 0.21.0](../../releases/release-v0.21.md#upgrade-existing-redb-files).
