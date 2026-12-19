# Varaq Storage

`gluesql-varaq-storage` keeps GlueSQL tables, rows and indexes in a
[Varaq](https://crates.io/crates/varaq) store. Varaq is an embedded
transactional key-value store with a buffer pool, a write-ahead log for each
worker thread, and snapshot isolation. A store lives in memory or in a
directory.

The storage implements GlueSQL's `Store`, `StoreMut`, `Transaction`, `Index`,
`IndexMut` and `AlterTable` traits. Custom stored functions are not supported.

## Getting started

The `gluesql` crate's `gluesql-varaq-storage` feature, on by default, provides
this storage as `gluesql::gluesql_varaq_storage`.

A `Database` is one store. Each connection to it is a `VaraqStorage`, and
GlueSQL runs on a connection:

```rust
use gluesql::gluesql_varaq_storage::{Database, FileOptions, Options};

fn main() {
    let database = Database::open("data/varaq", Options::default(), FileOptions::default()).unwrap();
    let mut glue = database.glue().unwrap();

    let sql = "
        CREATE TABLE Item (id INTEGER PRIMARY KEY, name TEXT);
        INSERT INTO Item VALUES (1, 'Apple'), (2, 'Pear');
        SELECT * FROM Item;
    ";
    let payloads = glue.execute(sql).unwrap();
    println!("{payloads:#?}");
}
```

`Database::open` creates the store if the directory has none. To query it
again, open the same directory with the same settings.
`Database::in_memory(Options::default())` makes a store whose data lasts until
the `Database` is dropped.

A connection borrows its `Database`, so the database must outlive every
connection opened on it. Connections can move between threads; open one per
thread with `database.glue()` or `database.connect()`.

## Configuration

Settings come in two structs. `Options` applies to both kinds of store, and
`FileOptions` only to a store on files. Each setting has a default; change only
the ones you need:

```rust
use gluesql::gluesql_varaq_storage::{Database, FileOptions, Options};

let options = Options {
    workers: 8,
    pool_pages: 65_536,
    ..Options::default()
};
let files = FileOptions {
    log_ring_bytes: 64 << 20,
    ..FileOptions::default()
};
let database = Database::open("data/varaq", options, files).unwrap();
```

### Options

| Setting | Default | What it controls |
| --- | --- | --- |
| `workers` | 4 | How many connections can be open at once. Each connection uses one worker, and each worker writes its own log. A store on files keeps this count from its creation. |
| `pool_pages` | 16,384 (64 MiB) | Pages of 4 KiB in the buffer pool. A store on files can use a different pool on each open. |
| `isolation` | `Serializable`, 5-second busy timeout | How writers are ordered. See [Transactions](#transactions). |

Set `workers` to the most connections your program opens at once. When all
workers are in use, `connect` fails with `NoFreeConnection` rather than
waiting.

Size `pool_pages` to the data you read and write often. Pages outside the pool
are read from the data file when they are needed.

### FileOptions

| Setting | Default | What it controls |
| --- | --- | --- |
| `log_ring_bytes` | 16 MiB | Size of each worker's write-ahead log ring, rounded up to a multiple of 4 KiB. A store keeps this size from its creation. |
| `durability` | `Durable` | When a commit returns. See [Durability](#durability). |
| `checkpointer` | `Background` | Who writes changed pages back to the data file. See [Checkpointing](#checkpointing). |

A larger log ring lets more be written between write-backs. It must hold the
largest single write: Varaq 0.4.0 refuses a ring smaller than 205,563 bytes.

### Settings fixed when a store is created

A store keeps the `workers` and `log_ring_bytes` it was created with. Opening
it with different values fails instead of silently using the stored ones:

- `WorkersMismatch { stored, requested }`
- `LogRingMismatch { stored, requested }`

The error shows the stored value. To change either setting, create a new store
and copy the data into it.

### Settings refused before a store opens

| Setting | Refused with |
| --- | --- |
| `workers: 0` | `NoWorkers` |
| `pool_pages` below 64 | `PoolTooSmall { requested, minimum: 64 }` |
| `workers` above 165, on files | `Varaq(TooManyWorkers { requested, most: 165 })` |
| `log_ring_bytes` below 205,563 | `Refusal(RingBelowFloor { ring, floor })` |

Varaq itself accepts a pool of fewer than 4 pages, then fails the first write
that needs more. This storage refuses any pool below 64 pages up front.

### Memory

Opening a store allocates the buffer pool and a second pool of the same size
for older row versions. The second pool holds at least 64 pages per worker.
Together this is about `2 × pool_pages × 4 KiB`: 128 MiB with the defaults.

Each worker that writes also buffers its log ring in memory as the ring fills.
It buffers the whole ring, or only 16 MiB when the ring is a multiple of
16 MiB. With the defaults, four writing workers add up to 64 MiB.

A store in memory keeps all its data in pages, and holds at most
`16 × pool_pages` of them: 1 GiB with the defaults. A write past that fails
with "the store holds N pages and will hold no more". Raise `pool_pages` to
hold more data in memory.

## Transactions

Use [`BEGIN`, `COMMIT`, and `ROLLBACK`](../../sql-syntax/statements/transaction.md)
to group statements. A statement outside an explicit transaction runs in a
transaction of its own. Nested transactions are not supported. Every
transaction reads a snapshot taken when it begins.

`Isolation::Serializable { busy_timeout }` is the default and works like
SQLite's WAL mode:

- Any number of transactions read at once. Readers never wait for a writer.
- One transaction writes at a time. A transaction takes the writer lock at its
  first write.
- A writer waits up to `busy_timeout` for the lock, then fails with
  `database is locked`.
- If another transaction committed a write after this one's snapshot, its
  reads may be stale. Its first write then fails with
  `database changed since this transaction began`. Roll back and run the
  transaction again.

To take the lock before the snapshot, call
`glue.storage.begin_immediate()` instead of running `BEGIN`. It is SQLite's
`BEGIN IMMEDIATE`: the transaction waits for other writers up front, and its
writes are never refused as stale.

`Isolation::Snapshot` lets transactions write at the same time. When two write
the same key, the second fails with a write conflict; roll it back and run it
again. Snapshot isolation allows write skew. GlueSQL checks a `UNIQUE` column
that is not the primary key by reading the table. Two concurrent transactions
can therefore both insert the same value.

Under `Isolation::Snapshot`, a schema change (`CREATE` or `DROP` of a table or
an index, or `ALTER TABLE`) conflicts with every transaction that writes while
it runs. Whichever writes second fails with a write conflict, so no
transaction can commit rows laid out for a schema that has since changed.

## Durability

`Durability::Durable` returns from a commit once its log records are on the
device.

`Durability::Eventual` returns once the records are written to the operating
system. Past 1 MiB of a connection's log not yet on the device, a commit waits
for the device again. After a power loss or an operating-system crash, the most
recent commits can be missing.

## Checkpointing

A worker's log ring can reuse its space only after the pages its records
changed are written back to the data file. Varaq writes them back in
increments of about a tenth of the buffer pool, one each time a worker's ring
advances by a twentieth of its size. A writer whose ring fills waits for a
write-back to free it.

- `Checkpointer::Background` runs the increments on a thread named
  `varaq-checkpointer`, so commits do not wait for them. The `Database` starts
  the thread when it opens the store. When the `Database` is dropped, it stops
  and joins the thread before closing the store.
- `Checkpointer::OnCommit` starts no thread. The commit that makes an increment
  due runs the write-back before it returns, so some commits take longer.

A store in memory has no data file and runs no checkpointer.

If a program stops without dropping its `Database`, the next open replays the
log written since the last write-back.

## Things to keep in mind

- One `Database` at a time can open a directory. A `lock` file in the
  directory keeps out a second `Database`, in the same process or another,
  until the first is dropped.
- The directory holds Varaq's `catalog`, `log`, `data` and `versions` files
  next to the `lock` file. Leave them together, and copy them only while no
  `Database` has the store open.
- A descending index scan reads its whole range first, then returns it in
  reverse.
- Varaq stores keys of at most 955 bytes. A row's key is its primary key plus
  6 bytes for a `TEXT` key, and an index entry's key also holds the index name
  and the row's key. So a `TEXT` primary key longer than about 949 bytes, or an
  indexed value somewhat shorter, is refused with an error such as `a key of
  1006 bytes is longer than the 955 a tree stores`. The statement fails and
  the store stays usable.
- The store records a format version. A store written in another format is
  refused with `UnsupportedFormatVersion`.
- WebAssembly support has not been validated.
