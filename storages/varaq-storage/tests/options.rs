//! Settings that Varaq would misuse are refused before the store opens, and a store on files
//! refuses settings other than those it was created with.

use {
    gluesql_core::{
        error::Error,
        prelude::{Glue, Payload, Value},
    },
    gluesql_varaq_storage::{Database, FileOptions, Options, StorageError, VaraqStorage},
    std::path::PathBuf,
    varaq::io::devices::Refusal,
};

fn scratch(name: &str) -> PathBuf {
    let dir = PathBuf::from("tmp/options").join(name);
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn small() -> Options {
    Options {
        workers: 2,
        pool_pages: 64,
        ..Options::default()
    }
}

fn small_ring() -> FileOptions {
    FileOptions {
        log_ring_bytes: 1 << 20,
        ..FileOptions::default()
    }
}

fn count(glue: &mut Glue<VaraqStorage<'_>>, table: &str) -> Vec<Payload> {
    glue.execute(format!("SELECT COUNT(*) FROM {table}"))
        .unwrap()
}

fn counted(n: i64) -> Vec<Payload> {
    vec![Payload::Select {
        labels: vec!["COUNT(*)".to_owned()],
        rows: vec![vec![Value::I64(n)]],
    }]
}

#[test]
fn zero_workers_are_refused() {
    let options = Options {
        workers: 0,
        ..small()
    };
    assert!(matches!(
        Database::in_memory(options),
        Err(StorageError::NoWorkers)
    ));
    assert!(matches!(
        Database::open(scratch("zero-workers"), options, small_ring()),
        Err(StorageError::NoWorkers)
    ));
}

#[test]
fn a_pool_below_64_pages_is_refused() {
    let options = Options {
        pool_pages: 63,
        ..small()
    };
    assert!(matches!(
        Database::in_memory(options),
        Err(StorageError::PoolTooSmall {
            requested: 63,
            minimum: 64
        })
    ));
    assert!(matches!(
        Database::open(scratch("small-pool"), options, small_ring()),
        Err(StorageError::PoolTooSmall {
            requested: 63,
            minimum: 64
        })
    ));
}

#[test]
fn a_log_ring_too_small_for_one_write_is_refused() {
    let files = FileOptions {
        log_ring_bytes: 4_096,
        ..FileOptions::default()
    };
    assert!(matches!(
        Database::open(scratch("small-ring"), small(), files),
        Err(StorageError::Refusal(Refusal::RingBelowFloor {
            ring: 4_096,
            floor: 205_563
        }))
    ));
}

#[test]
fn more_workers_than_a_store_on_files_can_name_are_refused() {
    let options = Options {
        workers: 166,
        ..small()
    };
    assert!(matches!(
        Database::open(scratch("many-workers"), options, small_ring()),
        Err(StorageError::Varaq(varaq::Error::TooManyWorkers {
            requested: 166,
            most: 165
        }))
    ));
}

#[test]
fn a_store_refuses_another_worker_count() {
    let dir = scratch("workers-mismatch");
    drop(Database::open(&dir, small(), small_ring()).unwrap());

    let options = Options {
        workers: 4,
        ..small()
    };
    assert!(matches!(
        Database::open(&dir, options, small_ring()),
        Err(StorageError::WorkersMismatch {
            stored: 2,
            requested: 4
        })
    ));
}

#[test]
fn a_store_refuses_another_log_ring() {
    let dir = scratch("ring-mismatch");
    drop(Database::open(&dir, small(), small_ring()).unwrap());

    let files = FileOptions {
        log_ring_bytes: 2 << 20,
        ..small_ring()
    };
    assert!(matches!(
        Database::open(&dir, small(), files),
        Err(StorageError::LogRingMismatch {
            stored: 1_048_576,
            requested: 2_097_152
        })
    ));
}

#[test]
fn a_log_ring_is_rounded_up_to_whole_pages() {
    let dir = scratch("ring-rounding");
    let files = FileOptions {
        log_ring_bytes: 3_000_000,
        ..FileOptions::default()
    };
    drop(Database::open(&dir, small(), files).unwrap());

    // 3,000,000 bytes are kept as 733 pages of 4 KiB: either size opens the store.
    drop(Database::open(&dir, small(), files).unwrap());
    let rounded = FileOptions {
        log_ring_bytes: 3_002_368,
        ..files
    };
    drop(Database::open(&dir, small(), rounded).unwrap());
}

#[test]
fn the_pool_can_change_between_opens() {
    let dir = scratch("pool-change");
    {
        let database = Database::open(&dir, small(), small_ring()).unwrap();
        let mut glue = database.glue().unwrap();
        glue.execute("CREATE TABLE item (id INTEGER PRIMARY KEY)")
            .unwrap();
        glue.execute("INSERT INTO item VALUES (1), (2)").unwrap();
    }

    let larger = Options {
        pool_pages: 1_024,
        ..small()
    };
    let database = Database::open(&dir, larger, small_ring()).unwrap();
    assert_eq!(count(&mut database.glue().unwrap(), "item"), counted(2));
}

#[test]
fn a_store_in_memory_holds_at_most_sixteen_pools_of_pages() {
    // A pool of 64 pages: the store holds 1,024.
    let database = Database::in_memory(small()).unwrap();
    let mut glue = database.glue().unwrap();
    glue.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();

    let body = "x".repeat(1_000);
    let refused = (0..10_000)
        .find_map(|id| {
            glue.execute(format!("INSERT INTO item VALUES ({id}, '{body}')"))
                .err()
        })
        .unwrap();
    assert_eq!(
        refused,
        Error::StorageMsg("the store holds 1024 pages and will hold no more".to_owned())
    );
}
