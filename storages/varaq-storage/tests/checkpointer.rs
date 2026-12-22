//! The checkpointer thread lives exactly as long as its database. The thread count is read
//! from Linux's `/proc`, and this file holds one test so that no other test's database adds to
//! the count.
#![cfg(target_os = "linux")]

use {
    gluesql_varaq_storage::{Checkpointer, Database, FileOptions, Options},
    std::{
        path::PathBuf,
        thread,
        time::{Duration, Instant},
    },
};

/// Threads of this process named as the checkpointer is. Linux keeps the first 15 bytes of a
/// thread's name.
fn checkpointer_threads() -> usize {
    std::fs::read_dir("/proc/self/task")
        .unwrap()
        .filter(|task| {
            let comm = task.as_ref().unwrap().path().join("comm");
            std::fs::read_to_string(comm).is_ok_and(|name| name.trim_end() == "varaq-checkpoin")
        })
        .count()
}

/// Waits up to a second for `count` checkpointer threads. A new thread names itself once it
/// runs, and a joined thread can stay listed for a moment while the kernel releases it.
fn checkpointer_threads_become(count: usize) -> bool {
    let deadline = Instant::now() + Duration::from_secs(1);
    while checkpointer_threads() != count {
        if Instant::now() > deadline {
            return false;
        }
        thread::sleep(Duration::from_millis(1));
    }
    true
}

#[test]
fn a_database_joins_its_checkpointer_thread_when_dropped() {
    let dir = PathBuf::from("tmp/checkpointer");
    let _ = std::fs::remove_dir_all(&dir);
    let options = Options {
        pool_pages: 64,
        ..Options::default()
    };
    let files = |checkpointer| FileOptions {
        log_ring_bytes: 1 << 20,
        checkpointer,
        ..FileOptions::default()
    };
    assert_eq!(checkpointer_threads(), 0);

    let database = Database::open(&dir, options, files(Checkpointer::Background)).unwrap();
    assert!(checkpointer_threads_become(1));
    drop(database);
    assert!(checkpointer_threads_become(0));

    let database = Database::open(&dir, options, files(Checkpointer::OnCommit)).unwrap();
    assert_eq!(checkpointer_threads(), 0);
    drop(database);

    let database = Database::in_memory(options).unwrap();
    assert_eq!(checkpointer_threads(), 0);
    drop(database);
}
