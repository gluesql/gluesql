//! A Varaq store, the settings it is opened with, and the connections opened on it.

use {
    crate::{StorageError, VaraqStorage, keys},
    gluesql_core::prelude::Glue,
    std::{
        collections::VecDeque,
        fs::{File, OpenOptions, TryLockError},
        path::Path,
        sync::{
            Arc, Condvar, Mutex, MutexGuard, PoisonError,
            atomic::{AtomicU64, Ordering},
        },
        thread::{self, JoinHandle},
        time::{Duration, Instant},
    },
    varaq::{
        PAGE_SIZE, WorkerId,
        io::devices::{Devices, Refusal},
        txn::db::{self, Db},
    },
};

type Result<T> = std::result::Result<T, StorageError>;

/// The smallest buffer pool accepted. Varaq accepts smaller pools, then fails the first write
/// that needs more pages at once than the pool holds.
const MIN_POOL_PAGES: usize = 64;

/// The version of the layout described in `keys`, kept in every store on files.
const FORMAT_VERSION: u32 = 1;

/// Settings for a store in memory or on files.
///
/// ```
/// use gluesql_varaq_storage::{Database, Options};
///
/// let options = Options {
///     workers: 8,
///     pool_pages: 4_096,
///     ..Options::default()
/// };
/// let database = Database::in_memory(options).unwrap();
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Options {
    /// How many connections can be open at once.
    ///
    /// Each connection runs on one of the store's workers, and each worker writes its own log.
    /// A store on files keeps the count it was created with: opening it with another count is
    /// refused with [`StorageError::WorkersMismatch`]. At least 1; Varaq allows at most 165 in
    /// a store on files.
    ///
    /// Default: 4.
    pub workers: usize,

    /// Pages of 4 KiB in the buffer pool.
    ///
    /// Varaq reserves as many pages again for older row versions (at least 64 per worker), and
    /// allocates both when the store opens: about `2 × pool_pages × 4 KiB`, 128 MiB at the
    /// default.
    ///
    /// A store in memory keeps its data in at most `16 × pool_pages` pages (1 GiB at the
    /// default). A write past that fails with Varaq's error "the store holds N pages and will
    /// hold no more".
    ///
    /// A store on files can be opened with a different pool each time. At least 64.
    ///
    /// Default: 16,384 (64 MiB).
    pub pool_pages: usize,

    /// How transactions that write are ordered.
    ///
    /// Default: [`Isolation::Serializable`] with a 5-second busy timeout.
    pub isolation: Isolation,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            workers: 4,
            pool_pages: 16_384,
            isolation: Isolation::default(),
        }
    }
}

impl Options {
    fn validate(&self) -> Result<()> {
        if self.workers == 0 {
            return Err(StorageError::NoWorkers);
        }
        if self.pool_pages < MIN_POOL_PAGES {
            return Err(StorageError::PoolTooSmall {
                requested: self.pool_pages,
                minimum: MIN_POOL_PAGES,
            });
        }
        Ok(())
    }
}

/// How transactions that write are ordered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Isolation {
    /// `SQLite`'s model: any number of readers, each on its own snapshot, and one writer at a time.
    ///
    /// A transaction takes the writer lock at its first write. If another transaction has
    /// committed a write since this one's snapshot was taken, its reads may be stale, and the
    /// write is refused with [`StorageError::BusySnapshot`] (`SQLite`'s `SQLITE_BUSY_SNAPSHOT`).
    /// [`VaraqStorage::begin_immediate`] takes the lock before the snapshot instead. Writers are
    /// serializable; readers never wait.
    Serializable {
        /// How long a write waits for another connection's write transaction to end before it
        /// fails with [`StorageError::Busy`].
        busy_timeout: Duration,
    },

    /// Varaq's own model: transactions write at the same time, and the second to write a key
    /// fails with [`StorageError::WriteConflict`].
    ///
    /// Write skew is possible. `GlueSQL` checks a `UNIQUE` column that is not the primary key by
    /// reading the table, so two transactions can both insert the same value.
    Snapshot,
}

impl Default for Isolation {
    fn default() -> Self {
        Self::Serializable {
            busy_timeout: Duration::from_secs(5),
        }
    }
}

/// Settings that only a store on files has.
///
/// ```no_run
/// use gluesql_varaq_storage::{Checkpointer, Database, Durability, FileOptions, Options};
///
/// let files = FileOptions {
///     log_ring_bytes: 64 << 20,
///     durability: Durability::Eventual,
///     checkpointer: Checkpointer::Background,
/// };
/// let database = Database::open("data/varaq", Options::default(), files).unwrap();
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileOptions {
    /// Bytes in each worker's write-ahead log ring, rounded up to a multiple of 4 KiB.
    ///
    /// A store keeps the size it was created with: opening it with another size is refused with
    /// [`StorageError::LogRingMismatch`]. Varaq refuses a ring that cannot hold the largest
    /// write (205,563 bytes in Varaq 0.3.0).
    ///
    /// Each worker that writes buffers its ring in memory as the ring fills: all of it, or 16 MiB
    /// when the ring is a multiple of 16 MiB. A larger ring lets more be written between
    /// write-backs; see [`Checkpointer`].
    ///
    /// Default: 16 MiB.
    pub log_ring_bytes: usize,

    /// When a commit returns.
    ///
    /// Default: [`Durability::Durable`].
    pub durability: Durability,

    /// Who writes changed pages back to the data file.
    ///
    /// Default: [`Checkpointer::Background`].
    pub checkpointer: Checkpointer,
}

impl Default for FileOptions {
    fn default() -> Self {
        Self {
            log_ring_bytes: 16 << 20,
            durability: Durability::default(),
            checkpointer: Checkpointer::default(),
        }
    }
}

/// When a commit returns.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Durability {
    /// Once its log records are on the device.
    #[default]
    Durable,

    /// Once its log records are written to the operating system, while the connection has at
    /// most 1 MiB of log that is not yet on the device; past that, a commit waits until it is.
    /// After a power loss or an operating-system crash, the most recent commits can be missing.
    Eventual,
}

impl From<Durability> for db::Durability {
    fn from(durability: Durability) -> Self {
        match durability {
            Durability::Durable => Self::Durable,
            Durability::Eventual => Self::Eventual,
        }
    }
}

/// Who writes pages changed in the buffer pool back to the data file.
///
/// A worker's log ring can reuse its space only once the pages its records changed are written
/// back. Varaq writes them back in increments of about a tenth of the pool, one each time a
/// worker's ring advances by a twentieth of its size. A writer whose ring is full waits until a
/// write-back frees it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Checkpointer {
    /// A thread of the [`Database`] runs the increments, so commits do not wait for them. The
    /// database stops and joins the thread when it is dropped.
    #[default]
    Background,

    /// The commit that makes an increment due runs it before it returns: no thread, but some
    /// commits take longer.
    OnCommit,
}

/// A SQL database: one Varaq store, and the connections opened on it.
///
/// A connection ([`Database::connect`], [`Database::glue`]) borrows the database, so the
/// database must outlive its connections.
///
/// ```
/// use gluesql_varaq_storage::{Database, Options};
///
/// let database = Database::in_memory(Options::default()).unwrap();
/// let mut glue = database.glue().unwrap();
/// glue.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, name TEXT)")
///     .unwrap();
/// glue.execute("INSERT INTO item VALUES (1, 'one')").unwrap();
/// ```
pub struct Database {
    db: Arc<Db>,
    /// `None` under [`Isolation::Snapshot`], where writers do not wait for each other.
    serializer: Option<Serializer>,
    connections: Mutex<Vec<bool>>,
    /// `None` for a store in memory.
    files: Option<Files>,
}

/// What a store on files holds besides the store.
struct Files {
    /// `None` under [`Checkpointer::OnCommit`].
    checkpointer: Option<JoinHandle<()>>,
    /// Locked while the database is open. Dropped after the store has closed.
    _lock: File,
}

impl Database {
    /// Creates a store in memory.
    pub fn in_memory(options: Options) -> Result<Self> {
        options.validate()?;
        let db = Db::with_capacity(options.workers, options.pool_pages)?;
        Ok(Self::new(Arc::new(db), &options, None))
    }

    /// Opens the store in the directory `dir`, or creates one there.
    ///
    /// The directory holds Varaq's four files (`catalog`, `log`, `data` and `versions`) and a
    /// `lock` file. While the database is open, the lock keeps any other [`Database`] off the
    /// directory, in this process or another. A store that was not closed replays its log when
    /// it is next opened.
    pub fn open(dir: impl AsRef<Path>, options: Options, files: FileOptions) -> Result<Self> {
        options.validate()?;
        let dir = dir.as_ref();
        std::fs::create_dir_all(dir)?;
        let lock = lock(dir)?;
        let db = match devices(dir)?.open(options.pool_pages) {
            Ok(db) => created_with(db, &options, &files)?,
            Err(Refusal::NoSuchStore) => {
                devices(dir)?.create(options.workers, options.pool_pages, files.log_ring_bytes)?
            }
            Err(refusal) => return Err(refusal.into()),
        };
        let db = Arc::new(db.with_durability(files.durability.into()));
        check_format(&db)?;
        let checkpointer = match files.checkpointer {
            Checkpointer::Background => Some(start_checkpointer(&db)?),
            Checkpointer::OnCommit => None,
        };
        let files = Files {
            checkpointer,
            _lock: lock,
        };
        Ok(Self::new(db, &options, Some(files)))
    }

    fn new(db: Arc<Db>, options: &Options, files: Option<Files>) -> Self {
        let serializer = match options.isolation {
            Isolation::Serializable { busy_timeout } => Some(Serializer::new(busy_timeout)),
            Isolation::Snapshot => None,
        };
        Self {
            connections: Mutex::new(vec![false; db.workers()]),
            db,
            serializer,
            files,
        }
    }

    /// Opens a connection on a free worker. The connection gives the worker back when dropped.
    pub fn connect(&self) -> Result<VaraqStorage<'_>> {
        let mut connections = lock_mutex(&self.connections);
        let free = connections
            .iter()
            .position(|used| !used)
            .ok_or(StorageError::NoFreeConnection(connections.len()))?;
        connections[free] = true;
        Ok(VaraqStorage::new(self, WorkerId(free)))
    }

    /// A `GlueSQL` handle over a new connection.
    pub fn glue(&self) -> Result<Glue<VaraqStorage<'_>>> {
        self.connect().map(Glue::new)
    }

    pub(crate) fn store(&self) -> &Db {
        &self.db
    }

    pub(crate) fn serializer(&self) -> Option<&Serializer> {
        self.serializer.as_ref()
    }

    pub(crate) fn disconnect(&self, worker: WorkerId) {
        if let Some(used) = lock_mutex(&self.connections).get_mut(worker.0) {
            *used = false;
        }
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        if let Some(checkpointer) = self
            .files
            .as_mut()
            .and_then(|files| files.checkpointer.take())
        {
            self.db.stop_checkpointer();
            // The thread holds the store while it runs: join it, so that the store closes
            // when this database drops it, before the lock file is let go.
            let _ = checkpointer.join();
        }
    }
}

fn lock(dir: &Path) -> Result<File> {
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join("lock"))?;
    match lock.try_lock() {
        Ok(()) => Ok(lock),
        Err(TryLockError::WouldBlock) => Err(StorageError::Locked(dir.to_path_buf())),
        Err(TryLockError::Error(e)) => Err(e.into()),
    }
}

fn devices(dir: &Path) -> std::io::Result<Devices<File>> {
    let file = |name: &str| {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(name))
    };
    Ok(Devices::new(
        file("catalog")?,
        file("log")?,
        file("data")?,
        file("versions")?,
    ))
}

/// Refuses a store created with other settings than those asked for. Varaq keeps the settings
/// a store was created with, and opening it with others would ignore them without a word.
fn created_with(db: Db, options: &Options, files: &FileOptions) -> Result<Db> {
    let stored = db.workers();
    if stored != options.workers {
        return Err(StorageError::WorkersMismatch {
            stored,
            requested: options.workers,
        });
    }
    let page = PAGE_SIZE as u64;
    let requested = (files.log_ring_bytes as u64)
        .div_ceil(page)
        .saturating_mul(page);
    let stored = db
        .wal()
        .ring_position(0)
        .map_or(0, |(_, capacity)| capacity);
    if stored != requested {
        return Err(StorageError::LogRingMismatch { stored, requested });
    }
    Ok(db)
}

/// Writes the format version into a new store, and refuses a store written in another format.
fn check_format(db: &Db) -> Result<()> {
    let key = keys::meta(keys::FORMAT_VERSION);
    let mut tx = db.begin(WorkerId(0))?;
    match tx.get(&key)? {
        None => tx.insert(&key, &FORMAT_VERSION.to_be_bytes())?,
        Some(bytes) => {
            let stored = <[u8; 4]>::try_from(bytes.as_slice())
                .map(u32::from_be_bytes)
                .map_err(|_| StorageError::ConflictFormatVersionLength(bytes.len()))?;
            if stored != FORMAT_VERSION {
                return Err(StorageError::UnsupportedFormatVersion {
                    stored,
                    supported: FORMAT_VERSION,
                });
            }
        }
    }
    Ok(tx.commit()?)
}

/// Runs Varaq's checkpointer on a thread this crate owns.
///
/// Varaq can start the thread itself, but that thread holds the store only while it writes, so
/// a database could not tell when the store had closed. This thread holds the store until it
/// is joined.
fn start_checkpointer(db: &Arc<Db>) -> Result<JoinHandle<()>> {
    if !db.attach_checkpointer()? {
        return Err(StorageError::UnreachableCheckpointerAttached);
    }
    let running = Arc::clone(db);
    thread::Builder::new()
        .name("varaq-checkpointer".to_owned())
        .spawn(move || running.run_checkpointer())
        .map_err(|e| {
            // Detach: a stopped checkpointer returns at once and gives its attachment back.
            db.stop_checkpointer();
            db.run_checkpointer();
            e.into()
        })
}

fn lock_mutex<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Lets one transaction write at a time, under [`Isolation::Serializable`].
pub(crate) struct Serializer {
    lock: WriterLock,
    busy_timeout: Duration,
    /// Counts committed write transactions. A writer compares it with the count it read before
    /// its snapshot to learn whether its snapshot is still the newest.
    generation: AtomicU64,
}

impl Serializer {
    fn new(busy_timeout: Duration) -> Self {
        Self {
            lock: WriterLock::default(),
            busy_timeout,
            generation: AtomicU64::new(0),
        }
    }

    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Takes the writer lock, waiting up to the busy timeout for it.
    pub(crate) fn acquire(&self) -> Result<()> {
        self.lock.acquire(self.busy_timeout)
    }

    /// Takes the writer lock for a transaction whose snapshot was taken after it read
    /// `generation`. Refuses if another writer has committed since.
    pub(crate) fn start_writing(&self, generation: u64) -> Result<()> {
        self.acquire()?;
        if self.generation() != generation {
            self.lock.release();
            return Err(StorageError::BusySnapshot);
        }
        Ok(())
    }

    /// Gives the writer lock back. `wrote` says whether anything written may have become
    /// visible.
    pub(crate) fn stop_writing(&self, wrote: bool) {
        if wrote {
            self.generation.fetch_add(1, Ordering::AcqRel);
        }
        self.lock.release();
    }
}

/// A lock that is taken and given back by explicit calls, so a connection can hold it across
/// statements and move between threads while holding it.
///
/// Waiters are served in the order they arrived: a connection that gives the lock back and asks
/// again at once queues behind the others instead of taking it straight back.
#[derive(Default)]
struct WriterLock {
    state: Mutex<Queue>,
    changed: Condvar,
}

#[derive(Default)]
struct Queue {
    held: bool,
    next_ticket: u64,
    waiting: VecDeque<u64>,
}

impl WriterLock {
    fn acquire(&self, timeout: Duration) -> Result<()> {
        let mut queue = lock_mutex(&self.state);
        if !queue.held && queue.waiting.is_empty() {
            queue.held = true;
            return Ok(());
        }
        // A timeout too long to add to the clock waits with no deadline.
        let deadline = Instant::now().checked_add(timeout);
        let ticket = queue.next_ticket;
        queue.next_ticket += 1;
        queue.waiting.push_back(ticket);
        loop {
            if !queue.held && queue.waiting.front() == Some(&ticket) {
                queue.waiting.pop_front();
                queue.held = true;
                return Ok(());
            }
            let Some(deadline) = deadline else {
                queue = self
                    .changed
                    .wait(queue)
                    .unwrap_or_else(PoisonError::into_inner);
                continue;
            };
            let now = Instant::now();
            if now >= deadline {
                queue.waiting.retain(|&waiting| waiting != ticket);
                // If this waiter was next, the one behind it may now take a free lock.
                self.changed.notify_all();
                return Err(StorageError::Busy);
            }
            queue = self
                .changed
                .wait_timeout(queue, deadline - now)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    fn release(&self) {
        lock_mutex(&self.state).held = false;
        self.changed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use {
        super::{Database, FileOptions, Options, devices},
        crate::{StorageError, keys},
        std::path::PathBuf,
        varaq::WorkerId,
    };

    fn scratch(name: &str) -> PathBuf {
        let dir = PathBuf::from("tmp/database").join(name);
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// Creates a store with Varaq alone and writes `value` as its format version.
    fn store_with_format(dir: &PathBuf, value: &[u8]) {
        std::fs::create_dir_all(dir).unwrap();
        let db = devices(dir)
            .unwrap()
            .create(4, 64, FileOptions::default().log_ring_bytes)
            .unwrap();
        let mut tx = db.begin(WorkerId(0)).unwrap();
        tx.insert(&keys::meta(keys::FORMAT_VERSION), value).unwrap();
        tx.commit().unwrap();
    }

    fn open(dir: &PathBuf) -> Result<Database, StorageError> {
        let options = Options {
            pool_pages: 64,
            ..Options::default()
        };
        Database::open(dir, options, FileOptions::default())
    }

    #[test]
    fn a_store_in_another_format_is_refused() {
        let dir = scratch("other-format");
        store_with_format(&dir, &2_u32.to_be_bytes());
        assert!(matches!(
            open(&dir),
            Err(StorageError::UnsupportedFormatVersion {
                stored: 2,
                supported: 1
            })
        ));
    }

    #[test]
    fn a_format_version_of_the_wrong_length_is_a_conflict() {
        let dir = scratch("format-length");
        store_with_format(&dir, &[1, 0]);
        assert!(matches!(
            open(&dir),
            Err(StorageError::ConflictFormatVersionLength(2))
        ));
    }

    #[test]
    fn a_new_store_records_the_format_version() {
        let dir = scratch("new-format");
        drop(open(&dir).unwrap());
        let db = devices(&dir).unwrap().open(64).unwrap();
        let tx = db.begin(WorkerId(0)).unwrap();
        assert_eq!(
            tx.get(&keys::meta(keys::FORMAT_VERSION)).unwrap(),
            Some(vec![0, 0, 0, 1])
        );
    }
}
