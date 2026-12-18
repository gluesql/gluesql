//! The connection: its transaction, and reads and writes of tables and rows in Varaq's keyspace.

use {
    crate::{Database, StorageError, database::Serializer, keys},
    gluesql_core::data::{Key, Schema, Value},
    std::{
        cell::RefCell,
        collections::{HashMap, VecDeque},
        sync::Arc,
    },
    uuid::Uuid,
    varaq::{WorkerId, tree::scan::Step, txn::db::Transaction},
};

pub(crate) type Result<T> = std::result::Result<T, StorageError>;
pub(crate) type Row = (Key, Vec<Value>);

/// A table as stored: the id its rows and index entries are filed under, and its schema.
#[derive(Debug)]
pub(crate) struct TableEntry {
    pub(crate) id: u32,
    pub(crate) schema: Schema,
}

impl TableEntry {
    fn encode(id: u32, schema: &Schema) -> Result<Vec<u8>> {
        let mut bytes = id.to_be_bytes().to_vec();
        bincode::serialize_into(&mut bytes, schema)?;
        Ok(bytes)
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let (id, schema) = bytes
            .split_first_chunk::<4>()
            .ok_or(StorageError::ConflictTableEntryTooShort(bytes.len()))?;
        Ok(Self {
            id: u32::from_be_bytes(*id),
            schema: bincode::deserialize(schema)?,
        })
    }
}

pub(crate) fn encode_row(key: &Key, row: &[Value]) -> Result<Vec<u8>> {
    Ok(bincode::serialize(&(key, row))?)
}

pub(crate) fn decode_row(bytes: &[u8]) -> Result<Row> {
    Ok(bincode::deserialize(bytes)?)
}

/// A connection to a [`Database`]: a `GlueSQL` storage running on one of the store's workers.
///
/// `GlueSQL` runs every statement in a transaction: the one begun with `BEGIN`, or one of the
/// statement's own.
pub struct VaraqStorage<'db> {
    database: &'db Database,
    worker: WorkerId,
    state: State<'db>,
}

enum State<'db> {
    Idle,
    Active(Box<Active<'db>>),
}

struct Active<'db> {
    tx: Transaction<'db>,
    lock: Lock<'db>,
    /// Whether this transaction has started writing.
    wrote: bool,
    /// Tables read in this transaction. A snapshot does not change under it, so entries stay
    /// right until this transaction changes a schema itself, which clears them.
    tables: RefCell<HashMap<String, Option<Arc<TableEntry>>>>,
}

/// A transaction's hold on the writer lock.
enum Lock<'db> {
    /// Under snapshot isolation, writers take no lock.
    Unlocked,
    /// Has not written yet. `generation` was read before the snapshot was taken.
    Reading {
        serializer: &'db Serializer,
        generation: u64,
    },
    /// Holds the writer lock.
    Writing(&'db Serializer),
}

impl Lock<'_> {
    /// Gives the writer lock back if it is held. `wrote` says whether anything written may have
    /// become visible.
    fn release(&self, wrote: bool) {
        if let Self::Writing(serializer) = self {
            serializer.stop_writing(wrote);
        }
    }
}

/// The transaction a read runs in: the connection's own, or a short one of its own.
pub(crate) enum Reader<'a, 'db> {
    Borrowed(&'a Transaction<'db>),
    Owned(Transaction<'db>),
}

impl<'db> Reader<'_, 'db> {
    pub(crate) fn tx(&self) -> &Transaction<'db> {
        match self {
            Self::Borrowed(tx) => tx,
            Self::Owned(tx) => tx,
        }
    }
}

impl<'db> VaraqStorage<'db> {
    pub(crate) fn new(database: &'db Database, worker: WorkerId) -> Self {
        Self {
            database,
            worker,
            state: State::Idle,
        }
    }

    pub(crate) fn reader(&self) -> Result<Reader<'_, 'db>> {
        Ok(match &self.state {
            State::Active(active) => Reader::Borrowed(&active.tx),
            State::Idle => Reader::Owned(self.database.store().begin(self.worker)?),
        })
    }

    /// The transaction to write in. At its first write, a transaction takes the writer lock, or
    /// under snapshot isolation writes its worker's fence.
    pub(crate) fn writer(&mut self) -> Result<&mut Transaction<'db>> {
        let State::Active(active) = &mut self.state else {
            return Err(StorageError::TransactionNotFound);
        };
        if !active.wrote {
            match active.lock {
                Lock::Reading {
                    serializer,
                    generation,
                } => {
                    serializer.start_writing(generation)?;
                    active.lock = Lock::Writing(serializer);
                }
                Lock::Unlocked => active.tx.insert(&keys::fence(self.worker.0), &[])?,
                Lock::Writing(_) => {}
            }
            active.wrote = true;
        }
        Ok(&mut active.tx)
    }

    /// Under snapshot isolation, a schema change writes every worker's fence. It then conflicts
    /// with every transaction that writes while it runs, and none of them can commit rows laid
    /// out for the schema it replaces. Under serializable isolation the writer lock orders
    /// them already.
    fn fence_every_worker(&mut self) -> Result<()> {
        if self.database.serializer().is_some() {
            return Ok(());
        }
        let workers = self.database.store().workers();
        let tx = self.writer()?;
        for worker in 0..workers {
            tx.insert(&keys::fence(worker), &[])?;
        }
        Ok(())
    }

    /// Outside a transaction, a read runs in a transaction of its own on this connection's
    /// worker, which can hold one transaction at a time. Such a scan is read to its end at
    /// once, so that the worker is free for the connection's next read.
    pub(crate) fn finish_if_idle<'a, T: 'a>(
        &self,
        rows: Box<dyn Iterator<Item = T> + 'a>,
    ) -> Box<dyn Iterator<Item = T> + 'a> {
        match self.state {
            State::Idle => Box::new(rows.collect::<Vec<_>>().into_iter()),
            State::Active(_) => rows,
        }
    }

    fn forget_tables(&self) {
        if let State::Active(active) = &self.state {
            active.tables.borrow_mut().clear();
        }
    }

    pub(crate) fn table(&self, table_name: &str) -> Result<Option<Arc<TableEntry>>> {
        if let State::Active(active) = &self.state
            && let Some(entry) = active.tables.borrow().get(table_name)
        {
            return Ok(entry.clone());
        }
        let reader = self.reader()?;
        let entry = reader
            .tx()
            .get(&keys::schema(table_name))?
            .map(|bytes| TableEntry::decode(&bytes).map(Arc::new))
            .transpose()?;
        if let State::Active(active) = &self.state {
            active
                .tables
                .borrow_mut()
                .insert(table_name.to_owned(), entry.clone());
        }
        Ok(entry)
    }

    pub(crate) fn tables(&self) -> Result<Vec<TableEntry>> {
        let prefix = keys::schemas();
        Range::prefix(self.reader()?, &prefix)
            .map(|entry| entry.and_then(|(_, bytes)| TableEntry::decode(&bytes)))
            .collect()
    }

    pub(crate) fn put_table(&mut self, id: u32, schema: &Schema) -> Result<()> {
        let bytes = TableEntry::encode(id, schema)?;
        self.fence_every_worker()?;
        self.writer()?
            .insert(&keys::schema(&schema.table_name), &bytes)?;
        self.forget_tables();
        Ok(())
    }

    pub(crate) fn next_table_id(&mut self) -> Result<u32> {
        let key = keys::meta(keys::NEXT_TABLE_ID);
        let tx = self.writer()?;
        let id = match tx.get(&key)? {
            Some(bytes) => <[u8; 4]>::try_from(bytes.as_slice())
                .map(u32::from_be_bytes)
                .map_err(|_| StorageError::ConflictNextTableIdLength(bytes.len()))?,
            None => 1,
        };
        tx.insert(&key, &(id + 1).to_be_bytes())?;
        Ok(id)
    }

    pub(crate) fn remove_table(&mut self, table_name: &str) -> Result<()> {
        self.fence_every_worker()?;
        self.writer()?.remove(&keys::schema(table_name))?;
        self.forget_tables();
        Ok(())
    }

    /// Every key that starts with `prefix`.
    fn keys_under(&self, prefix: &[u8]) -> Result<Vec<Vec<u8>>> {
        Range::prefix(self.reader()?, prefix)
            .map(|entry| entry.map(|(key, _)| key))
            .collect()
    }

    pub(crate) fn remove_under(&mut self, prefix: &[u8]) -> Result<()> {
        let doomed = self.keys_under(prefix)?;
        let tx = self.writer()?;
        for key in doomed {
            tx.remove(&key)?;
        }
        Ok(())
    }

    pub(crate) fn rows_of(&self, table: u32) -> Result<Vec<(Vec<u8>, Row)>> {
        let prefix = keys::rows(table);
        Range::prefix(self.reader()?, &prefix)
            .map(|entry| entry.and_then(|(key, bytes)| Ok((key, decode_row(&bytes)?))))
            .collect()
    }

    pub(crate) fn fetch_row(&self, table: u32, key: &Key) -> Result<Option<Row>> {
        let key = keys::row(table, &key.to_cmp_be_bytes()?);
        self.reader()?
            .tx()
            .get(&key)?
            .map(|bytes| decode_row(&bytes))
            .transpose()
    }

    pub(crate) fn require_table(&self, table_name: &str) -> Result<Arc<TableEntry>> {
        self.table(table_name)?
            .ok_or_else(|| StorageError::TableNotFound(table_name.to_owned()))
    }

    pub(crate) fn generated_key() -> Key {
        Key::Uuid(Uuid::now_v7().as_u128())
    }
}

// Transactions
impl VaraqStorage<'_> {
    pub(crate) fn begin_txn(&mut self, autocommit: bool) -> Result<bool> {
        match (&self.state, autocommit) {
            (State::Active(_), true) => Ok(false),
            (State::Active(_), false) => Err(StorageError::NestedTransactionNotSupported),
            (State::Idle, _) => {
                // Read the generation before the snapshot is taken: a commit between the two
                // then shows as a newer generation, which can only refuse a write that would
                // have been safe.
                let lock = match self.database.serializer() {
                    Some(serializer) => Lock::Reading {
                        serializer,
                        generation: serializer.generation(),
                    },
                    None => Lock::Unlocked,
                };
                let tx = self.database.store().begin(self.worker)?;
                self.state = State::Active(Box::new(Active {
                    tx,
                    lock,
                    wrote: false,
                    tables: RefCell::default(),
                }));
                Ok(autocommit)
            }
        }
    }

    /// Begins a transaction that takes the writer lock before its snapshot, as `SQLite`'s
    /// `BEGIN IMMEDIATE` does: it waits for other writers up front, and its writes are never
    /// refused as stale. End it with `GlueSQL`'s `COMMIT` or `ROLLBACK`.
    ///
    /// Under [`Isolation::Snapshot`](crate::Isolation::Snapshot) there is no writer lock, and
    /// this is a plain `BEGIN`.
    pub fn begin_immediate(&mut self) -> Result<()> {
        if matches!(self.state, State::Active(_)) {
            return Err(StorageError::NestedTransactionNotSupported);
        }
        let lock = match self.database.serializer() {
            Some(serializer) => {
                serializer.acquire()?;
                Lock::Writing(serializer)
            }
            None => Lock::Unlocked,
        };
        let tx = match self.database.store().begin(self.worker) {
            Ok(tx) => tx,
            Err(e) => {
                lock.release(false);
                return Err(e.into());
            }
        };
        self.state = State::Active(Box::new(Active {
            tx,
            lock,
            wrote: false,
            tables: RefCell::default(),
        }));
        Ok(())
    }

    pub(crate) fn commit_txn(&mut self) -> Result<()> {
        let State::Active(active) = std::mem::replace(&mut self.state, State::Idle) else {
            return Ok(());
        };
        let Active {
            tx, lock, wrote, ..
        } = *active;
        let committed = tx.commit();
        // Even a failed commit may have made its writes visible: count it as one that wrote.
        lock.release(wrote);
        Ok(committed?)
    }

    pub(crate) fn rollback_txn(&mut self) -> Result<()> {
        let State::Active(active) = std::mem::replace(&mut self.state, State::Idle) else {
            return Ok(());
        };
        let Active {
            mut tx,
            lock,
            wrote,
            ..
        } = *active;
        let aborted = tx.abort();
        drop(tx);
        lock.release(wrote && aborted.is_err());
        Ok(aborted?)
    }
}

impl Drop for VaraqStorage<'_> {
    fn drop(&mut self) {
        if let State::Active(active) = std::mem::replace(&mut self.state, State::Idle) {
            let Active { tx, lock, .. } = *active;
            // Dropping an unfinished transaction rolls it back.
            drop(tx);
            lock.release(false);
        }
        self.database.disconnect(self.worker);
    }
}

/// The entries from `from` up to `end` (exclusive), read in batches as the iterator is pulled.
pub(crate) struct Range<'a, 'db> {
    pub(crate) reader: Reader<'a, 'db>,
    next: Option<Vec<u8>>,
    end: Option<Vec<u8>>,
    buffer: VecDeque<(Vec<u8>, Vec<u8>)>,
    batch: usize,
}

const FIRST_BATCH: usize = 32;
const LARGEST_BATCH: usize = 1_024;

impl<'a, 'db> Range<'a, 'db> {
    pub(crate) fn new(reader: Reader<'a, 'db>, from: Vec<u8>, end: Option<Vec<u8>>) -> Self {
        Self {
            reader,
            next: Some(from),
            end,
            buffer: VecDeque::new(),
            batch: FIRST_BATCH,
        }
    }

    pub(crate) fn prefix(reader: Reader<'a, 'db>, prefix: &[u8]) -> Self {
        Self::new(reader, prefix.to_vec(), keys::after_prefix(prefix))
    }

    fn fill(&mut self, from: &[u8]) -> Result<()> {
        let (end, batch, buffer) = (self.end.as_deref(), self.batch, &mut self.buffer);
        let mut ended = false;
        // The visitor stops the scan itself, so a batch never depends on how a limit counts.
        self.reader.tx().scan(from, |key, value| {
            if end.is_some_and(|end| key >= end) {
                ended = true;
                return Step::Stop;
            }
            buffer.push_back((key.to_vec(), value.to_vec()));
            if buffer.len() >= batch {
                Step::Stop
            } else {
                Step::Continue
            }
        })?;
        if !ended && let Some((last, _)) = buffer.back().filter(|_| buffer.len() >= batch) {
            // The next batch starts just after the last key read.
            let mut next = last.clone();
            next.push(0);
            self.next = Some(next);
            self.batch = (batch * 2).min(LARGEST_BATCH);
        }
        Ok(())
    }
}

impl Iterator for Range<'_, '_> {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(entry) = self.buffer.pop_front() {
                return Some(Ok(entry));
            }
            let from = self.next.take()?;
            if let Err(e) = self.fill(&from) {
                return Some(Err(e));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        crate::{Database, Options, StorageError, VaraqStorage, keys},
        gluesql_core::{prelude::Glue, store::Transaction},
    };

    fn database() -> Database {
        Database::in_memory(Options {
            workers: 1,
            pool_pages: 64,
            ..Options::default()
        })
        .unwrap()
    }

    /// Writes `value` under `key` with no checks, as a storage bug or another writer could.
    fn plant(storage: &mut VaraqStorage<'_>, key: &[u8], value: &[u8]) {
        storage.begin(false).unwrap();
        storage.writer().unwrap().insert(key, value).unwrap();
        storage.commit().unwrap();
    }

    #[test]
    fn a_table_entry_shorter_than_its_id_is_a_conflict() {
        let database = database();
        let mut storage = database.connect().unwrap();
        plant(&mut storage, &keys::schema("item"), &[0, 1]);
        assert!(matches!(
            storage.table("item"),
            Err(StorageError::ConflictTableEntryTooShort(2))
        ));
    }

    #[test]
    fn a_next_table_id_of_the_wrong_length_is_a_conflict() {
        let database = database();
        let mut storage = database.connect().unwrap();
        plant(&mut storage, &keys::meta(keys::NEXT_TABLE_ID), &[0, 0, 1]);
        storage.begin(false).unwrap();
        assert!(matches!(
            storage.next_table_id(),
            Err(StorageError::ConflictNextTableIdLength(3))
        ));
    }

    #[test]
    fn a_dropped_table_id_is_not_reused() {
        let database = database();
        let mut glue = Glue::new(database.connect().unwrap());
        glue.execute("CREATE TABLE a (id INTEGER); DROP TABLE a; CREATE TABLE b (id INTEGER);")
            .unwrap();
        assert_eq!(glue.storage.table("b").unwrap().unwrap().id, 2);
    }
}
