use {
    gluesql_core::{
        data::{Interval, Schema},
        executor::{EvaluateError, UniqueError, UpdateError},
        prelude::{Glue, Key, Payload, Result, Value},
        store::{
            AlterTable, CustomFunction, CustomFunctionMut, Index, IndexMut, Metadata, NativeQuery,
            Planner, RowIter, ScanColumns, Store, StoreMut, Transaction,
        },
    },
    std::{cell::RefCell, collections::BTreeMap},
};

#[derive(Debug, PartialEq)]
enum Read {
    Fetch(Key),
    Scan,
}

struct RecordingStore {
    schema: Schema,
    rows: BTreeMap<Key, Vec<Value>>,
    reads: RefCell<Vec<Read>>,
    encode_primary_keys: bool,
}

impl RecordingStore {
    fn storage_key(&self, key: &Key) -> Result<Key> {
        if self.encode_primary_keys {
            // Like Mongo's BSON binary _id: point lookup accepts a logical key,
            // but scans return the encoded bytes as a Key::Bytea.
            key.to_cmp_be_bytes().map(Key::Bytea)
        } else {
            Ok(key.clone())
        }
    }
}

impl Store for RecordingStore {
    fn fetch_schema(&self, name: &str) -> Result<Option<Schema>> {
        Ok((name == self.schema.table_name).then(|| self.schema.clone()))
    }
    fn fetch_all_schemas(&self) -> Result<Vec<Schema>> {
        Ok(vec![self.schema.clone()])
    }
    fn fetch_data(&self, _: &str, key: &Key) -> Result<Option<Vec<Value>>> {
        self.reads.borrow_mut().push(Read::Fetch(key.clone()));
        Ok(self.rows.get(&self.storage_key(key)?).cloned())
    }
    fn scan_data<'a>(&'a self, _: &str, columns: ScanColumns<'_>) -> Result<RowIter<'a>> {
        assert!(matches!(columns, ScanColumns::All));
        self.reads.borrow_mut().push(Read::Scan);
        Ok(Box::new(
            self.rows.iter().map(|(k, v)| Ok((k.clone(), v.clone()))),
        ))
    }
}

impl StoreMut for RecordingStore {
    fn insert_data(&mut self, _: &str, rows: Vec<(Key, Vec<Value>)>) -> Result<()> {
        for (key, values) in rows {
            let key = self.storage_key(&key)?;
            self.rows.insert(key, values);
        }
        Ok(())
    }
    fn delete_data(&mut self, _: &str, keys: Vec<Key>) -> Result<()> {
        for key in keys {
            let key = self.storage_key(&key)?;
            self.rows.remove(&key);
        }
        Ok(())
    }
}

impl AlterTable for RecordingStore {}
impl CustomFunction for RecordingStore {}
impl CustomFunctionMut for RecordingStore {}
impl Index for RecordingStore {}
impl IndexMut for RecordingStore {}
impl Metadata for RecordingStore {}
impl NativeQuery for RecordingStore {}
impl Planner for RecordingStore {}
impl Transaction for RecordingStore {}

fn logs() -> Glue<RecordingStore> {
    Glue::new(RecordingStore {
        schema: Schema::from_ddl("CREATE TABLE Logs (archived BOOLEAN, id INTEGER PRIMARY KEY)")
            .unwrap(),
        rows: [(42, false), (7, true)]
            .into_iter()
            .map(|(id, archived)| (Key::I64(id), vec![Value::Bool(archived), Value::I64(id)]))
            .collect(),
        reads: RefCell::default(),
        encode_primary_keys: false,
    })
}

#[test]
fn update_reads_only_the_requested_key() {
    let mut glue = logs();
    let sql = "UPDATE Logs SET archived = TRUE WHERE ($1 = Logs.id) AND archived = FALSE";
    for (id, count) in [(42_i64, 1), (42, 0), (99, 0)] {
        assert_eq!(
            glue.execute_with_params(sql, [id]),
            Ok(vec![Payload::Update(count)])
        );
        assert_eq!(glue.storage.reads.take(), [Read::Fetch(Key::I64(id))]);
    }
    assert_eq!(
        glue.storage.rows[&Key::I64(42)],
        [Value::Bool(true), Value::I64(42)]
    );
    assert_eq!(
        glue.storage.rows[&Key::I64(7)],
        [Value::Bool(true), Value::I64(7)]
    );
    assert_eq!(
        glue.execute("UPDATE Logs SET archived = FALSE WHERE archived = TRUE"),
        Ok(vec![Payload::Update(2)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan]);
    assert!(
        glue.storage
            .rows
            .values()
            .all(|row| row[0] == Value::Bool(false))
    );
    assert_eq!(
        glue.execute("UPDATE Logs SET id = 1 WHERE id = 42"),
        Err(UpdateError::UpdateOnPrimaryKeyNotSupported("id".into()).into())
    );
    assert!(glue.storage.reads.take().is_empty());
}

#[test]
fn delete_checks_the_residual_before_removing_the_key() {
    let mut glue = logs();
    for (sql, key, count) in [
        ("DELETE FROM Logs WHERE archived = FALSE AND id = 7", 7, 0),
        ("DELETE FROM Logs WHERE id = 99", 99, 0),
        (
            "DELETE FROM Logs WHERE id = (42) AND archived = FALSE",
            42,
            1,
        ),
    ] {
        assert_eq!(glue.execute(sql), Ok(vec![Payload::Delete(count)]));
        assert_eq!(glue.storage.reads.take(), [Read::Fetch(Key::I64(key))]);
    }
    assert_eq!(glue.storage.rows.len(), 1);
    assert_eq!(
        glue.storage.rows[&Key::I64(7)],
        [Value::Bool(true), Value::I64(7)]
    );
    assert_eq!(
        glue.execute("DELETE FROM Logs WHERE archived = TRUE"),
        Ok(vec![Payload::Delete(1)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan]);
    assert!(glue.storage.rows.is_empty());
}

#[test]
fn unsafe_filters_keep_scan_semantics() {
    let mut glue = logs();
    assert_eq!(
        glue.execute("DELETE FROM Logs WHERE id = 99 AND (1 / 0 = 0)"),
        Err(EvaluateError::DivisorShouldNotBeZero.into())
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan]);
    assert_eq!(
        glue.execute("UPDATE Logs SET archived = TRUE WHERE id = 'seven'"),
        Ok(vec![Payload::Update(0)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan]);
    assert_eq!(
        glue.execute("DELETE FROM Logs WHERE id = NULL"),
        Ok(vec![Payload::Delete(0)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan]);
    assert_eq!(
        glue.execute("DELETE FROM Logs WHERE id = 99 OR archived = TRUE"),
        Ok(vec![Payload::Delete(1)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan]);
    assert_eq!(glue.storage.rows.len(), 1);
    assert_eq!(
        glue.storage.rows[&Key::I64(42)],
        [Value::Bool(false), Value::I64(42)]
    );
}

#[test]
fn quoted_text_key_and_unique_assignment_keep_their_storage_operations() {
    let mut glue = Glue::new(RecordingStore {
        schema: Schema::from_ddl(
            r#"CREATE TABLE Log ("key name" TEXT PRIMARY KEY, label TEXT UNIQUE)"#,
        )
        .unwrap(),
        rows: [(
            Key::Str("cat".into()),
            vec![Value::Str("cat".into()), Value::Str("old".into())],
        )]
        .into_iter()
        .collect(),
        reads: RefCell::default(),
        encode_primary_keys: false,
    });
    let key = Key::Str("cat".into());
    assert_eq!(
        glue.execute(r#"DELETE FROM Log WHERE "key name" = 'missing'"#),
        Ok(vec![Payload::Delete(0)])
    );
    assert_eq!(
        glue.storage.reads.take(),
        [Read::Fetch(Key::Str("missing".into()))]
    );
    assert_eq!(
        glue.execute(r#"UPDATE Log SET label = 'new' WHERE "key name" = 'cat'"#),
        Ok(vec![Payload::Update(1)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan, Read::Scan]);
    assert_eq!(
        glue.storage.rows[&key],
        [Value::Str("cat".into()), Value::Str("new".into())]
    );
}

#[test]
fn bound_float_equality_can_match_more_than_one_physical_key() {
    let ids = [0.0, f64::EPSILON / 2.0];
    let mut glue = Glue::new(RecordingStore {
        schema: Schema::from_ddl("CREATE TABLE Samples (id FLOAT PRIMARY KEY)").unwrap(),
        rows: ids
            .into_iter()
            .map(|id| {
                let value = Value::F64(id);
                (Key::try_from(&value).unwrap(), vec![value])
            })
            .collect(),
        reads: RefCell::default(),
        encode_primary_keys: false,
    });
    assert_eq!(
        glue.execute_with_params("DELETE FROM Samples WHERE id = $1", [0.0_f64]),
        Ok(vec![Payload::Delete(2)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan]);
    assert!(glue.storage.rows.is_empty());
}

#[test]
fn interval_primary_key_keeps_original_comparison_semantics() {
    let interval = Interval::Month(12);
    let key = Key::Interval(interval);
    let mut glue = Glue::new(RecordingStore {
        schema: Schema::from_ddl("CREATE TABLE Timing (id INTERVAL PRIMARY KEY, archived BOOLEAN)")
            .unwrap(),
        rows: [(
            key.clone(),
            vec![Value::Interval(interval), Value::Bool(false)],
        )]
        .into_iter()
        .collect(),
        reads: RefCell::default(),
        encode_primary_keys: false,
    });
    // The string contains interval syntax but is still SQL text, not an interval.
    assert_eq!(
        glue.execute("UPDATE Timing SET archived = TRUE WHERE id = '''1'' YEAR'"),
        Ok(vec![Payload::Update(0)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan]);
    assert_eq!(
        glue.execute("DELETE FROM Timing WHERE id = '''1'' YEAR'"),
        Ok(vec![Payload::Delete(0)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan]);
    assert_eq!(glue.storage.rows[&key][1], Value::Bool(false));
    assert_eq!(
        glue.execute("UPDATE Timing SET archived = TRUE WHERE id = INTERVAL '1' YEAR"),
        Ok(vec![Payload::Update(1)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan]);
    assert_eq!(glue.storage.rows[&key][1], Value::Bool(true));
    assert_eq!(
        glue.execute_with_params("DELETE FROM Timing WHERE id = $1", [interval]),
        Ok(vec![Payload::Delete(1)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan]);
    assert!(glue.storage.rows.is_empty());
}

#[test]
fn arithmetic_filters_keep_scan_semantics() {
    let mut glue = logs();
    assert_eq!(
        glue.execute("UPDATE Logs SET archived = TRUE WHERE id = 6 * 7 AND archived = FALSE"),
        Ok(vec![Payload::Update(1)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan]);
    assert_eq!(
        glue.storage.rows[&Key::I64(42)],
        [Value::Bool(true), Value::I64(42)]
    );
    assert_eq!(
        glue.execute("DELETE FROM Logs WHERE id = 42 AND id = 40 + 2"),
        Ok(vec![Payload::Delete(1)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan]);
    assert_eq!(
        glue.execute("UPDATE Logs SET archived = FALSE WHERE id = 7 AND id = 7.0"),
        Ok(vec![Payload::Update(0)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan]);
    assert_eq!(glue.storage.rows.len(), 1);
    assert_eq!(
        glue.storage.rows[&Key::I64(7)],
        [Value::Bool(true), Value::I64(7)]
    );
    assert_eq!(
        glue.execute("DELETE FROM Logs WHERE id = 1 * 7.0"),
        Ok(vec![Payload::Delete(1)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan]);
    assert!(glue.storage.rows.is_empty());
}

#[test]
fn followup_only_the_first_primary_column_is_a_storage_key() {
    let mut glue = Glue::new(RecordingStore {
        schema: Schema::from_ddl(
            "CREATE TABLE Entries (id INTEGER PRIMARY KEY, alias_id INTEGER PRIMARY KEY, archived BOOLEAN)",
        )
        .unwrap(),
        rows: BTreeMap::new(),
        reads: RefCell::default(),
        encode_primary_keys: false,
    });
    assert_eq!(
        glue.execute("INSERT INTO Entries VALUES (1, 100, FALSE), (2, 200, FALSE)"),
        Ok(vec![Payload::Insert(2)])
    );
    assert_eq!(
        glue.storage.reads.take(),
        [Read::Fetch(Key::I64(1)), Read::Fetch(Key::I64(2))]
    );
    assert_eq!(
        glue.execute("UPDATE Entries SET archived = TRUE WHERE alias_id = 200"),
        Ok(vec![Payload::Update(1)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan]);
    assert_eq!(glue.storage.rows[&Key::I64(2)][2], Value::Bool(true));
    assert_eq!(
        glue.execute("UPDATE Entries SET archived = TRUE WHERE id = 1"),
        Ok(vec![Payload::Update(1)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Fetch(Key::I64(1))]);
    assert_eq!(
        glue.execute("DELETE FROM Entries WHERE alias_id = 100"),
        Ok(vec![Payload::Delete(1)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan]);
    assert_eq!(
        glue.execute("DELETE FROM Entries WHERE id = 2 AND archived = TRUE"),
        Ok(vec![Payload::Delete(1)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Fetch(Key::I64(2))]);
    assert!(glue.storage.rows.is_empty());
}

#[test]
fn followup_unique_updates_use_the_same_row_key_as_validation() {
    let mut glue = Glue::new(RecordingStore {
        schema: Schema::from_ddl(
            "CREATE TABLE Entries (id INTEGER PRIMARY KEY, label TEXT UNIQUE, archived BOOLEAN)",
        )
        .unwrap(),
        rows: BTreeMap::new(),
        reads: RefCell::default(),
        encode_primary_keys: true,
    });
    assert_eq!(
        glue.execute("INSERT INTO Entries VALUES (42, 'same', FALSE), (7, 'other', FALSE)"),
        Ok(vec![Payload::Insert(2)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan]);
    assert_eq!(
        glue.execute("UPDATE Entries SET label = 'same' WHERE id = 42"),
        Ok(vec![Payload::Update(1)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan, Read::Scan]);
    assert_eq!(
        glue.execute("UPDATE Entries SET label = 'other' WHERE id = 42"),
        Err(
            UniqueError::DuplicateEntryOnUniqueField(Value::Str("other".into()), "label".into())
                .into()
        )
    );
    assert_eq!(glue.storage.reads.take(), [Read::Scan, Read::Scan]);

    let encoded = Key::Bytea(Key::I64(42).to_cmp_be_bytes().unwrap());
    assert_eq!(glue.storage.rows[&encoded][1], Value::Str("same".into()));
    assert_eq!(
        glue.execute("UPDATE Entries SET archived = TRUE WHERE id = 42"),
        Ok(vec![Payload::Update(1)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Fetch(Key::I64(42))]);
    assert_eq!(glue.storage.rows[&encoded][2], Value::Bool(true));
    assert_eq!(glue.storage.rows.len(), 2);

    assert_eq!(
        glue.execute("DELETE FROM Entries WHERE id = 42 AND archived = TRUE"),
        Ok(vec![Payload::Delete(1)])
    );
    assert_eq!(glue.storage.reads.take(), [Read::Fetch(Key::I64(42))]);
    assert!(!glue.storage.rows.contains_key(&encoded));
    assert_eq!(glue.storage.rows.len(), 1);
}
