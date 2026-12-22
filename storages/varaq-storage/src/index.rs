//! Secondary indexes: one Varaq entry per (indexed value, row), kept in step with every write.

use {
    crate::{
        VaraqStorage,
        core::{Range, Reader, Result, Row, TableEntry, decode_row, encode_row},
        error::StorageError,
        keys,
    },
    gluesql_core::{
        ast::{IndexOperator, OrderByExpr},
        chrono::Utc,
        data::{Key, Schema, SchemaIndex, SchemaIndexOrd, Value},
        executor::{RowContext, evaluate_stateless},
        plan::ExprPlan,
        store::IndexError,
    },
    std::collections::{HashMap, VecDeque},
};

/// The indexes of one table, ready to compute a row's index keys.
struct Indexes {
    columns: Vec<String>,
    indexes: Vec<(Vec<u8>, ExprPlan)>,
}

impl Indexes {
    fn of(entry: &TableEntry) -> Self {
        Self {
            columns: column_names(&entry.schema),
            indexes: entry
                .schema
                .indexes
                .iter()
                .map(|index| {
                    (
                        keys::index(entry.id, &index.name),
                        index.expr.clone().into(),
                    )
                })
                .collect(),
        }
    }

    fn is_empty(&self) -> bool {
        self.indexes.is_empty()
    }

    /// The index entry keys `row`, filed under `row_key`, has in every index.
    fn entries(&self, row_key: &[u8], row: &[Value]) -> Result<Vec<Vec<u8>>> {
        self.indexes
            .iter()
            .map(|(prefix, expr)| {
                let value = evaluate_index_value(expr, &self.columns, row)?;
                Ok(keys::index_entry(prefix, &value, row_key))
            })
            .collect()
    }
}

fn column_names(schema: &Schema) -> Vec<String> {
    schema
        .column_defs
        .iter()
        .flatten()
        .map(|column| column.name.clone())
        .collect()
}

fn evaluate_index_value(expr: &ExprPlan, columns: &[String], row: &[Value]) -> Result<Vec<u8>> {
    let context = Some(RowContext::RefVecData {
        columns,
        values: row,
    });
    let value: Value = evaluate_stateless(context, expr)?.try_into()?;
    keys::value_bytes(&value)
}

// Writing rows, with their index entries.
impl VaraqStorage<'_> {
    pub(crate) fn write_rows(&mut self, entry: &TableEntry, rows: Vec<Row>) -> Result<()> {
        let indexes = Indexes::of(entry);
        if indexes.is_empty() {
            let tx = self.writer()?;
            for (key, row) in rows {
                let row_key = keys::key_bytes(&key)?;
                tx.insert(&keys::row(entry.id, &row_key), &encode_row(&key, &row)?)?;
            }
            return Ok(());
        }
        // A key named twice in one call replaces the row its first mention wrote.
        let mut written: HashMap<Vec<u8>, Vec<Vec<u8>>> = HashMap::new();
        let mut writes = Vec::with_capacity(rows.len());
        for (key, row) in rows {
            let row_key = keys::key_bytes(&key)?;
            let old = match written.remove(&row_key) {
                Some(old) => old,
                None => match self.fetch_row(entry.id, &key)? {
                    Some((_, old)) => indexes.entries(&row_key, &old)?,
                    None => Vec::new(),
                },
            };
            let new = indexes.entries(&row_key, &row)?;
            written.insert(row_key.clone(), new.clone());
            let payload = encode_row(&key, &row)?;
            writes.push((row_key, payload, old, new));
        }
        let tx = self.writer()?;
        // An index entry's value is the bare row key, which its key also ends with.
        for (row_key, payload, old, new) in writes {
            for index_key in old {
                tx.remove(&index_key)?;
            }
            for index_key in &new {
                tx.insert(index_key, &row_key)?;
            }
            tx.insert(&keys::row(entry.id, &row_key), &payload)?;
        }
        Ok(())
    }

    pub(crate) fn remove_rows(&mut self, entry: &TableEntry, keys: Vec<Key>) -> Result<()> {
        let indexes = Indexes::of(entry);
        let mut removals = Vec::with_capacity(keys.len());
        for key in keys {
            let row_key = keys::key_bytes(&key)?;
            let index_keys = if indexes.is_empty() {
                Vec::new()
            } else {
                match self.fetch_row(entry.id, &key)? {
                    Some((_, row)) => indexes.entries(&row_key, &row)?,
                    None => continue,
                }
            };
            removals.push((keys::row(entry.id, &row_key), index_keys));
        }
        let tx = self.writer()?;
        for (row_key, index_keys) in removals {
            for index_key in index_keys {
                tx.remove(&index_key)?;
            }
            tx.remove(&row_key)?;
        }
        Ok(())
    }
}

// Creating, dropping and scanning indexes.
impl<'db> VaraqStorage<'db> {
    pub(crate) fn create_index_on(
        &mut self,
        table_name: &str,
        index_name: &str,
        column: &OrderByExpr,
    ) -> Result<()> {
        let entry = self
            .table(table_name)?
            .ok_or_else(|| IndexError::TableNotFound(table_name.to_owned()))?;
        if entry
            .schema
            .indexes
            .iter()
            .any(|index| index.name == index_name)
        {
            return Err(IndexError::IndexNameAlreadyExists(index_name.to_owned()).into());
        }
        let columns = column_names(&entry.schema);
        let expr = ExprPlan::from(column.expr.clone());
        let prefix = keys::index(entry.id, index_name);
        let rows = self.rows_of(entry.id)?;
        let mut index_entries = Vec::with_capacity(rows.len());
        for (stored_key, (_, row)) in rows {
            let row_key = stored_key[keys::rows(entry.id).len()..].to_vec();
            let value = evaluate_index_value(&expr, &columns, &row)?;
            index_entries.push((keys::index_entry(&prefix, &value, &row_key), row_key));
        }
        let tx = self.writer()?;
        for (index_key, row_key) in index_entries {
            tx.insert(&index_key, &row_key)?;
        }
        let mut schema = entry.schema.clone();
        schema.indexes.push(SchemaIndex {
            name: index_name.to_owned(),
            expr: column.expr.clone(),
            order: SchemaIndexOrd::Both,
            created: Utc::now().naive_utc(),
        });
        self.put_table(entry.id, &schema)
    }

    pub(crate) fn drop_index_on(&mut self, table_name: &str, index_name: &str) -> Result<()> {
        let entry = self
            .table(table_name)?
            .ok_or_else(|| IndexError::TableNotFound(table_name.to_owned()))?;
        let position = entry
            .schema
            .indexes
            .iter()
            .position(|index| index.name == index_name)
            .ok_or_else(|| IndexError::IndexNameDoesNotExist(index_name.to_owned()))?;
        self.remove_under(&keys::index(entry.id, index_name))?;
        let mut schema = entry.schema.clone();
        schema.indexes.remove(position);
        self.put_table(entry.id, &schema)
    }

    pub(crate) fn scan_index<'a>(
        &'a self,
        table_name: &str,
        index_name: &str,
        asc: Option<bool>,
        cmp_value: Option<(&IndexOperator, Value)>,
    ) -> Result<IndexedRows<'a, 'db>> {
        let entry = self
            .table(table_name)?
            .ok_or_else(|| IndexError::TableNotFound(table_name.to_owned()))?;
        if !entry
            .schema
            .indexes
            .iter()
            .any(|index| index.name == index_name)
        {
            return Err(IndexError::IndexNameDoesNotExist(index_name.to_owned()).into());
        }
        let prefix = keys::index(entry.id, index_name);
        let (from, end) = bounds(&prefix, cmp_value)?;
        IndexedRows::new(
            self.reader()?,
            entry.id,
            prefix.len(),
            from,
            end,
            asc == Some(false),
        )
    }
}

fn bounds(
    prefix: &[u8],
    cmp_value: Option<(&IndexOperator, Value)>,
) -> Result<(Vec<u8>, Option<Vec<u8>>)> {
    let Some((op, value)) = cmp_value else {
        return Ok((prefix.to_vec(), keys::after_prefix(prefix)));
    };
    let value = keys::value_bytes(&value)?;
    let at = || keys::index_value(prefix, &value);
    let after = || keys::after_index_value(prefix, &value);
    Ok(match op {
        IndexOperator::Eq => (at(), Some(after())),
        IndexOperator::Gt => (after(), keys::after_prefix(prefix)),
        IndexOperator::GtEq => (at(), keys::after_prefix(prefix)),
        IndexOperator::Lt => (prefix.to_vec(), Some(at())),
        IndexOperator::LtEq => (prefix.to_vec(), Some(after())),
    })
}

/// The rows an index range names, in the index's order.
pub(crate) struct IndexedRows<'a, 'db> {
    range: Range<'a, 'db>,
    /// For a descending scan, the row keys in the order to return them.
    reversed: Option<VecDeque<Vec<u8>>>,
    table: u32,
}

impl<'a, 'db> IndexedRows<'a, 'db> {
    fn new(
        reader: Reader<'a, 'db>,
        table: u32,
        prefix_len: usize,
        from: Vec<u8>,
        end: Option<Vec<u8>>,
        descending: bool,
    ) -> Result<Self> {
        let mut range = Range::new(reader, from, end);
        let reversed = if descending {
            // Varaq scans forward only. Read the range, then return its values from the largest
            // down, each value's rows still in key order.
            let mut groups: Vec<(Vec<u8>, Vec<Vec<u8>>)> = Vec::new();
            for entry in range.by_ref() {
                let (index_key, row_key) = entry?;
                let value_end = index_key.len().saturating_sub(row_key.len());
                let value = index_key.get(prefix_len..value_end).unwrap_or_default();
                match groups.last_mut() {
                    Some((last, rows)) if last.as_slice() == value => rows.push(row_key),
                    _ => groups.push((value.to_vec(), vec![row_key])),
                }
            }
            Some(
                groups
                    .into_iter()
                    .rev()
                    .flat_map(|(_, rows)| rows)
                    .collect(),
            )
        } else {
            None
        };
        Ok(Self {
            range,
            reversed,
            table,
        })
    }

    fn row(&self, row_key: &[u8]) -> Result<Row> {
        let bytes = self
            .range
            .reader
            .tx()
            .get(&keys::row(self.table, row_key))?
            .ok_or(StorageError::ConflictDanglingIndexEntry)?;
        decode_row(&bytes)
    }
}

impl Iterator for IndexedRows<'_, '_> {
    type Item = Result<Row>;

    fn next(&mut self) -> Option<Self::Item> {
        let row_key = match &mut self.reversed {
            Some(reversed) => reversed.pop_front()?,
            None => match self.range.next()? {
                Ok((_, row_key)) => row_key,
                Err(e) => return Some(Err(e)),
            },
        };
        Some(self.row(&row_key))
    }
}

#[cfg(test)]
mod tests {
    use {
        crate::{Database, Options, StorageError, keys},
        gluesql_core::{
            ast::IndexOperator,
            data::Value,
            prelude::Glue,
            store::{Index, Transaction},
        },
    };

    #[test]
    fn an_index_entry_without_its_row_is_a_conflict() {
        let database = Database::in_memory(Options {
            workers: 1,
            pool_pages: 64,
            ..Options::default()
        })
        .unwrap();
        let mut glue = Glue::new(database.connect().unwrap());
        glue.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();
        glue.execute("CREATE INDEX item_name ON item (name)")
            .unwrap();

        // An entry for 'ghost' that names row 7, which was never written.
        let storage = &mut glue.storage;
        let table = storage.table("item").unwrap().unwrap().id;
        let row_key = keys::key_bytes(&gluesql_core::data::Key::I64(7)).unwrap();
        let value = keys::value_bytes(&Value::Str("ghost".to_owned())).unwrap();
        let entry = keys::index_entry(&keys::index(table, "item_name"), &value, &row_key);
        storage.begin(false).unwrap();
        storage.writer().unwrap().insert(&entry, &row_key).unwrap();
        storage.commit().unwrap();

        let ghost = Value::Str("ghost".to_owned());
        let mut rows = storage
            .scan_indexed_data("item", "item_name", None, Some((&IndexOperator::Eq, ghost)))
            .unwrap();
        assert!(matches!(
            rows.next(),
            Some(Err(gluesql_core::error::Error::StorageMsg(message)))
                if message == StorageError::ConflictDanglingIndexEntry.to_string()
        ));
    }
}
