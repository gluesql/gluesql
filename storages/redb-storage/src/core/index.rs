mod sync;

use {
    super::{RedbRowIter, Result, StorageCore, TransactionState},
    bincode::deserialize,
    gluesql_core::{
        ast::{IndexOperator, OrderByExpr},
        chrono::Utc,
        data::{Key, Schema, SchemaIndex, SchemaIndexOrd, Value},
        executor::{RowContext, evaluate_stateless},
        plan::ExprPlan,
        store::IndexError,
    },
    redb::{
        AccessGuard, MultimapTableDefinition, OwnedAccessGuard, ReadableDatabase,
        ReadableMultimapTable, ReadableTable,
    },
    std::{
        iter,
        ops::Bound::{self, Excluded, Included, Unbounded},
    },
};

pub(super) type IndexTableDefinition<'a> =
    MultimapTableDefinition<'a, &'static [u8], &'static [u8]>;

pub(super) const INDEX_TABLE_PREFIX: &str = "__GLUESQL_INDEX__";

pub(super) fn index_table_name(table_name: &str, index_name: &str) -> String {
    format!("{INDEX_TABLE_PREFIX}/{table_name}/{index_name}")
}

impl StorageCore {
    pub(crate) fn create_index(
        &mut self,
        table_name: &str,
        index_name: &str,
        column: &OrderByExpr,
    ) -> Result<()> {
        let data_def = Self::data_table_def(table_name)?;
        let txn = self.txn()?;
        let mut schema = Self::fetch_schema_in_txn(txn, table_name)?
            .ok_or_else(|| IndexError::TableNotFound(table_name.to_owned()))?;
        if schema.indexes.iter().any(|index| index.name == index_name) {
            return Err(IndexError::IndexNameAlreadyExists(index_name.to_owned()).into());
        }

        let columns = index_columns(&schema);
        let expr = ExprPlan::from(column.expr.clone());
        let data = txn.open_table(data_def)?;
        let entries = data
            .iter()?
            .map(|entry| {
                let (key, payload) = entry?;
                let (_, row): (Key, Vec<Value>) = deserialize(&payload.value())?;
                let value = evaluate_index_key(&expr, &columns, &row)?;
                Ok((value, key.value().to_vec()))
            })
            .collect::<Result<Vec<_>>>()?;
        let name = index_table_name(table_name, index_name);
        let mut index = txn.open_multimap_table(IndexTableDefinition::new(&name))?;
        for (value, key) in entries {
            index.insert(value.as_slice(), key.as_slice())?;
        }
        drop(index);
        drop(data);

        schema.indexes.push(SchemaIndex {
            name: index_name.to_owned(),
            expr: column.expr.clone(),
            order: SchemaIndexOrd::Both,
            created: Utc::now().naive_utc(),
        });
        self.insert_schema(&schema)
    }

    pub(crate) fn drop_index(&mut self, table_name: &str, index_name: &str) -> Result<()> {
        Self::data_table_def(table_name)?;
        let txn = self.txn()?;
        let mut schema = Self::fetch_schema_in_txn(txn, table_name)?
            .ok_or_else(|| IndexError::TableNotFound(table_name.to_owned()))?;
        let position = schema
            .indexes
            .iter()
            .position(|index| index.name == index_name)
            .ok_or_else(|| IndexError::IndexNameDoesNotExist(index_name.to_owned()))?;

        let name = index_table_name(table_name, index_name);
        txn.delete_multimap_table(IndexTableDefinition::new(&name))?;
        schema.indexes.remove(position);
        self.insert_schema(&schema)
    }

    pub(crate) fn scan_indexed_data<'a>(
        &'a self,
        table_name: &str,
        index_name: &str,
        asc: Option<bool>,
        cmp_value: Option<(&IndexOperator, Value)>,
    ) -> Result<RedbRowIter<'a>> {
        let data_def = Self::data_table_def(table_name)?;
        let name = index_table_name(table_name, index_name);

        let key;
        let scan = match cmp_value {
            Some((op, value)) => {
                key = value.to_cmp_be_bytes()?;
                IndexScan::new(op, &key)
            }
            None => IndexScan::Range((Unbounded, Unbounded)),
        };

        if let TransactionState::Active {
            autocommit: false,
            txn,
        } = &self.state
        {
            let index = txn.open_multimap_table(IndexTableDefinition::new(&name))?;
            let data = txn.open_table(data_def)?;

            // Both iterators borrow the write table and must finish before it closes.
            let fetch = |key: redb::Result<AccessGuard<&[u8]>>| indexed_row(&data, key?.value());
            let rows = match scan {
                IndexScan::Equal(key) => index.get(key)?.map(fetch).collect::<Result<Vec<_>>>()?,
                IndexScan::Range(bounds) => index_keys(index.range(bounds)?, asc)
                    .map(fetch)
                    .collect::<Result<Vec<_>>>()?,
            };

            return Ok(Box::new(rows.into_iter().map(Ok)));
        }

        let txn = self.db.begin_read()?;
        let index = txn.open_multimap_table(IndexTableDefinition::new(&name))?;
        let data = txn.open_table(data_def)?;

        let fetch =
            move |key: redb::Result<OwnedAccessGuard<&[u8]>>| indexed_row(&data, key?.value());
        match scan {
            IndexScan::Equal(key) => Ok(Box::new(index.get_owned(key)?.map(fetch))),
            IndexScan::Range(bounds) => {
                let keys = index_keys(index.range_owned(bounds)?, asc);
                Ok(Box::new(keys.map(fetch)))
            }
        }
    }
}

fn index_columns(schema: &Schema) -> Vec<String> {
    schema
        .column_defs
        .iter()
        .flatten()
        .map(|column| column.name.clone())
        .collect()
}

fn evaluate_index_key(expr: &ExprPlan, columns: &[String], row: &[Value]) -> Result<Vec<u8>> {
    let context = Some(RowContext::RefVecData {
        columns,
        values: row,
    });
    let value: Value = evaluate_stateless(context, expr)?.try_into()?;
    Ok(value.to_cmp_be_bytes()?)
}

enum IndexScan<'a> {
    Equal(&'a [u8]),
    Range((Bound<&'a [u8]>, Bound<&'a [u8]>)),
}

impl<'a> IndexScan<'a> {
    fn new(op: &IndexOperator, key: &'a [u8]) -> Self {
        match op {
            IndexOperator::Eq => Self::Equal(key),
            IndexOperator::Gt => Self::Range((Excluded(key), Unbounded)),
            IndexOperator::GtEq => Self::Range((Included(key), Unbounded)),
            IndexOperator::Lt => Self::Range((Unbounded, Excluded(key))),
            IndexOperator::LtEq => Self::Range((Unbounded, Included(key))),
        }
    }
}

// Reverse the index range for DESC, keeping row keys in order within each value.
fn index_keys<IndexKey, RowKeys, RowKey>(
    mut range: impl DoubleEndedIterator<Item = redb::Result<(IndexKey, RowKeys)>>,
    asc: Option<bool>,
) -> impl Iterator<Item = redb::Result<RowKey>>
where
    RowKeys: Iterator<Item = redb::Result<RowKey>>,
{
    let mut keys: Option<RowKeys> = None;

    iter::from_fn(move || {
        loop {
            if let Some(key) = keys.as_mut().and_then(Iterator::next) {
                return Some(key);
            }

            let entry = if asc == Some(false) {
                range.next_back()
            } else {
                range.next()
            }?;

            match entry {
                Ok((_, row_keys)) => keys = Some(row_keys),
                Err(error) => return Some(Err(error)),
            }
        }
    })
}

fn indexed_row(
    data: &impl ReadableTable<&'static [u8], Vec<u8>>,
    key: &[u8],
) -> Result<(Key, Vec<Value>)> {
    let payload = data
        .get(key)?
        .ok_or(IndexError::ConflictOnEmptyIndexValueScan)?;

    Ok(deserialize(&payload.value())?)
}
