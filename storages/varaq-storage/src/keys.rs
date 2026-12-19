//! How SQL objects are laid out in Varaq's one ordered keyspace.
//!
//! Every key starts with a tag byte, so each kind of entry is a contiguous range:
//!
//! | Key | Value |
//! |---|---|
//! | `META` · name | the format version and the next table id |
//! | `SCHEMA` · table name | the table's id and its `GlueSQL` schema |
//! | `ROW` · table id · row key | the row's `GlueSQL` key and values |
//! | `INDEX` · table id · index name · indexed value · row key | the row key |
//!
//! A table is named in its rows and index entries by a 4-byte id, not by its name, so renaming a
//! table rewrites one entry. Ids are never reused, so rows left by a dropped table can never be
//! read as another table's.
//!
//! Row keys and indexed values are encoded by [`key_bytes`], whose byte order is SQL order. A row
//! key is the last part of a row's key, so it needs no delimiter. An indexed value is followed by the row key, so
//! it is escaped to be self-delimiting while keeping its order: a zero byte is written as
//! `00 FF` and the value ends with `00 00`.

use {
    crate::core::Result,
    gluesql_core::data::{Key, Value},
    rust_decimal::Decimal,
};

/// The most digits a `Decimal` has after the point.
const DECIMAL_MAX_SCALE: u32 = 28;

const META: u8 = 0x00;
const SCHEMA: u8 = 0x01;
const ROW: u8 = 0x02;
const INDEX: u8 = 0x03;

pub(crate) const FORMAT_VERSION: &[u8] = b"format-version";
pub(crate) const NEXT_TABLE_ID: &[u8] = b"next-table-id";
const FENCE: &[u8] = b"fence";

pub(crate) fn meta(name: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + name.len());
    key.push(META);
    key.extend_from_slice(name);
    key
}

/// A worker's fence. Under snapshot isolation, a transaction writes its worker's fence before
/// its first write, and a schema change writes every worker's. Two writers on different workers
/// never write the same fence; a schema change and any writer always do.
pub(crate) fn fence(worker: usize) -> Vec<u8> {
    let mut key = meta(FENCE);
    key.extend_from_slice(&(worker as u64).to_be_bytes());
    key
}

pub(crate) fn schema(table_name: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + table_name.len());
    key.push(SCHEMA);
    key.extend_from_slice(table_name.as_bytes());
    key
}

pub(crate) fn schemas() -> Vec<u8> {
    vec![SCHEMA]
}

pub(crate) fn rows(table: u32) -> Vec<u8> {
    let mut key = Vec::with_capacity(5);
    key.push(ROW);
    key.extend_from_slice(&table.to_be_bytes());
    key
}

pub(crate) fn row(table: u32, row_key: &[u8]) -> Vec<u8> {
    let mut key = rows(table);
    key.extend_from_slice(row_key);
    key
}

/// Every index entry of a table, whatever the index.
pub(crate) fn table_indexes(table: u32) -> Vec<u8> {
    let mut key = Vec::with_capacity(5);
    key.push(INDEX);
    key.extend_from_slice(&table.to_be_bytes());
    key
}

/// The entries of one index.
pub(crate) fn index(table: u32, index_name: &str) -> Vec<u8> {
    let mut key = table_indexes(table);
    // The name is escaped and terminated, so that one index's name being a prefix of another's
    // cannot make their entries interleave.
    push_escaped(&mut key, index_name.as_bytes());
    key
}

/// Appends `value`, escaped and terminated so that what follows it cannot change its order.
fn push_escaped(key: &mut Vec<u8>, value: &[u8]) {
    for &byte in value {
        key.push(byte);
        if byte == 0 {
            key.push(0xFF);
        }
    }
    key.extend_from_slice(&[0, 0]);
}

/// The index entries holding exactly `value` all start with this.
pub(crate) fn index_value(index: &[u8], value: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(index.len() + value.len() + 2);
    key.extend_from_slice(index);
    push_escaped(&mut key, value);
    key
}

/// The first key after every entry that starts with `index_value(index, value)`.
pub(crate) fn after_index_value(index: &[u8], value: &[u8]) -> Vec<u8> {
    let mut key = index_value(index, value);
    // The value ended with `00 00`; `00 01` sorts after it and before any longer value.
    if let Some(last) = key.last_mut() {
        *last = 1;
    }
    key
}

pub(crate) fn index_entry(index: &[u8], value: &[u8], row_key: &[u8]) -> Vec<u8> {
    let mut key = index_value(index, value);
    key.extend_from_slice(row_key);
    key
}

/// A row key's bytes, or an indexed value's, ordered as SQL orders them.
///
/// They are `GlueSQL`'s `Key::to_cmp_be_bytes`, except for a `DECIMAL`. There, `GlueSQL` writes the
/// fraction's digits without their scale, so `1.01` and `1.1` encode alike, `0.25` sorts after
/// `0.5`, and `-0.5` before `-1.5` (`GlueSQL` 0.21.0). [`decimal_bytes`] encodes the value instead.
pub(crate) fn key_bytes(key: &Key) -> Result<Vec<u8>> {
    match key {
        Key::Decimal(value) => Ok(decimal_bytes(*value)),
        key => Ok(key.to_cmp_be_bytes()?),
    }
}

/// [`key_bytes`] of the key `value` converts to.
pub(crate) fn value_bytes(value: &Value) -> Result<Vec<u8>> {
    key_bytes(&Key::try_from(value)?)
}

/// `00` (`GlueSQL`'s tag for a value, which sorts before `NULL`'s `01`), the sign, then the
/// magnitude's integer part and its fraction in units of 10^-28, the finest scale a `Decimal`
/// has, so that equal values encode alike whatever their scale. A negative value inverts its
/// magnitude, so that a larger magnitude sorts first. Zero counts as positive, whatever its sign.
fn decimal_bytes(value: Decimal) -> Vec<u8> {
    let negative = value.is_sign_negative() && !value.is_zero();
    let magnitude = value.abs();
    let integer = magnitude.trunc();
    let integer = integer.mantissa() / 10_i128.pow(integer.scale());
    let fraction = magnitude.fract();
    let fraction = fraction.mantissa() * 10_i128.pow(DECIMAL_MAX_SCALE - fraction.scale());
    let [integer, fraction] = [integer, fraction].map(|part| {
        let part = part.unsigned_abs();
        if negative { !part } else { part }.to_be_bytes()
    });
    [0, u8::from(!negative)]
        .into_iter()
        .chain(integer)
        .chain(fraction)
        .collect()
}

/// The first key after every key that starts with `prefix`, or `None` if there is none.
pub(crate) fn after_prefix(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < 0xFF {
            end.push(last + 1);
            return Some(end);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(value: &[u8], row: &[u8]) -> Vec<u8> {
        index_entry(&index(7, "by_name"), value, row)
    }

    #[test]
    fn escaped_values_keep_their_order_whatever_follows() {
        let values: [&[u8]; 7] = [
            b"",
            b"\x00",
            b"\x00\x00",
            b"\x00\x01",
            b"a",
            b"a\x00",
            b"ab",
        ];
        for (i, a) in values.iter().enumerate() {
            for b in &values[i + 1..] {
                assert!(a < b);
                assert!(entry(a, b"\xFF\xFF") < entry(b, b""), "{a:?} then {b:?}");
            }
        }
    }

    #[test]
    fn after_index_value_bounds_exactly_the_entries_of_that_value() {
        let idx = index(7, "by_name");
        let end = after_index_value(&idx, b"a");
        assert!(entry(b"a", b"\xFF\xFF\xFF") < end);
        assert!(entry(b"a\x00", b"") > end);
        assert!(entry(b"ab", b"") > end);
        assert!(index_value(&idx, b"a") < end);
    }

    #[test]
    fn index_names_do_not_interleave() {
        let short = index(1, "a");
        let long = index(1, "ab");
        assert!(!long.starts_with(&short));
    }

    #[test]
    fn long_index_names_stay_distinct() {
        let name = |last: char| format!("{}{last}", "n".repeat(usize::from(u16::MAX)));
        let (x, y) = (index(1, &name('x')), index(1, &name('y')));
        assert_ne!(x, y);
        assert!(!x.starts_with(&y) && !y.starts_with(&x));
    }

    #[test]
    fn after_prefix_skips_trailing_ff() {
        assert_eq!(after_prefix(&[1, 2]), Some(vec![1, 3]));
        assert_eq!(after_prefix(&[1, 0xFF]), Some(vec![2]));
        assert_eq!(after_prefix(&[0xFF]), None);
    }

    fn decimal(text: &str) -> Vec<u8> {
        key_bytes(&Key::Decimal(text.parse().unwrap())).unwrap()
    }

    #[test]
    fn decimals_sort_by_value() {
        let ascending = [
            "-79228162514264337593543950335",
            "-3000",
            "-1.5",
            "-1",
            "-0.5",
            "-0.25",
            "0",
            "0.0000000000000000000000000001",
            "0.25",
            "0.5",
            "1",
            "1.01",
            "1.1",
            "3000",
            "79228162514264337593543950335",
        ];
        for pair in ascending.windows(2) {
            assert!(
                decimal(pair[0]) < decimal(pair[1]),
                "{} then {}",
                pair[0],
                pair[1]
            );
        }
        assert!(decimal(ascending[ascending.len() - 1]) < key_bytes(&Key::None).unwrap());
    }

    #[test]
    fn equal_decimals_encode_alike() {
        for (a, b) in [
            ("0.5", "0.50"),
            ("1.1", "1.10"),
            ("-0", "0"),
            ("-0.00", "0"),
            ("2", "2.000"),
        ] {
            assert_eq!(decimal(a), decimal(b), "{a} and {b}");
        }
    }

    #[test]
    fn other_keys_keep_gluesql_bytes() {
        for key in [
            Key::I32(-5),
            Key::Str("a".to_owned()),
            Key::Bool(true),
            Key::None,
        ] {
            assert_eq!(key_bytes(&key).unwrap(), key.to_cmp_be_bytes().unwrap());
        }
    }
}
