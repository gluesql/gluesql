#![deny(clippy::str_to_string)]

mod store;
mod store_mut;
mod transaction;

use {
    gluesql_core::{
        data::Schema,
        error::{AlterTableError, Error, Result},
        store::{AlterTable, GStore, GStoreMut, Metadata, NativeQuery, Planner, Store},
    },
    std::collections::HashMap,
};

pub trait IStorage: GStore + GStoreMut {}

impl<T: GStore + GStoreMut> IStorage for T {}

#[derive(Default)]
pub struct CompositeStorage {
    pub storages: HashMap<String, Box<dyn IStorage>>,
    pub default_engine: Option<String>,
}

impl CompositeStorage {
    pub fn new() -> Self {
        CompositeStorage::default()
    }

    pub fn set_default<T: Into<String>>(&mut self, default_engine: T) {
        self.default_engine = Some(default_engine.into());
    }

    pub fn remove_default(&mut self) {
        self.default_engine = None;
    }

    pub fn push<T: Into<String>, U: IStorage + 'static>(&mut self, engine: T, storage: U) {
        self.storages.insert(engine.into(), Box::new(storage));
    }

    pub fn remove<T: AsRef<str>>(&mut self, engine: T) -> Option<Box<dyn IStorage>> {
        let engine = engine.as_ref();

        if self.default_engine.as_deref() == Some(engine) {
            self.default_engine = None;
        }

        self.storages.remove(engine)
    }

    pub fn clear(&mut self) {
        self.storages.clear();
        self.default_engine = None;
    }

    fn fetch_engine(&self, table_name: &str) -> Result<String> {
        self.fetch_schema(table_name)?
            .and_then(|Schema { engine, .. }| engine)
            .or_else(|| self.default_engine.clone())
            .ok_or_else(|| Error::StorageMsg(format!("engine not found for table: {table_name}")))
    }

    fn fetch_storage(&self, table_name: &str) -> Result<&dyn IStorage> {
        let engine = self.fetch_engine(table_name)?;

        self.storages.get(&engine).map(Box::as_ref).ok_or_else(|| {
            Error::StorageMsg(format!(
                "[fetch_storage] storage not found for table: {table_name}"
            ))
        })
    }

    fn fetch_storage_mut(&mut self, table_name: &str) -> Result<&mut dyn IStorage> {
        let engine = self.fetch_engine(table_name)?;

        match self.storages.get_mut(&engine) {
            Some(storage) => Ok(storage.as_mut()),
            None => Err(Error::StorageMsg(format!(
                "[fetch_storage_mut] storage not found for table: {table_name}"
            ))),
        }
    }
}

impl AlterTable for CompositeStorage {
    fn drop_column(&mut self, table_name: &str, column_name: &str, if_exists: bool) -> Result<()> {
        if self.fetch_schema(table_name)?.is_none() {
            return Err(AlterTableError::TableNotFound(table_name.to_owned()).into());
        }

        self.fetch_storage_mut(table_name)?
            .drop_column(table_name, column_name, if_exists)
    }
}
impl gluesql_core::store::Index for CompositeStorage {}
impl gluesql_core::store::IndexMut for CompositeStorage {}
impl Metadata for CompositeStorage {}
impl gluesql_core::store::CustomFunction for CompositeStorage {}
impl gluesql_core::store::CustomFunctionMut for CompositeStorage {}
impl Planner for CompositeStorage {}
impl NativeQuery for CompositeStorage {}
