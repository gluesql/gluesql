//! # `GlueSQL`
//!
//! ## Multi-Model Database Engine as a Library
//! `GlueSQL` is a Rust library for SQL databases that includes a parser ([sqlparser-rs](https://github.com/sqlparser-rs/sqlparser-rs)), an execution layer, and a variety of storage options, both persistent and non-persistent, all in one package. It is a versatile tool for developers, supporting both SQL and Query Builder. `GlueSQL` can handle structured and unstructured data, making it suitable for a wide range of use cases. It is portable and can be used with various storage types, including log files and read-write capable storage. `GlueSQL` is designed to be extensible and supports custom planners, making it useful for developers who need SQL support for their databases or services.
//!
//! For more information on how to use `GlueSQL`, please refer to the [**official documentation website**](https://gluesql.org/docs). The documentation provides detailed information on how to install and use `GlueSQL`, as well as examples and tutorials on how to create custom storage systems and perform SQL operations.

pub mod core {
    pub use gluesql_core::*;
}

pub use gluesql_core::params;

// Re-export the derive macros so users can `use gluesql::{FromGlueRow, ToGlueRow}`.
pub use gluesql_macros::{FromGlueRow, ToGlueRow};

#[cfg(feature = "gluesql_memory_storage")]
pub use gluesql_memory_storage;

#[cfg(feature = "gluesql-shared-memory-storage")]
pub use gluesql_shared_memory_storage;

#[cfg(feature = "gluesql-redb-storage")]
pub use gluesql_redb_storage;

#[cfg(feature = "gluesql-sqlite-storage")]
pub use gluesql_sqlite_storage;

#[cfg(feature = "gluesql-slatedb-storage")]
pub use gluesql_slatedb_storage;

#[cfg(feature = "gluesql-varaq-storage")]
pub use gluesql_varaq_storage;

#[cfg(feature = "gluesql-json-storage")]
pub use gluesql_json_storage;

#[cfg(feature = "gluesql-csv-storage")]
pub use gluesql_csv_storage;

#[cfg(feature = "gluesql-parquet-storage")]
pub use gluesql_parquet_storage;

#[cfg(feature = "gluesql-file-storage")]
pub use gluesql_file_storage;

#[cfg(feature = "gluesql-git-storage")]
pub use gluesql_git_storage;

#[cfg(feature = "gluesql-mongo-storage")]
pub use gluesql_mongo_storage;

#[cfg(feature = "gluesql-composite-storage")]
pub use gluesql_composite_storage;

#[cfg(feature = "test-suite")]
pub use test_suite;

pub mod prelude {
    pub use gluesql_core::prelude::*;

    #[cfg(feature = "gluesql_memory_storage")]
    pub use gluesql_memory_storage::MemoryStorage;

    #[cfg(feature = "gluesql-shared-memory-storage")]
    pub use gluesql_shared_memory_storage::SharedMemoryStorage;

    #[cfg(feature = "gluesql-redb-storage")]
    pub use gluesql_redb_storage::RedbStorage;

    #[cfg(feature = "gluesql-sqlite-storage")]
    pub use gluesql_sqlite_storage::SqliteStorage;

    #[cfg(feature = "gluesql-slatedb-storage")]
    pub use gluesql_slatedb_storage::SlatedbStorage;

    #[cfg(feature = "gluesql-varaq-storage")]
    pub use gluesql_varaq_storage::VaraqStorage;

    #[cfg(feature = "gluesql-json-storage")]
    pub use gluesql_json_storage::JsonStorage;

    #[cfg(feature = "gluesql-csv-storage")]
    pub use gluesql_csv_storage::CsvStorage;

    #[cfg(feature = "gluesql-parquet-storage")]
    pub use gluesql_parquet_storage::ParquetStorage;

    #[cfg(feature = "gluesql-file-storage")]
    pub use gluesql_file_storage::FileStorage;

    #[cfg(feature = "gluesql-git-storage")]
    pub use gluesql_git_storage::GitStorage;

    #[cfg(feature = "gluesql-mongo-storage")]
    pub use gluesql_mongo_storage;

    #[cfg(feature = "gluesql-composite-storage")]
    pub use gluesql_composite_storage::CompositeStorage;
}
