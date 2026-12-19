use {
    gluesql_core::prelude::Glue,
    gluesql_varaq_storage::{Database, FileOptions, Options, VaraqStorage},
    test_suite::*,
};

struct VaraqFileTester {
    glue: Glue<VaraqStorage<'static>>,
}

impl Tester<VaraqStorage<'static>> for VaraqFileTester {
    fn new(namespace: &str) -> Self {
        let dir = format!("tmp/suite/{namespace}");
        let _ = std::fs::remove_dir_all(&dir);

        // Every commit is forced to the log, and the checkpointer runs on its own thread.
        let options = Options {
            workers: 1,
            pool_pages: 64,
            ..Options::default()
        };
        let files = FileOptions {
            log_ring_bytes: 1 << 20,
            ..FileOptions::default()
        };
        let database =
            Database::open(&dir, options, files).expect("[VaraqFileTester] failed to open store");
        // A connection borrows its database, and the suite keeps a connection for a whole test,
        // so each test's small database is leaked to outlive it.
        let database = Box::leak(Box::new(database));
        let glue = Glue::new(
            database
                .connect()
                .expect("[VaraqFileTester] no free connection"),
        );

        Self { glue }
    }

    fn get_glue(&mut self) -> &mut Glue<VaraqStorage<'static>> {
        &mut self.glue
    }
}

generate_store_tests!(test, VaraqFileTester);
generate_transaction_tests!(test, VaraqFileTester);
generate_index_tests!(test, VaraqFileTester);
generate_alter_table_tests!(test, VaraqFileTester);
generate_alter_table_index_tests!(test, VaraqFileTester);
generate_transaction_alter_table_tests!(test, VaraqFileTester);
generate_transaction_index_tests!(test, VaraqFileTester);
generate_metadata_index_tests!(test, VaraqFileTester);
