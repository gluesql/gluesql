use {
    gluesql_core::prelude::Glue,
    gluesql_varaq_storage::{Database, Options, VaraqStorage},
    test_suite::*,
};

struct VaraqTester {
    glue: Glue<VaraqStorage<'static>>,
}

impl Tester<VaraqStorage<'static>> for VaraqTester {
    fn new(_namespace: &str) -> Self {
        // A connection borrows its database, and a tester holds only the connection: each test
        // leaks its small store in memory.
        let options = Options {
            workers: 1,
            pool_pages: 64,
            ..Options::default()
        };
        let database = Database::in_memory(options).expect("[VaraqTester] failed to create store");
        // A connection borrows its database, and the suite keeps a connection for a whole test,
        // so each test's small database is leaked to outlive it.
        let database = Box::leak(Box::new(database));
        let glue = Glue::new(
            database
                .connect()
                .expect("[VaraqTester] no free connection"),
        );

        Self { glue }
    }

    fn get_glue(&mut self) -> &mut Glue<VaraqStorage<'static>> {
        &mut self.glue
    }
}

generate_store_tests!(test, VaraqTester);
generate_transaction_tests!(test, VaraqTester);
generate_index_tests!(test, VaraqTester);
generate_alter_table_tests!(test, VaraqTester);
generate_alter_table_index_tests!(test, VaraqTester);
generate_transaction_alter_table_tests!(test, VaraqTester);
generate_transaction_index_tests!(test, VaraqTester);
generate_metadata_index_tests!(test, VaraqTester);
