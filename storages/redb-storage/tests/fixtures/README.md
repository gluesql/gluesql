# redb migration fixtures

Directory names refer to the GlueSQL storage format. Each SQL file records the
writer, input data and SHA-256 of its paired database.

| Fixture | redb file format | Behavior under test |
| --- | --- | --- |
| `v1/defaults.redb` | v2 | Reject the physical format without changing the file. |
| `v3/current_ambiguous.redb` | v3 | Reject the old GlueSQL format without rewriting an ambiguous schema. |
| `v5/indexed.redb` | v3 | Migrate to v6 and preserve the rows and index. |

The historical writer and build instructions for the v1 and v3 fixtures are in
`storages/redb-storage/tests/fixtures/{generate.rs,README.md}` at commit
`85975331aa10cd92eaf179e382469fb0df9c6dc4`.
