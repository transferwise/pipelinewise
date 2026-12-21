# Keyed Singer deletes in Snowflake MERGE

**Goal.** Avoid the separate marker `DELETE` after a keyed Singer load. This
reduces DML submissions. Warehouse credit savings depend on the workload.

**Decision.** Use [MERGE](https://docs.snowflake.com/en/sql-reference/sql/merge)
for every keyed Singer load. `DbSync` uses the effective Singer key and its
existing typed CSV projection. This applies to native and
[Snowflake-managed Iceberg v3](https://docs.snowflake.com/en/user-guide/tables-iceberg-v3-specification-support)
tables. A delete record can match an existing row, but it cannot insert one
or clean up markers on unrelated rows. Only keyless `COPY` loads keep their
separate marker sweep. FastSync is out of scope. See [delete handling][guide].

**Failure contract.** Keep coalescing and column-presence grouping. Each
file's MERGE commits independently, before archiving and stage cleanup.
A failed later file, archive, or stage operation must not advance the
pending Singer state.
Replaying a committed delete against a missing key must not insert a row.
The [runtime contracts](tests/integration/test_runtime_contracts.py) cover
native and v3 mixed loads and replay, keyless cleanup, sparse PATCH and failed
loads. Connector units check typed keys and the generated load actions.

**Cost check.** Compare releases with the same input, table contents, file
boundaries, warehouse policy, and delivery freshness. Run native and v3
separately. Use query tags to compare DML, `ROWS_DELETED`, partitions and bytes
scanned, and [attributed credits][attribution]. Reconcile with isolated
warehouse metering, since attribution omits idle time and very short queries.
Do not infer billed savings from a smaller statement count.

[guide]: ../../docs/connectors/targets/snowflake.rst#snowflake-delete-handling
[attribution]: https://docs.snowflake.com/en/sql-reference/account-usage/query_attribution_history
