# Keyed Singer deletes in Snowflake MERGE

**Goal.** Avoid the separate marker `DELETE` after a keyed Singer load. This
reduces DML submissions. Warehouse credit savings depend on the workload.

**Decision.** Import `delete_in_merge: true` from the tap YAML, or set it in
standalone target JSON. `DbSync` uses the resolved Singer merge key, not a
physical key constraint. The staged CSV projection and typed key comparisons
are unchanged. Snowflake [MERGE](https://docs.snowflake.com/en/sql-reference/sql/merge)
can delete a matched row but cannot delete a target-only row. We keep the
whole-table sweep by default and for keyless loads. An opted-in keyed load
requires the [one-time reconciliation][rollout] rather than a recurring scan.
The same clause shape applies to native and
[Snowflake-managed Iceberg v3](https://docs.snowflake.com/en/user-guide/tables-iceberg-v3-specification-support).
FastSync is out of scope.

**Failure contract.** Keep coalescing and column-presence grouping. Each
file's MERGE commits independently, before archiving and stage cleanup.
A failed later file, archive, or stage operation must not advance the
pending Singer state.
Replaying a committed delete against a missing key must not insert a row.
The [runtime contracts](tests/integration/test_runtime_contracts.py) cover
native and v3 mixed loads and replay, legacy cleanup, sparse PATCH and failed
loads. Connector units check typed keys and the generated load actions.

**Cost check.** Compare both modes with the same input, table contents, file
boundaries, warehouse policy, and delivery freshness. Run native and v3
separately. Use query tags to compare DML, `ROWS_DELETED`, partitions and bytes
scanned, and [attributed credits][attribution]. Reconcile with isolated
warehouse metering, since attribution omits idle time and very short queries.
Do not infer billed savings from a smaller statement count.

[rollout]: ../../docs/connectors/targets/snowflake.rst#snowflake-delete-in-merge
[attribution]: https://docs.snowflake.com/en/sql-reference/account-usage/query_attribution_history
