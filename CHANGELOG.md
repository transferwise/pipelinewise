0.104.0 (2026-12-21)
--------------------

- Add the optional `tap-mysql` setting `db_conn.cache_binlog_table_metadata` (default `false`). When enabled, `tap-mysql` skips `information_schema.columns` lookups for unselected tables and caches selected-table column metadata per `(schema, table)` and active `table_id` across binlog rotations; incomplete catalog metadata falls back to uncached lookups.
- Scope `tap-mysql` binlog DDL invalidation to the physical tables affected by the statement (or the dropped schema on `DROP DATABASE`/`DROP SCHEMA`), preserving cached metadata and `table_id` mappings for unaffected tables in the same schema. Ordinary binlog file transitions clear `table_id` mappings while retaining cached metadata; `table_id` physical-table mismatches drop stale mappings, and server restarts (`STOP_EVENT` or zero-timestamp restart rotations), stream reconnects, affected DDL, and changed `table_id` values refresh cached metadata. See [MySQL/MariaDB operational notes](docs/connectors/taps/mysql.rst#operational-notes).
- Carry physical `(source_schema, table_name)` through `selection.json`, catalog merging, stream selection, `tap_info`, FastSync selection and automatic `run_tap` dispatch, and `tap-mysql` catalog resolution. An unselected table sharing a `tap_stream_id` (such as `sales.prod-orders` beside `sales-prod.orders`) is no longer selected or resolved, and ambiguous case-insensitive selection matches are rejected during discovery.
- Reject remaining `tap_stream_id` collisions during `validate`, `import_config`, `discover_tap`, `tap-mysql` `resolve_catalog()`, and binlog `generate_streams_map()`. Match `tap-mysql` binlog rows by exact `(schema, table)` pair and prefer exact `(schema, table)` matching for `TRUNCATE` handling with case-insensitive fallback only when no exact match exists on case-insensitive sources.
- Share normalised transaction start and end recognition across `tap-mysql` binlog checkpoint tracking and legacy bookmark boundary recovery.
- Keep existing per-rotation lookup behaviour on existing taps by default. Opt in per tap with `db_conn.cache_binlog_table_metadata: true` without state or server configuration changes.
- Recover from an `Ambiguous tap_stream_id` or `Ambiguous binlog tap_stream_id` error on upgrade by running `import_config` to refresh `selection.json` when YAML selects only one table. When YAML selects both colliding tables, remove or rename one of them, or split them into separate taps.

0.103.6 (2026-12-11)
--------------------

- Publish the `transferwiseworkspace/pipelinewise` image for `linux/arm64` as well as `linux/amd64`, so it can run on Graviton (arm64) nodes. The barebone image stays `linux/amd64`.
- On arm64 the image installs MongoDB's Ubuntu 24.04 arm64 database tools, because MongoDB publishes no Debian 13 arm64 package. All their dependencies are in Debian 13, whose glibc is newer.
- tap-yugabyte and the `fastsync-yugabyte` venv build `psycopg2-yugabytedb` from source on Linux arm64, because `psycopg2-yugabytedb-binary` has no Linux arm64 wheel. The arm64 image installs `gcc`, `libc6-dev` and `libpq-dev` for that build, removes them afterwards, and keeps `libpq5`. amd64 and macOS keep the binary wheels.
- PR CI builds the main image natively on an arm64 runner too.
- The amd64 image is unchanged. No YAML or state migration is required.

0.103.5 (2026-12-03)
--------------------

- Keep YugabyteDB replication slots from breaking with `The logs from index ... have been garbage collected`. Managed tap-yugabyte runs into Snowflake or PostgreSQL now confirm their checkpoint after the target loads it, instead of at the start of the next run. They then stay connected for 20 seconds, so YugabyteDB saves every tablet's checkpoint, including the master `sys.catalog` tablet. See [final acknowledgement](docs/connectors/taps/yugabyte.rst#final-acknowledgement-after-the-target-loads).
- Add the optional tap-yugabyte setting `final_feedback_hold_seconds` (default `20`). Raise it above the cluster's `cdc_state_checkpoint_update_interval_ms` if that flag was changed. `0` closes straight after the confirmation and leaves per-tablet checkpoints unchanged.
- Send this final acknowledgement only when a run receives a change committed after it started and has consumed a commit. Other runs, and new slots that still report `confirmed_flush_lsn` as `0/2`, keep acknowledging at the start of the next run.
- Wait up to ten minutes for the final acknowledgement. A timeout or lost connection logs a warning and does not fail the run. The next run resumes from the saved target checkpoint.
- Reduce `cdcsdk_flush_lag` to a few minutes after each run, because the slot now confirms each run's checkpoint before the run ends.
- Recover a slot that already fails with garbage-collected logs by dropping it and running FastSync. A source with no tracked commits for longer than `cdc_wal_retention_time_secs` can still lose its slot. See [troubleshooting](docs/user_guide/troubleshooting.rst#yugabytedb-logs-have-been-garbage-collected).
- Pin `cryptography` to `46.0.7` in PipelineWise and target-snowflake. `snowflake-connector-python` accepts any newer version, and `cryptography` `51.0.0` prints a DSA deprecation warning on stderr when the connector loads.
- No YAML or state migration is required.

0.103.4 (2026-11-30)
--------------------

- Bump ansible-core from `2.17.8` to `2.21.5`

0.103.3 (2026-11-24)
--------------------

- Document that every YB-TServer needs `cdc_enable_intra_transactional_before_image=true` when any table in a YugabyteDB source database uses `REPLICA IDENTITY DEFAULT` or `FULL`. This includes every PostgreSQL target. See [replica identity](docs/connectors/taps/yugabyte.rst#replica-identity).
- Explain why the flag matters: without it, a transaction that inserts a row and then updates it, or deletes it on `FULL`, stops LOG_BASED replication for the whole database.
- Recover a stopped tap by setting the flag with a rolling YB-TServer restart and rerunning the tap. It resumes from its bookmark without a resync.
- Report this stop as `BeforeImageUnavailableError`, and an expired replication slot as `ReplicationSlotExpiredError`, with the operator action in the message.

0.103.2 (2026-11-23)
--------------------

- Retry transient GitHub API and connection failures up to four times per request with exponential backoff and jitter.
- Report the original HTTP status for empty GitHub error responses instead of a `NoneType` error.

0.103.1 (2026-11-20)
--------------------

- Save automatic native-to-Iceberg conversion messages in the tap's log directory,
  including conversion checks, table progress, and failures. Use the usual
  running, success, failed, and terminated log suffixes so scheduled runs retain
  these messages even when command output is discarded. Include redacted
  tracebacks for unexpected failures, including child setup and planning errors.

0.103.0 (2026-11-19)
--------------------

- Improve the existing opt-in automatic conversion from Snowflake native tables
  to managed Iceberg v3, including its feasibility checks and compatibility with
  existing column types. With `native_to_iceberg_conversion.enabled: true`,
  `run_tap` still resumes pending conversions and converts before FastSync or
  Singer. It requires imported Iceberg settings and an effective
  `data_flattening_max_level: 0` (the default for MariaDB/MySQL and PostgreSQL
  taps; some other taps default differently).
  Pause schedules and stop readers and external writers through cutover and
  validation.
  See [automatic conversion](docs/connectors/targets/snowflake_iceberg.rst#snowflake-iceberg-auto-conversion).
- Allow conversion preflight while a tap still writes native tables, so blockers
  can be resolved before enabling automatic conversion. MySQL/MariaDB taps first
  need a fresh `import_config` for JSON discovery.
- Default `native_to_iceberg_conversion.automatic_preflight` to `true`.
  New conversions check all native tables before copying them. Preflight
  checks nullable primary keys for NULL and reports sub-microsecond
  TIME/TIMESTAMP values in one data query per table. Correct NULL keys before
  conversion; conversion truncates temporal values to six fractional digits.
  Set `automatic_preflight: false` to skip automatic checks after a manual report.
  Direct conversion skips these scans but still checks structure and copied contents.
- Preserve existing MariaDB JSON column types during manual or automatic
  native-to-Iceberg conversion. After `import_config` updates FastSync and Singer,
  map new MariaDB JSON columns to VARIANT in Snowflake native and Iceberg tables.
  Until native Snowflake taps are reimported, their resyncs keep the earlier TEXT
  mapping. Existing Iceberg v3 configs retain their JSON mapping. Retain existing
  TEXT columns and their hash/mask rules during Singer replication and PartialSync.
- Block native-to-Iceberg conversion when a MariaDB JSON transformation needs
  an existing TEXT column but that column is missing or has another type. Check
  every imported writer before copying the table.
- Restore Singer's handling of NULL for nullable non-JSON transformation targets
  and regex conditions in rules involving MariaDB JSON. Invalid patterns still
  stop replication.
- Escape apostrophes in FastSync transformation conditions for PostgreSQL
  targets and MongoDB-to-Snowflake loads. Also escape trailing backslashes on
  the Snowflake route so equality and regex rules cannot alter the predicate.
- Improve conversion errors with documentation links. Clarify the existing
  `--conversion-warehouse` option and remove outdated conversion-audit instructions.
- Finish pending MariaDB Iceberg syncs that still need source re-export before
  upgrading. Already-staged attempts retain their saved types. After upgrading,
  run `import_config` to refresh JSON discovery. See
  [recovery](docs/connectors/targets/snowflake_iceberg.rst#snowflake-iceberg-recovery).

0.102.4 (2026-11-12)
--------------------
- Fixed an issue in `tap-postgres` with replication slot names exceeding 63 characters, 
  while maintaining support for existing slots longer than 63 characters.
- Limited replication slot names in Yugabyte to 63 characters.

0.102.3 (2026-11-11)
--------------------
- Revert changes in 0.102.1 (tap-postgres slot name)

0.102.2 (2026-11-10)
--------------------

- Send the final PostgreSQL WAL acknowledgement after Snowflake has loaded a
  managed Singer run with saved state and one logical source database that
  stops at a complete WAL progress-marker transaction.
  Keep the replication session open while downstream stages finish, persist
  target checkpoints immediately, and confirm PostgreSQL received the final
  feedback before closing. Final acknowledgement can wait up to ten minutes.
  If it is not confirmed, the tap logs a warning instead of failing the run, and
  the next run resumes from the durable target checkpoint. No YAML or state
  migration is required. PostgreSQL can still require older WAL to reconstruct
  decoding state. See
  [acknowledgement and recovery](docs/connectors/taps/postgres.rst#acknowledgement-and-recovery).

0.102.1 (2026-11-10)
--------------------
- Fix for tap-postgres slot name for the names greater than 63 characters.

0.102.0 (2026-11-09)
--------------------

- Compare source numeric values with Snowflake `FLOAT` columns using data-diff
  `row_checksum`, for native and managed Iceberg v3 tables. Follow replication's
  casts, including decimal fallback and retained legacy `FLOAT` columns, without
  a tolerance or extra decimal rounding. Rows loaded with earlier precision or
  special-value bugs can fail until they change or are resynced. See
  [floating-point checksums](docs/user_guide/data_diff.rst#floating-point-checksums).
- Avoid repeated source casts and arithmetic in floating-point checksums by
  keeping normalization stages separate in PostgreSQL, YugabyteDB, MySQL and
  MariaDB query plans. Existing statement timeouts still apply.


0.101.0 (2026-11-06)
--------------------

- Require PostgreSQL 14 or later for PostgreSQL sources. Singer replication,
  FullSync and PartialSync refuse an older server before they read any data.
  Upgrade older sources before you upgrade PipelineWise. YugabyteDB sources are
  not affected.
- Keep `NaN`, `Infinity` and `-Infinity` in PostgreSQL and YugabyteDB `REAL`
  and `DOUBLE PRECISION` columns, including arrays, when Singer loads Snowflake
  or PostgreSQL targets. Before this fix, Singer loaded these values as `NULL`
  while FullSync and PartialSync kept them. LOG_BASED replication from
  PostgreSQL needs wal2json 2.6 or later. Rows loaded earlier keep `NULL` until
  they change or the table is resynced. See
  [floating-point values](docs/user_guide/schema_changes.rst#floating-point-values)
- Load the exact stored value of MariaDB and MySQL `FLOAT` columns in FullSync,
  PartialSync and Singer FULL_TABLE and INCREMENTAL replication. Before this
  fix, these paths loaded the server's six-digit text, while LOG_BASED
  replication loaded the exact value. For example, an inserted `16777217` is
  stored as `16777216`; it used to load as `16777200` and now loads as
  `16777216`. Resync tables whose primary key, INCREMENTAL replication key or
  PartialSync range column is `FLOAT`.
- Match `equals` transformation conditions on MariaDB and MySQL `FLOAT` columns
  against the `FLOAT` value nearest the configured number, on every path. For
  example, `equals: 0.3` matches a stored `0.3`. Before this fix, LOG_BASED rows
  never matched such a value, so they were not masked. After you change a column
  used in such a condition to or from `FLOAT`, run `import_config`. See
  [transformations](docs/user_guide/transformations.rst)
- Export MariaDB and MySQL `FLOAT`, `DOUBLE` and `REAL` columns used by source
  transformations with their exact value. On MySQL 8.0, FullSync and
  PartialSync could drop the last significant digit.
- Finish every pending managed-Iceberg FullSync and PartialSync attempt of a
  MariaDB or MySQL tap before you upgrade. After the upgrade, an attempt for a
  table with source transformations stops with a recovery error. So does every
  attempt of a tap whose `FLOAT` equality conditions PipelineWise rounds, because
  the rounded rules change the recovery fingerprint. Any other attempt resumes
  and publishes the values it staged before the upgrade, including six-digit
  `FLOAT` values. See
  [recovery](docs/connectors/targets/snowflake_iceberg.rst#snowflake-iceberg-recovery)
- Save the largest finite value as the FullSync handover bookmark when a
  PostgreSQL or YugabyteDB `REAL` or `DOUBLE PRECISION` INCREMENTAL key holds
  `NaN` or an infinity. Before this fix, the saved state could not be read and
  every later Singer run of the tap failed. Run `fast_sync` again for such a
  table if its state already holds one of these values.
- Stop `archive_load_files` from failing when an INCREMENTAL replication key
  holds `NULL` or a floating-point special value.
- Evaluate Singer `equals` transformation conditions with `0`, `false`, `null`
  or an empty string the way FullSync and PartialSync do. Before this fix,
  Singer ignored these conditions, so a rule that depended on them alone never
  ran and the field stayed unmasked. A record that leaves out the condition
  column, such as a LOG_BASED update of other columns, never meets an `equals`
  condition. See [transformations](docs/user_guide/transformations.rst)
- Load PostgreSQL and YugabyteDB arrays through Singer the same way as
  FullSync and PartialSync on Snowflake and PostgreSQL targets. A `NULL` array
  now loads as `NULL` instead of an empty array. `NUMERIC` and `DECIMAL` arrays
  keep every digit and their `NaN` and infinity elements instead of being
  rounded to floating point. Array columns in a primary key keep the earlier
  transport. Column types do not change, and S3 CSV loads are unchanged. Rows
  loaded earlier keep their old value until they change or the table is
  resynced. See
  [PostgreSQL and YugabyteDB arrays](docs/user_guide/schema_changes.rst#postgresql-and-yugabytedb-arrays)
- Reject transformations on PostgreSQL and YugabyteDB `NUMERIC` array columns
  that cannot work on the array, on routes to Snowflake or PostgreSQL. Conditions
  on these columns can only use `equals: null`, and `field_paths` work only with
  `SET-NULL`. `import_config` and each run reject other rules after discovery;
  `validate` cannot detect them. Remove such rules before you upgrade, otherwise
  the tap stops at its next run. See
  [transformations](docs/user_guide/transformations.rst)
- Resume an interrupted YugabyteDB FULL_TABLE scan correctly when a
  floating-point primary key holds `NaN` or an infinity, and stop scans over
  `REAL` primary keys from skipping rows such as the one with the largest key.
  A scan that an earlier release interrupted with such a key restarts from the
  beginning.

0.100.0 (2026-11-04)
--------------------

- Add opt-in automatic native-to-Iceberg conversion. With
  `native_to_iceberg_conversion: {enabled: true}` on a tap that sets
  `target_table_format: iceberg` and `iceberg_version: 3`, `run_tap` converts the
  tap's native Snowflake tables before FastSync or Singer writes anything. It
  converts one table at a time, smallest first, and stops the tap with an alert
  if any table cannot convert; it never replicates into native tables. It
  refuses a table that another imported tap writes, unless that tap also
  converts it as managed Iceberg v3 under the same target. It stops before any
  Snowflake work if the tap's generated configuration is not imported with its
  Iceberg settings, and refuses to convert while the tap catalog is older than
  those settings. An optional `conversion_warehouse` runs only the conversion
  queries on another warehouse. See
  [automatic conversion](docs/connectors/targets/snowflake_iceberg.rst#snowflake-iceberg-auto-conversion)
- Add `copy_native_to_iceberg --preflight-only` with `--tap` or `--table`. It
  reports each table's state, size, and conversion blockers without taking a
  lock, writing a manifest, or running DDL. With `--output-format json`, stdout
  carries only the report and log lines go to stderr. `--conversion-warehouse`
  runs the report or a manual conversion on another warehouse. See
  [feasibility report](docs/connectors/targets/snowflake_iceberg.rst#snowflake-iceberg-conversion-report)
- Refuse a conversion before copying when Iceberg v3 cannot hold the data
  exactly: `TIMESTAMP_TZ` columns, and time or timestamp values with
  sub-microsecond digits. Before this fix, the copy dropped `TIMESTAMP_TZ`
  offsets and cut sub-microsecond digits, and still passed validation. Tables
  that earlier releases converted are not checked again; their exact values
  remain only in `<table>_NATIVE`, so
  [check those backups](docs/connectors/targets/snowflake_iceberg.rst#snowflake-iceberg-earlier-conversions)
  before you drop them. Also refuse grants that an Iceberg table cannot carry, and a
  `TEXT`/`VARIANT` column that an imported tap writing the table now maps to the
  other class. A pending `--eventual iceberg` attempt from an earlier release is
  checked again before its cutover and can be refused; see
  [conversion stopped](docs/user_guide/troubleshooting.rst#troubleshooting-iceberg-auto-conversion)
- Accept extra grants on the converted Iceberg table, for example from scheduled
  grant automation, instead of failing the copy or rolling back a promoted table.
  Every native grant must still be present.
- Stop an Iceberg `fast_sync` before it resets the PostgreSQL replication slot or
  clears bookmarks when a selected table is still native or has a pending
  conversion. Before this fix, the slot position and bookmarks were lost, and
  then FastSync refused to load the native tables.
- Abort conversion queries in Snowflake when the PipelineWise client disconnects,
  so a killed conversion does not keep copying.

0.99.2 (2026-11-04)
-------------------

- Stop MariaDB/MySQL source queries when FullSync or PartialSync is stopped
  with SIGTERM or SIGINT. Before this fix, the server kept running the current
  query after the process exited. PipelineWise now kills its own source
  sessions before exiting and waits at most 2 seconds per step. This also
  covers SIGTERM sent only to the FastSync process.

0.99.1 (2026-11-03)
-------------------

- Stop taps by signaling the PipelineWise process recorded in the tap-target
  PID file, rather than the stop command itself. Allow child processes 25
  seconds to shut down before killing survivors, and retain shutdown output in
  the run log.
  
0.99.0 (2026-11-02)
-------------------

**New connector: tap-yugabyte (experimental)**

Add `tap-yugabyte`, a source for YugabyteDB over its PostgreSQL-compatible YSQL
API. It behaves like tap-postgres wherever YugabyteDB allows, and differs where
YugabyteDB's storage and change data capture differ. See
[YugabyteDB source](docs/connectors/taps/yugabyte.rst).

What it supports:

- Replicate tables with FULL_TABLE, INCREMENTAL, or LOG_BASED. LOG_BASED uses
  YugabyteDB's `HYBRID_TIME` replication slots and the bundled `wal2json`
  plugin
- Load tables with FastSync FullSync to PostgreSQL and Snowflake native
  targets, and PartialSync to Snowflake (`partial_sync_table` and
  `sync_start_from`)
- Apply source transformations in the export query on Snowflake routes. Check
  them during `validate` and `import_config`. See
  [load-time transformations](docs/user_guide/transformations.rst#validation-and-rollout)
- Keep `NUMERIC(p,s)` and `DECIMAL(p,s)` precision and scale on Snowflake
  native and PostgreSQL targets, as exact strings end to end. Numeric primary
  keys stay fixed-point on Snowflake. See
  [decimals](docs/connectors/taps/yugabyte.rst#decimals)
- Read `uuid[]`, `money[]`, `bit[]`, `citext[]`, and enum arrays as lists
- Export `timestamptz` values in UTC from FastSync and PartialSync, whatever
  the source session time zone
- Run data-diff checks against PostgreSQL and Snowflake targets. See
  [data-diff](docs/user_guide/data_diff.rst)
- Report table sizes with `pipelinewise tap_info`, and apply
  `allowed_resync_max_size` to Snowflake FullSync
- Spread connections across nodes with the `load_balance` and `topology_keys`
  `db_conn` options
- Check a tap YAML against the source with the `tap-yugabyte-index-check`
  command, which prints the index DDL to run

Same as tap-postgres:

- Default tables without `replication_method` to LOG_BASED
- Use one slot per tap, named `pipelinewise_<dbname>_<tap_id>`. FastSync creates
  it, and PipelineWise drops it when the tap is removed
- Reset the slot on an unfiltered `fast_sync`, after backing up and clearing
  every bookmark. `--tables` keeps the slot. See
  [source-slot reset](docs/user_guide/resync.rst#postgresql-and-yugabytedb-source-slot-reset)
- Acknowledge the slot only up to the target's committed bookmark, so an
  interrupted run replays rather than loses changes. A malformed change
  message stops the run without advancing state. Fix the cause and restart
  with the same state
- Leave `TRUNCATE` unreplicated. Resync the table after one

Different from tap-postgres:

- Connect on port 5433 for LOG_BASED. The YugabyteDB psycopg2 drivers always
  open replication connections there, so PipelineWise rejects LOG_BASED on any
  other port. See [prerequisites](docs/connectors/taps/yugabyte.rst#prerequisites)
- Grant the tap user `REPLICATION` and `SET` on `yb_read_time`. Superuser is
  not required
- Store positions as HybridTime values, not WAL byte offsets
- Fail when the tap's slot is not a `wal2json` `HYBRID_TIME` slot. A slot
  created without `'HYBRID_TIME'` streams nothing. Drop it and rerun the
  unfiltered `fast_sync`
- Pin the FastSync snapshot of a LOG_BASED table to the slot's restart point,
  so the snapshot and the change stream meet exactly
- Acknowledge and restart two positions below the bookmark, because
  YugabyteDB can give a transaction the same position as the previous commit.
  The last acknowledged transaction replays once. See
  [acknowledgement and recovery](docs/connectors/taps/yugabyte.rst#acknowledgement-and-recovery)
- Stop a LOG_BASED run after 300 seconds without changes, because YugabyteDB
  sends nothing on an idle source. Set `logical_poll_total_seconds` to change
  this, or `0` to disable it
- Set `REPLICA IDENTITY DEFAULT` or `FULL` on LOG_BASED tables that load into
  PostgreSQL. YugabyteDB's default `CHANGE` sends only changed columns, so
  PipelineWise refuses it there. `NOTHING` is refused on every target. See
  [replica identity](docs/connectors/taps/yugabyte.rst#replica-identity)
- Stream a primary-key change as a delete of the old key and an insert of the
  new one
- Resume an interrupted tap FULL_TABLE scan by primary key instead of `xmin`.
  Create a replication-key index for INCREMENTAL tables, and a
  `<table>_pw_keyset` index for FULL_TABLE on targets without FastSync. The tap
  never creates indexes. See
  [required indexes](docs/connectors/taps/yugabyte.rst#required-indexes)
- Measure `allowed_resync_max_size` as YugabyteDB's on-disk size: compressed
  data plus write-ahead log, including indexes and every partition. Colocated
  tables and views have no size and are blocked unless `--force` is used. See
  [resync size limit](docs/connectors/taps/yugabyte.rst#resync-size-limit)
- Wait up to five and a half minutes when dropping or resetting a slot, past
  YugabyteDB's five-minute window in which a slot stays active after its
  consumer disconnects
- Load very large tables in batches, or raise `cdc_intent_retention_ms` and
  `cdc_wal_retention_time_secs` for the first load. Nothing reads the slot
  while FastSync runs, and an unread slot expires after eight hours by
  default. See
  [large initial loads](docs/connectors/taps/yugabyte.rst#large-initial-loads)
- Run FastSync and PartialSync from a separate `fastsync-yugabyte`
  virtualenv with the `psycopg2-yugabytedb-binary` driver. The rest of
  PipelineWise and data-diff keep `psycopg2-binary`, connect directly to
  `db_conn.host`, and ignore `load_balance`

Not supported yet:

- Managed Iceberg targets. PipelineWise rejects them during `validate` and
  `import_config`
- LOG_BASED on targets without FastSync, such as S3 CSV. Only FastSync creates
  the slot. Use FULL_TABLE or INCREMENTAL there

0.98.1 (2026-10-30)
-------------------

- Stop `copy_native_to_iceberg --eventual iceberg` from changing a table that it
  already converted. Before this fix, a rerun could restore the old native backup
  in place of the live Iceberg table. It could also save a recovery manifest that
  no later command could read, which blocked Iceberg FastSync for that table.
  Upgrade before you rerun the command. To repair a table affected earlier, see
  [unreadable conversion manifest](docs/user_guide/troubleshooting.rst#native-to-iceberg-manifest-cannot-be-read)
- Refuse to save a conversion manifest that a retry could not read.
- Keep the promoted Iceberg table when a connection error interrupts the
  validation after cutover. Retry the same command to finish.
- Keep the promoted Iceberg table and its manifest when its rows or columns no
  longer match the native backup after cutover. Iceberg FastSync refuses the
  table until you resolve it. See
  [contents changed after cutover](docs/user_guide/troubleshooting.rst#native-to-iceberg-contents-changed-after-cutover)
- Restore the native table after cutover only for an Iceberg table settings or
  metadata difference over matching rows and columns. See
  [interrupted conversion](docs/connectors/targets/snowflake_iceberg.rst#interrupted-conversion)
- Restore the native table name first when retrying an interrupted cutover.
  Before this fix, the name stayed absent while the retry scanned both tables.
- Recreate a dropped `<table>_ICEBERG` companion on retry instead of failing.
- Leave no recovery manifest when a companion from an earlier run fails the
  metadata check.
- Finish a rollback left by an earlier release's rerun, then convert the table
  again.
- Stop with a recovery error, without renaming or changing any table, when a
  published conversion's Iceberg table is missing or was reversed by hand.
  The native backup can be older than the promoted table.
- Refuse a table that was created as Iceberg with a clear message.

0.98.0 (2026-10-26)
-------------------

- Render `{{ env_var['NAME'] }}` lookups in the generated main, target, and tap
  `config.json` when a command loads them. Configuration generated outside
  `import_config` can keep secrets in environment variables instead of files.
  Files without lookups are used as they are. A missing variable fails the
  command. See
  [Secrets and validation](docs/user_guide/yaml_config.rst#secrets-and-validation)

0.97.0 (2026-10-23)
-------------------
- Fix Dcocker-compose for dev environment.
- Add new command `tap_info` to get some information about the taps and selected tables.

0.96.3 (2026-10-14)
-------------------

- Continue MariaDB binlog replication past DDL that names a character set
  without a collation. Before this fix, MariaDB 11.2 and later stopped the
  tap with `str.join() takes exactly one argument`. Skip other binlog status
  variables that the bundled decoder does not recognize. No server setting
  change is needed. Upgrade to resume affected taps from their saved
  position. If the source no longer has that binary log, resync the affected
  tables. See
  [MySQL/MariaDB operational notes](docs/connectors/taps/mysql.rst#operational-notes)

0.96.2 (2026-10-14)
-------------------

- Allow native Snowflake PartialSync into narrower `BINARY` target columns, such
  as those created before 0.94.0. The column must hold the declared length of its
  MariaDB/MySQL `BINARY` or `VARBINARY` source. Keep the existing target width.
  Retry affected PartialSyncs without a FullSync. The compatibility report
  applies the same check. See
  [native-table merge outcomes](docs/user_guide/partial_sync.rst#native-table-merge-outcomes)

0.96.1 (2026-10-12)
-------------------

- Redact Snowflake data-error messages in Singer, FastSync, and data-diff logs
  and alerts. Preserve the error type, error code, SQLSTATE, and query ID for
  diagnosis. Keep failure and replication-state handling unchanged. See
  [logging diagnostics](docs/user_guide/troubleshooting.rst#logging-and-diagnostics)

0.96.0 (2026-10-10)
-------------------

- Allow data-diff without a qualifying timestamp index below 100,000 source
  rows. Send one advance warning from 50,000 rows and require the index at
  100,000. Count only up to that limit, with a timeout. After upgrading, run
  `pipelinewise import_config --dir <project>` to apply backend migration 004
  before running checks. See
  [data-diff preflight](docs/user_guide/data_diff.rst#preflight)
- Remember source-index warnings when any alert destination accepts them.
  Attempt every destination and log failures. Retry delivery only if all fail
- Show an explicit tap ID in data-diff alerts. Put next actions in a bulleted
  list and remove repeated missing-index advice. Keep the full diagnostic
  details in the backend history. See
  [data-diff alerts](docs/user_guide/data_diff.rst#alerts)

0.95.0 (2026-10-09)
-------------------

- Require a usable source index starting with the timestamp column for every
  data-diff data check, including initial historical scans and small tables.
  Remove the row-count threshold. Add a qualifying index before running checks
  on sources that previously relied on the small-table exemption. See
  [data-diff preflight](docs/user_guide/data_diff.rst#preflight)
- Stop collecting row estimates for new preflight records. Keep the old audit
  columns and historical values for compatibility
- Keep completed schema results when data-diff preflight blocks data queries.
  Keep the run in ERROR so it does not advance verified coverage
- Show clearer data-diff Slack alerts with run details, count differences, and
  next steps. Limit failure alerts to one per check per invocation while keeping
  every attempt and automatic retries. Set `alert_handlers.slack.data_diff_channel`
  to route them to a separate channel while retaining tap-specific copies. See
  [data-diff alerts](docs/user_guide/data_diff.rst#alerts)

0.94.1 (2026-10-08)
-------------------

- Log the selected source hostname for MariaDB, MySQL, PostgreSQL, and MongoDB
  once per process in FastSync and Singer
- Redact credentials from connector logs and exception tracebacks. Preserve
  database names and counts when they match a username or short password.
  Include MySQL TLS private-key contents in streamed logs and short secrets
  in Bearer headers and recognised authentication errors
- Log Snowflake native and Iceberg PartialSync column versioning at INFO,
  including the table, column, and archived column name. See
  [logging diagnostics](docs/user_guide/troubleshooting.rst#logging-and-diagnostics)
- Update the bundled Singer version and package pins so wheel installations
  include the logging helpers
- Run MongoDB source logging regression tests in connector CI

0.94.0 (2026-10-07)
-------------------

**Decimal precision**

- Preserve declared `DECIMAL` and `NUMERIC` precision and scale from
  MariaDB, MySQL, and PostgreSQL in Snowflake native, Snowflake managed Iceberg
  v3, and PostgreSQL targets where supported. Keep existing PostgreSQL `REAL`
  and `DOUBLE PRECISION` decimal columns, including keys, on their live type.
  Clamp retained floating-point overflow and underflow instead of failing a row
- Preserve representable tiny decimals when PostgreSQL FastSync casts to
  floating point
- Create new Snowflake decimal columns as fixed-point numbers where supported.
  Keep existing legacy `FLOAT` decimal columns, including keys that now map to
  text, by default. Set `version_legacy_float_columns: true` on a supported tap to
  retain the old non-key column and add its precision-preserving replacement.
  Keep legacy floating-point decimal keys unchanged even with the option enabled.
  Continue versioning other changed non-key decimal declarations, and reject
  PartialSync range column versioning before altering the target
- Keep columns and rows flowing when decimal declarations exceed target limits.
  Use compatible numeric declarations or double precision with warnings; clamp
  finite floating-point overflow. Store PostgreSQL numeric primary keys in Snowflake
  as canonical text so bounded `NaN` keys remain loadable; keep other decimal keys
  as text only when their numeric mapping would lose identity
- Replay conservatively from legacy floating-point decimal bookmarks, then save
  exact bookmarks. Keep exact boundaries valid after a source declaration narrows.
  Correct PostgreSQL negative-scale metadata and prevent repeated column versioning.
  Keep other source/target combinations unchanged
- Treat nonnumeric `equals` conditions on decimal fields as non-matches. Reject
  decimal `regex_match` conditions before processing records
- Retry PostgreSQL logical replication without wal2json numeric string output
  when the plugin rejects that option, independent of server message language
- Group retained floating-point decimal keys by their loaded target value.
  Apply colliding changes in source event order within each Singer batch instead
  of failing or inserting duplicate staged keys

**MariaDB and MySQL column types**

- Replicate MariaDB/MySQL `SET`, `TINYBLOB`, `BLOB`, `MEDIUMBLOB`, `LONGBLOB`,
  and `YEAR` columns through Singer and FastSync. Snowflake stores sets as text,
  blobs as `BINARY(67108864)`, and years as `NUMBER(38,0)`. During Singer loads,
  keep existing Snowflake primary-key columns on their live target type.
  Keep legacy PostgreSQL text `YEAR` keys unchanged. Keep legacy key subsets on
  Snowflake and PostgreSQL until FullSync adopts newly supported key columns.
  Match retained text BLOB keys to historical FastSync rows
- Allow `MASK-NUMBER` transformations on `YEAR` columns in Singer

**Packaging and CI**

- Bundle PipelineWise Singer with the main codebase and install it through the
  existing Makefile and Docker workflows
- Run decimal and Snowflake runtime integration tests in CI across twenty E2E
  shards. Cover failed loads, schema safeguards, and state acknowledgements
- Grant host networking explicitly when building test images in CI so current
  Docker builders can start the E2E environment

**Upgrade**

Run `import_config` before resuming replication after upgrading to refresh the
generated tap settings and decimal schemas. No backfill or resync is required
for non-key column versioning. FullSync retains its table-replacement behavior
and removes historical column versions. Existing PostgreSQL numeric primary keys
on Snowflake remain floating-point. Existing Snowflake primary-key columns need
FullSync only when intentionally changing them to the current mapping. See the
[decimal mapping rules](docs/user_guide/schema_changes.rst).

0.93.1 (2026-10-06)
-------------------

- Skip missing or unselected catalog entries during `fast_sync` without
  `--tables`. Leave state and PostgreSQL slots unchanged when no tables qualify.
  See the [resync guide](docs/user_guide/resync.rst).

0.93.0 (2026-09-28)
-------------------

**Data-diff**

- Show failure reasons in Slack, CLI results, and run history. Keep aggregate
  values out of alerts
- Use rolling windows from the first data run by default. Set
  `initial_full_scan: true` to check shared history first. This starts at the
  later source/target minimum before the cutoff and excludes NULL timestamps
- Retry `FAIL` and `ERROR` windows at the next cron interval. Keep their original
  definitions and bounds. Limit retries to once per window per interval and
  process up to 24 retries and 24 scheduled windows per check per invocation
- Protect results and preflight evidence from expired workers. Continue other
  checks if one result cannot be saved
- Show pending initial scans, verified starts, and reasons for skipped checks

Existing checks without the setting keep their configuration hash and rolling
windows. New checks scan history only when enabled. See the
[data-diff guide](docs/user_guide/data_diff.rst) for empty-table handling and
retry rules.

Back up the backend before upgrading. Run `import_config` to apply migration 003.
Unresolved or deferred run history blocks downgrade to 002, even after later
checks pass.

**CI**

- Rebalance Snowflake E2E tests across ten required parallel shards so slow
  publication and MySQL Iceberg cases run concurrently without losing coverage

0.92.0 (2026-09-25)
-------------------

**FastSync transformations**

- Apply PostgreSQL and MySQL/MariaDB Snowflake FullSync and PartialSync
  transformations in the source SELECT before CSV generation, so new export,
  S3/archive, and staging files contain only the configured transformed output
- Remove the corresponding Snowflake post-load transformation updates for
  native and managed Iceberg v3 publication
- Preserve conditional-first FastSync ordering, source export normalization,
  output aliases and types, Unicode/NULL handling, and original range selection
- Reject unsupported transformation or condition semantics before export
  instead of falling back to transferring untransformed values
- Validate source-side rule syntax and transformed replication keys during
  configuration validation and import, before connecting to databases
- Check source regex support on the export connection before creating CSV files
- Reject ambiguous regex character classes that could bypass masking on MySQL
- Validate transformations before creating Iceberg recovery attempts so rejected
  rules can be corrected and retried
- Preserve numeric conditions on PostgreSQL BIT VARYING columns
- Validate each transformation against the existing mapped target type and
  reject outputs that cannot fit, without changing the column's mapping
- Check every existing native PartialSync column before export and merge;
  reject type or precision loss while retaining compatible text widening
- Add a read-only native PartialSync compatibility report for deployment checks
- Reuse FastSync metadata queries and mappings in the report; distinguish invalid
  input from execution errors and include sanitized diagnostic codes and locations
- Test Singer, native FastSync, and Iceberg target types and transformation
  results, and document existing differences between those paths
- Reject transformed INCREMENTAL replication keys before reading their raw
  maximum, preventing sensitive values from entering checkpoint files
- Reject retained managed-Iceberg attempts for transformed streams created
  under the previous target-side execution contract; finish recovery before
  upgrading, and manage historical raw staging/archive files separately

0.91.1 (2026-09-23)
-------------------

- Set MySQL and MariaDB ``net_write_timeout=3600`` for Singer, FullSync, and
  PartialSync so source connections tolerate longer target stalls
- Disable MySQL SELECT timeouts with ``max_execution_time=0``; keep MariaDB's
  ``max_statement_time=0`` default
- Warn and continue if the server lacks a built-in statement-timeout variable;
  keep unknown-variable errors fatal for custom ``session_sqls``
- Avoid recursive FastSync reconnects when session setup fails
- Preserve pending Iceberg recovery when the default network write timeout changes
- Wait 30 and 60 seconds between PipelineWise-managed binlog retries; keep the
  cause and error code in retry warnings and the traceback on terminal disconnects

0.91.0 (2026-09-22)
-------------------

**MySQL and MariaDB replication**

- Checkpoint file/position and GTID replication only at complete transaction
  boundaries
- Keep MariaDB savepoints inside their transaction until commit
- Advance filtered standalone transactions only at verified boundaries
- Preserve complete multi-server and multi-domain GTID history and per-stream
  replay positions across restarts; older versions cannot safely resume these
  checkpoints
- Process row events at the sampled endpoint and support MariaDB file/position
  bookmarks without GTID
- Support MariaDB 11.4 binlog events with a zero ``End_log_pos``
- Handle non-UTF8 text in binlog metadata during bookmark validation
- Remove the old target row when a primary key changes
- Preserve composite and empty-string primary keys in Snowflake buffers
- Emit Snowflake state only after the matching stream data is durable
- Persist Singer state atomically and drain final process output before deciding
  whether the run succeeded
- Resume Singer after replica FastSync from the replica's applied primary
  coordinates
- Preserve supplementary Unicode in Singer, FullSync, and PartialSync with
  ``utf8mb4``
- Limit column rediscovery to the affected schema and stream
- Replicate MySQL ``geomcollection`` columns through Singer and FastSync
- Preserve signs and microseconds in MySQL and MariaDB ``TIME`` values
- Use an explicit MySQL or MariaDB engine, or detect it when omitted,
  consistently across Singer, FullSync, and PartialSync for session defaults,
  GTID handling, status queries, and managed Iceberg v3 JSON aliases
- Disable MariaDB statement timeouts by default
- Run configured ``session_sqls`` after connector defaults so they can override
  the defaults
- Support current MySQL binary-log status statements with legacy syntax fallback

**Recovery and compatibility**

- Resume legacy file-position and GTID bookmarks from retained binlogs without
  requiring FastSync; stop if usable file coordinates or binlogs are unavailable
- Reduce source round trips and report progress while recovering unsafe legacy
  bookmarks from retained binlogs
- Inspect up to 256 neutral binlog events when validating a checkpoint; stop
  without advancing state if the result remains inconclusive
- Retry lost file-position binlog connections twice from target-acknowledged
  state and retain all attempts in one terminal log; keep existing reconnects
  for GTID and metadata connections
- Recheck ROW/FULL binlog settings on resumed runs and stop when table metadata
  is unavailable
- Reject multi-channel replica coordinates, XA, selected-table ``TRUNCATE``,
  partial-JSON, and compressed binlog events before state advances
- Infer MariaDB GTIDs from file/position bookmarks only at verified transaction
  boundaries
- Accept MariaDB rotated-binlog headers and header-only files at verified EOF
- Report invalid bookmarks and missing or anonymous transaction GTID markers
  with recovery guidance
- Stop managed-Iceberg restaging before re-export if the resolved MySQL or
  MariaDB source engine differs from the persisted attempt
- Explain how to recover older Iceberg attempts with no saved source engine
  without deleting recovery evidence
- Finish pending managed-Iceberg MySQL/MariaDB attempts with the previous version
  before upgrading; the ``utf8mb4`` default, omitted ``engine``, and configured
  ``session_sqls`` change recovery identity, and re-export requires a saved engine
- Resync target data already missing or corrupted before this release; these
  fixes prevent new omissions but do not repair existing data

**Dependencies and testing**

- Update the Snowflake connector to 4.7.3, PyMySQL to 1.1.3, and Boto3 to
  1.43.94
- Update sqlparse to 0.6.0 for PartialSync denial-of-service fixes
- Retain mysql-replication 0.46 until newer releases are validated with full
  source-binlog metadata
- Test dev-project and GitHub E2E sources with ``binlog_row_metadata=FULL``

0.89.0 (2026-09-18)
-------------------

**Breaking compatibility**

- Remove experimental Parquet staging from the bundled Snowflake target;
  require its configured named file format to be CSV and reject unsupported
  types before consuming Singer input

**Fixes**

- Validate the Snowflake target's named file format even when table caching is
  disabled, avoiding a startup crash
- Report missing or incompatible Snowflake target file formats with a concise
  error and exit code 1 before consuming Singer input

**Dependencies**

- Remove NumPy and pandas/PyArrow staging dependencies from PipelineWise core
  and the bundled Snowflake target without changing CSV, FastSync, or
  Snowflake-managed Iceberg loads

0.88.0 (2026-09-17)
-------------------

**Breaking compatibility**

- Make physical deletion of source-deleted rows mandatory in PipelineWise and
  the bundled PostgreSQL and Snowflake targets: process source-delete markers
  before acknowledging Singer state and remove missing rows from PartialSync
  ranges
- Include historical target rows with a non-null `_SDC_DELETED_AT` in deletion
  cleanup; Snowflake performs this cleanup after a non-empty stream load, and
  streams receiving only SCHEMA/STATE messages are not cleaned. Retired
  deletion-mode settings are ignored, and existing generated configs remain
  usable without reimport
- Retain `_SDC_DELETED_AT` for internal delete processing and automatically
  enable target metadata columns, even when `add_metadata_columns` is false

**Fixes**

- Preserve FastSync bookmarks when target runtime configuration cannot be
  loaded or combined for execution
- Retry Snowflake table discovery once when another FastSync worker creates
  the schema during discovery; restrict recovery to the missing-object error
  and surface unrelated errors and retry failures
- Count PostgreSQL target deletions without fetching the deleted rows into
  memory

**Tests**

- Verify native PostgreSQL and MariaDB PartialSync remove existing target rows
  deleted at source while preserving rows outside the selected range

0.87.0 (2026-09-17)
-------------------

**Test infrastructure**

- Use stable numbered E2E shard checks `e2e_tests_01` through `e2e_tests_09`
  across branch protection, workflow outputs, and contract tests, allowing
  future test rebalancing without further required-check renames

**Docker image**

- Configure mbuffer status reporting every 30 seconds in the main Docker image,
  reducing progress log volume without changing stream-buffer behaviour

**Developer tooling**

- Consolidate Python linting on Ruff for PipelineWise, data-diff, all root tests
  including E2E, vendored connector source, and the tap-mysql, tap-postgres, and
  target-snowflake suites run by connector CI, replacing Pylint, Flake8, YAPF,
  and Unify
- Retain 120-character line, warning, docstring-quote, and complexity checks
  plus Ruff's Pylint-category error rules without enabling Pylint convention,
  refactor, and warning families wholesale over legacy code
- Enforce line length, docstring quoting, lambda assignment, and complexity
  across all vendored connector source, replacing connector-wide Ruff
  exemptions with fixes or narrowly scoped inline exceptions
- Enforce blank-line spacing with explicitly selected Ruff preview rules and
  remove spacing left by retired directives; verify line-length and spacing
  enforcement with executable lint probes
- Remove broad unused-import, unused-variable, undefined-name, and test
  type-comparison exemptions while preserving connector exports and initialization
- Exclude connector suites outside existing GitHub connector CI, including
  integration suites, legacy tests, and spikes, from the root Ruff gate
- Run the lint and unit workflow for changes to Ruff policy, its pre-commit
  hook, or the workflow itself, even when no application Python changed
- Remove obsolete inline directives for retired linters, replace avoidable
  invalid-escape exceptions with equivalent valid string literals, and guard
  against reintroducing non-Ruff directives
- Set tap-kafka's unit, integration, and combined coverage threshold to 59%,
  with measured unit coverage of 59.18%; integration and combined coverage
  baselines remain unverified

0.86.0 (2026-09-16)
-------------------

**Breaking compatibility**

- Require target-snowflake named CSV formats to use the required multiline-safe
  options, including `NULL_IF = ()`, and reject incompatible formats before
  loading
- Default `flush_all_streams` to `true` in PipelineWise-generated Singer
  configuration to load sparse streams sooner and advance cross-stream
  checkpoints more frequently, potentially increasing loading cost; retain
  explicit `false` overrides and re-run `import_config` to adopt the default
  for existing taps

**Fixes**

- Preserve LF, CR, CRLF, tabs, CSV punctuation, three-byte Unicode, and literal
  backslash sequences in MariaDB/MySQL FastSync exports while
  continuing to remove NUL characters
- Preserve actual control characters and literal backslash sequences in
  target-snowflake Singer CSV string fields
- Validate the exact configured Snowflake file format, respecting database and
  schema qualifiers and quoted identifiers instead of checking a same-named
  object in another schema
- Preserve quoted Snowflake file-format names in COPY and MERGE SQL so loading
  uses the same object as validation

**Tests**

- Verify PostgreSQL Snowflake FastSync and target-snowflake retain multiline
  strings and literal escape sequences
- Include native MariaDB, MySQL, and PostgreSQL multiline regression tests in
  the Snowflake E2E shards, with exact-once coverage enforced by the CI contract
- Verify exact C0 control-character bytes through native and managed-v3 Singer
  loads and reject incompatible CSV formats before consuming Singer input

0.85.1 (2026-09-12)
-------------------

**PostgreSQL FastSync**

- Restore PostgreSQL source-slot reset for explicit unfiltered ``fast_sync`` on
  taps containing LOG_BASED tables, with or without ``--force``: preflight the
  resync and source slot, back up and clear every tap bookmark, then drop and
  recreate the tap-specific slot once before workers start
- Reject legacy database-wide, active, and incompatible slots before changing
  state, preventing a resync from dropping a slot shared by other taps
- Preserve unique pre-reset state backups across retries and report the failed
  reset phase without restoring stale bookmarks after a failed or ambiguous drop
- Retain the slot when ``--tables`` or a non-default ``--replication_method_only``
  is specified, even if every table is listed; also retain it for automatic
  initial loads, standalone PartialSync, and taps without LOG_BASED tables
- Preflight the PostgreSQL-to-Snowflake FullSync size limit before resetting the
  slot or bookmarks; keep ``--force`` as the size-limit override and honour
  configured ``sync_start_from`` ranges with or without it
- Refuse a managed-Iceberg slot reset while publication or conversion recovery
  is pending, without changing source or state, so the corresponding filtered
  FastSync or conversion command can finish recovery before the whole-tap resync
  is retried

**PostgreSQL logical replication**

- Document recovery from wal2json ``stream_abort_cb`` failures by increasing
  ``logical_decoding_work_mem`` and retrying without discarding replication-slot
  state

**Tests**

- Verify that only an explicit unfiltered PostgreSQL ``fast_sync`` resets the
  tap-specific logical replication slot, including source preflight, legacy-slot
  isolation, durable backups, drop/create failures and lost responses,
  managed-Iceberg recovery guards, retained-slot paths, pre-reset size checks,
  and unchanged PartialSync selection with or without ``--force``
- Keep the PostgreSQL split-file E2E tap within the source-slot name limit and
  verify acceptance at 63 characters and rejection at 64 before mutation
- Expose FastSync preflight failures in E2E output before checking worker logs

0.85.0 (2026-09-08)
-------------------

**PostgreSQL source compatibility**

- Require PostgreSQL 11.2 or later for every Singer source replication method,
  FullSync, and PartialSync, while retaining cleanup-only removal of replication
  slots from older sources
- Remove pre-11 WAL-function compatibility and use the supported WAL functions
  directly

**PostgreSQL logical replication**

- Emit LOG_BASED progress markers only after replication starts, using a
  three-argument call compatible with PostgreSQL 11 through 18
- Check both PostgreSQL marker-function signatures and execution privilege before
  emission so unavailable markers do not create expected source-database errors
- Use the LSN returned by PostgreSQL logical-message emission and the first
  decoded commit at or beyond it as the idle-WAL bookmark boundary
- Reject zero as a newly emitted marker boundary while preserving conversion and
  final bookmark updates for valid low LSN values
- Emit the marker-boundary state only once in continuous mode and close logical
  replication resources on every exit path

**Tests**

- Verify the PostgreSQL 11.2 source-connection boundary, cleanup-only slot
  removal, current WAL functions, LOG_BASED progress, marker capability fallback,
  one-time continuous checkpoints, marker validation, zero-LSN finalization, and
  replication resource cleanup

0.84.0 (2026-09-08)
-------------------

**Docker images**

- Build release images and the development environment on Debian Trixie
- Install Debian 13 MongoDB tools in the full image for MongoDB FastSync and in
  the development environment for MongoDB fixtures
- Keep development MySQL and MariaDB setup compatible with the stricter TLS
  defaults in Trixie's MariaDB client
- Stop publishing the duplicate default-connector image and remove its obsolete
  build paths
- Remove stale tap-oracle validation, sample configuration, and image setup
- Make AMD64 the explicit platform for published and development Docker images
  because MongoDB FastSync requires Debian 13 tools that are only available for
  x86-64
- Remove unused GnuPG tooling from the barebone image
- Build and smoke-test the full and barebone image variants in pull requests
- Preserve space- and comma-separated custom connector selections when passing
  them to Docker builds

**Data-diff backend schema**

- Rename watermark state and event columns through migration 002 to use
  ``verified_start``, ``verified_end``, ``furthest_observed_end``, and
  ``verified_status`` while preserving existing state and event history
- Use ``previous_verified_end`` for the earlier event boundary and
  ``last_evaluated_run_id`` for mutable state while retaining ``evaluated_run_id``
  as the causal run on each event
- Align data-diff runtime state, CLI output, documentation, and the backend ERD with
  the new names
- Update reporting queries for renamed watermark columns and current unresolved
  failures, add daily per-table check-result and run-level-error counts, and retain
  remediation-history reporting
- Require direct SQL consumers and replicated backend-table copies to adopt the new
  columns; downgrade migration 002 before rolling back to an older PipelineWise version

**Development workflow**

- Compact repository agent guidance without changing commands, thresholds,
  safeguards, or architecture contracts; define UTC as the canonical convention
  for replication and data-diff; and require current CHANGELOG dates and direct
  entry links when opening or updating pull requests

0.83.1 (2026-09-04)
-------------------

**Data-diff**

- Detect MariaDB sources from the server handshake when ``db_conn.engine`` is
  omitted, so statement timeouts use MariaDB's supported ``max_statement_time`` session variable.

0.83.0 (2026-09-04)
-------------------

**Snowflake Iceberg**

- Create managed Iceberg v3 tables with automatic target file sizing and
  compatible storage serialization for third-party engine interoperability

0.82.0 (2026-09-03)
-------------------

**Data-diff backend schema**

- Rename the data-diff backend tables, keys, constraints, and indexes to
  consistently distinguish definitions, attempt/result history, slot state,
  and watermark state/events; existing backend databases require a coordinated
  manual schema update before running this release
- Use `check_id` consistently as the primary and foreign key for check
  definitions and run attempts
- Use `is_current` and `trigger_type` instead of cross-database reserved words
  in the backend schema
- Reject the unused table-level `data_diff.name` setting instead of silently
  accepting and ignoring it

**Documentation**

- Update the data-diff ERD, backend reporting queries, and relationship guide
  for the final migration 001 schema

0.81.2 (2026-09-02)
-------------------

**Import and data-diff**

- Reconcile data-diff definitions for taps whose discovery succeeds even when
  other selected taps fail discovery
- Preserve existing data-diff definitions for taps that fail discovery
- Deactivate definitions for explicitly selected taps no longer present in
  project YAML
- Keep the import summary and non-zero exit when backend definition
  reconciliation fails
- Fail the import before data-diff reconciliation when parallel discovery
  returns incomplete results
- Treat `*` combined with named tap filters as a full import across generated
  configuration, discovery, and data-diff reconciliation

**Tests**

- Cover successful and failed tap discovery in the same import
- Cover explicitly selected taps missing from project YAML
- Cover removal of a successful tap's data-diff definition when another tap
  fails discovery
- Cover wildcard and named tap filters used together
- Cover backend reconciliation failures
- Cover incomplete parallel discovery results
- Verify failed-tap exclusion and deleted-tap deactivation against PostgreSQL

**Documentation**

- Document partial reconciliation, missing-tap cleanup, and backend failures

**Contributor guidance**

- Require verifying the complete branch diff against the CHANGELOG before
  creating or updating a pull request

0.81.1 (2026-09-02)
-------------------

**Data-diff**

- Read current coverage directly from `dd_coverage_state` so data-diff commands
  no longer require the `dd_current_coverage` view
- Stop creating the unused `dd_current_coverage` and
  `dd_remediation_history` views in new backend databases

**Documentation**

- Add a dedicated backend database page with configuration, an embedded Mermaid
  ERD, and direct coverage and remediation reporting queries

**Test infrastructure**

- Reduce dev-container startup time with bounded parallel connector installs
  and fail readiness polling early when the container stops
- Run Snowflake E2E coverage in eight runtime-balanced, non-fail-fast CI shards
  instead of serial source jobs
- Namespace each shard's remote Snowflake and S3 fixtures and scope config
  imports to one tap so concurrent jobs cannot interfere

0.81.0 (2026-08-24)
-------------------

**Breaking compatibility**

- Stop loading existing managed Iceberg v2 tables; only managed Iceberg v3 is
  supported and every other managed version is rejected before mutation
- Remove the deprecated target-level `iceberg_create` setting; select native or
  managed Iceberg v3 tables per tap with `target_table_format`, and require
  `iceberg_version: 3` for Iceberg
- Remove the connector-local `copy-native-to-iceberg` command; use the
  PipelineWise-owned `copy_native_to_iceberg` command instead
- Require existing PipelineWise-created managed Iceberg v3 targets to set
  `ICEBERG_MERGE_ON_READ_BEHAVIOR = 'DISABLED'` at table level before writes
- Require every string column in existing PipelineWise-created managed Iceberg
  v3 targets to use
  `VARCHAR(134217728)` before writes
- Require PipelineWise to remain the sole writer for managed Iceberg v3 targets;
  external systems may read them but must not write them

**Snowflake Iceberg**

- Enable managed Iceberg v3 Singer loading from any target-snowflake-compatible source
- Enable managed Iceberg v3 FullSync from MariaDB, MySQL, and PostgreSQL sources
- Enable managed Iceberg v3 PartialSync from MariaDB, MySQL, and PostgreSQL sources
- Require `hard_delete: true` for every managed Iceberg v3 tap
- Require `data_flattening_max_level: 0` for MariaDB, MySQL, and PostgreSQL
  managed Iceberg v3 taps
- Preserve nested Singer values as `VARIANT` on explicit managed Iceberg v3 routes
- Reject existing Snowflake tables whose physical format conflicts with the
  tap's selected or default format before mutation
- Create managed Iceberg v3 tables with table-level
  `ICEBERG_MERGE_ON_READ_BEHAVIOR = 'DISABLED'` so Snowflake DML uses copy-on-write
- Retain explicit Iceberg version selection across configuration, publication,
  recovery, and conversion
- Hand successful Iceberg initial loads to Singer within the same run
- Preserve compatible Iceberg table objects with `INSERT OVERWRITE`
- Add nullable columns before compatible Iceberg publication
- Reject guarded Iceberg replacement when unsupported dependencies are visible
- Preserve explicit grants during guarded Iceberg replacement
- Preserve direct table tags during guarded Iceberg replacement
- Preserve table and column comments during guarded Iceberg replacement
- Require the current owning account role for guarded Iceberg replacement
- Bind recovery attempts to the source, target, staging, role, and transformation contract
- Recover ambiguous Iceberg CTAS and overwrite responses through exact query history
- Poll active Iceberg publications every five seconds for up to 900 seconds by
  default and accept a positive target-level
  `db_conn.iceberg_query_history_poll_timeout_seconds` override
- Report query-history visibility and lookup failures as retryable ambiguity while
  preserving publication recovery state
- Replay ambiguous PartialSync transactions with the persisted range
- Reject transformed PartialSync staging rows with NULL or duplicate primary keys
  before publication
- Verify staged and published contents with row counts and deterministic fingerprints
- Advance replication state only after publication, metadata, grants, and cleanup finish
- Serialize Iceberg source streams, physical targets, and native conversion in
  one target-scoped recovery directory
- Apply the configured Snowflake role to FastSync connections
- Preserve every MariaDB JSON-alias root type, including arrays, scalars, and
  the distinction between JSON null and SQL `NULL`, as VARIANT on explicit
  Iceberg v3 routes
- Preserve PostgreSQL `hstore` values as VARIANT on explicit Iceberg v3 routes
- Preserve PostgreSQL composite primary-key order in Iceberg identifier fields
- Map Singer integer columns to `NUMBER(38,0)` on explicit Iceberg v3 routes
- Create and add managed Iceberg v3 approximate numeric columns as `DOUBLE` to
  preserve 64-bit range without changing native or fixed-point mappings
- Create and add managed Iceberg v3 string columns as `VARCHAR(134217728)`
- Create and add managed Iceberg v3 binary columns as `BINARY(67108864)`
- Preserve the existing native Snowflake FastSync publication path

**Native-to-Iceberg conversion**

- Add the `copy_native_to_iceberg` command for one imported Snowflake target table
- Create and recover conversion companions only as physical managed Iceberg v3
- Validate converted contents before optional Iceberg cutover
- Preserve supported grants during conversion
- Preserve direct table tags during conversion
- Preserve table and column comments during conversion
- Preserve nullability and primary-key order during conversion
- Preserve every representable source row during conversion, including
  duplicate primary-key values, without filtering, deduplication, or repair
- Require the current owning account role during conversion
- Retain the native table as a rollback point after Iceberg cutover
- Restore the native table name when Iceberg promotion fails safely
- Warn that Iceberg cutover and rollback require a controlled reader-and-writer
  outage while the primary table name is temporarily absent
- Reject conversion before copying when visible dependent streams, policies,
  direct column tags, secondary constraints, inbound foreign keys, defaults,
  identity columns, clustering, NULL primary-key values, or unsupported Iceberg
  types are present

**Fixes**

- Build PartialSync source and Snowflake predicates from structured, dialect-safe
  boundaries so dynamic values cannot alter the selected range
- Fetch Snowflake query results from result-set metadata when the connector
  cannot report a row count
- Execute unparameterized target-snowflake SQL containing literal `%` without parameter-binding errors
- Escape backslashes when re-emitting Snowflake comments and tag values during
  Iceberg replacement and conversion
- Preserve existing `TIMESTAMP_NTZ`, `TIMESTAMP_LTZ`, and `TIMESTAMP_TZ` columns
  when Singer schema evolution requests precision-qualified `TIMESTAMP_NTZ(6)`
  without suppressing replacement of non-timestamp columns
- Map PostgreSQL character, text, and fallback FastSync types to
  `VARCHAR(134217728)` for Snowflake staging and new targets
- Map MariaDB/MySQL character, text, blob, enum, and fallback FastSync types to
  `VARCHAR(134217728)` for Snowflake staging and new targets
- Widen compatible narrow native Snowflake PartialSync text columns to
  `VARCHAR(134217728)` before merge
- Create and add native target-snowflake string columns as
  `VARCHAR(134217728)`
- Leave compatible existing native target-snowflake string columns unchanged
  when only their declared width differs
- Escape backslashes in target-snowflake table-discovery string literals
- Quote Snowflake database and schema identifiers independently during managed
  Iceberg table discovery
- Reject unsupported direct FullSync and PartialSync source-target-format
  combinations before dispatch
- Validate a configured Snowflake role as a non-empty string during target
  import
- Reject missing, malformed, incomplete, or unknown Iceberg recovery state
  before cleanup or replication-state handoff can be skipped
- Report expected and actual row counts and non-sensitive fingerprints when
  Iceberg publication or conversion content verification fails

**Test hardening**

- Add a genuine MySQL 8 development source and Snowflake Iceberg CI route
- Cover exact target-snowflake table-format discovery for wildcard-like identifiers
- Cover Salesforce Iceberg configuration, Singer routing, and generated target runtime settings
- Cover MariaDB, MySQL, and PostgreSQL Singer, FullSync, and PartialSync into managed Iceberg v3
- Cover Iceberg publication selection and metadata safety
- Cover publication interruption recovery and state ordering
- Cover committed missing-target CTAS response loss without source replay
- Cover active-to-terminal CTAS recovery beyond the former 60-second
  query-history polling limit
- Cover transformed PartialSync key-integrity rejection before DML and across
  staged and submitted recovery boundaries
- Cover actionable query-history failure reporting without source replay,
  publication, finalization, or state handover
- Verify raw Iceberg primary-key identifier fields through Horizon metadata
- Cover native-to-Iceberg validation and cutover
- Cover native-to-Iceberg rollback and retry recovery, including interruption
  while the primary table name is absent
- Verify nested, null, empty, Unicode, escaped, and large VARIANT values on managed Iceberg v3
- Verify managed Iceberg v3 FullSync and PartialSync values larger than
  16,777,216 characters from PostgreSQL `TEXT` and MariaDB `LONGTEXT`
- Run Snowflake E2E groups serially, continue after an earlier test failure, and
  stop the remaining chain when the workflow is cancelled
- Fail the RDBMS Snowflake E2E jobs when required credentials are absent
- Trigger E2E when its workflow or validation scripts change

0.80.0 (2026-08-19; deleted)
----------------------------

The 0.80.0 release and tag were deleted. Every still-supported change from
0.80.0 is included in 0.81.0.

0.79.1 (2026-08-18)
--------------------

**Fixes**

- Advance idle PostgreSQL LOG_BASED bookmarks using committed database-local logical messages
- Allow target-acknowledged PostgreSQL LOG_BASED progress markers to advance replication-slot feedback
- Read PostgreSQL versions and WAL positions through one connection

**Test hardening**

**New tests**

- Verify marker emission and fallback when logical messages are unavailable or fail
- Verify each logical database receives its own marker and post-commit WAL boundary
- Reject stale, incomplete, foreign, and non-transactional markers as bookmark boundaries
- Verify bounded markers advance bookmarks without acknowledging unconfirmed state
- Verify continuous taps advance marker feedback only after target acknowledgement
- Skip invalid UTF-8 WAL payloads without advancing feedback
- Verify idle PostgreSQL runs advance state and confirmed slot feedback without emitting records

**Existing tests fixed**

- Enable `wal2json` in fresh PostgreSQL E2E source containers
- Exercise an actual unselected heartbeat update and assert that it emits no Singer record
- Verify version-specific WAL queries use the connector connection seam and one connection
- Update logical-replication harnesses for decoded marker payloads and state messages

0.79.0 (2026-08-10)
--------------------

**Fixes**

- Make MariaDB/PostgreSQL Snowflake PartialSync publication atomic by staging, copying, and transforming before one mark/merge/delete transaction
- Correct the Snowflake PartialSync `_SDC_DELETED_AT` hard-delete filter
- Preserve live Snowflake data when PartialSync fails
- Preserve replication state when PartialSync fails
- Publish explicit empty PartialSync ranges
- Preserve zero-valued PartialSync boundaries
- Treat an unresolved dynamic PartialSync boundary as a successful no-op
- Upload every Snowflake FullSync part before deleting local files
- Roll back Snowflake FullSync staging failures
- Clean encrypted FullSync temporary files
- Preserve the live Snowflake table until FullSync cutover
- Normalize primary keys only when FullSync creates a table
- Retry FullSync cleanup
- Retry FullSync grant application
- Withhold FullSync state until publication completes
- Grant each published Snowflake table explicitly instead of exposing a concurrent raw `_TEMP` table through `ALL TABLES IN SCHEMA`
- Serialize FastSync state updates across sibling processes
- Persist FastSync state with atomic replacement
- Apply file and directory `fsync` to FastSync state writes
- Preserve original FastSync state-file permissions
- Close PostgreSQL FullSync source connections after failure
- Close PostgreSQL primary-host bookmark connections after FullSync failure
- Close MariaDB PartialSync source connections after failure
- Close PostgreSQL PartialSync source connections after failure
- Stop native-to-Iceberg conversion from mutating source metadata
- Load the Iceberg replacement before renaming the live table
- Use `ALTER ICEBERG TABLE` when promoting an Iceberg replacement
- Recover safely from interrupted native-to-Iceberg renames
- Bound native-to-Iceberg state discovery in large schemas
- Preserve numeric precision during native-to-Iceberg conversion
- Normalize TIME values to Iceberg microsecond precision
- Normalize timestamp values to Iceberg microsecond precision
- Preserve quoted identifiers during native-to-Iceberg conversion
- Preserve primary-key order during native-to-Iceberg conversion
- Map only width-one MySQL/MariaDB `TINYINT` columns to Boolean, including `UNSIGNED` and `ZEROFILL` declarations
- Preserve empty strings in MySQL/MariaDB FastSync by quoting every non-NULL CSV field
- Preserve empty strings and other falsey non-NULL values in target-snowflake Singer CSV serialization
- Prevent PostgreSQL LOG_BASED sparse updates from clearing unchanged TOASTed values, including large JSON text
- Combine same-primary-key events within a target-snowflake batch
- Preserve explicit SQL `NULL` values in target-snowflake sparse updates
- Advance PostgreSQL LOG_BASED feedback to the minimum target-acknowledged LSN across streams
- Retain the previous safe LSN when target state is missing, unreadable, invalid, or regresses

**Dependencies**

- Extend the compatible `boto3` range to `<1.44`
- Update target-snowflake `boto3` to `1.43.62`
- Extend the compatible `pymongo` range to `<4.18`
- Update `sqlparse` to `0.5.5`
- Update `ujson` to `5.13.0`
- Update `joblib` to `1.5.3`
- Update `simplejson` to `4.1.1`
- Update `tzlocal` to `5.4.4`
- Update Ruff to `0.16.1`
- Update Pytest to `9.1.1`
- Update pytest-timer to `1.0`
- Update Pylint to `4.0.6`
- Update `actions/checkout` to `v7` for Docker image publication
- Update `frabert/replace-string-action` to `v2.5`
- Update `docker/login-action` to `v4`
- Update `docker/build-push-action` to `v7`

**Test hardening**

**New tests added; runtime code was correct**

- Confirm existing type mappings
- Confirm failure short-circuiting
- Confirm lock release
- Confirm bookmark handling
- Confirm state-error handling
- Confirm first-upload preservation
- Confirm MariaDB FullSync cleanup
- Confirm single-part cleanup

**New tests added; runtime code needed fixing**

- Cover atomic FullSync publication
- Cover atomic PartialSync publication
- Cover staging rollback
- Cover crash-safe state persistence
- Cover source cleanup
- Cover boundary values
- Cover CSV fidelity
- Cover `TINYINT` fidelity
- Cover native-to-Iceberg conversion
- Cover sparse TOAST updates
- Cover target-bounded WAL feedback
- Cover deterministic buffered interruption and restart replay

**Existing tests needed fixing; runtime code was correct**

- Repair PartialSync arguments
- Repair retry assertions
- Repair engine assertions
- Repair log assertions
- Repair source reset
- Repair schema isolation
- Repair temporary-file cleanup
- Repair log-file cleanup
- Repair route names
- Repair profiling expectations
- Repair optional-credential handling

**Existing tests and runtime code needed fixing**

- Correct publication-order assertions and behavior
- Correct soft-delete assertions and behavior
- Correct hard-delete assertions and behavior
- Correct boundary assertions and behavior
- Correct COPY SQL assertions and behavior
- Correct grant SQL assertions and behavior
- Correct NULL and empty-string fixtures and behavior
- Correct `TINYINT` fixtures and behavior
- Correct FullSync lifecycle expectations and behavior
- Correct complete-row comparisons and behavior
- Correct exact-state assertions and behavior

**CI and development**

- Run target-snowflake unit tests in GitHub CI
- Run PostgreSQL stream-buffer recovery E2E in GitHub CI
- Keep credentialed Snowflake integration tests manual
- Paginate changed-file detection so large pull requests cannot silently skip tests
- Run lint checks when changed-file detection fails
- Run unit tests when changed-file detection fails
- Run E2E tests when changed-file detection fails
- Make documentation validation a required publish step
- Apply the same strict documentation checks in the publishing script
- Condense repository guidance
- Make the `dev-project` Docker environment the default for development
- Make the `dev-project` Docker environment the default for verification

**Documentation**

- Rewrite the README around support, prerequisites, defaults, impact, recovery, and verification
- Rewrite the contribution guide around the supported development and validation workflow
- Rewrite operator documentation around supported behavior and recovery
- Rewrite connector documentation around supported behavior and recovery
- Mark MariaDB and PostgreSQL sources as available
- Mark PostgreSQL and Snowflake targets as available
- Mark other sources, including Snowflake, experimental
- Mark other targets experimental
- Distinguish connector availability from packaging
- Document supported source-to-target routes
- Document Singer capability per connector
- Document FastSync capability per connector
- Document Singer-created Snowflake Iceberg tables
- Document native-to-Iceberg conversion
- Document native-to-Iceberg cutover privileges
- Document native-to-Iceberg metadata limits
- Document that FastSync is unavailable for Iceberg tables
- Document that PartialSync is unavailable for Iceberg tables
- Add submenu links for every connector
- Allow documentation sidebar sections to expand independently
- Add a collapse-all sidebar control
- Validate embedded documentation YAML
- Validate documented CLI references against the implementation
- Validate documented schema references against the implementation
- Validate documented packaged-connector references against the implementation
- Lint the documentation checker
- Add unit tests for the documentation checker
- Run strict Sphinx builds after documentation validation

0.78.0 (2026-08-05)
-------------------

**Connector updates**

- `pipelinewise-tap-mixpanel` from `1.7.1` to `1.7.2`
    - Restore `mp_reserved_insert_id` as the export stream key property so newly discovered taps pass primary-key validation
    - Respect `denest_properties=false` during discovery so dynamic Mixpanel properties remain nested
- Embedded `tap-mysql`
    - Preserve valid ISO date-time strings and emit invalid MySQL and MariaDB date-time values as `null` across FULL_TABLE, INCREMENTAL, and LOG_BASED replication
    - Include `_sdc_deleted_at` in LOG_BASED schema messages before emitting records

**Data-diff checks**

- Add data-diff: bounded aggregate reconciliation between source tables and their PostgreSQL or Snowflake replicas. Checks are declared per table in the tap YAML and stored as versioned definitions; a configuration change creates a new revision rather than overwriting the previous configuration
- Add check types `schema_compatibility`, `row_count`, `distinct_key_count`, `null_key_count`, `duplicate_key_count`, `min_key`, `max_key`, and the experimental `row_checksum`
- Add CLI commands `list_data_diff_checks`, `run_data_diff_checks`, and `rerun_data_diff_check`
- Add supported routes MySQL/MariaDB and PostgreSQL sources to PostgreSQL and Snowflake targets
- Add timestamp coverage tracking: `verified_through` advances only over a contiguous union of passing windows, and a failed or missing window blocks it until remediated
- Add remediation: `rerun_data_diff_check` re-runs an exact failed window and links the new attempt to the original run through `rerun_of_run_id`
- Add source safety: read-only transactions, per-query `statement_timeout`, and a preflight that blocks a check whose source table is large and has no index leading with the timestamp column. No source rows are stored. Persisted results are aggregate values and operational evidence; `min_key` and `max_key` retain boundary key values when enabled
- Add monitoring views `dd_current_coverage` and `dd_remediation_history`
- A check window must be at least as wide as its cadence, or the time between windows is never verified and coverage stays `BLOCKED`. The shipped examples use a 12-hour window on a 6-hour cadence so consecutive windows overlap
- An interrupted check is recorded as `ERROR` so its window stays retryable, including on `SIGTERM` and `SIGINT`. An attempt abandoned by a killed worker is retired at the start of the next invocation, before the scheduler reads the latest slot and across every slot and trigger, so a `RUNNING` row cannot hide the slot it belongs to
- The source preflight validates that a timestamp index is actually usable: a partial, expression, invalid, still-building, hash or BRIN index, or a MySQL `INVISIBLE` / MariaDB `IGNORED` one the planner refuses, is recorded as evidence but does not satisfy the check. Table size counts each partition once and treats absent statistics as unknown rather than empty, so a freshly loaded table cannot pass by reporting zero rows
- The preflight is persisted before either aggregate query runs, together with the table size, row limit and index verdict it decided from, so a `PASS` remains auditable
- `frequency` must be a crontab expression, validated at import. One unschedulable check is reported as `ERROR` without aborting the rest of the batch
- Covered by unit and end-to-end tests across all four supported routes, including mismatch detection, remediation, cross-dialect checksum normalization, source preflight decisions, and interrupted-run handling

**Backend database**

- Add `backend_db` to `config.yml`: a dedicated PostgreSQL operational database for definitions, schedules, preflights, run evidence, and coverage. It is independent of every source and target connection
- Add Alembic migrations, applied automatically on `import_config`. `alembic`, `croniter`, and `SQLAlchemy` are pinned like every other dependency, so migration and scheduling behaviour cannot change without a PipelineWise release
- `backend_db` is what enables data-diff. Without it, `import_config` logs a warning and ignores every `data_diff` block instead of failing, so replication imports and runs unaffected
- Replication never reads the backend database, so an outage there pauses reconciliation only. `import_config` does still fail while a configured backend is unreachable, because it persists definitions as its final step
- `backend_db.ddl_user` and `backend_db.ddl_password` are required. Migrations run as this role, which owns the schema and grants the application user DML only, so a compromised pipeline cannot alter the schema. Set them to the same values as `user`/`password` to run migrations as the application user
- A configured `backend_db.sslmode` applies to both the application and the migration connection, so the schema-altering role is encrypted on the same terms as everything else

**Alerts**

- Add data-diff failure alerts through the existing alert handlers. One alert per failed check per window, carrying the check name, window boundaries, and the run ID needed to remediate it
- Data-diff alerts honour a tap's `slack_alert_channel` and `send_alert`, so the team owning the replication receives the alerts for its checks

**Development environment**

- Add a `pipelinewise-backend-db` service to the dev environment, with its own database and two distinct roles, so every end-to-end run exercises the DDL/application privilege split rather than assuming it. It is not a replication target
- Add a CI step validating `dev-project/pipelinewise-config`
- Run the `tap-mysql` and `tap-postgres` unit coverage gates in connector CI on Python 3.12; migrate the MySQL unit and integration suites from Nose to Pytest
- Refresh the dev MariaDB TLS certificate bundle, replacing the expired server certificate so the local source works with mandatory TLS

**Fixes**

- Fix MySQL/MariaDB FastSync mapping malformed `date`, `datetime`, and `timestamp` values to NULL. The old guard only caught `0000-00-00 00:00:00`; zero years, out-of-range months, and invalid days could be rejected or silently altered by the target
- Fix the VictorOps alert handler failing to send **any** alert that carried an exception, which includes every tap and fast-sync failure. The exception object was placed in the request body unserialised, so `json.dumps` raised `TypeError` before the request was sent
- Fix the VictorOps alert handler having no request timeout, so an unresponsive endpoint stalled the run that was trying to report a failure
- Document that the VictorOps handler has only ever been exercised against a mocked endpoint, and that every alert goes to the single configured `routing_key` with no per-tap equivalent of `slack_alert_channel`
- Fix `reset_state` unit tests overwriting tracked fixture files with random data, leaving the working tree dirty after every run
- Fix `assert_resync_tables_success` asserting a profiling file named for the pre-rename `sync_tables` command, so end-to-end resync tests failed whenever profiling was enabled
- Fix two end-to-end teardown defects that orphaned a Snowflake schema on every run: one schema DROP was sent to PostgreSQL instead of Snowflake, and the replica taps' `_2` schema was never dropped. The stale-schema safety net also built a `PPW_E2E_TAP_TAP_<TYPE>_%` pattern that matched nothing
- Fix the `hard_delete`/`add_metadata_columns` table in `docs/user_guide/metadata_columns.rst` silently losing its last row. A `.. deprecated::` directive placed between rows ended the `list-table`, so the published table documented three of the four setting combinations with no build warning
- Fix documented bold text rendering with a synthesized face, by requesting weight 700 of the Comfortaa webfont rather than only the default weight
- Fix `dev-project` changes skipping every CI test job. `ci_check_no_file_changes.sh` matched only python and docs paths, so a config-only edit reported no relevant changes and every downstream job was skipped

**Tests added for existing behaviour**

- `tests/units/cli/test_alert_sender.py` — the VictorOps handler with an alert that carries an exception, the path that was silently failing for every tap failure, and that its request is time-bounded
- `tests/units/cli/test_reset_state.py` — reworked onto a temporary copy of its fixtures, with `tearDown` restoring the patched `cli` module globals so they cannot leak into other test modules
- `tests/units/cli/test_data_diff_extension.py` — the existing tap and config JSON schemas still validate, still reject unknown keys, and `Config.save()` keeps the extension out of every generated connector JSON, so a `data_diff` block cannot reach a singer connector
- `tests/units/fastsync/commons/test_fastsync_tap_mysql.py` — `get_table_columns` had no coverage, so the invalid-date guard above was untested. Now pins each rejected class (zero year, month outside 1-12, day zero, day past the month's end), that an invalid value is nulled rather than its row dropped, and that `date` columns are cast to the caller's target type

0.77.0 (2026-07-16)
-------------------
- Rename CLI command `sync_tables` to `fast_sync` (`sync_tables` remains as a backward-compatible alias)
- Remove Redshift and BigQuery target connectors (TARGET_REDSHIFT, TARGET_BIGQUERY)
- Remove BigQuery SQL flavor from FastSync transform utilities
- Bump `PyMySQL` from `0.7.11` to `1.1.2`
- Bump `ujson` from `5.12.0` to `5.12.1`
- Add `AGENTS.md` with AI coding agent instructions, architecture overview, and documentation maintenance guidelines
- Add `docs/user_guide/troubleshooting.rst`: comprehensive troubleshooting guide (replication tips, MySQL/PostgreSQL/FastSync errors, diagnostics)
- Rewrite `docs/concept/fastsync.rst`: reframe FastSync as an optimization engine with FullSync and PartialSync components, document `sync_start_from` (defined PartialSync), auto-selection criteria
- Rewrite `docs/user_guide/yaml_config.rst`: full YAML configuration reference (config.yml, tap, and target structure)
- Update `docs/concept/replication_methods.rst`: remove FastSync from replication methods list, add seealso cross-reference
- Update `docs/user_guide/cli.rst`: add `fast_sync` and `partial_sync_table` command documentation, environment variables section, enhanced descriptions for `stop_tap`, `discover_tap`, `validate`, and `reset_state`
- Update `docs/user_guide/resync.rst`: add FastSync tip box, clarify `sync_start_from` behavior, update command examples
- Update `docs/user_guide/partial_sync.rst`: add text descriptions for all cases, add FastSync mechanism note
- Fix documentation errors: PostgreSQL tap copy-paste issues, Slack tap references, MongoDB YAML code blocks, `sync_start_from` typos in MySQL/PostgreSQL connector docs
- Update `docs/installation_guide/installation.rst`: standardize connector install commands to `make` syntax
- Update `docs/project/licenses.rst`: add target-redshift and target-bigquery entries
- Add tap-snowflake to connector visual gallery in `docs/connectors/taps.rst`

0.76.7 (2026-06-18)
-------------------
- Bump `zenpy` from `2.0.0` to `2.0.57` to restore Python 3.12 compatibility
- Fix `'CustomFieldOption' object is not subscriptable` by accessing `o.value` instead of `o['value']` for custom field options
- Fix `Zenpy.__init__() got an unexpected keyword argument 'ratelimit'` by renaming to `proactive_ratelimit`
- Fix test suite: replace deprecated `failUnlessRaises` with `assertRaises`, update `get_session` assertions, fix stdout capture to use `BytesIO`

0.76.6 (2026-06-08)
-------------------
- Revert `zenpy` in `tap-zendesk` to `2.0.0`

0.76.5 (2026-05-20)
-------------------
- Update zendesk retry strategy

0.76.4 (2026-05-19)
-------------------
- Fix session http_adapter_kwargs in tap-zendesk

0.76.3 (2026-05-19)
-------------------
- Fix session creation in tap-zendesk

0.76.2 (2026-05-19)
-------------------
- Add retry for tap-zendesk if it fails by http error 502

0.76.1 (2026-04-30)
-------------------
- Bump `requests` to `2.33.1`
- Update `tap-salesforce` for Python 3.12

0.76.0 (2026-04-16)
-------------------
- Updates for Python 3.12

0.75.0 (2026-04-07)
-------------------
- `pipelinewise-tap-postgres` from `2.1.0` to `2.2.0`
    - Use wal2json non-row messages to detect that wal has moved on.

0.74.4 (2026-03-30)
-------------------
- Better handling of CSV bulk upload to Snowflake during Full and Partial sync

0.74.3 (2026-02-26)
-------------------
- `pipelinewise-target-snowflake` from `2.5.1` to `2.5.2`
    - Support creating new Iceberg tables for pure Singer replications

0.74.2 (2026-02-25)
-------------------
- `pipelinewise-target-snowflake` from `2.5.0` to `2.5.1`
    - Support schema changes on existing Iceberg tables

0.74.0 (2026-02-10)
-------------------
- `pipelinewise-target-snowflake` from `2.4.1` to `2.5.0`
    - Add utility to migrate Native tables to Iceberg tables.
    - Support updating data in Iceberg tables

0.73.2 (2026-02-06)
-------------------
- Upgrade tap-github to 1.2.0 with enhanced rate limit handling
- Fix `target-snowflake` crash when schema properties have no `type` (affecting Salesforce history streams like `LeadHistory` and `OpportunityFieldHistory`)
- Bump `pipelinewise-target-snowflake` from `2.4.0` to `2.4.1`

0.73.1 (2025-09-16)
-------------------
- Bump tap-jira version

0.73.0 (2025-08-07)
-------------------
- Pair key authentication in target Snowflake

0.72.3 (2025-07-28)
-------------------
- [HANDL-9246] Fix pagination in tap-twilio call summaries

0.72.2 (2025-07-15)
-------------------
- Using `python:3.10-slim-bullseye` in Dockerfile and Dockerfile.barebone

0.72.1 (2025-07-15)
-------------------
- Bump Python version in barebone docker image from `3.8` to `3.10`

0.72.0 (2025-06-27)
-------------------
- Add twilio voice insights to twilio-tap

0.71.0 (2025-06-10)
-------------------
- bump snowflake-connector-python[pandas] from `3.0.4` to `3.15.0`

0.70.0 (2025-06-10)
-------------------
- Replace pkg_resource with importlib.metadata
- Increase timeout to 6 minutes for e2e tests
- bump psycopg2-binary from 2.9.5 to 2.9.10

0.69.2 (2025-05-20)
-------------------
- Upgrade tap-snowflake Python library

0.69.1 (2025-05-01)
-------------------
- Fix typo in config schema

0.69.0 (2025-04-29)
-------------------
- Add `reset_state` command for MySQL taps

0.68.0 (2025-01-10)
-------------------
- Bump `requests` from `2.20.0` to `2.32.2` in `/singer-connectors/tap-github`
- Add `reset_state` command for PG taps

0.67.0 (2024-11-19)
-------------------
- Fix map date column to correct Postgres type
- New argument for sync tables to select replication method

0.66.1 (2024-10-31)
-------------------
- Bug fix for partial sync multiprocessing


0.66.0 (2024-10-11)
-------------------
- Bump programming language to Python 3.10
- Bump `ansible-core` from `2.11.8` to `2.17.5`
- Bump `tzlocal` from `2.1.*` to `4.0.2` in `tap-mongodb`
- Bump `tzlocal` from `2.1` to `4.0.2` in `tap-mysql`
- Bump `pipelinewise-singer-python` from `1.*` to `2.*` in `target-postgres`
- Bump `pipelinewise-singer-python` from `1.*` to `2.*` in `target-snowflake`


0.65.3 (2024-09-13)
-------------------
- Bump `zenpy` in `tap-zendesk` from `2.0.0` to `2.0.52`

0.65.2 (2024-09-05)
-------------------
- Pin tap-zendesk to v1.2.1

0.65.0 (2024-08-27)
-------------------
- Remove FastSync for target Redshift
- Remove FastSync for target Bigquery
- Incorporate used singer connectors into main codebase
- Reduce testing codebase
- Simplify Makefile

0.64.1 (2024-07-25)
-------------------
- Remove row count check in `sync_tables` for `tap_mysql` and `tap_postgres`

0.64.0 (2024-07-19)
-------------------
- Update `sync_tables` and `import_config` commands
  - new optional config setting for source tables size checking
  - checking the size of source tables in `tap_mysql` and `tap_postgres` to `target_snowflake` and failing fast sync
    if the size is not allowed
  - added `--force` argument for `sync_tables` command to ignore size checking

0.63.0 (2024-07-08)
---------------------
- Bump `pipelinewise-tap-jira`from `2.0.1` to `2.2.0`
- Bump `jinja2`from `3.0.2` to `3.1.2`
- Update Github Actions

0.60.2b1 (2024-06-12)
---------------------
- Bump `pymongo`from `4.7.3` to `3.13.0`

0.60.1 (2024-06-12)
-------------------
- Bump `pymongo`from `3.12.3` to `4.7.3`

0.60.0 (2024-05-10)
-------------------
- Bump `pipelinewise-tap-mysql`from `1.5.6` to `1.6.0`
- Attempt SSL for MariaDB and PG sources as Preferred connection method

0.58.3 (2023-11-28)
-------------------
- Bump `pipelinewise-tap-kafka`from `8.2.0` to `8.2.1`

0.58.2 (2023-11-20)
-------------------
- Bump `pipelinewise-tap-kafka`from `8.1.0` to `8.2.0`

0.58.1 (2023-10-09)
-------------------
- Bump `pipelinewise-tap-github`from `1.1.0` to `1.1.1`

0.58.0 (2023-10-04)
-------------------
- Bump `pipelinewise-tap-github`from `1.0.3` to `1.1.0`
- Bump `joblib`from `1.2.0` to `1.3.2`

0.57.0 (2023-08-09)
-------------------

- Bump `pipelinewise-tap-kafka`from `8.0.0` to `8.1.0`
- Update dependencies

0.56.0 (2023-08-09)
-------------------

- Bump `pipelinewise-target-snowflake`from `2.2.0` to `2.3.0`
- Update dependencies

0.55.0 (2023-07-25)
-------------------

- Bump `pipelinewise-tap-mysql`from `1.5.4` to `1.5.5`
- Support for dynamic values in defined partial sync

0.54.0 (2023-07-04)
-------------------

- Add support for the new limit config in `tap-postgres`
- Bump pipelinewise_tap_s3_csv from `3.0.0` to `3.0.1`
- Bump pipelinewise-tap-postgres from `1.8.4` to `2.1.0`
- Bugfix replication slot creation in partial sync

0.53.4 (2023-06-22)
-------------------

- Bugfix for trigger unwanted tables syncing trigger
- Bugfix for building `wal2json` in PostgreSQL Docker image
- Bump `pipelinewise-tap-mysql` from `1.5.3` to `1.5.4`

0.53.3 (2023-05-16)
-------------------

- Bugfix for removing pid file in stop_tap command

0.53.2 (2023-04-25)
-------------------

- Bump `pipelinewise-tap-mysql` from `1.5.2` to `1.5.3` to mitigate bug in MariaDB 10.6.12

0.53.1 (2023-04-21)
-------------------

- Rollback `snowflake-connector-python` from `2.8.2` to `2.7.6`

0.53.0 (2023-04-13)
-------------------

- Bugfix for renaming log files when stopping the tap
- Bump `snowflake-connector-python` from `2.7.6` to `2.8.2`
- Remove `tap-adwords`

0.52.2 (2023-03-20)
-------------------

- Bump `pipelinewise-tap-slack` from `1.1.0` to `1.1.1`

0.52.1 (2023-02-22)
-------------------

- Extend silentremove to support deleting folders
- Bugfix for selected fastsync tables
- Bugfix for graceful exit

0.52.0 (2023-02-02)
-------------------

- Bump `tap-s3-csv` from `2.0.0` to `3.0.0`
- Implement Defined Partial Sync for `MariaDB` and `Postgres` to `SnowFlake`

0.51.0 (2022-12-10)
-------------------

- Drop `pipelinewise-tap-postgres` from `2.0.0` to `1.8.4`:
  - wal2json format version 2 causing issues on older Postgres servers

- Bump `pipelinewise-tap-kafka` from `7.1.2` to `8.0.0`
  - Switch from `subscribe` to `assign` for better initial offset control
  - Implement specifying partitions in configuration

0.50.0 (2022-12-05)
-------------------

- Bump `pipelinewise-tap-postgres` from `1.8.4` to `2.0.0`:
  - Use wal2json format version 2

- Bump `psycopg2-binary` from `2.8.6` to `2.9.5`

0.49.0 (2022-10-27)
-------------------
- Added `taps` option for `import` command to make it possible for importing specific taps.

0.48.7 (2022-10-19)
-------------------

- Bump `pipelinewise-tap-kafka` from `7.1.0` to `7.1.2`
  - Introducing the use of the seek method to reset the source partition offsets at the start of a run

0.48.6 (2022-10-06)
-------------------

- Bump `joblib` from `1.1.0` to `1.2.0`
- Bugfix for closing `MySQL`/`MariaDB` conenctions in `FastSync`
- Removing `FastSync` from `s3-csv` and using only `singer`

0.48.5 (2022-09-22)
-------------------

- Partial sync will now create table in target if it doesn't exist. [#1014](https://github.com/transferwise/pipelinewise/pull/1014)

0.48.4 (2022-09-09)
-------------------

- Bump `pipelinewise-tap-postgres` from `1.8.3` to `1.8.4`.

0.48.3 (2022-09-08)
-------------------

- Refactor partialsync to use merge (#1010)

0.48.2 (2022-09-01)
-------------------

- Bump `pipelinewise-tap-mysql` from `1.5.1` to `1.5.2`.

0.48.1 (2022-07-21)
-------------------

- Partial sync bug fixes for selected tables and space in the name of table and values

0.48.0 (2022-07-14)
-------------------

- Bump `pipelinewise-tap-kakfa` from `7.0.0` to `7.1.0`.

0.47.1 (2022-07-08)
-------------------

- Partial sync bug fix for `start` and `end` values

0.47.0 (2022-07-07)
-------------------

- Bump `ujson` from  `5.3.0` to `5.4.0`
- Partial sync for `MariaDB` and `Postgres`

0.46.0 (2022-06-14)
-------------------

- Bump `target-s3-csv` to `2.0.0`
- Allow non-x86 architectures for dev-project
- Rename .env to .env.template
- [CI][Fix] Linting and unit testing not running for external PRs
- Bump `ujson` from `5.1.0` to `5.3.0`

0.45.0 (2022-05-12)
-------------------

- Bump `target-snowflake` to `2.2.0`

0.44.0 (2022-05-05)
-------------------

- Bump `target-snowflake` to `2.1.0`

0.43.1 (2022-04-11)
-------------------

*Fixes*
- Patch target-snowflake.
- Bump dependencies


0.43.0 (2022-04-07)
-------------------

*Breaking changes*
- Bump `tap-kafka` to `7.0.0`
- Drop not null constraints on Snowflake tables PK columns.

*Added*
- Send failure alerts to slack channel defined in tap, `slack_alert_channel`
- Backup state file before tap starting

*Fixes*
- Patch tap-mysql to `1.5.1`
- Don't use log files to check tap status before starting it.
- Change to e2e tests structure

0.42.1 (2022-03-17)
-------------------
- Bump `tap-kafka` to `6.0.0`

0.42.0 (2022-03-17)
-------------------
- Allow non-default configuration directory
- Improved OS signal handling for graceful termination
- Relax limit on split_file_max_chunks
- Make tap-mysql-fastsync compatible with MySQL 8
- Fixed failing pg-to-pg fastsync on empty tables
- Replace `ansible` with `ansible-core`
- Bump `tap-postgres` to `1.8.3`
- Bump `tap-snowflake` to `3.0.0`
- Check singer connectors installable for Python 3.7 3.8 3.9
- Support log_based using GTID for MySQL and Mariadb

0.41.0 (2022-02-10)
-------------------

- Dropped support for python 3.6
- Bump `ujson` from `4.3.0` to `5.1.0`
- Bump `pipelinewise-tap-s3-csv` to `2.0.0`
- Fix for config json files
- Fix: e2e tests fail when SF credentials are not present

0.40.0 (2022-01-27)
-------------------
- Bump `pipelinewise-tap-kafka` from `5.0.1` to `5.1.0`

0.39.1 (2022-01-26)
-------------------
- Bump `pipelinewise-tap-kafka` from `5.0.0` to `5.0.1`

0.39.0 (2022-01-25)
-------------------
- Bump `pipelinewise-tap-kafka` from `4.0.1` to `5.0.0`
- Bump `pipelinewise-target-bigquery` from `1.1.1` to `1.2.0`
- Bump `pipelinewise-transform-field` from `2.2.0` to `2.3.0`
- Prevent usage of extended transformation feature when FastSync exists
- Fixed fastsync from postgres to bigquery
- Fixed an issue when `SplitGzipFile` doesn't work with binary mode

0.38.0 (2022-01-14)
-------------------
- MySQL tap now connects to replica instance during fastsync if credentials are provided
- Added fastsync support for MongoDB Atlas
- Docker base image to Python 3.8
- Bump `pyyaml` from `5.4.1` to `6.0`
- Bump `pipelinewise-target-snowflake` from `1.14.1` to `1.15.0`
- Bump `pipelinewise-tap-s3-csv` from `1.2.2` to `1.2.3`
- Bump `pipelinewise-tap-postgres` from `1.8.1` to `1.8.2`

0.37.2 (2021-12-10)
-------------------
- Bump `pipelinewise-tap-github` from `1.0.2` to `1.0.3`


0.37.1 (2021-12-10)
-------------------
- Make a postfix for Snowflake schemas in end-to-end tests.
- Bump `google-cloud-bigquery` from `1.24.0` to `2.31.0` ([Changelog](https://github.com/googleapis/python-bigquery/blob/main/CHANGELOG.md#2310-2021-11-24))


0.37.0 (2021-11-19)
-------------------

*New*
- Added cleanup method for state file.
- Bump `pytest-cov` from `2.12.1` to `3.0.0` ([Changelog](https://github.com/pytest-dev/pytest-cov/blob/master/CHANGELOG.rst#300-2021-10-04))
- Bump `joblib` from `1.0.0` to `1.1.0`
- Bump `flake8` from `3.9.2` to `4.0.1`
- Bump `jinja2` from `3.0.1` to `3.0.2`
- Bump `python-dotenv` from `0.19.0` to `0.19.1`
- Bump `target-snowflake` from `1.14.0` to `1.14.1`
- Bump `ansible` from `4.4.0` to `4.7.0`
- Bump `pytest` from `6.2.4` to `6.2.5`

*Changes*
- Fully migrate CI to Github Actions.
- Update `ujson` requirement from `==4.1.*` to `>=4.1,<4.3`
- Update `tzlocal` requirement from `<2.2,>=2.0` to `>=2.0,<4.1`

*Fixes*
- Make process in docker-compose file.
- proc.info parsing in a case cmdline is None!


0.36.0 (2021-09-30)
-------------------

*New*
- Add new transformation type: **MASK-STRING-SKIP-ENDS**
- Bump `pipelinewise-target-snowflake` from `1.13.1` to `1.14.0` ([Changelog](https://github.com/transferwise/pipelinewise-target-snowflake/blob/master/CHANGELOG.md#1140-2021-09-30))
    - Support `date` property format
    - Don't log record on failure to avoind exposing data

*Changes*
- Use Makefile for installation
- Enforce PEP8

*Fixes*
- Dates out of range (with year > 9999) in FastSync from PG.
- Bump `pipelinewise-tap-postgres` from `1.8.0` to `1.8.1` ([Changelog](https://github.com/transferwise/pipelinewise-tap-postgres/blob/master/CHANGELOG.md#181-2021-09-23))
    -  LOG_BASED: Handle dates with year > 9999.
    -  INCREMENTAL & FULL_TABLE: Avoid processing timestamps arrays as timestamp

- `Decimal` not JSON serializable in FastSync MongoDB
- Don't use non-existent FastSync for MongoDB-Redshift pipelines.


0.35.2 (2021-08-17)
-------------------
- Bump `pipelinewise-tap-github` from `1.0.1` to `1.0.2`
- Update a few vulnerable or outdated dependencies to latest

0.35.1 (2021-08-13)
-------------------
- Bump `pipelinewise-tap-github` from `1.0.0` to `1.0.1`
- Bump `pipelinewise-tap-kafka` from `4.0.0` to `4.0.1`
- Bump `tap-jira` from `2.0.0` to `2.0.1`
- Bump `pipelinewise-target-s3-csv` from `1.4.0` to `1.5.0`

0.35.0 (2021-08-04)
-------------------
- Support `"none"` as a value for `--connectors` in `install.sh` script to install a stripped down Pipelinewise without any connectors.
- Optimize Dockerfile
- Do not log invalid json objects if they fail validation against json schema.
- Replace `github-tap` with fork `pipelinewise-tap-github` version `1.0.0`
- Add schema validation for github tap
- Increase batch_size_rows from 1M to 5M
- Increase split_file_chunk_size_mb from 2500 to 5000
- Add latest tag to docker image
- Bump `pipelinewise-tap-s3-csv` from `1.2.1` to `1.2.2`
- Update pymongo requirement from `<3.12,>=3.10` to `>=3.10,<3.13`

0.34.1 (2021-07-15)
-------------------
- Bump `pipelinewise-target-snowflake` from `1.13.0` to `1.13.1`
    - Fixed an issue with S3 metadata required for decryption not being included in archived load files
- Fixed an issue in fastsync to BigQuery data type mapping
- Add `location` config parameter to fastsync to BigQuery

0.34.0 (2021-06-24)
-------------------
- Add `split_large_files` option to FastSync target-snowflake to load large files in parallel into Snowflake
- Add `archive_load_files` option to FastSync target-snwoflake to archive load files on S3
- Bump `pipelinewise-tap-postgres` from `1.7.1` to `1.8.0`
    - Add discovering of partitioned table
- Bump `pipelinewise-target-snowflake` from `1.12.0` to `1.13.0`
    - Add `archive_load_files` parameter to optionally archive load files on S3

0.33.0 (2021-04-12)
-------------------

- Add `batch_wait_limit_seconds` option to every tap/target combination
- Bump `pipelinewise-target-snowflake` from `1.11.1` to `1.12.0`
    - Add `batch_wait_limit_seconds` option
- Bump `pipelinewise-tap-mysql` from `1.4.2` to `1.4.3`
- Bump a few vulnerable and security outdated packages

0.32.1 (2021-03-26)
-------------------

- Bump `pipelinewise-target-snowflake` from `1.11.0` to `1.11.1`

0.32.0 (2021-03-22)
-------------------

- Add transformation validation post import check to detect and deny load time transformations that's changing data types
- Fixed an issue when fastsync to Postgres and Snowflake were failing if multiple load time transformations defined on the same column
- Fixed an issue when fastsync not using unique file names and causing table name collision in the target database
- Bump `pipelinewise-tap-mysql` from `1.4.0` to `1.4.2`
    - Fixed an issue when data sometimes lost during `LOG_BASED` replication
- Bump `pipelinewise-tap-twilio` from `1.1.1` to `1.1.2`
    - Fix missing elements for streams without ordered response
- Bump `pipelinewsie-target-snowflake` from `1.10.1` to `1.11.0`

0.31.1 (2021-02-26)
-------------------

- Add support for AWS profile based authentication to FastSync tap-s3-csv.

0.31.0 (2021-02-23)
-------------------

- Update TransferWise references to Wise
- Bump `pipelinewise-tap-twilio` to `1.1.1`
- Bump `psycopg-binary` from `2.8.5` to `2.8.6`

0.30.0 (2021-01-22)
-------------------

- Drop postgres replication slot in case of full re-sync of a tap
- Add `fastsync_parallelism` optional parameter to customize the number of cores to use for parallelisation in FastSync
- Bump `pipelinewise-tap-twilio` to `1.0.2`

0.29.0 (2021-01-13)
-------------------

- Add tap-twilio

0.28.1 (2021-01-12)
-------------------

- patch `pipelinewise-tap-snowflake`
- Bumping dependencies of Pipelinewise

0.28.0 (2021-01-08)
-------------------

**New**
- Support environement variables in tap yaml files and rendering them with jinja2 template.

**Fixes**
- bump pipelinewise-target-snowflake to 1.10.1
- Map Mysql's `tinyint(1) unsigned` column type to targets' number column type
- Bumping dependencies of Pipelinewise
- Detect the copyright year dynamically

0.27.0 (2020-12-04)
-------------------

- Bumping `snowflake-connector-python` across all componenets that uses to `2.3.6`
- Tagging all queries issues to Snowflake by FastSync Snowflake and singer target-snowflake.
- Add ssl support to mongodump in FastSync mongodb.
- Add support for MySQL spatial types.

- Fix issues build PPW docker images
- Update documentation.


0.26.0 (2020-10-30)
-------------------

- Add tap-mixpanel
- Bump `joblib` to 0.16.0 to fix some issues when running on python 3.8

0.25.0 (2020-10-23)
-------------------

- Add `--profiler` optional parameter to pipelinewise commands
- Use `--debug` logging in every subprocess
- Fixed an issue when fastsync not extracting NULL characters correctly from MySQL

**Tap Postgres**
- Bump `pipelinewise-tap-postgres` to 1.7.1
    - Parse data from json(b) when converting a row to a record message in log based replication method.

**Tap MySQL**
- Bump `pipelinewise-tap-mysql` to 1.3.8
    - Fix mapping bit to boolean values

**Tap Slack**
- Bump `pipelinewise-tap-slack` to 1.1.0
    - Extract user profiles from `users.list` API endpoint
    - Extract message attachments from `conversations.history` API endpoint
    - Fixed an issue when incremental bookmarks were not sent correctly in the `STATE` messages

0.24.1 (2020-10-02)
-------------------

- Exit as failure when another instance of the tap is running or the tap is not enabled

**Tap Slack**
- Bump `pipelinewise-tap-slack` to 1.0.1
    - Fixed an issue when `thread_ts` values were not populated correctly in `messages` and `threads` streams

0.24.0 (2020-10-01)
-------------------

- Add tap-slack
- Add tap-shopify

**Tap MongoDB**
- Bump `pipelinewise-tap-mongodb` to 1.2.0
    - Add support for SRV urls

0.23.0 (2020-09-25)
-------------------

- Fixed an issue when missing empty breadcrumb in tap properties file didn't raise an exception
- Add option to build docker images only with selected tap and target connectors

**Tap Postgres**
- Bump `pipelinewise-tap-postgres` to 1.7.0
    - Option to enable SSL mode
    - Fixed an issue when timestamps out of the ISO-8601 range caused some failures
    - Fixed an issue when when postgres replication slot name not generated correctly and contained invalid characters

**Target Postgres**
- Bump `pipelinewise-target-postgres` to 2.1.0
    - Option to enable SSL mode

0.22.1 (2020-09-10)
-------------------

**Tap MySQL**
- Bump `pipelinewise-tap-mysql` to 1.3.7
    - Fixed an issue when `tap-mysql` was logging every extracted record on INFO level
    - Fixed an issue when `TIME` column types replaced the whole record

**Target S3 CSV**
- Bump `pipelinewise-target-s3-csv` to 1.4.0
    - Fixed an issue when `target-s3-csv` created temp files in system `/tmp` instead of PPW specific `~/.pipelinewise/tmp`

0.22.0 (2020-08-28)
-------------------

**FastSync**
- Fixed an issue when MySQL `TIME` column type mapping was not in sync with target-postgres and target-snowflake `TIME` type mappings
- Fixed an issue when Postgres `TIMESTAMP WITH TIME ZONE` columns were not mapped correctly to the UTC equivalent data types in the target

**Tap Kafka**
- Performance improvements
- Change the syntax of `primary_keys` option from JSONPath to `/slashed/paths` ala XPath

0.21.3 (2020-08-19)
-------------------

- Fixed an issue when tap was not started if stream buffer size is greater than 1G

0.21.2 (2020-08-18)
-------------------

- Increase max batch_size_rows to 1000k from 500k
- Increesa max stream_buffer_size to 2500

0.21.1 (2020-08-05)
-------------------

**Tap MySQL**
- Fix two issues when a new discovery is done after detecting new changes in binlogs.


0.21.0 (2020-08-04)
-------------------

- Improve alert messages to include botocore and generic python exception and error patterns in the alerts

**Tap S3 CSV**, **Target Snowflake**, **Target S3 CSV**, **Target Redshift**
- Add `aws_profile` option to support Profile based authentication to S3
- Add option to authenticate to S3 using `AWS_PROFILE`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN` environment variables

**Target Snowflake**
- Fixed an issue when target-snowflake was failing when `QUOTED_IDENTIFIERS_IGNORE_CASE` snowflake parameter set to True
- Fixed an issue when new `SCHEMA` singer message triggered a flush event even if the newly received `SCHEMA` message is the same as the previous one
- Add `s3_endpoint_url` option to support non-native S3 accounts

**Target S3 CSV**
- Add `naming_convention` option to create custom and dynamically named files on S3

**Tap Snowflake**
- Eliminate some warning messages of `optional pandas and/or pyarrow not installed`.

**Tap Zendesk**
- Fixed and issue when `rate_limit`, `max_workers` and `batch_size` were not configurable via the tap-zendesk YAML file

0.20.2 (2020-07-27)
-------------------

- Fixed an issue when `stop_tap` command didn't kill running tap and child processes

0.20.1 (2020-07-24)
-------------------

**Tap MySQL**
- revert back to `pipelinewise-tap-mysql` to 1.3.2
    - 1.3.3 is breaking the replication

0.20.0 (2020-07-24)
-------------------

- Fixed an issue when `stop_tap` command doesn't kill child processes only the parent PPW executable

**Tap MongoDB**
- Bump `pipelinewise-tap-mongodb` to 1.1.0
    - Add `await_time_ms` parameter to control how long the log_based method would wait for new change streams before stopping, default is 1000ms=1s which is the default anyway in the server.
    - Add `update_buffer_size` parameter to control how many update operation we should keep in the memory before having to make a call to `find` operation to get the documents from the server. The default value is 1, i.e every detected update will be sent to stdout right away.

**Tap MySQL**
- Bump `pipelinewise-tap-mysql` to 1.3.3
    - During `LOG_BASED` runtime, detect new columns, incl renamed ones, by comparing the columns in the binlog event to the stream schema, and if there are any additional columns, run discovery and send a new `SCHEMA` message to target. This helps avoid data loss.

**Tap Zendesk**
- Bump `pipelinewise-tap-zendesk` to 1.2.1
    - Use `start_time` query parameter to load satisfaction_ratings stream incrementally

**Target Snowflake**
- Bump `pipelinewise-target-snowflake` to 1.7.0
    - Add `s3_acl` option to support ACL for S3 upload

**Target Redshift**
- Bump `pipelinewise-target-redshift` to 1.5.0
    - Add `s3_acl` option to support ACL for S3 upload

0.19.0 (2020-07-21)
-------------------
- Add tap-github
- Extract and send known error patterns from logs to alerts

**Tap MongoDB**
- Bump `pipelinewise-tap-mongodb` to 1.0.1
    - Fix case where resume tokens are not json serializable by extracting and saving `_data` only

**Tap Zendesk**
- Bump `pipelinewise-tap-zendesk` to 1.2.0
    - Configurable `rate_limit`, `max_workers` and `batch_size` parameters

0.18.1 (2020-07-15)
-------------------
- Fixed an issue when vault encrypted values were not in loaded from `config.yml`

0.18.0 (2020-07-14)
-------------------
- Add generic alert sender with Slack and VictorOps integration

**Tap Postgres**
- Bump `pipelinewise-tap-postgres` to 1.6.3
    - Fixed a data loss issue when running `LOG_BASED` the tap not sending new `SCHEMA`

0.17.1 (2020-07-09)
-------------------
- Fixed an issue when using FastSync on big MongoDB collections caused memory errors
- Fixed an issue when `sync_tables` command was not working and failed with exception
- Fixed an issue when custom `stream_buffer_size` option produced unreadable log files

0.17.0 (2020-06-29)
-------------------
- Add tap-mongodb with FastSync components to Snowflake and Postgres
- Add tap-google-analytics (as an optional extra connector, with no FastSync)
- Add configurable `stream_buffer_size` option to use large buffers between taps and targets to avoid taps being blocked by long running targets.

**FastSync**
- Fixed an issue when some bad but valid MySQL dates are not loaded correctly into Snowflake

**Tap MySQL**
- Bump `pipelinewise-tap-mysql` to 1.3.2
    - Fixed some dependency issues and bump `pymysql` to 0.9.3
    - Full changelog at https://github.com/transferwise/pipelinewise-tap-mysql/blob/master/CHANGELOG.md#132-2020-06-15

**Target Snowflake**
- Bump `pipelinewise-target-snowflake` to 1.6.6
    - Fixed an issue when new columns sometimes not added to target table
    - Fixed an issue when the query runner returned incorrect value when multiple queries running in one transaction
    - FUll changelog at https://github.com/transferwise/pipelinewise-target-snowflake/blob/master/CHANGELOG.md#166-2020-06-26


0.16.0 (2020-05-19)
-------------------
- Support reserved words as table and column names across every component, including fastsync and singer executables
- Support loading tables with space in the name
- Add tap-zuora
- Switch to `psycopg-binary` 2.8.5 in every component, including fastsync and singer executables

**FastSync**
- Fixed an issue when composite primary keys not created correctly by fastsync
- Create database specific unique replication slot names from tap-postgres
- Fixed an issue when parallel running `CREATE SCHEMA IF NOT EXISTS` commands caused deadlock in PG
- Support fastsync between tap-mysql, tap-postgres, tap-s3-csv to target-snowflake, target-postgres and target-redshift

**Tap Postgres**
- Bump `pipelinewise-tap-postgres` to 1.6.2
    - Fixed issue when `JSON` type not converted to dictionary
    - Fixed an issue when existing replication slot not found

**Tap MySQL**
- Bump `pipelinewise-tap-mysql` to 1.3.0
    - Add optional `session_sqls` connection parameter
    - Support MySQL `JSON` column type

**Tap Oracle**
- Bump `pipelinewise-tap-oracle` to 1.0.1
    - Fixed an issue when output messages were not compatible with `pipelinewise-transform-field` component

**Target Snowflake**
- Bump `pipelinewise-target-snowflake` to 1.6.4
    - Fix loading tables with space in the name

**Target Postgres**
- Bump `pipelinewise-target-postgres` to 2.0.0
    - Implement missing and equivalent features of `pipelinewise-target-snowflake`
    - Full changelog at https://github.com/transferwise/pipelinewise-target-postgres/blob/master/CHANGELOG.md#200-2020-05-02

**Target Redshift**
- Bump `pipelinewise-target-redshift` to 2.0.0
    - Implement missing and equivalent features of `pipelinewise-target-snowflake`
    - Full changelog at https://github.com/transferwise/pipelinewise-target-redshift/blob/master/CHANGELOG.md#140-2019-05-11

0.15.0 (2020-04-09)
-------------------
**FastSync**
- To Snowflake: Support for IAM roles, AWS Session Tokens and to pass credentials as environment variables

**Tap Kafka**
- Bump `pipelinewise-tap-kafka` to 3.0.0
    - Add local storage of consumed messages and instant commit kafka offsets
    - Add more configurable options: `consumer_timeout_ms`, `session_timeout_ms`, `heartbeat_interval_ms`, `max_poll_interval_ms`
    - Add two new fixed output columns: `MESSAGE_PARTITION` and `MESSAGE_OFFSET`

**Tap Snowflake**
- Bump `pipelinewise-tap-snowflake` to 2.0.0
    - Discover only the required tables to avoid issues when too many tables in the database causing `SHOW COLUMNS` column to return more than the maximum 10000 rows

**Target Snowflake**
- Bump `pipelinewise-target-snowflake` to 1.6.3
    - Generate compressed CSV files by default. Optionally can be disabled by the `no_compression` config option


0.14.3 (2020-03-25)
-------------------
- Support tap/target config files with `.yaml` extension when importing config
- Fixed dependency conflict in install script
- Fixed an issue when `add_metadata_columns` was not defined in `inheritable_config.json`

**FastSync**
- From MySQL: Increased default batch size to 50.000 rows when fastsync exporting data from MySQL tables
- To Snowflake: Log inserts, updates and csv file sizes in the same format to target-snowflake connector

**Tap Kafka**
- Bump `pipelinewise-tap-kafka` to 2.1.1
    - Commit offset from the state file and not from the consumed messages

**Tap Snowflake**
- Bump `pipelinewise-tap-snowflake` to 1.1.2
    - Fixed some dependency conflicts

**Target Snowflake**
- Bump `pipelinewise-target-snowflake` to 1.6.2
    - Log inserts, updates and csv file sizes in a more consumable format


0.14.2 (2020-03-19)
-------------------

**Singer transformation**
- Make tranformation consistent between FastSync and Singer by updating transform-field to transform without trimming.

**tap-snowflake**
- Remove PIPELINEWISE.COLUMNS cache table.


0.14.1 (2020-03-13)
-------------------

**FastSync S3-csv to Snowflake**
- Fix bug when `date_overrides` is present.

**FastSync and singer target-snowflake**
- Remove PIPELINEWISE.COLUMNS cache table.


0.14.0 (2020-03-10)
-------------------

**FastSync Postgres**
- Support reserved words as table names.

**Install script**
- update script to search full name plugins.

**Tap Postgres**
- Bump `pipelinewise-tap-postgres` to 1.5.1
    - Support per session wal_sender_timeout


0.13.3 (2020-03-09)
-------------------

**FastSync Postgres & Mysql**
- fix "'NoneType' object has no attribute 'upper'" that happens when table has no PK.
- fix "Information schema query returned too much data".


0.13.2 (2020-03-05)
-------------------

**FastSync Postgres**
    - Handle reserved words in column names in FastSync from PostgreSQL

0.13.1 (2020-03-02)
-------------------
- Bump `ansible` to 2.7.16

**FastSync MySQL**
    - Handle reserved words in column names in FastSync from MySQL
    - Fixed issue when `parallelism` and `parallelism_max` parameters were not used in tap YAML files

**Tap Postgres**
- Bump `tap-postgres` to 1.4.1
    - Remove unused timestamps in log

0.13.0 (2020-02-26)
-------------------
**Logging refactoring**:
- Structured logs in Pipelinewise, FastSync and majority of plugins.
- Include a logging config file in Pipelinewise repository and package [here](./pipelinewise/logging.conf).
- Ability to provide a custom logging config by setting the env variable `LOGGING_CONF_FILE` to be the
        path to the `.conf` file

0.12.4 (2020-02-19)
-------------------

**Tap Jira**
- Bump `tap-jira` to 2.0.0
    - Update key property for stream users

0.12.3 (2020-02-19)
-------------------

**FastSync MySQL**
    - Fix bug: map BINARY MySQL column to BINARY type IN SF

0.12.2 (2020-02-03)
-------------------

**Transform field**
- Bump `pipelinewise-transform-field` to 1.1.2
    - Make validation turned off by default.


0.12.1 (2020-01-31)
-------------------

- FastSync: Changed the default /tmp folder for snowflake encryption

**Target Snowflake**
- Bump `pipelinewise-target-snowflake` to 1.4.1
    - Changed the default /tmp folder for encryption

0.12.0 (2020-01-21)
-------------------

- FastSync: Support BINARY and VARBINARY column types from MySQL sources
- FastSync: Fixed an issue when `MASK-HIDDEN` type of transformations were not applied in Snowflake targets
- Write temporary files to `~/.pipelinewise/tmp` directory
- Add `stop_tap` command
- Fixed an issue when post import Primary Keys check was not working correctly
- Fixed an issue when `discover_tap` command sometimes was failing

**Tap MySQL**
- Bump `pipelinewise-tap-mysql` to 1.1.3
    - Support to extract BINARY and VARBINARY column types
    - Improved performance of reading data from MySQL binary log
    - Increase default session `wait_timeout` to 28800
    - Increase default session `innodb_lock_wait_timeout` to 3600

**Tap S3 CSV**
- Bump `pipelinewise-tap-s3-csv` to 1.0.7
    - Improved column type guesser

**Tap Kafka**
- Bump `pipelinewise-tap-kafka` to 2.0.0
    - Rewamp output schema, export the consumed JSON messages from Kafka topics to fixed columns
    - Disable data flattening

**Target Snowflake**
- Bump `pipelinewise-target-snowflake` to 1.3.0
    - Load binary data into Snowflake `BINARY` column types
    - Adjust timestamps from taps automatically to the max allowed `9999-12-31 23:59:59` when it's required
    - Add `validate_record` optional parameter and default to False
    - Add `temp_dir` optional parameter to overwrite system defaults

0.11.1 (2019-11-28)
-------------------

- FastSync: Add fastsync support from S3-CSV to Snowflake
- Add post import checks to detect tables with no primary key early
- Add optional `--connectors` to the install script to install taps and targets selectively

**Tap Zendesk**
- Forked singer connector to `pipelinewise-tap-zendesk==1.0.0`
    - Improved performance by getting data from Zendesk API in parallel

**Tap Postgres**
- Bump `pipelinewise-tap-postgres` to 1.3.0
    - Add `max_run_seconds` configurable option
    - Add `break_at_end_lsn` configurable option
    - Only send feedback when lsn_comitted has increased

**Tap Snowflake**
- Bump `pipelinewise-tap-snowflake` to 1.0.5
    - Bump `snowflake-connector-python` to 2.0.4

**Tap Kafka**
- Bump `pipelinewise-tap-kafka` to 1.0.2
    - Add `encoding` configurable option

**Target Redshift**
- Bump `pipelinewise-target-redshift` to 1.1.0
    - Emit new state message as soon as data flushed to Redshift
    - Add `flush_all_streams` option
    - Add `max_parallelism` option

0.10.4 (2019-11-05)
-------------------

- Save state message as soon as received from a target connector
- Fixed issue when docker executable not started on non bash enabled systems
- Exit gracefully on SIGINT (CTRL+C) and SIGTERM (kill)
- Add tap run summary table when tap run finished
- Add `--extra_log` optional parameter to `run_tap` command in CLI
- Add `validate` command to CLI
- Optimised string formatting
- More accurate logging of number of exported rows in MySQL FastSync
- Fixed an issue when Snowflake cache table was not refreshed after FastSync comleted from MySQL to Snowflake

**Tap Postgres**
- Bump `pipelinewise-tap-postgres` to 1.2.0
    - Bump to `psycopg2` 2.8.4 with auto keep-alive feature
    - Remove LOG_BASED stream bookmarks from state if it has been de-selected
    - Convert time with timezone columns to UTC
    - Updating stream to lsn position before sending STATE message
    - Removed database name from stream-id
- FastSync: Convert time with timezone columns to UTC

**Target Snowflake**
- Bump `snowflake-connector-python` to 2.0.3
- Bump `pipelinewise-target-snowflake` to 1.1.6
    - Emit state message as soon as new data flushed and loaded into Snowflake
    - Enforce autocommit and secure connection
    - Optional `flush_all_streams` option
    - Configurable `parallelism` option
    - Configurable `parallelism_max` option
    - Fixed issue when updating bookmarks failed when no STATE message received from tap
- FastSync: Enforce autocommit and secure connection

**Target Redshift**
- Bump pipelinewise-target-redshift to 1.0.7
    - Configurable COPY option
    - Configurable parallelism option
    - Grant permissions to users and groups individually
- FastSync: Grant permissions to users and groups individually

**Target Postgres**
- Bump pipelinewise-target-postgres to 1.0.4
    - Fixed issue when permission not granted correctly on newly created tables

Doc-only changes
----------------
- Updated Tap Postgres, Tap Redshift pages with new features
- Removed `sync_period` references

0.10.3 (2019-09-23)
-------------------

**Transform Field**
- Bump pipelinewise-transform-field to 1.1.1
    - Add MASK-HIDDEN transformation type

0.10.2 (2019-09-20)
-------------------

**Tap S3-CSV**
- Bump pipelinewise-tap-s3-csv to 1.0.5
    - Add non-AWS S3 support

**Tap Postgres**
- Bump pipelinewise-tap-postgres to 1.1.6
- FastSync: Fixed issue when 24:00:00 formatted timestamps not loaded from Postgres to Snowflake

**Target Redshift**
- Bump pipelinewise-target-redshift to 1.0.6
    - Fixed issue when AWS credentials sometimes were visible in logs

Doc-only changes
----------------
- Updated Tap S3 CSV pages
- Add contribution page

0.10.1 (2019-09-09)
-------------------

**Tap Postgres**
- Bump tap-postgres to 1.1.5
    - Lowercase pg_replication slot name
- FastSync: Lowercase pg_replication slot name

**Target Redshift**
- Bump pipelinewise-target-redshift to 1.0.5
    - Set varchar column length dynamically
- FastSync: Set varchar column length dynamically

**Tap Oracle**
- Add Tap Oracle singer connector
- Add Oracle Instant Client to docker image

Doc-only changes
----------------
- Fixed sample YAML files for multiple connectors
- Fixed typos in multiple pages
- Fixed hard_delete option
- Updated contributors
- Add Tap Oracle

0.9.2 (2019-09-04)
-------------------

- Build docker image with no pipelinewise user
- Fixed issue when arguments were not passed correctly to docker container

0.9.1 (2019-09-01)
-------------------

- Initial release
