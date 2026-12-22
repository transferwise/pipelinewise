.. _tap-mysql:

MariaDB and MySQL source
========================

``tap-mysql`` extracts relational tables with full-table, key-based incremental,
or binlog-based replication. MariaDB and MySQL share the connector but have
different support status.

.. list-table:: Support
   :header-rows: 1
   :widths: 28 24 48
   :width: 100%

   * - Source
     - Status
     - Bulk transfer
   * - MariaDB
     - Available
     - FullSync to PostgreSQL or Snowflake; PartialSync to Snowflake, including
       managed Iceberg v3
   * - MySQL
     - Experimental
     - FullSync to PostgreSQL or Snowflake; PartialSync to Snowflake, including
       managed Iceberg v3


Prerequisites
-------------

The runtime user needs ``SELECT`` on every replicated table and access to
``INFORMATION_SCHEMA``. LOG_BASED replication additionally requires
``REPLICATION CLIENT`` and ``REPLICATION SLAVE``.

Configure the source before selecting LOG_BASED:

.. code-block:: ini

   [mysqld]
   log_bin=mysql-binlog
   binlog_format=ROW
   binlog_row_image=FULL

Retain binlogs longer than the maximum expected outage. If PipelineWise's saved
position is purged, the affected tables require a resync.

Snowflake FastSync regex transformation conditions require MySQL ICU or MariaDB
PCRE support. The export connection is checked before regex-based exports;
legacy engines without that capability are rejected. See :ref:`transformations`
for validation and rollout checks.


Configuration
-------------

.. code-block:: yaml

   id: "orders"
   name: "Orders MariaDB"
   type: "tap-mysql"
   owner: "data-platform@example.com"
   db_conn:
     host: "<HOST>"
     port: 3306
     user: "<USER>"
     password: "{{ env_var['MARIADB_PASSWORD'] }}"
     dbname: "orders"
     engine: "mariadb"
     use_gtid: true
     cache_binlog_table_metadata: false
   target: "snowflake"
   batch_size_rows: 20000
   stream_buffer_size: 0
   schemas:
     - source_schema: "orders"
       target_schema: "repl_orders"
       tables:
         - table_name: "payments"
           replication_method: "LOG_BASED"

.. list-table:: Connector-specific settings
   :header-rows: 1
   :widths: 24 20 18 38
   :width: 100%

   * - Setting
     - Required
     - Default
     - Effect
   * - ``engine``
     - No
     - Detected from the connected server
     - Overrides automatic MariaDB or MySQL detection for source-specific
       behaviour.
   * - ``use_gtid``
     - No
     - ``false``
     - Stores a GTID bookmark instead of a filename and position.
   * - ``cache_binlog_table_metadata``
     - No
     - ``false``
     - Reuses selected-table column definitions across binlog rotations and
       skips ``information_schema.columns`` lookups for unselected tables
       during LOG_BASED replication.
   * - ``replica_host``
     - No
     - Primary host
     - Offloads FastSync reads; LOG_BASED continues from the primary.
   * - ``filter_dbs``
     - No
     - All visible schemas
     - Limits discovery to a comma-separated schema list.
   * - ``export_batch_rows``
     - No
     - ``50000``
     - Controls rows written per FastSync export batch.
   * - ``charset``
     - No
     - ``utf8mb4``
     - FastSync connection encoding; Singer connections always use ``utf8mb4``.
   * - ``session_sqls``
     - No
     - Server-specific connector defaults
     - Runs after the connector defaults and can extend or override them.
       Singer, FullSync, and PartialSync set UTC, ``wait_timeout=28800``,
       ``net_read_timeout=3600``, ``net_write_timeout=3600``, and
       ``innodb_lock_wait_timeout=3600``. MariaDB also sets
       ``max_statement_time=0``; MySQL sets
       ``max_execution_time=0``. Providing only some custom settings keeps
       the other defaults.
   * - ``fastsync_parallelism``
     - No
     - CPU count
     - Controls concurrent FastSync table exports.

Common tap settings are documented in :ref:`yaml_configuration`. Generate the
full template with ``pipelinewise init``.

Snowflake native and managed Iceberg v3 targets store ``SET`` values as
``VARCHAR(134217728)``, the ``TINYBLOB``/``BLOB``/``MEDIUMBLOB``/``LONGBLOB``
family as binary, and ``YEAR`` as ``NUMBER(38,0)``. Singer and FastSync use the
same mappings. Binary values travel as hexadecimal text and are restored to
binary by the target. Snowflake's 64 MiB binary value limit still applies, so a
larger ``LONGBLOB`` value cannot be represented in one target cell.
PostgreSQL targets store ``YEAR`` as ``SMALLINT`` through both Singer and
FullSync.
Existing Snowflake and PostgreSQL tables keep a nonempty target primary key
that is a subset of the refreshed source key during Singer replication. FullSync
the table to adopt newly supported key columns. Retained text BLOB keys use uppercase
hexadecimal to match historical FastSync rows. See :ref:`exact_decimal_mapping`
for key compatibility and resync rules.


Operational notes
-----------------

- ``binlog_row_image`` must remain ``FULL``; sparse row images can omit values
  required to reconstruct a target row.
- Singer, FullSync, and PartialSync use an explicit ``engine`` value when
  present and otherwise detect the connected server. The resolved engine is
  used consistently for session defaults, GTID handling, binlog status, and
  Snowflake JSON-alias mapping. MariaDB sessions set
  ``max_statement_time=0``; MySQL uses
  ``max_execution_time=0`` instead. MySQL's limit is in milliseconds and
  applies to read-only SELECT statements; MariaDB's is in seconds.
  If the server lacks the built-in timeout variable, PipelineWise warns and
  continues without applying it. Check that ``engine`` matches the server;
  this does not change engine selection. Unknown variables in custom
  ``session_sqls`` still fail the connection.
- Stopping FullSync or PartialSync with SIGTERM or SIGINT kills its source
  sessions before the process exits. Otherwise the server keeps running the
  current query after the client is gone. The kill uses the export's host and
  user, so it needs no extra privilege. Each connect, send, and read waits at
  most 2 seconds. SIGKILL cannot trigger the kill. Neither can a proxy that
  does not forward ``KILL`` to the server. In those cases, set a statement
  timeout in ``session_sqls`` to stop an orphaned query.
- MySQL partial-JSON events and MySQL/MariaDB compressed binlog events are not
  supported by the bundled decoder. Keep ``binlog_row_value_options`` empty,
  ``binlog_transaction_compression`` disabled, and MariaDB ``log_bin_compress``
  disabled where these variables exist.
  Previously logged unsupported events still require a resync.
- GTID checkpoints advance only after the transaction has been emitted and
  retain all source UUIDs or MariaDB domains. Keep the upgraded connector when
  resuming these complete-set bookmarks; older versions cannot reliably parse
  multi-source history. XA transactions are not supported.
- Legacy GTID bookmarks without ``gtid_complete: true`` are upgraded when their
  file/position coordinates remain available. This does not require FastSync.
  GTID-only bookmarks cannot be recovered and fail without changing state. Do
  not add the marker manually or invent GTID ranges.
- File/position checkpoints also wait for safe transaction boundaries. An
  unsafe legacy bookmark replays from the nearest proven boundary and skips rows
  already acknowledged by each stream. State advances only after target
  acknowledgement. Recovery fails without changing state if the retained binlog
  cannot prove a boundary.
  Proving the boundary scans that retained binlog from its beginning. Large
  binlogs can take time and temporarily increase source read load.
  MariaDB can infer a GTID from a saved file/position only at a verified
  transaction boundary.
  Not every historical omission can be detected from a saved position; resync
  affected tables when upgrading a tap suspected of dropping rows.
- MariaDB 11.4 zero ``End_log_pos`` values are supported. Do not enable
  ``binlog_legacy_event_pos`` for PipelineWise.
- MariaDB 11.2 and later log extra status variables on some DDL. For example,
  a statement that names a character set without a collation adds one.
  Binlog replication skips status variables that the bundled decoder does not
  recognize. It still reads the statement and continues. No server setting
  change is needed.
- Set ``db_conn.cache_binlog_table_metadata: true`` (default ``false``) to
  enable opt-in column metadata caching during LOG_BASED replication on
  high-write sources. When enabled, the binlog reader skips
  ``information_schema.columns`` lookups for unselected ``(schema, table)``
  pairs. Table-map identity updates and standalone statement boundaries remain
  intact. For selected tables, it caches column metadata per
  ``(schema, table)`` and active ``table_id`` across normal binlog rotations
  for the run. If catalog entries lack physical ``(schema, table)`` metadata,
  the reader falls back to uncached lookups. Every binlog file transition
  clears ``table_id`` mappings, and a ``table_id`` reused by a different
  physical table drops its prior mapping before decoding. Server restarts
  (``STOP_EVENT`` or zero-timestamp restart rotations) and stream reconnects
  clear both ``table_id`` mappings and cached metadata, and reconnects reset
  the metadata control connection. Table DDL evicts cached metadata and
  ``table_id`` mappings only for the physical tables affected by that
  statement (or the dropped schema on ``DROP DATABASE``/``DROP SCHEMA``),
  respecting the server's ``lower_case_table_names`` setting and leaving
  unaffected tables in the same schema intact. Any new ``table_id`` also
  forces a fresh metadata lookup. Leaving the setting unset or ``false``
  keeps the existing per-rotation lookup behaviour. No server setting change is
  needed.
- PipelineWise carries physical ``(source_schema, table_name)`` through
  ``selection.json``, catalog selection, FastSync dispatch, and ``tap-mysql``
  catalog resolution so an unselected table sharing a ``tap_stream_id`` (such
  as ``sales.prod-orders`` alongside ``sales-prod.orders``) does not affect
  selection or binlog startup. Selecting two distinct tables with the same
  ``tap_stream_id`` in one tap is rejected during ``validate``,
  ``import_config``, ``discover_tap``, ``resolve_catalog()``, and binlog
  startup. Run ``import_config`` to refresh an older ``selection.json`` when
  only one table is configured in YAML. When both tables are configured,
  remove or rename one table, or split them into separate taps. Note that
  PostgreSQL and Snowflake Singer targets still split hyphenated stream names
  on ``-`` when mapping schemas, so hyphenated source schemas such as
  ``sales-prod.orders`` still need compatible target schema mapping or a
  renamed schema for end-to-end target loading.
- PipelineWise retries a lost file/position connection twice from
  target-acknowledged state, waiting 30 seconds before the second attempt and
  60 seconds before the third. Recoverable disconnects log warnings; a
  disconnect on the final attempt includes a traceback and fails the run.
  Retries are at-least-once and remain in the run's single terminal log.
  Standalone ``tap-mysql`` retains its traceback and exits for its supervisor to
  restart; GTID and metadata connections keep their safe reconnect behavior.
- ``TRUNCATE`` on a selected table stops binlog replication because it has no
  per-row delete images. FullSync that table to capture the resulting contents
  before resuming Singer.
- The connector interprets ``TINYINT(1)`` as Boolean; other display widths are
  integers. ``DECIMAL(p,s)`` and its ``NUMERIC(p,s)`` alias retain supported
  dimensions in Snowflake and PostgreSQL. New Snowflake columns use the precise
  mapping; legacy floating-point target columns remain unchanged unless
  ``version_legacy_float_columns`` is enabled on the tap. See
  :ref:`exact_decimal_mapping` for numeric fallback and column versioning.
  ``FLOAT`` columns load their exact stored value on every replication method
  and on FullSync and PartialSync; see :ref:`floating_point_values`.
  Snowflake bulk mappings use Boolean ``BIT`` values and do not preserve
  multi-bit bitsets. MySQL ``TIME`` values outside a 24-hour clock cannot be
  represented by Snowflake ``TIME``.
- The bundled decoder does not distinguish SQL ``NULL`` from JSON literal
  ``null`` in native MySQL JSON binlog values. Do not rely on Singer preserving
  that distinction; this limitation does not apply to MariaDB's JSON text alias.
- After an initial FastSync, LOG_BASED or INCREMENTAL replication continues from
  the captured bookmark in the Singer portion of the same run.
- Replica FullSync captures the primary's applied binlog coordinates, not the
  receiver's potentially newer position. Singer replays changes not yet present
  in the replica snapshot. Multi-channel replicas require an unambiguous source
  and are rejected rather than choosing an arbitrary channel.
- Snowflake FullSync and PartialSync apply top-level :ref:`transformations` in
  the source SELECT before CSV generation, including managed Iceberg v3.
  Unsupported rules fail before export; transformed INCREMENTAL replication
  keys are rejected because checkpoints require their raw values.
- Snowflake Singer loading, FullSync, and PartialSync preserve line breaks,
  tabs, CSV punctuation, literal backslash sequences, and supplementary Unicode
  in string values. Singer connections use ``utf8mb4``. FastSync defaults to
  ``utf8mb4`` connections and uses an ``utf8mb4`` text projection; an explicitly
  narrower FastSync connection charset can still limit representable characters.
  FastSync removes NUL characters.
- Finish pending managed-Iceberg attempts with the PipelineWise version and
  configuration that created them before upgrading. Matching the previous
  charset alone is insufficient: recovery identity also includes engine and
  session settings, and older manifests lack the saved engine needed for
  re-export. See :ref:`snowflake_iceberg_recovery` for recovery guidance.
- Managed-Iceberg recovery that re-exports source data requires the same resolved
  MySQL or MariaDB engine recorded in the manifest. Recovery from completed
  staging does not reconnect to the source or recheck its engine. Resolve
  pending recovery before replacing or repointing the source server.
- Snowflake Singer, FullSync, and PartialSync can target managed Iceberg v3 with
  explicit tap-level configuration. See :ref:`snowflake_iceberg`.
- MariaDB's generated ``JSON_VALID`` constraint identifies its ``JSON``-alias
  ``LONGTEXT`` columns. After ``import_config``, new Snowflake native and Iceberg
  JSON columns use ``VARIANT``; existing TEXT columns keep their type during
  Singer replication, PartialSync, and native-to-Iceberg conversion. FullSync
  rebuilds then use VARIANT.
  Plain ``LONGTEXT`` stays text. See :ref:`mariadb_json_mapping` for discovery
  refresh and compatibility rules.
- Use :ref:`troubleshooting` for missing-binlog and packet-size failures.
- Primary-key value changes are replicated as deletion of the previous key and
  insertion of the new key. After changing the primary-key definition itself,
  refresh the catalog and resync the table; ordinary binlog replication does not
  automatically detect every key-definition change.
- Fixes prevent new omissions but do not repair rows already lost or corrupted.
  Use :ref:`resync` to reload affected tables or an appropriate PartialSync range.
