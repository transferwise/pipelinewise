.. _fast_sync_main:

FastSync
========

FastSync bypasses Singer JSON for supported bulk transfers and uses native
database export, staging, copy, and merge operations. It has two components:

SQL-source decimals retain supported precision and scale in PostgreSQL and both
Snowflake table formats. See :ref:`exact_decimal_mapping` for numeric fallback,
PartialSync versioning, and FullSync replacement behavior.

.. list-table::
   :header-rows: 1
   :widths: 22 38 40
   :width: 100%

   * - Component
     - Selection
     - Target effect
   * - FullSync
     - Initial load, ``FULL_TABLE``, or explicit ``fast_sync``
     - Publishes a complete source-table copy.
   * - PartialSync
     - ``partial_sync_table`` or configured ``sync_start_from``
     - Merges a filtered source range into the existing target.

FastSync is not a replication method. ``LOG_BASED``, ``INCREMENTAL``, and
``FULL_TABLE`` remain the table's replication methods.


Supported routes
----------------

.. list-table::
   :header-rows: 1
   :widths: 23 22 25 15 15
   :width: 100%

   * - Source
     - Target
     - Table formats
     - FullSync
     - PartialSync
   * - MariaDB / MySQL
     - Snowflake
     - Native, managed Iceberg v3
     - Yes
     - Yes
   * - PostgreSQL
     - Snowflake
     - Native, managed Iceberg v3
     - Yes
     - Yes
   * - YugabyteDB
     - Snowflake
     - Native
     - Yes
     - Yes
   * - MongoDB
     - Snowflake
     - Native
     - Yes
     - No
   * - MariaDB / MySQL
     - PostgreSQL
     - Native
     - Yes
     - No
   * - PostgreSQL
     - PostgreSQL
     - Native
     - Yes
     - No
   * - YugabyteDB
     - PostgreSQL
     - Native
     - Yes
     - No
   * - MongoDB
     - PostgreSQL
     - Native
     - Yes
     - No

Endpoint support status from :ref:`connector_support` still applies. For a
route without a FastSync component, a normal ``run_tap`` falls back to Singer.
The explicit ``fast_sync`` command instead fails without loading data.


Automatic selection and handover
--------------------------------

During ``run_tap``, PipelineWise selects FullSync when:

- the table uses ``FULL_TABLE``;
- an ``INCREMENTAL`` table has no replication-key bookmark; or
- a ``LOG_BASED`` table has no LSN, binlog, GTID, or change-stream bookmark.

After a successful initial FullSync, PipelineWise writes the captured bookmark
and starts the Singer portion of the same ``run_tap`` invocation for incremental
or log-based tables. It does not wait for the next scheduled launch.

If FullSync fails, Singer does not advance that table past an incomplete initial
load. Restart the same command after correcting the failure.

An explicit ``fast_sync`` without ``--tables`` skips configured entries that
are missing or unselected in ``properties.json``. FastSync table selection and
automatic ``run_tap`` dispatch match tables by physical
``(source_schema, table_name)`` stored in ``selection.json`` when present,
falling back to ``tap_stream_id`` for legacy selection files. See :ref:`resync`
for command selection and PostgreSQL slot-reset behaviour.


Snowflake Iceberg publication
-----------------------------

MariaDB/MySQL and PostgreSQL FastSync use native staging for managed Iceberg v3.
A missing table is created through explicit-schema CTAS. An exactly compatible
FullSync target uses ``INSERT OVERWRITE``; a compatible new nullable column is
added first. Other FullSync mismatches require guarded replacement. PartialSync
uses transactional range DML and requires a primary key.

The route requires explicit ``target_table_format: iceberg``,
``iceberg_version: 3``, and ``data_flattening_max_level: 0``. Native remains the
default. See :ref:`snowflake_iceberg` for metadata limits, writer exclusion, and
recovery.
After an eligible initial load, Singer continues LOG_BASED or INCREMENTAL
replication against the same managed-v3 table in the same run.
FastSync availability and its zero-flattening requirement are specific to these
routes. A compatible Singer-only source such as Salesforce can load managed v3
through ``target-snowflake`` without gaining a FastSync component; it retains
its normal flattening setting and sends ``FULL_TABLE`` streams through Singer.


Snowflake source-side transformations
-------------------------------------

PostgreSQL and MySQL/MariaDB FullSync and PartialSync apply configured top-level
transformations in the source ``SELECT``, before generating CSV. Native and
managed Iceberg v3 staging, S3 uploads, and archived load files contain only the
configured transformed output. Unsupported rules fail before export rather than
falling back to Snowflake updates. Source range selection and replication
bookmarks remain unchanged. See :ref:`transformations` for execution order,
conditional rules, supported SQL semantics, and upgrade recovery requirements.


Snowflake string widths
-----------------------

MariaDB/MySQL and PostgreSQL FastSync declare string staging and new-target
columns as ``VARCHAR(134217728)`` for both native and managed Iceberg v3 routes.
This applies to character and text families, MariaDB/MySQL blob and enum types,
and the fallback for an otherwise unmapped source type. It avoids Snowflake's
narrower 16,777,216-character default for a bare ``VARCHAR``.

The declared limit does not remove Snowflake's 128 MB encoded-value limit, so a
value can reach the byte limit before the character limit when it contains
multi-byte characters. Values above Snowflake's maximum still fail while loading
the native staging table, before publication or state advancement.
See Snowflake's `string and binary data type reference
<https://docs.snowflake.com/en/sql-reference/data-types-text>`_.

An existing native PartialSync target whose compatible text column is narrower
is widened before the merge. Existing managed Iceberg v3 string columns must
already use the maximum width; see :ref:`snowflake_iceberg`.

Singer schema evolution has a different existing-native policy:
``target-snowflake`` uses the maximum width for new string columns but does not
widen or version a compatible existing native string column solely because of
its declared width. See :ref:`target-snowflake`.

MariaDB/MySQL and PostgreSQL Snowflake FullSync and PartialSync preserve LF, CR,
CRLF, tab, CSV punctuation, and literal backslash sequences in string values.
PostgreSQL preserves Unicode; MariaDB/MySQL uses an ``utf8mb4`` projection and
default connection encoding, including supplementary Unicode, while continuing
to remove NUL characters. This preservation applies to native and
managed Iceberg v3 publication; the table format does not change the staged
string representation. SQL ``NULL`` and a literal ``\N`` string remain distinct.

This behavior does not repair values normalized by an earlier run. Resync each
affected table from its source after upgrading.


Explicit FullSync
-----------------

``fast_sync`` resyncs every selected table regardless of its current bookmark:

.. code-block:: bash

   pipelinewise fast_sync \
     --tap <tap_id> \
     --target <target_id> \
     --tables <schema.table>

This operation can replace target data and reset replication bookmarks. Review
:ref:`resync` before running it against a large or actively written table.

An unfiltered PostgreSQL or YugabyteDB ``fast_sync`` containing LOG_BASED
tables resets the tap-specific slot once before workers start, with or without
``--force``. Filtered FastSync, automatic initial loads, and standalone
PartialSync retain it. ``--force`` only bypasses the resync size limit; configured
``sync_start_from`` ranges remain in effect. See :ref:`resync_postgres_slot_reset`
for exact commands, safety checks, pending-Iceberg guards, and failure recovery.


.. _defined_partial_sync:

Configured PartialSync
----------------------

``sync_start_from`` makes explicit ``fast_sync`` use PartialSync for that table:

.. code-block:: yaml

   tables:
     - table_name: "orders"
       replication_method: "LOG_BASED"
       sync_start_from:
         column: "updated_at"
         static_value: "2024-01-01"
         drop_target_table: false

.. list-table:: Settings
   :header-rows: 1
   :widths: 28 22 50
   :width: 100%

   * - Setting
     - Required
     - Behaviour
   * - ``column``
     - Yes
     - Applies ``WHERE column >= value`` to the source export.
   * - ``static_value``
     - Exactly one value source
     - Uses the same literal boundary on every run.
   * - ``dynamic_value``
     - Exactly one value source
     - Runs a source query that must return one row and one column.
   * - ``drop_target_table``
     - No; default ``false``
     - Recreates the target before loading the filtered result.

Exactly one of ``static_value`` and ``dynamic_value`` is allowed. Configured
PartialSync is supported only from MariaDB/MySQL, PostgreSQL, or YugabyteDB to
Snowflake.

If a dynamic query returns no boundary, PipelineWise treats the partial range as
empty and completes successfully. Use a static boundary when an empty result
would hide a configuration or source-data problem.
