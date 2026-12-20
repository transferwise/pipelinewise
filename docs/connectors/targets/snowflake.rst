.. _target-snowflake:

Snowflake target
================

``target-snowflake`` loads Singer records from compatible taps through staged
CSV files into native or managed Iceberg v3 tables. It also supports FastSync
for selected database sources.

MariaDB/MySQL and PostgreSQL source ``DECIMAL`` and ``NUMERIC`` columns retain
supported precision and scale in new native and managed Iceberg columns.
YugabyteDB columns do the same in native tables; YugabyteDB does not support
managed Iceberg targets yet.
Existing legacy floating-point decimal columns remain unchanged unless
``version_legacy_float_columns`` is enabled on the tap. See
:ref:`exact_decimal_mapping` for compatible numeric declarations, FLOAT
fallback, and column versioning.
PostgreSQL numeric primary keys use canonical text so ``NaN`` remains a valid
key in either table format.
During Singer schema changes, an existing primary-key column keeps its live
target type when the current mapping differs. Singer casts incoming key values
to that type. Use FullSync to recreate the key with the current mapping.
Singer also keeps a nonempty legacy MariaDB/MySQL primary-key subset and groups
retained floating-point decimal keys by their loaded target value. See
:ref:`exact_decimal_mapping` for the compatibility rules and their limits.

After ``import_config``, new MariaDB JSON columns use ``VARIANT`` in native and
Iceberg tables. Existing TEXT columns keep their type during Singer replication
and PartialSync. See :ref:`mariadb_json_mapping` for FullSync and conversion
behaviour.

Source-delete markers always physically remove rows before Singer state is
acknowledged. Metadata columns are enabled automatically; see
:ref:`metadata_columns` for deletion processing.

.. list-table:: Support
   :header-rows: 1
   :widths: 28 24 48
   :width: 100%

   * - Target
     - Status
     - FastSync
   * - Snowflake
     - Available
     - Native FullSync from MariaDB/MySQL, PostgreSQL, YugabyteDB, or MongoDB;
       native PartialSync from YugabyteDB; native or managed Iceberg v3
       FullSync and PartialSync from MariaDB/MySQL or PostgreSQL


Prerequisites
-------------

Create these Snowflake objects before importing a pipeline:

- a warehouse used for loading;
- a target role and user;
- an external S3 stage; and
- a named CSV file format.

The role needs warehouse usage, database usage, schema creation, and usage on the
stage and file format. Grant ownership or table privileges only where the target
must create, merge, alter, or replace tables.

Example stage and file format:

.. code-block:: sql

   CREATE STAGE <database>.<schema>.<stage>
     URL = 's3://<bucket>';

   CREATE FILE FORMAT <database>.<schema>.<file_format>
     TYPE = 'CSV'
     RECORD_DELIMITER = '0x0A'
     FIELD_DELIMITER = '0x2C'
     ESCAPE = '0x5C'
     FIELD_OPTIONALLY_ENCLOSED_BY = '0x22'
     SKIP_HEADER = 0
     PARSE_HEADER = FALSE
     SKIP_BLANK_LINES = FALSE
     TRIM_SPACE = FALSE
     EMPTY_FIELD_AS_NULL = TRUE
     ENCODING = 'UTF8'
     MULTI_LINE = TRUE
     NULL_IF = ();

``target-snowflake`` supports CSV staging only. It validates the configured
object type and the effective options of a named CSV format before consuming
Singer input. The settings above let it distinguish SQL ``NULL``, an empty
string, actual line breaks and tabs, and literal backslash sequences. It rejects
a non-CSV or incompatible named format.

Validation resolves the configured file format in its database and schema,
including quoted identifiers; it does not use a same-named format elsewhere.

FastSync does not use this named object; it supplies its own inline CSV options.
Changing the named format therefore affects Singer ``target-snowflake`` loads,
not FastSync loads.

To migrate an existing CSV format, stop all loads sharing it and apply the
required settings shown above before resuming. Deploy the updated target writer
as well; changing the format alone does not fix older writers' text handling.

Changing the format affects later loads only. If earlier replication normalized
or removed control characters, run a source resync for each affected table;
PipelineWise cannot reconstruct the original value from Snowflake.

Use a storage integration, instance role, or AWS profile where possible. If the
stage uses client-side encryption, configure the same master key in PipelineWise.

``aws_profile`` falls back to ``AWS_PROFILE``. ``aws_access_key_id``,
``aws_secret_access_key``, and ``aws_session_token`` fall back to
``AWS_ACCESS_KEY_ID``, ``AWS_SECRET_ACCESS_KEY``, and ``AWS_SESSION_TOKEN``.
Configure the access-key ID and secret together; add the session token for
temporary credentials. With none configured, Boto3 uses its default credential
chain.


Configuration
-------------

.. code-block:: yaml

   id: "snowflake"
   name: "Analytics Snowflake"
   type: "target-snowflake"
   db_conn:
     account: "<ACCOUNT>"
     dbname: "<DATABASE>"
     user: "<USER>"
     private_key: "/run/secrets/snowflake-key.pem"
     warehouse: "<WAREHOUSE>"
     role: "<ROLE>"
     s3_bucket: "<STAGING_BUCKET>"
     s3_key_prefix: "pipelinewise/"
     stage: "<SCHEMA>.<STAGE>"
     file_format: "<SCHEMA>.<FILE_FORMAT>"

.. list-table:: Connector-specific settings
   :header-rows: 1
   :widths: 28 18 18 36
   :width: 100%

   * - Setting
     - Required
     - Default
     - Effect
   * - ``account`` / ``dbname``
     - Yes
     - —
     - Snowflake account and target database.
   * - ``user`` / ``private_key``
     - Yes
     - —
     - Key-pair authentication for the target role.
   * - ``warehouse``
     - Yes
     - —
     - Warehouse used for load and merge statements.
   * - ``role``
     - No
     - User default role
     - Pins Singer, FastSync, recovery, and conversion to one Snowflake role.
       Set it explicitly when ownership or metadata visibility matters.
   * - ``iceberg_query_history_poll_timeout_seconds``
     - No
     - ``900``
     - Sets the positive-integer FastSync recovery budget for an ambiguous
       Iceberg CTAS or ``INSERT OVERWRITE`` submission.
   * - ``s3_bucket`` / ``s3_key_prefix``
     - Yes
     - —
     - Staging location used by target loads.
   * - ``aws_profile``
     - No
     - ``AWS_PROFILE``
     - Selects a named profile when no static key pair is configured.
   * - ``aws_access_key_id`` / ``aws_secret_access_key``
     - No
     - AWS environment
     - Supplies a static credential pair; encrypt both YAML values.
   * - ``aws_session_token``
     - With temporary keys
     - ``AWS_SESSION_TOKEN``
     - Completes temporary static credentials.
   * - ``s3_acl``
     - No
     - None
     - Applies a canned ACL to staged uploads. Leave unset for
       bucket-owner-enforced buckets.
   * - ``stage`` / ``file_format``
     - Yes
     - —
     - Pre-created Snowflake objects used by ``COPY`` and ``MERGE``.
   * - ``client_side_encryption_master_key``
     - No
     - None
     - Encrypts staged files using the stage's matching master key.
   * - ``max_parallelism``
     - No
     - ``16``
     - Caps automatic Singer stream-flush threads. Configure this in the target
       ``db_conn``; tap-level ``parallelism_max`` is currently ineffective.

Generate the full template with ``pipelinewise init``. Common target and tap-side
batch settings are documented in :ref:`yaml_configuration`.

Managed Iceberg selection is tap-level. Target YAML rejects the removed
``iceberg_create`` setting and tap format/version keys. See
:ref:`snowflake_iceberg`.


.. _snowflake_delete_in_merge:

Delete handling
---------------

By default, each nonempty Singer stream load runs a separate delete for all
target rows with a non-null ``_SDC_DELETED_AT`` marker. This also clears any
older markers in that table. A stream with only SCHEMA and STATE messages does
not trigger cleanup.

With ``delete_in_merge: true``, a keyed Singer load uses one ``MERGE`` per staged
file. A source-delete record removes the matching target row, if present.
Live records still update or insert rows, including changes to application
soft-delete columns. Sparse PATCH updates preserve omitted values and can use
more than one file per flush. This works on native and managed Iceberg v3
tables. Keyless streams still use ``COPY`` and the separate delete. FastSync
is unchanged.

.. important::

   The optimized path does not sweep historical markers for keys outside
   the staged file. Reconcile every affected keyed table before enabling it,
   including tables in idle streams.

1. Pause scheduled runs and coordinate all writers to the affected tables.
   Finish interrupted loads and replay any pending records with the default
   delete behavior. Do not remove old markers before replay: a later sparse
   PATCH can make a row live again while keeping its omitted values.
2. With writers stopped, check every existing keyed table for remaining markers:

   .. code-block:: sql

      SELECT 1 FROM <database>.<schema>.<table>
      WHERE "_SDC_DELETED_AT" IS NOT NULL
      LIMIT 1;

   If any remain, reconcile them against the source and remove only rows
   confirmed deleted, or rebuild the affected table with FullSync where
   supported. Leave the option off if you cannot verify that no markers remain.
3. Set ``delete_in_merge: true`` at the root of the tap YAML. Do not put it in
   ``db_conn`` or in the shared target YAML. Reimport the tap before resuming:

   .. code-block:: bash

      pipelinewise import_config --dir <project> --taps <tap-id>

   Existing configs retain the default without reimporting.

To roll back, set the option to ``false`` or remove it and reimport the tap
config. The next nonempty load resumes whole-table marker cleanup. Reconcile
again before enabling the option after a rollback or table restoration. Also
reconcile any previously keyless table before its first optimized keyed load.


String columns
--------------

``target-snowflake`` declares every new string column as
``VARCHAR(134217728)`` for native and managed Iceberg v3 tables. This applies
both when Singer creates a table and when it adds a column during schema
evolution. Snowflake's 128 MB encoded-value limit still applies, so a multi-byte
value can reach the byte limit before the declared character limit.

For an existing native table, ``target-snowflake`` leaves a compatible string
column at its current width. It does not widen or version that column solely
because its declared width is narrower. Existing managed Iceberg v3 strings are
different: every string column must already have the exact maximum width before
PipelineWise writes the table. See :ref:`snowflake_iceberg`.


String contents
---------------

Singer CSV loading preserves LF, CR, CRLF, tab, CSV punctuation, Unicode, and
literal backslash sequences in string values. This applies to new and existing
native and managed Iceberg v3 string columns. The named CSV file format must use
the required options in the prerequisites above; otherwise the target stops
before loading.


Publication and grants
----------------------

MariaDB/MySQL and PostgreSQL FastSync apply configured select roles only after a
table is published. They do not grant schema-wide access while an obfuscated
``_TEMP`` staging table may exist. When adding a role, sync each existing table
that needs the role or grant it explicitly. MongoDB FastSync retains its legacy
schema-wide grant behaviour.


Iceberg tables
--------------

Any compatible Singer tap can load managed Iceberg v3 when it explicitly
selects that format. MariaDB/MySQL and PostgreSQL additionally support FastSync
FullSync and PartialSync for managed v3. Native tables remain the default.
PipelineWise can also build or promote one Iceberg copy of an existing native
table with ``copy_native_to_iceberg``. See :ref:`snowflake_iceberg` for
configuration, publication methods, metadata limits, writer exclusion, and
recovery.
