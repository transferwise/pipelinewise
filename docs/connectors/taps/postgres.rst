.. _tap-postgres:

PostgreSQL source
=================

``tap-postgres`` extracts tables with full-table, key-based incremental, or
wal2json logical replication from PostgreSQL 14 or later. This source minimum
applies to every Singer replication method and PipelineWise FullSync/PartialSync;
it does not constrain PostgreSQL targets or the PipelineWise backend database.

``NUMERIC(p,s)`` and its ``DECIMAL(p,s)`` alias retain supported precision and
scale in Snowflake and PostgreSQL targets. New Snowflake columns use the precise
mapping; legacy floating-point target columns remain unchanged unless
``version_legacy_float_columns`` is enabled on the tap. Snowflake
stores PostgreSQL numeric primary keys as canonical text to preserve ``NaN``
identities. See :ref:`exact_decimal_mapping` for this key exception, numeric
fallback, exact Singer transport, and column versioning. ``REAL`` and
``DOUBLE PRECISION`` values keep ``NaN`` and infinities; see
:ref:`floating_point_values`. Arrays load the same way through FullSync and Singer;
see :ref:`postgres_arrays`.

.. list-table:: Support
   :header-rows: 1
   :widths: 28 24 48
   :width: 100%

   * - Source
     - Status
     - Bulk transfer
   * - PostgreSQL
     - Available
     - FullSync to PostgreSQL or Snowflake; PartialSync to Snowflake, including
       managed Iceberg v3


Prerequisites
-------------

The runtime user needs ``CONNECT`` on the database, ``USAGE`` on each source
schema, and ``SELECT`` on replicated tables. Grant default privileges if future
tables must be discovered automatically.

LOG_BASED replication also requires:

- a connection to the writable primary, or to a PostgreSQL 16 or later physical
  standby with ``logical_replication_on_standby`` (see
  :ref:`postgres_standby_logical_replication`);
- ``wal_level=logical`` and sufficient ``max_replication_slots`` and
  ``max_wal_senders`` capacity;
- the `wal2json <https://github.com/eulerto/wal2json>`_ plugin with format
  version 2 support; and
- permission to create and consume a logical replication slot.

For LOG_BASED tables whose numeric or floating-point columns can contain
``NaN`` or infinity, use wal2json 2.6 or later. Older versions convert these
values to NULL before PipelineWise can preserve them, including primary keys.
See :ref:`exact_decimal_mapping` and :ref:`floating_point_values`.

PipelineWise creates one tap-specific slot in the source database. PostgreSQL retains WAL needed
by that slot, so monitor retained WAL and do not remove the slot while the tap is
active.

An explicit, unfiltered ``fast_sync`` on a tap containing LOG_BASED tables
resets the tap-specific slot once before workers start, with or without
``--force``. Filtered FastSync, automatic initial loads, and standalone PartialSync
retain it. See :ref:`resync_postgres_slot_reset` for exact commands, legacy-slot
safety, state backups, pending-Iceberg guards, and non-atomic reset recovery.


Configuration
-------------

.. code-block:: yaml

   id: "orders"
   name: "Orders PostgreSQL"
   type: "tap-postgres"
   owner: "data-platform@example.com"
   db_conn:
     host: "<HOST>"
     port: 5432
     user: "<USER>"
     password: "{{ env_var['POSTGRES_PASSWORD'] }}"
     dbname: "orders"
   target: "snowflake"
   batch_size_rows: 20000
   stream_buffer_size: 0
   schemas:
     - source_schema: "public"
       target_schema: "repl_orders"
       tables:
         - table_name: "payments"
           replication_method: "LOG_BASED"

.. list-table:: Connector-specific settings
   :header-rows: 1
   :widths: 27 18 18 37
   :width: 100%

   * - Setting
     - Required
     - Default
     - Effect
   * - ``replica_host``
     - No
     - Primary host
     - Offloads FastSync reads; logical replication remains on the primary.
       Not allowed with ``logical_replication_on_standby``.
   * - ``logical_replication_on_standby``
     - No
     - ``false``
     - Runs FastSync, slot operations, and LOG_BASED streaming on ``host``,
       a PostgreSQL 16 or later physical standby. See
       :ref:`postgres_standby_logical_replication`.
   * - ``filter_schemas``
     - No
     - All visible schemas
     - Limits discovery to a comma-separated schema list.
   * - ``max_run_seconds``
     - No
     - ``43200``
     - Stops a logical replication run after this duration.
   * - ``logical_poll_total_seconds``
     - No
     - ``10800``
     - Stops after this total idle polling period.
   * - ``break_at_end_lsn``
     - No
     - ``true``
     - Stops after reaching the WAL boundary captured at startup.
   * - ``ssl``
     - No
     - Connector default
     - Uses PostgreSQL ``sslmode=require`` when enabled.
   * - ``limit``
     - No
     - Unlimited
     - Bounds rows returned by an incremental query.
   * - ``fastsync_parallelism``
     - No
     - CPU count
     - Controls concurrent FastSync table exports.

Common tap settings are documented in :ref:`yaml_configuration`. Generate the
full template with ``pipelinewise init``.

Snowflake Singer, FullSync, and PartialSync can target managed Iceberg v3 with
explicit tap-level configuration. See :ref:`snowflake_iceberg`.
Snowflake FullSync and PartialSync apply top-level :ref:`transformations` in the
source SELECT before CSV generation, including managed Iceberg v3. Unsupported
rules fail before export; transformed INCREMENTAL replication keys are rejected
because checkpoints require their raw values.

Snowflake Singer loading, FullSync, and PartialSync preserve line breaks, tabs,
CSV punctuation, Unicode, and literal backslash sequences in string values.
PostgreSQL ``hstore`` values map to Snowflake ``VARIANT`` only on that explicit
v3 route; native mappings remain unchanged.


.. _postgres_final_feedback:

Acknowledgement and recovery
----------------------------

Consuming WAL does not by itself advance the slot's safe flush position.
PipelineWise sends feedback only up to the minimum target-acknowledged LSN stored
in ``state.json``. Missing, unreadable, invalid, or regressing state retains the
previous safe LSN.

After logical replication starts, PipelineWise attempts to emit one transactional
``pg_logical_emit_message`` in each tap database. It checks the available function
signature and execution privilege before emission, avoiding an expected source
error when the marker is unavailable or inaccessible. The returned marker LSN
identifies the fence, and the first decoded transaction commit at or beyond that
position provides a safe bookmark boundary even when the selected tables are
idle. Slot feedback advances through that boundary only after the target
acknowledges the state.

For managed PostgreSQL-to-Snowflake runs with an existing state file and one
logical source database that stop at this completed marker, PipelineWise closes
the Singer data pipe and keeps the original replication connection open.
Downstream transformations and buffers drain, and Snowflake
finishes its final load and deletes. PipelineWise immediately persists the
target's acknowledged state, sends final feedback up to the completed boundary,
and checks that PostgreSQL received it before closing the connection. This
avoids leaving the final durable checkpoint unreported until another run.

Final acknowledgement has a ten-minute deadline. After a timeout, failed target,
unreadable state, or lost PostgreSQL connection, the tap logs a warning and
closes without final feedback, as earlier releases did. This alone does not
fail the run; a failed target still fails it. The next run resumes from the
durable target checkpoint. Consumed or buffered records alone
never justify advancing feedback. This finalization requires the managed
PipelineWise state channel and a completed progress-marker transaction. It adds
no YAML setting or state migration.

PostgreSQL can retain an earlier ``restart_lsn`` even after acknowledging the
final checkpoint. Restarting logical decoding can therefore still read older
WAL. Final acknowledgement does not guarantee that every startup read disappears.

If the function is unavailable or inaccessible, replication continues using
the captured current-WAL boundary. Fully filtered idle WAL may then require a
later decodable message before the bookmark and acknowledgement can advance.

.. _postgres_standby_logical_replication:

Logical replication from a standby
----------------------------------

Set ``logical_replication_on_standby: true`` when ``host`` is a direct physical
standby and the tap has no writer endpoint. The default, ``false``, keeps the
primary route described above. Other taps are unaffected.

The standby route requires:

- PostgreSQL 16 or later on the standby. Enable logical decoding on both the
  primary and the standby; on Amazon RDS, enable logical replication on both
  instances. The standby needs ``wal2json`` and slot privileges.
- A native Snowflake target. Managed Iceberg and PostgreSQL targets are refused.
- A primary key on every LOG_BASED table, with ``REPLICA IDENTITY DEFAULT``,
  ``FULL``, or ``USING INDEX`` on the key columns. Replayed changes merge and
  delete by key.
- Stable primary keys. An update that changes a key leaves the row with the old
  key in Snowflake.
- ``break_at_end_lsn: true`` (the default) and no ``replica_*``,
  ``use_secondary``, or ``secondary_*`` settings.
- A full FastSync copy to start each LOG_BASED table. ``sync_start_from`` and
  ``partial_sync_table`` are refused for these tables.
- A slot name, ``pipelinewise_<dbname>_<tap_id>``, that no other tap can use.
  ``validate`` and ``import_config`` reject collisions.

PostgreSQL recommends a physical replication slot between the primary and the
standby, with ``hot_standby_feedback`` enabled. Without them, the primary can
remove catalog rows the standby slot needs, and the standby invalidates it.

The first FastSync creates the tap's slot on the standby before any bookmark.
The standby finishes creating it only after the primary logs a
running-transactions record. Creation fails after ten minutes. On a quiet
primary, run ``SELECT pg_log_standby_snapshot()`` on the primary and retry.

Each FastSync worker saves the standby's ``pg_last_wal_replay_lsn()`` as its
bookmark and then copies the table. Singer replays from the earliest bookmark.
A change already included in a copy can therefore be replayed and merged again.

At startup, Singer samples the standby replay position. It stops after the first
commit at or after that position. If no such commit exists, it stops as soon as
the standby reports that it decoded past the position. The stop position becomes
the saved checkpoint. Otherwise ``max_run_seconds`` or
``logical_poll_total_seconds`` ends the run at its last complete commit.

The standby route acknowledges the slot only up to state that PipelineWise has
saved. It confirms the final position on the same standby after Snowflake loads
it, as described in :ref:`postgres_final_feedback`. A failed load or state save
leaves the slot at the previous saved position. The next run acknowledges that
position.

Standby replication sessions turn off the server's ``wal_sender_timeout``, so
PostgreSQL never asks for a reply that could confirm unsaved progress. A
connection lost without a TCP close keeps the slot in use until TCP keepalives
end it.

Before copying or streaming, PipelineWise refuses to continue when:

- ``host`` is not in recovery, for example after promotion, or runs PostgreSQL
  older than 16;
- the slot is missing while LOG_BASED state exists;
- the slot belongs to another database or plugin, was synchronized from the
  primary, is in use, or was invalidated; or
- the slot confirms a position after the earliest saved bookmark.

The last case means that something outside the tap advanced or recreated the
slot, and changes may be missing. Keep scheduled runs stopped, resolve the
cause, and resync with an unfiltered ``fast_sync``.

Operate a standby tap as follows:

- Stop the tap before ``import_config``. Import refuses while a standby tap is
  running, so a run never mixes old and new configuration.
- Import refuses to change ``host``, ``port``, ``dbname``, or
  ``logical_replication_on_standby`` while LOG_BASED state exists. To move the
  tap, stop it, retire its slot, and remove its LOG_BASED bookmarks. Then import;
  FastSync reloads the tables.
- ``reset_state`` is refused. Use an unfiltered ``fast_sync``. It checks the
  standby, keyed tables, and slot before clearing bookmarks and recreating the
  slot.
- Removing the tap drops only its own inactive slot, using the configuration
  imported before the removal.
- Monitor retained WAL in ``pg_replication_slots`` on the standby.

After an unexpected termination, restart the same tap without advancing state.
Unacknowledged WAL remains replayable while the slot exists. Resync only when the
slot or required WAL is unavailable, and monitor retained WAL during a prolonged
target outage. See :ref:`stream_buffering` and :ref:`troubleshooting`.
