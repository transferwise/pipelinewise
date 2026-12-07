# PostgreSQL logical replication from a standby

Support a managed `tap-postgres` running against a **direct physical standby**
and writing keyed tables to native Snowflake. The reported failure occurred when
six tables changed from `INCREMENTAL` to `LOG_BASED` with the standby in `host`.
That change triggers an initial FastSync. The tap had no separate writer endpoint
and no `sync_start_from` ranges.

Today, FastSync chooses the replay-LSN query only when `replica_host` is set.
With just `host`, it calls `pg_current_wal_lsn()` even on a standby. Singer
makes the same writer-only call at startup. The existing `replica_host` setting
is used for read offload by primary-backed taps. Introduce one optional
`db_conn.logical_replication_on_standby` setting, defaulting to false, to put
only the opted-in tap on the new path. [FastSync bookmark](../../pipelinewise/fastsync/commons/tap_postgres.py#L395) · [Singer startup](tap_postgres/sync_strategies/logical_replication.py#L81) · [Current replica setting](../../docs/connectors/taps/postgres.rst#L102)

## What safety requires

**Slot ownership.** Use the existing tap-specific slot name on the configured
standby and database. Verify that it belongs to this tap. Legacy lookup can
prefer a database-wide slot even when a tap-specific slot exists. The opt-in
must select its exact slot for streaming and maintenance. Check for tap IDs
that map to the same name. An inactive slot alone proves no ownership. Refuse
a missing slot with saved CDC state, or an endpoint or slot replacement with
unverified WAL continuity. A fixed endpoint, reserved slot name and controlled
slot creation and retirement suffice here without a separate registry.
[Slot naming and reset preflight](../../pipelinewise/fastsync/commons/tap_postgres.py#L181) · [Singer slot lookup](tap_postgres/sync_strategies/logical_replication.py#L690)

**Locking.** PostgreSQL admits one active reader per slot. In a PostgreSQL
16.15 trial, the second reader received SQLSTATE `55006`. The original reader
and a reader on another slot both received the next commit. PipelineWise
already has a tap PID lock for `run_tap` and `fast_sync` and a file lock for
FastSync bookmark updates. PostgreSQL's lock does not cover config imports,
state resets or deletion of an inactive slot. Use the existing tap-level
exclusion before reading the config and state that a run will use, or pause
and drain the runner before maintenance. Today's PID lock starts after some
of those reads. Refuse unsafe operations before mutation. A single controlled
runner can meet this requirement without a distributed lock. Verify that
exclusion before enabling the tap. [Run lock](../../pipelinewise/cli/pipelinewise.py#L1404) · [State-file lock](../../pipelinewise/fastsync/commons/utils.py#L446) · [PostgreSQL slot semantics](https://www.postgresql.org/docs/16/logicaldecoding-explanation.html)

**FastSync snapshot.** Keep the existing per-table COPY. Establish the local
slot before the first bookmark. Each worker reads the applied WAL position
on the same standby before COPY. Singer then replays from the earliest saved
table bookmark. This can deliver a keyed change already visible in a later
COPY. The required result is that native Snowflake merges and deletes converge
after replay. This design needs stable keys and usable delete identities.
The source trial used the repository's wal2json 2.6 and no shared snapshot.
With a local slot already present, the real adapter's host-only WAL query
raised SQLSTATE `55000`. Two table copies at different replay bookmarks plus
14 replayed inserts, updates and deletes produced the expected keyed rows,
including a transaction spanning the copies. All seven assertions passed.
The destination was a local keyed model. T4 verifies native Snowflake. [Bookmark before COPY](../../pipelinewise/fastsync/commons/rdbms_to_snowflake.py#L193) · [Earliest bookmark](tap_postgres/final_feedback.py#L35) · [Snowflake keyed merge](../target-snowflake/target_snowflake/db_sync.py#L617)

## Implementation decisions

**Scope.** `validate` and `import_config` accept the opt-in only for
`tap-postgres` to native Snowflake. They reject `replica_*`, `secondary_*`,
`use_secondary`, `break_at_end_lsn: false`, `primary_key_required: false`,
`sync_start_from` on LOG_BASED tables, and a slot name another tap can use.
[Config validation](../../pipelinewise/cli/config.py)

**Acknowledgement.** psycopg2 2.9.12 replaces its flush position with a
keepalive's `wal_end` once feedback reaches the last data message, which is
always true at session start, and its periodic status then sends it
([pqpath.c](https://github.com/psycopg/psycopg2/blob/2_9_12/psycopg/pqpath.c#L1586)).
That would let the slot pass saved state on every quiet run, so the strict
ahead check would refuse healthy taps. The standby loop therefore keeps the slot
at or behind saved state: it suppresses periodic status, sets
`wal_sender_timeout = 0` so PostgreSQL never requests a reply, sends no
first-message or reply-requesting feedback, acknowledges only saved positions
below the last message received between transactions once the target has saved
a commit from the session, and retains the session without status replies until
the target saves the final position. Feedback compares against the slot's own
`confirmed_flush_lsn`, so a run also confirms state an earlier run saved but
could not confirm.
[Standby loop](tap_postgres/sync_strategies/logical_replication.py) ·
[Final feedback](tap_postgres/final_feedback.py)

**Boundaries.** The fence is the replay LSN sampled after the slot checks and
before streaming. A run stops at the first commit at or after it. If none exists,
it stops at the first keepalive at or past the fence with no transaction in
flight. The keepalive position is saved as the checkpoint: the server has
decoded and sent everything before it. This keeps retained WAL bounded on idle
databases, which cannot write the primary route's marker. A run capped by
`max_run_seconds` or `logical_poll_total_seconds` saves and acknowledges its
last complete commit.

**FastSync.** The route prepares the slot once before workers, only when it
copies LOG_BASED tables: standby role and PostgreSQL 16, keyed tables with a
delete identity on the key, and the exact slot. Slot creation is bounded at ten
minutes. Workers read `pg_last_wal_replay_lsn()` on the COPY connection.
[FastSync source](../../pipelinewise/fastsync/commons/tap_postgres.py) ·
[Route preflight](../../pipelinewise/fastsync/postgres_to_snowflake.py)

**Exclusion.** `run_tap` reads its catalog and state under the tap PID lock.
For standby taps, `run_tap`, `fast_sync` and `partial_sync_table` also reload
the tap and target after taking it. `import_config` takes the same lock
for standby taps before writing, refuses while one runs, refuses endpoint or
flag changes with saved LSNs, and checks a removed tap's slot before writing.
`reset_state` is refused. Retirement does not require recovery: it drops only
the tap's own verified inactive slot, so a tap can still be removed after its
host is promoted.
[CLI](../../pipelinewise/cli/pipelinewise.py)

**Known limitations.** The tap PID lock is the existing check-then-write
`python-pidfile` lock, so exclusion assumes one scheduler per tap. Slot-name
collision checks use the imported YAML of all taps, not the generated config of
unselected taps. Primary-key updates leave the old key in Snowflake on every
LOG_BASED route.

**Acceptance coverage.** Unit tests cover a commit crossing the fence, an idle
keepalive after a prior acknowledgement, a capped run's final acknowledgement,
no feedback after a failed state save,
promoted, old and unsafe slots, FastSync slot preparation, config rejections
and the import and reset guards. A real standby and native Snowflake run (T4)
is still required.

## Milestones and tickets

T1 gates enabling the affected tap. T2 and T3 can proceed on a test standby.

### M1. Confirm this tap can use the route

- [ ] **T1. Qualify the source and baseline** (tap owner and DB owner). Verify
  the live engine and recovery role on the direct endpoint, logical decoding
  settings, slot access and `wal2json`. RDS for PostgreSQL supports read-replica
  decoding from 16.1 and requires logical replication enabled on both instances.
  Verify the selected keys and delete identities on the source, including
  composite keys, and their mappings at the target. Confirm a full refresh
  can safely replace the selected target tables. Inspect saved
  state after the failed run and verify the runner can persist it. An incremental
  bookmark cannot establish a CDC start. Preserve any valid CDC bookmarks and
  their slot. Close with the actual endpoint role, keys, slot and state recorded
  in the incident. [RDS prerequisites](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/USER_PostgreSQL.Replication.ReadReplicas.LogicalDecoding.html)

### M2. Fix the two PostgreSQL paths

- [x] **T2. Use the direct standby for FastSync and slot operations** (PipelineWise
  maintainer). Pass the opt-in to the PostgreSQL paths. Check the recovery role
  and version before mutation. Reject conflicting read endpoints. For each
  selected CDC bootstrap, require a keyed full copy. For a first load, create or
  validate the exact tap slot before workers start. Bound the wait for slot
  creation on a quiet source. Read `pg_last_wal_replay_lsn()` on the COPY
  endpoint. Preserve existing per-table publication and state writes. On resume,
  check the slot's database, plugin, validity, retained WAL and
  `confirmed_flush_lsn` against the earliest saved CDC bookmark.
  Refuse an ahead, invalid or foreign slot before COPY or consumption.
  Guard `reset_state`, explicit resync, endpoint/flag changes and tap removal
  before bookmark or config writes. Use the previous imported config for
  decommissioning and retire only the verified inactive slot. Reject cases
  that cannot be handled safely. Leave primary-backed taps on their current paths.
  [State reset](../../pipelinewise/cli/pipelinewise.py#L2926) · [Config write order](../../pipelinewise/cli/pipelinewise.py#L2292) · [Slot cleanup](../../pipelinewise/cli/pipelinewise.py#L3446)
- [x] **T3. Stream and acknowledge on that standby** (PostgreSQL connector
  maintainer). Sample the standby replay position. Process the complete commit
  that reaches or passes it before stopping. Skip the writer-only progress
  marker on this route. Publish state only at fully decoded commits. If no
  commit reaches the sample, bound the idle wait within the tap's schedule
  and retain the last proven checkpoint. Reuse managed final feedback after
  Snowflake has flushed and the runner has saved the state. Confirm receipt
  on the same standby. Test a commit
  crossing the sampled position, idle keepalives after a prior acknowledgement,
  a failed state save and a promoted endpoint. Check retained WAL when the
  source is idle. [Current streaming loop](tap_postgres/sync_strategies/logical_replication.py#L821) · [Final feedback](tap_postgres/final_feedback.py#L152)

### M3. Prove delivery and isolation through normal commands

- [ ] **T4. Run the focused regression and release** (maintainer and tap owner,
  after T2 and T3). Use `import_config` and `run_tap` for an incremental-to-CDC
  switch using an isolated standby on the intended PostgreSQL major and a
  native Snowflake target. Use split files and keyed tables, delay one COPY,
  and commit inserts, updates and deletes during loading. Interrupt a worker
  and retry. Compare destination rows after
  catch-up, persisted checkpoints and the standby slot after restart. Run a
  second tap using the ordinary primary route and a legacy slot. Verify it still
  delivers after the standby tap encounters a refused reset or cleanup. Race
  an import with a run and verify the run sees one consistent config. Check
  omitted and false opt-ins. Include these cases in the existing PR checks,
  update the connector docs, sample and release notes, and verify the released
  image before enabling a tap whose owner has chosen standby replication.
