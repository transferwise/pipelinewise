# tap-yugabyte final acknowledgement and per-tablet checkpoints

## Intended behaviour

A managed tap-yugabyte run into target-snowflake or target-postgres, with an existing state file, finishes like this:

1. **It stops at its boundary.** The run stops when it receives a change committed after the HybridTime boundary
   captured before streaming. It must also have consumed at least one commit.
2. **It hands off the open session.** The tap seals Singer output (fd 1 is replaced with `/dev/null`) and keeps the
   replication session open. The target finishes its final load. PipelineWise writes the target's state at once.
3. **It acknowledges.** Once the state file reaches the run's bookmark, the tap sends feedback at bookmark − 2 on the
   same session. It then polls `pg_replication_slots` until `confirmed_flush_lsn` reports it.
4. **It holds the session.** The tap keeps the session open for `final_feedback_hold_seconds` (default 20). It sends
   only status replies and reads no more WAL. Then it closes.

Every other ending closes the session immediately and leaves the acknowledgement to the next run:

- the source went idle (`logical_poll_total_seconds`);
- `max_run_seconds` was reached;
- no commit was consumed;
- an error;
- a slot whose `confirmed_flush_lsn` is still `0/2`.

## Why: per-tablet checkpoints

For every tablet a slot reads, YugabyteDB keeps a checkpoint in `system.cdc_state`. This includes the master
`sys.catalog` tablet for implicit slots, the 2026.1 default. WAL GC retains a tablet's log only from that checkpoint.

The checkpoint is saved only when all three of these happen:

1. **The session acknowledges a transaction it streamed itself.** The virtual WAL maps each transaction it shipped in
   the session to each tablet's read position at that moment. An acknowledgement drops older entries. The oldest
   remaining entry becomes the explicit checkpoint (`cdcsdk_virtual_wal.cc`: `UpdateAndPersistLSNInternal`,
   `TruncateMetaMap`, `PopulateGetChangesRequest`).
2. **A later `GetChanges` to the tablet carries that explicit checkpoint.**
3. **`cdc_state_checkpoint_update_interval_ms` (15 s) has passed since the tablet's last save.** Before that, only the
   tserver's in-memory copy changes (`cdc_service.cc`: `UpdateCheckpoint`).

Before this change the tap acknowledged a run's bookmark only at the start of the next run, on a new session. That
acknowledgement maps to the new session's first map entries, which hold the stored checkpoints. The first
`GetChanges` of each session then saved those old values again.

Busy tablets still advanced, because replaying the previous run's tail took several reads. `sys.catalog` did not.
On one production source its checkpoint stayed at the creation index for 8 days. The masters then deleted that WAL
(`cdc_wal_retention_time_secs`), and every run failed with `The logs from index 28279 have been garbage collected`.
The slot's own restart LSN kept moving, so `pg_replication_slots` looked healthy throughout.

## Decisions

- **D1. Ack point: bookmark − 2** (`SLOT_FEEDBACK_LSN_OFFSET`). A transaction's commit LSN can equal the next
  transaction's begin LSN, so the tap acknowledges two below the bookmark. The last transaction is replayed once.
  Probed on 2026-10-27 and 2026-11-27, with no loss.
- **D2. Handoff only on a boundary stop with a consumed commit.** A message past the boundary proves that every
  earlier commit was delivered, because the virtual WAL streams in commit order. An idle run has no such proof, so it
  acknowledges nothing newer.
- **D3. Hold after the server confirms; status replies only.** The server keeps polling tablets while the session is
  open. Spike runs P1a and P1b used a busy and a light writer. With status-only replies, sys.catalog advanced on every
  run: 788 → 2387 → 7921 → 13366 and so on. Never reading WAL after the boundary also prevents psycopg2's keepalive
  reply from promoting `flush_lsn` to `wal_end`. The default is 20 s, the 15 s interval plus a margin. A 16 s hold
  also worked (P4), and a 5 s hold did not (B2).
- **D4. Hold failures only warn.** By then the acknowledgement is confirmed. A lost hold costs only this run's
  checkpoint advance, and the next run retries.
- **D5. Quiet sources.** A source with no tracked commits gets no final acknowledgement, so its checkpoints stay put
  (P2: sys.catalog stuck at 2307 for 6 runs). If that lasts longer than `cdc_wal_retention_time_secs`, the slot may
  expire and need a resync. This was accepted on 2026-12-03, rather than acknowledging positions that later changes
  could still precede.
- **D6. Routes.** target-snowflake is the production route. target-postgres also emits STATE only after its final
  flush, and serves fast local and CI tests. tap-postgres keeps its Snowflake-only scope.
- **D7. Slot type is out of scope.** The master decides at slot creation whether a slot reads sys.catalog
  (`xrepl_catalog_manager.cc`, `DetectsPublicationChangesImplicitly`). That decision uses the non-runtime flags
  `ysql_yb_enable_implicit_dynamic_tables_logical_replication` and `cdc_enable_dynamic_schema_changes`. PipelineWise
  documents the trade-off but cannot choose it.

## Evidence

- **Local reproduction and fix:** the spike `spikes/syscatalog_gc` (gitignored, local only), on YugabyteDB
  2026.1.2.0-b137. Production runs 2026.1.0.0-b118, which could not be pulled locally.
- **Ack pattern before this change (runs A2, H):** sys.catalog stayed at its creation checkpoint. Run B2 reproduced
  the production error.
- **Final ack with a 20 s hold (F1):** sys.catalog moved from 788 to 44767, and user tablets from 2 to 537.
- **Lower `cdc_state_checkpoint_update_interval_ms` alone (F2):** no effect.
- **`log_max_seconds_to_retain=0` (D2 run):** no effect.
- **YCQL disabled (Y3):** CDC still worked, and the checkpoint advanced from 780 to 24225. YCQL is needed only to
  read `system.cdc_state`.

## Affected components

- `tap_yugabyte/final_feedback.py`: coordinator, hold, and validation of `final_feedback_hold_seconds`.
- `tap_yugabyte/sync_strategies/logical_replication.py`: boundary-stop handoff and the new-slot guard.
- `tap_yugabyte/__init__.py`: reads the setting and runs `finish`/`close` around `do_sync`.
- `pipelinewise/cli/commands.py`, `pipelinewise/cli/pipelinewise.py`: environment opt-in and immediate state writes
  for the two routes.
- Docs: `docs/connectors/taps/yugabyte.rst` (`yugabyte_final_feedback`) and `docs/user_guide/troubleshooting.rst`.

## Failure-case acceptance tests

- **Unit, `tests/unit/test_final_feedback.py`:**
  - waits for the target state, acks bookmark − 2, and requires server confirmation before the deadline;
  - the hold starts only after confirmation, lasts the configured time, sends status-only replies and never reads WAL;
  - a hold failure warns and closes;
  - a hold of 0 closes at once;
  - invalid settings are rejected;
  - a real OS pipe gets EOF while the tap waits.
- **Unit, `tests/unit/test_logical_replication.py::TestFinalFeedbackHandoff`:** only a boundary stop with a commit
  hands off. Idle, no-commit, error, unconfirmed-slot and no-coordinator runs close.
- **Root, `tests/units/cli/test_final_feedback.py`:** the opt-in and immediate state writes apply exactly to
  tap-yugabyte with target-snowflake or target-postgres, and to tap-postgres with target-snowflake.
- **Integration, `tests/integration/test_logical_replication.py::TestFinalFeedbackAdvancesTabletCheckpoints`:**
  runs against a real YugabyteDB, with catalog churn from another database:
  - with a hold of 0, the sys.catalog checkpoint in `system.cdc_state` does not move (negative control);
  - with a 20 s hold, it advances, and user tablets advance too.
- **Integration, `TestFinalFeedbackConfirmsCurrentRun`:** the slot confirms the run's checkpoint before the next
  session, and the next run does not resend the selected row.
- **E2E, `tests/end_to_end/helpers/yugabyte_recovery.py::assert_final_feedback_holds`:** through `pipelinewise
  run_tap`, a run that stops at its boundary logs the hold, and the slot confirms bookmark − 2. The shared E2E taps
  set `break_at_end_lsn: false`, so the helper switches it on for these runs only. Used by
  `test_target_postgres.py::test_yugabyte_to_pg_final_feedback_confirms_each_run` and step 4 of
  `test_replicate_yugabyte_to_sf.py`.
