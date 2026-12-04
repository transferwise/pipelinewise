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