import contextlib
import json
import os
import subprocess
import tempfile
import threading
import time
import unittest
import unittest.mock

import psycopg2

import tap_yugabyte
from tap_yugabyte.final_feedback import FinalFeedbackCoordinator
from tap_yugabyte.sync_strategies import common as sync_common
from tap_yugabyte.sync_strategies import logical_replication

from tests.integration.test_full_table import _capture_singer_messages, _discover_stream
from tests.utils import (
    create_replication_slot,
    drop_replication_slot,
    drop_table,
    ensure_test_table,
    execute_retrying_serialization_failures,
    get_test_connection,
    get_test_connection_config,
    insert_record,
    lsn_to_int,
    set_replication_method_for_stream,
)


class TestLogicalReplication(unittest.TestCase):
    """End-to-end LOG_BASED lifecycle: bootstrap full-table scan, then a pure-logical run
    that observes an UPDATE, a mid-stream ADD COLUMN, an INSERT using the new column, and a DELETE."""

    maxDiff = None
    table_name = 'lr_awesome_table'
    tap_id = 'tap_logical_replication_test'

    @classmethod
    def setUpClass(cls):
        ensure_test_table({
            'name': cls.table_name,
            'columns': [
                {'name': 'id', 'type': 'integer', 'primary_key': True},
                {'name': 'name', 'type': 'character varying'},
                {'name': 'colour', 'type': 'character varying'},
                {'name': 'timestamp_ntz', 'type': 'timestamp without time zone'},
                {'name': 'timestamp_tz', 'type': 'timestamp with time zone'},
            ],
        })
        create_replication_slot(tap_id=cls.tap_id)

    @classmethod
    def tearDownClass(cls):
        drop_replication_slot(tap_id=cls.tap_id)
        drop_table(cls.table_name)

    def test_logical_replication(self):
        conn_config = get_test_connection_config()
        conn_config['tap_id'] = self.tap_id

        stream = _discover_stream(conn_config, self.table_name)
        set_replication_method_for_stream(stream, 'LOG_BASED')
        tap_stream_id = stream['tap_stream_id']
        catalog = {'streams': [stream]}

        with get_test_connection() as conn:
            with conn.cursor() as cur:
                insert_record(cur, self.table_name, {
                    'id': 1, 'name': 'betty', 'colour': 'blue',
                    'timestamp_ntz': '2020-09-01 10:40:59', 'timestamp_tz': '2020-09-01 10:40:59+00',
                })
                insert_record(cur, self.table_name, {
                    'id': 2, 'name': 'smelly', 'colour': 'brown',
                    'timestamp_ntz': '2021-05-01 11:00:00', 'timestamp_tz': '2021-05-01 11:00:00+00',
                })
                insert_record(cur, self.table_name, {
                    'id': 3, 'name': 'pooper', 'colour': 'green',
                    'timestamp_ntz': '2022-01-01 00:00:00', 'timestamp_tz': '2022-01-01 00:00:00+00',
                })

        # First run: no lsn bookmark yet, so this is the full-table bootstrap stage.
        state, messages = _capture_singer_messages(
            tap_yugabyte.do_sync, conn_config, catalog, 'LOG_BASED', {})

        schema_messages = [m for m in messages if m['type'] == 'SCHEMA']
        record_messages = [m for m in messages if m['type'] == 'RECORD']
        self.assertEqual(1, len(schema_messages))
        self.assertEqual(3, len(record_messages))
        self.assertEqual([1, 2, 3], sorted(m['record']['id'] for m in record_messages))

        bootstrap_lsn = state['bookmarks'][tap_stream_id]['lsn']
        self.assertIsNotNone(bootstrap_lsn)
        self.assertIsNone(state['bookmarks'][tap_stream_id].get('bootstrap_in_progress'))

        # Mutate the table: UPDATE, ADD COLUMN, INSERT using the new column, DELETE.
        with get_test_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(f"UPDATE {self.table_name} SET colour = 'purple' WHERE id = 1")

        with get_test_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(f'ALTER TABLE {self.table_name} ADD COLUMN nice_flag boolean')
                # The ALTER TABLE just above bumps the cluster's catalog version; the very
                # next statement on this session can observe a transient, unretryable-by-YB
                # SerializationFailure until that bump propagates - retry it here.
                insert_record(cur, self.table_name, {
                    'id': 4, 'name': 'milky', 'colour': 'black', 'nice_flag': False,
                    'timestamp_ntz': '2022-06-01 00:00:00', 'timestamp_tz': '2022-06-01 00:00:00+00',
                }, retry_serialization_failures=True)
                execute_retrying_serialization_failures(
                    cur, f'DELETE FROM {self.table_name} WHERE id = 3')

        # Second run: an lsn bookmark now exists, so this is a pure-logical (streaming) run.
        state, messages = _capture_singer_messages(
            tap_yugabyte.do_sync, conn_config, catalog, 'LOG_BASED', state)

        record_messages = [m for m in messages if m['type'] == 'RECORD']
        self.assertEqual(3, len(record_messages))

        updated = next(m['record'] for m in record_messages if m['record'].get('id') == 1)
        self.assertEqual('purple', updated['colour'])
        self.assertIsNone(updated.get('_sdc_deleted_at'))

        inserted = next(m['record'] for m in record_messages if m['record'].get('id') == 4)
        self.assertEqual('black', inserted['colour'])
        self.assertEqual(False, inserted['nice_flag'])

        deleted = next(m['record'] for m in record_messages if m['record'].get('id') == 3)
        self.assertIsNotNone(deleted.get('_sdc_deleted_at'))

        schema_messages = [m for m in messages if m['type'] == 'SCHEMA']
        self.assertGreaterEqual(len(schema_messages), 1)
        self.assertEqual(
            sync_common.PATCH_RECORD_UPDATE_MODE,
            schema_messages[0]['schema'][sync_common.RECORD_UPDATE_MODE_SCHEMA_KEY],
        )

        state_messages = [m for m in messages if m['type'] == 'STATE']
        self.assertGreaterEqual(len(state_messages), 1)
        self.assertEqual(state, state_messages[-1]['value'])
        self.assertGreater(state['bookmarks'][tap_stream_id]['lsn'], bootstrap_lsn)


class TestUnselectedTableSlotAdvancement(unittest.TestCase):
    """Changes to a table that is NOT selected must still advance the slot's LSN
    (wal2json still emits BEGIN/COMMIT markers for its transactions) while emitting
    zero RECORD messages."""

    maxDiff = None
    selected_table = 'lr_selected_table'
    unselected_table = 'lr_unselected_table'
    tap_id = 'tap_unselected_table_test'

    @classmethod
    def setUpClass(cls):
        for table in (cls.selected_table, cls.unselected_table):
            ensure_test_table({
                'name': table,
                'columns': [
                    {'name': 'id', 'type': 'integer', 'primary_key': True},
                    {'name': 'val', 'type': 'character varying'},
                ],
            })
        create_replication_slot(tap_id=cls.tap_id)

    @classmethod
    def tearDownClass(cls):
        drop_replication_slot(tap_id=cls.tap_id)
        drop_table(cls.selected_table)
        drop_table(cls.unselected_table)

    def test_unselected_table_slot_advancement(self):
        conn_config = get_test_connection_config()
        conn_config['tap_id'] = self.tap_id

        selected_stream = _discover_stream(conn_config, self.selected_table)
        unselected_stream = _discover_stream(conn_config, self.unselected_table)
        set_replication_method_for_stream(selected_stream, 'LOG_BASED')
        tap_stream_id = selected_stream['tap_stream_id']
        catalog = {'streams': [selected_stream, unselected_stream]}

        # Bootstrap the selected stream only (unselected_stream is never selected).
        state, _ = _capture_singer_messages(
            tap_yugabyte.do_sync, conn_config, catalog, 'LOG_BASED', {})
        initial_lsn = state['bookmarks'][tap_stream_id]['lsn']

        with get_test_connection() as conn:
            with conn.cursor() as cur:
                insert_record(cur, self.unselected_table, {'id': 1, 'val': 'untracked'})

        state, messages = _capture_singer_messages(
            tap_yugabyte.do_sync, conn_config, catalog, 'LOG_BASED', state)

        record_messages = [m for m in messages if m['type'] == 'RECORD']
        self.assertEqual(0, len(record_messages))
        self.assertGreater(state['bookmarks'][tap_stream_id]['lsn'], initial_lsn)


class TestIdleRunAndSlotAcknowledgement(unittest.TestCase):
    """YugabyteDB never streams pg_logical_emit_message, so an idle run ends at the idle timeout and keeps
    its bookmark. A run acknowledges two below the streamed commit in its input state, so the slot trails
    the target by one transaction and the bootstrap boundary leaves it in place."""

    maxDiff = None
    table_name = 'lr_idle_ack_table'
    tap_id = 'tap_idle_ack_test'

    @classmethod
    def setUpClass(cls):
        ensure_test_table({
            'name': cls.table_name,
            'columns': [
                {'name': 'id', 'type': 'integer', 'primary_key': True},
                {'name': 'val', 'type': 'character varying'},
            ],
        })
        create_replication_slot(tap_id=cls.tap_id)

    @classmethod
    def tearDownClass(cls):
        drop_replication_slot(tap_id=cls.tap_id)
        drop_table(cls.table_name)

    @staticmethod
    def _confirmed_flush_lsn(slot_name):
        with get_test_connection() as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = %s', (slot_name,))
                return lsn_to_int(cur.fetchone()[0])

    def test_idle_run_stops_then_acknowledged_commit_advances_slot(self):
        conn_config = get_test_connection_config()
        conn_config['tap_id'] = self.tap_id
        slot_name = logical_replication.generate_replication_slot_name(conn_config['dbname'], self.tap_id)

        stream = _discover_stream(conn_config, self.table_name)
        set_replication_method_for_stream(stream, 'LOG_BASED')
        tap_stream_id = stream['tap_stream_id']
        catalog = {'streams': [stream]}

        state, _ = _capture_singer_messages(tap_yugabyte.do_sync, conn_config, catalog, 'LOG_BASED', {})
        initial_lsn = state['bookmarks'][tap_stream_id]['lsn']
        baseline_confirmed_flush_lsn = self._confirmed_flush_lsn(slot_name)

        started = time.monotonic()
        state, messages = _capture_singer_messages(tap_yugabyte.do_sync, conn_config, catalog, 'LOG_BASED', state)
        self.assertLess(time.monotonic() - started, conn_config['logical_poll_total_seconds'] + 30)
        self.assertEqual([], [m for m in messages if m['type'] == 'RECORD'])
        self.assertEqual(initial_lsn, state['bookmarks'][tap_stream_id]['lsn'])

        with get_test_connection() as conn:
            with conn.cursor() as cur:
                insert_record(cur, self.table_name, {'id': 1, 'val': 'first-commit'})

        state, messages = _capture_singer_messages(tap_yugabyte.do_sync, conn_config, catalog, 'LOG_BASED', state)
        committed_lsn = state['bookmarks'][tap_stream_id]['lsn']
        self.assertGreater(committed_lsn, initial_lsn)
        self.assertEqual([1], [m['record']['id'] for m in messages if m['type'] == 'RECORD'])

        with get_test_connection() as conn:
            with conn.cursor() as cur:
                insert_record(cur, self.table_name, {'id': 2, 'val': 'second-commit'})

        # The slot is acknowledged two below the bookmark, so the last acknowledged transaction replays once.
        state, messages = _capture_singer_messages(tap_yugabyte.do_sync, conn_config, catalog, 'LOG_BASED', state)
        self.assertEqual([1, 2], [m['record']['id'] for m in messages if m['type'] == 'RECORD'])
        second_lsn = state['bookmarks'][tap_stream_id]['lsn']
        self.assertGreater(second_lsn, committed_lsn)
        self.assertGreater(committed_lsn, baseline_confirmed_flush_lsn)
        offset = logical_replication.SLOT_FEEDBACK_LSN_OFFSET
        self.assertLessEqual(self._confirmed_flush_lsn(slot_name), committed_lsn - offset)

        state, messages = _capture_singer_messages(tap_yugabyte.do_sync, conn_config, catalog, 'LOG_BASED', state)
        self.assertEqual([2], [m['record']['id'] for m in messages if m['type'] == 'RECORD'])
        self.assertEqual(second_lsn, state['bookmarks'][tap_stream_id]['lsn'])
        confirmed_flush_lsn = self._confirmed_flush_lsn(slot_name)
        self.assertGreater(confirmed_flush_lsn, baseline_confirmed_flush_lsn)
        self.assertLessEqual(confirmed_flush_lsn, second_lsn - offset)


class TestReplicaIdentityNothing(unittest.TestCase):
    """REPLICA IDENTITY NOTHING streams no updates, so a LOG_BASED sync stops before reading the slot."""

    table_name = 'lr_identity_nothing_table'

    def setUp(self):
        ensure_test_table({'name': self.table_name, 'columns': [{'name': 'id', 'type': 'integer', 'primary_key': True}]})
        self.addCleanup(drop_table, self.table_name)
        with get_test_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(f'ALTER TABLE {self.table_name} REPLICA IDENTITY NOTHING')

    def test_log_based_sync_rejects_replica_identity_nothing(self):
        conn_config = get_test_connection_config()
        conn_config['tap_id'] = 'tap_identity_nothing_test'
        stream = _discover_stream(conn_config, self.table_name)
        set_replication_method_for_stream(stream, 'LOG_BASED')

        with self.assertRaisesRegex(Exception, f'REPLICA IDENTITY NOTHING: public.{self.table_name}'):
            tap_yugabyte.do_sync(conn_config, {'streams': [stream]}, 'LOG_BASED', {})


class TestIntraTransactionBeforeImage(unittest.TestCase):
    """Rows inserted and then changed in one transaction stream correctly on DEFAULT and FULL tables.

    Needs cdc_enable_intra_transactional_before_image=true on the YB-TServers, as set in this connector's
    docker-compose.yml. Without it, the second run fails with BeforeImageUnavailableError. The unselected FULL table
    covers the failure's database-wide reach: YugabyteDB fails before wal2json filters the selected tables.
    """

    maxDiff = None
    tap_id = 'tap_intra_txn_before_image_test'
    selected_tables = {'lr_intra_txn_default': 'DEFAULT', 'lr_intra_txn_full': 'FULL'}
    unselected_table = 'lr_intra_txn_unselected'
    transactions = [
        ["INSERT INTO {t} VALUES (1, 'a1', 1)", "UPDATE {t} SET a = 'a1x' WHERE id = 1"],
        ["INSERT INTO {t} VALUES (2, 'a2', 2)", 'DELETE FROM {t} WHERE id = 2'],
        ["INSERT INTO {t} VALUES (3, 'a3', 3)", "UPDATE {t} SET a = 'a3x' WHERE id = 3",
         'DELETE FROM {t} WHERE id = 3'],
        ["INSERT INTO {t} VALUES (4, 'a4', 4)", 'UPDATE {t} SET id = 40 WHERE id = 4'],
        ["INSERT INTO {t} VALUES (6, 'a6', 6)", "UPDATE {t} SET a = 'a6x' WHERE id = 6",
         'UPDATE {t} SET b = 66 WHERE id = 6'],
        ["UPDATE {t} SET a = 'a5x' WHERE id = 5", 'DELETE FROM {t} WHERE id = 5'],
        ["UPDATE {t} SET a = 'a7x' WHERE id = 7", 'UPDATE {t} SET b = 77 WHERE id = 7'],
    ]

    @classmethod
    def setUpClass(cls):
        identities = {**cls.selected_tables, cls.unselected_table: 'FULL'}
        for table_name, identity in identities.items():
            ensure_test_table({
                'name': table_name,
                'columns': [
                    {'name': 'id', 'type': 'integer', 'primary_key': True},
                    {'name': 'a', 'type': 'character varying'},
                    {'name': 'b', 'type': 'integer'},
                ],
            })
            with get_test_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(f'ALTER TABLE {table_name} REPLICA IDENTITY {identity}')
                    cur.execute(f"INSERT INTO {table_name} VALUES (5, 'a5', 5), (7, 'a7', 7)")
        # The slot fixes each table's replica identity when it is created.
        create_replication_slot(tap_id=cls.tap_id)

    @classmethod
    def tearDownClass(cls):
        drop_replication_slot(tap_id=cls.tap_id)
        for table_name in [*cls.selected_tables, cls.unselected_table]:
            drop_table(table_name)

    @staticmethod
    def _replay(records):
        """Apply PATCH records and deletes in order, as a target would."""
        rows = {}
        for record in records:
            if record.get('_sdc_deleted_at'):
                rows.pop(record['id'], None)
            else:
                rows.setdefault(record['id'], {}).update(
                    {key: value for key, value in record.items() if not key.startswith('_sdc_')})
        return rows

    def test_inserted_then_changed_rows_replay_to_source(self):
        conn_config = get_test_connection_config()
        conn_config['tap_id'] = self.tap_id
        streams = []
        for table_name in self.selected_tables:
            stream = _discover_stream(conn_config, table_name)
            set_replication_method_for_stream(stream, 'LOG_BASED')
            streams.append(stream)
        catalog = {'streams': streams}

        state, bootstrap_messages = _capture_singer_messages(
            tap_yugabyte.do_sync, conn_config, catalog, 'LOG_BASED', {})
        bootstrap_lsns = {s['tap_stream_id']: state['bookmarks'][s['tap_stream_id']]['lsn'] for s in streams}

        with get_test_connection() as conn:
            with conn.cursor() as cur:
                for table_name in [*self.selected_tables, self.unselected_table]:
                    for statements in self.transactions:
                        cur.execute('BEGIN')
                        for statement in statements:
                            cur.execute(statement.format(t=table_name))
                        cur.execute('COMMIT')

        state, messages = _capture_singer_messages(tap_yugabyte.do_sync, conn_config, catalog, 'LOG_BASED', state)

        with get_test_connection() as conn:
            with conn.cursor() as cur:
                for stream in streams:
                    with self.subTest(table=stream['table_name']):
                        records = [m['record'] for m in [*bootstrap_messages, *messages]
                                   if m['type'] == 'RECORD' and m['stream'] == stream['tap_stream_id']]
                        cur.execute(f"SELECT id, a, b FROM {stream['table_name']} ORDER BY id")
                        source = {row[0]: {'id': row[0], 'a': row[1], 'b': row[2]} for row in cur.fetchall()}
                        self.assertEqual(source, self._replay(records))
                        self.assertGreater(
                            state['bookmarks'][stream['tap_stream_id']]['lsn'], bootstrap_lsns[stream['tap_stream_id']])


class TestFinalFeedbackConfirmsCurrentRun(unittest.TestCase):
    """With managed final feedback, a run that reaches its HybridTime boundary confirms its own durable
    checkpoint on the original session, instead of leaving it for the next run's first message."""

    maxDiff = None
    selected_table = 'lr_final_feedback_table'
    ticker_table = 'lr_final_feedback_ticker'
    tap_id = 'tap_final_feedback_test'

    @classmethod
    def setUpClass(cls):
        for table in (cls.selected_table, cls.ticker_table):
            ensure_test_table({
                'name': table,
                'columns': [
                    {'name': 'id', 'type': 'integer', 'primary_key': True},
                    {'name': 'val', 'type': 'character varying'},
                ],
            })
        create_replication_slot(tap_id=cls.tap_id)

    @classmethod
    def tearDownClass(cls):
        drop_replication_slot(tap_id=cls.tap_id)
        drop_table(cls.selected_table)
        drop_table(cls.ticker_table)

    @contextlib.contextmanager
    def _ticker(self):
        """Commit to an unselected table so each run receives a message past its boundary."""
        stop = threading.Event()

        def tick():
            # psycopg2 2.9 wraps `with connection` in a transaction even with autocommit, so commit per row instead.
            conn = get_test_connection()
            try:
                with conn.cursor() as cur:
                    tick_id = 0
                    while not stop.wait(0.5):
                        tick_id += 1
                        insert_record(cur, self.ticker_table, {'id': tick_id, 'val': 'tick'},
                                      retry_serialization_failures=True)
            finally:
                conn.close()

        worker = threading.Thread(target=tick, daemon=True)
        worker.start()
        try:
            yield
        finally:
            stop.set()
            worker.join(timeout=10)

    @staticmethod
    def _confirmed_flush_lsn(slot_name):
        with get_test_connection() as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = %s', (slot_name,))
                return lsn_to_int(cur.fetchone()[0])

    def test_final_target_ack_is_confirmed_before_a_new_replication_session(self):
        conn_config = get_test_connection_config()
        conn_config['tap_id'] = self.tap_id
        slot_name = logical_replication.generate_replication_slot_name(conn_config['dbname'], self.tap_id)
        stream = _discover_stream(conn_config, self.selected_table)
        set_replication_method_for_stream(stream, 'LOG_BASED')
        tap_stream_id = stream['tap_stream_id']
        catalog = {'streams': [stream]}
        offset = logical_replication.SLOT_FEEDBACK_LSN_OFFSET

        state, _ = _capture_singer_messages(tap_yugabyte.do_sync, conn_config, catalog, 'LOG_BASED', {})
        with tempfile.TemporaryDirectory() as directory, self._ticker():
            state_file = os.path.join(directory, 'target-state.json')
            with open(state_file, 'w', encoding='utf-8') as handle:
                json.dump(state, handle)

            # Until a new slot reports a confirmed hybrid-time position, YugabyteDB ignores feedback sent during
            # the tap's sessions, so those runs keep the next-run acknowledgement instead of waiting for the deadline.
            self.assertLess(self._confirmed_flush_lsn(slot_name), 1 << 32)
            for run in range(5):
                if self._confirmed_flush_lsn(slot_name) >= 1 << 32:
                    break
                skipped = FinalFeedbackCoordinator(state_file, timeout_seconds=30)
                try:
                    state, _ = _capture_singer_messages(
                        tap_yugabyte.do_sync, conn_config, catalog, 'LOG_BASED', state, state_file,
                        final_feedback=skipped)
                    self.assertEqual([], skipped.sessions)
                finally:
                    skipped.close()
                with open(state_file, 'w', encoding='utf-8') as handle:
                    json.dump(state, handle)
            self.assertGreaterEqual(self._confirmed_flush_lsn(slot_name), 1 << 32)
            self.assertGreater(run, 0)

            # Separate transactions (not one `with connection` block) so a later ticker commit, not the selected
            # row, is the run's last consumed transaction.
            conn = get_test_connection()
            try:
                with conn.cursor() as cur:
                    insert_record(cur, self.selected_table, {'id': 1, 'val': 'final-feedback'})
                    insert_record(cur, self.ticker_table, {'id': 0, 'val': 'tick'},
                                  retry_serialization_failures=True)
            finally:
                conn.close()

            coordinator = FinalFeedbackCoordinator(state_file, timeout_seconds=30)
            try:
                state, messages = _capture_singer_messages(
                    tap_yugabyte.do_sync, conn_config, catalog, 'LOG_BASED', state, state_file,
                    final_feedback=coordinator)
                self.assertIn(1, [m['record']['id'] for m in messages if m['type'] == 'RECORD'])

                self.assertEqual(1, len(coordinator.sessions))
                original_connection = coordinator.sessions[0].connection
                safe_lsn = coordinator.sessions[0].safe_lsn
                self.assertEqual(0, original_connection.closed)
                self.assertEqual(safe_lsn, state['bookmarks'][tap_stream_id]['lsn'])
                # Before the target acknowledges, the slot still trails the new checkpoint.
                self.assertLess(self._confirmed_flush_lsn(slot_name), safe_lsn - offset)

                # Simulate the core's durable target ACK after the target finishes.
                # Actual fd-1 EOF is exercised in a database-free subprocess test.
                with open(state_file, 'w', encoding='utf-8') as handle:
                    json.dump(state, handle)
                    handle.flush()
                    os.fsync(handle.fileno())
                with unittest.mock.patch('tap_yugabyte.final_feedback.seal_singer_output'):
                    coordinator.finish()

                self.assertNotEqual(0, original_connection.closed)
                self.assertGreaterEqual(self._confirmed_flush_lsn(slot_name), safe_lsn - offset)
            finally:
                coordinator.close()

            # The next run starts at the confirmed position and replays at most the last acknowledged transaction,
            # which is a ticker commit, so the selected row is not sent again.
            with unittest.mock.patch.object(logical_replication, '_slot_lsn',
                                            wraps=logical_replication._slot_lsn) as slot_lsn:
                state, messages = _capture_singer_messages(
                    tap_yugabyte.do_sync, conn_config, catalog, 'LOG_BASED', state, state_file)
            self.assertEqual(safe_lsn, slot_lsn.call_args_list[0].args[0])
            self.assertNotIn(1, [m['record']['id'] for m in messages if m['type'] == 'RECORD'])


SYS_CATALOG_TABLET_ID = '00000000000000000000000000000000'


class TestFinalFeedbackAdvancesTabletCheckpoints(unittest.TestCase):
    """YugabyteDB saves a slot's per-tablet checkpoints only from a session that acknowledged its own changes and
    stayed open past the tablet's save interval. Without that, the master sys.catalog checkpoint stays at slot
    creation until its WAL is garbage collected and the slot breaks."""

    selected_table = 'lr_checkpoint_table'
    ticker_table = 'lr_checkpoint_ticker'
    churn_database = 'lr_checkpoint_catalog_churn'
    tap_id = 'tap_checkpoint_test'

    @classmethod
    def setUpClass(cls):
        for table in (cls.selected_table, cls.ticker_table):
            ensure_test_table({
                'name': table,
                'columns': [
                    {'name': 'id', 'type': 'integer', 'primary_key': True},
                    {'name': 'val', 'type': 'character varying'},
                ],
            })
        cls._execute_autocommit(f'DROP DATABASE IF EXISTS {cls.churn_database}')
        cls._execute_autocommit(f'CREATE DATABASE {cls.churn_database}')
        create_replication_slot(tap_id=cls.tap_id)

    @classmethod
    def tearDownClass(cls):
        drop_replication_slot(tap_id=cls.tap_id)
        drop_table(cls.selected_table)
        drop_table(cls.ticker_table)
        cls._execute_autocommit(f'DROP DATABASE IF EXISTS {cls.churn_database}')

    @staticmethod
    def _execute_autocommit(sql, dbname=None):
        config = get_test_connection_config()
        conn = psycopg2.connect(host=config['host'], port=config['port'], user=config['user'],
                                password=config['password'], dbname=dbname or config['dbname'])
        conn.autocommit = True
        try:
            with conn.cursor() as cur:
                execute_retrying_serialization_failures(cur, sql)
        finally:
            conn.close()

    def _churn_catalog(self, tables=20):
        """Write sys.catalog entries from another database, as unrelated DDL does on a shared cluster."""
        for table_id in range(tables):
            self._execute_autocommit(f'CREATE TABLE churn_{table_id} (id int PRIMARY KEY)', self.churn_database)
            self._execute_autocommit(f'DROP TABLE churn_{table_id}', self.churn_database)

    @staticmethod
    def _stream_id(slot_name):
        conn = get_test_connection()
        try:
            with conn.cursor() as cur:
                cur.execute('SELECT yb_stream_id FROM pg_replication_slots WHERE slot_name = %s', (slot_name,))
                return cur.fetchone()[0]
        finally:
            conn.close()

    @staticmethod
    def _tablet_checkpoints(stream_id):
        """Return {tablet_id: checkpoint op index} for the stream, read through YCQL inside the test container."""
        container = os.environ.get('TAP_YUGABYTE_CONTAINER', 'yugabyte')
        command = ['docker', 'exec', container, 'bash', '-c',
                   'bin/ycqlsh "$(hostname -i)" -e "SELECT tablet_id, stream_id, checkpoint FROM system.cdc_state"']
        # YCQL starts after YSQL, so a freshly started container may not answer yet.
        for _ in range(20):
            result = subprocess.run(command, capture_output=True, text=True, timeout=60)
            if result.returncode == 0:
                break
            time.sleep(3)
        else:
            raise AssertionError(f'Unable to read system.cdc_state through YCQL: {result.stderr[-500:]}')
        output = result.stdout
        checkpoints = {}
        for line in output.splitlines():
            columns = [column.strip() for column in line.split('|')]
            if len(columns) != 3 or columns[1] != stream_id or not columns[0].isalnum():
                continue
            checkpoints[columns[0]] = int(columns[2].split('.')[1])
        return checkpoints

    def _run_with_final_feedback(self, conn_config, catalog, state, state_file, hold_seconds):
        """One managed run: stream to the boundary, let the 'target' store state, then finish final feedback."""
        conn = get_test_connection()
        try:
            with conn.cursor() as cur:
                insert_record(cur, self.selected_table, {'id': int(time.time() * 1000) % 2_000_000_000,
                                                         'val': 'checkpoint'}, retry_serialization_failures=True)
        finally:
            conn.close()
        coordinator = FinalFeedbackCoordinator(state_file, timeout_seconds=60, hold_seconds=hold_seconds)
        try:
            state, _ = _capture_singer_messages(
                tap_yugabyte.do_sync, conn_config, catalog, 'LOG_BASED', state, state_file, final_feedback=coordinator)
            self.assertEqual(1, len(coordinator.sessions), 'the run must hand its session to final feedback')
            with open(state_file, 'w', encoding='utf-8') as handle:
                json.dump(state, handle)
            with unittest.mock.patch('tap_yugabyte.final_feedback.seal_singer_output'):
                coordinator.finish()
        finally:
            coordinator.close()
        return state

    def test_held_final_feedback_advances_sys_catalog_checkpoint_and_no_hold_does_not(self):
        conn_config = get_test_connection_config()
        conn_config['tap_id'] = self.tap_id
        slot_name = logical_replication.generate_replication_slot_name(conn_config['dbname'], self.tap_id)
        stream = _discover_stream(conn_config, self.selected_table)
        set_replication_method_for_stream(stream, 'LOG_BASED')
        catalog = {'streams': [stream]}
        stream_id = self._stream_id(slot_name)

        state, _ = _capture_singer_messages(tap_yugabyte.do_sync, conn_config, catalog, 'LOG_BASED', {})
        with tempfile.TemporaryDirectory() as directory, \
                TestFinalFeedbackConfirmsCurrentRun._ticker(self):
            state_file = os.path.join(directory, 'target-state.json')
            # A new slot ignores feedback until it confirms a position; plain runs get it there.
            for _ in range(5):
                if TestFinalFeedbackConfirmsCurrentRun._confirmed_flush_lsn(slot_name) >= 1 << 32:
                    break
                state, _ = _capture_singer_messages(
                    tap_yugabyte.do_sync, conn_config, catalog, 'LOG_BASED', state, state_file)
            self.assertGreaterEqual(TestFinalFeedbackConfirmsCurrentRun._confirmed_flush_lsn(slot_name), 1 << 32)
            initial = self._tablet_checkpoints(stream_id)
            self.assertIn(SYS_CATALOG_TABLET_ID, initial, 'an implicit slot must poll sys.catalog')

            # Negative control: acknowledging and disconnecting at once never saves the catalog checkpoint, which
            # proves the assertion below detects the bug rather than passing by accident.
            self._churn_catalog()
            state = self._run_with_final_feedback(conn_config, catalog, state, state_file, hold_seconds=0)
            unheld = self._tablet_checkpoints(stream_id)
            self.assertEqual(initial[SYS_CATALOG_TABLET_ID], unheld[SYS_CATALOG_TABLET_ID],
                             f'checkpoints without hold: initial={initial}, after={unheld}')

            self._churn_catalog()
            self._run_with_final_feedback(conn_config, catalog, state, state_file, hold_seconds=20)
            held = self._tablet_checkpoints(stream_id)
            self.assertGreater(held[SYS_CATALOG_TABLET_ID], unheld[SYS_CATALOG_TABLET_ID],
                               f'checkpoints with hold: before={unheld}, after={held}')
            user_tablets = [tablet for tablet in held if tablet != SYS_CATALOG_TABLET_ID]
            self.assertTrue(user_tablets)
            # A busy user tablet may save its newer checkpoint only in a later run, so require only no regression.
            self.assertTrue(all(held[tablet] >= unheld[tablet] for tablet in user_tablets),
                            f'user tablet checkpoints: before={unheld}, after={held}')
