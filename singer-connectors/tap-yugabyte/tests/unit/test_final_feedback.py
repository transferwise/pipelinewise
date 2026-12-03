"""Durability, terminal pipe EOF, checkpoint hold and cleanup regressions for managed final feedback."""

import json
import signal
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call

import psycopg2
import pytest

import tap_yugabyte
from tap_yugabyte import final_feedback as feedback


def state_at(**stream_lsns):
    return {'bookmarks': {stream: {'lsn': lsn} for stream, lsn in stream_lsns.items()}}


@pytest.fixture
def managed_session(tmp_path, monkeypatch):
    state_file = tmp_path / 'state.json'
    state_file.write_text(json.dumps(state_at(first=200, second=200)), encoding='utf-8')
    # A zero hold keeps these tests on the acknowledgement path; hold tests set it explicitly.
    coordinator = feedback.FinalFeedbackCoordinator(str(state_file), hold_seconds=0)
    conn, cursor, metadata_conn, metadata_cursor = (Mock() for _ in range(4))
    cursor.read_message.return_value = None
    metadata_conn.cursor.return_value.__enter__ = Mock(return_value=metadata_cursor)
    metadata_conn.cursor.return_value.__exit__ = Mock(return_value=False)
    metadata_cursor.fetchone.return_value = (True,)
    monkeypatch.setattr(feedback.yb_db, 'open_connection', Mock(return_value=metadata_conn))
    monkeypatch.setattr(feedback, 'seal_singer_output', Mock())
    monkeypatch.setattr(feedback, 'select', Mock(return_value=([], [], [])))
    streams = [{'tap_stream_id': stream} for stream in ('first', 'second')]
    config = {'dbname': 'first_database'}
    coordinator.retain(conn, cursor, config, streams, 200, 'slot')
    return SimpleNamespace(coordinator=coordinator, state_file=state_file, conn=conn, cursor=cursor,
                           metadata_conn=metadata_conn, metadata_cursor=metadata_cursor,
                           config=config, streams=streams)


def test_waits_for_every_stream_before_capped_feedback_and_server_confirmation(managed_session):
    session = managed_session
    session.state_file.write_text(json.dumps(state_at(first=900, second=199)), encoding='utf-8')
    events = []

    def target_finishes(*_):
        session.cursor.send_feedback.assert_not_called()
        session.state_file.write_text(json.dumps(state_at(first=900, second=800)), encoding='utf-8')
        events.append('target_durable')

    feedback.select.side_effect = target_finishes
    session.cursor.send_feedback.side_effect = lambda **_: events.append('feedback')
    session.metadata_cursor.fetchone.side_effect = lambda: (events.append('server_confirmed') is None,)
    session.conn.close.side_effect = lambda: events.append('closed')

    session.coordinator.finish()

    assert events == ['target_durable', 'feedback', 'server_confirmed', 'closed']
    session.cursor.send_feedback.assert_called_once_with(write_lsn=198, flush_lsn=198, reply=True, force=True)
    assert session.metadata_conn.autocommit is True
    assert session.metadata_cursor.execute.call_args == call(
        'SELECT confirmed_flush_lsn >= %s::pg_lsn FROM pg_replication_slots WHERE slot_name = %s', ('0/C6', 'slot'))
    session.cursor.close.assert_called_once_with()
    session.metadata_conn.close.assert_called_once_with()


@pytest.mark.parametrize('invalid_state', [None, '{', '\udcff', '{}',
                                         json.dumps(state_at(first=200)),
                                         json.dumps(state_at(first=200, second=True)),
                                         json.dumps(state_at(first=200, second=-1)),
                                         json.dumps(state_at(first=200, second='200')),
                                         json.dumps(state_at(first=200, second=199))])
def test_missing_corrupt_or_stale_ack_times_out_without_feedback(managed_session, monkeypatch, invalid_state):
    session = managed_session
    if invalid_state is None:
        session.state_file.unlink()
    else:
        session.state_file.write_bytes(invalid_state.encode('utf-8', errors='surrogateescape'))
    session.coordinator.timeout_seconds = 3
    monkeypatch.setattr(feedback.time, 'monotonic', Mock(side_effect=range(10)))

    with pytest.raises(feedback.FinalFeedbackError, match='Timed out'):
        session.coordinator.finish()

    session.cursor.send_feedback.assert_not_called()
    feedback.yb_db.open_connection.assert_not_called()
    session.conn.close.assert_called_once_with()
    session.cursor.close.assert_called_once_with()


@pytest.mark.parametrize('failure_point', ['send', 'connect', 'query'])
def test_yugabyte_failure_is_sanitized_and_closes_all_sessions(managed_session, failure_point):
    session = managed_session
    failure = psycopg2.OperationalError('private connection or source value')
    operations = {'send': session.cursor.send_feedback,
                  'connect': feedback.yb_db.open_connection, 'query': session.metadata_cursor.execute}
    operations[failure_point].side_effect = failure
    other_conn, other_cursor = Mock(), Mock()
    session.coordinator.retain(other_conn, other_cursor, {}, session.streams, 200, 'second_slot')

    with pytest.raises(feedback.FinalFeedbackError, match='Connection failed') as error:
        session.coordinator.finish()

    assert 'private' not in str(error.value)
    session.conn.close.assert_called_once_with()
    other_conn.close.assert_called_once_with()
    other_cursor.close.assert_called_once_with()


def test_missing_server_slot_fails_without_claiming_confirmation(managed_session):
    session = managed_session
    session.metadata_cursor.fetchone.return_value = None
    with pytest.raises(feedback.FinalFeedbackError, match='slot is missing'):
        session.coordinator.finish()
    session.conn.close.assert_called_once_with()


def test_final_feedback_does_not_read_driver_keepalives_that_can_promote_flush_lsn(managed_session):
    session = managed_session
    session.cursor.read_message.side_effect = AssertionError('read after completed marker')
    session.metadata_cursor.fetchone.side_effect = [(False,), (True,)]
    session.coordinator.finish()
    session.cursor.read_message.assert_not_called()
    session.cursor.send_feedback.assert_called_once_with(write_lsn=198, flush_lsn=198, reply=True, force=True)
    feedback.select.assert_called_once_with([], [], [], feedback.POLL_INTERVAL_SECONDS)


@pytest.mark.parametrize('heartbeat_fails', [False, True])
def test_waiting_for_target_sends_only_nonadvancing_status_without_reading_wal(
        managed_session, monkeypatch, heartbeat_fails):
    session = managed_session
    session.state_file.write_text(json.dumps(state_at(first=100, second=100)), encoding='utf-8')
    session.cursor.read_message.side_effect = AssertionError('must not consume future WAL')
    clock = [0.0]
    monkeypatch.setattr(feedback.time, 'monotonic', lambda: clock[0])
    heartbeat_calls = []
    original_callback = feedback.extensions.get_wait_callback()

    def send_feedback(**values):
        heartbeat_calls.append(values)
        if values == {'force': True}:
            assert feedback.extensions.get_wait_callback() is original_callback
            if heartbeat_fails:
                raise psycopg2.OperationalError('heartbeat connection failure')
            session.state_file.write_text(json.dumps(state_at(first=300, second=400)), encoding='utf-8')

    def wait(*_):
        clock[0] += feedback.STATUS_INTERVAL_SECONDS

    session.cursor.send_feedback.side_effect = send_feedback
    feedback.select.side_effect = wait
    if heartbeat_fails:
        with pytest.raises(feedback.FinalFeedbackError, match='Connection failed'):
            session.coordinator.finish()
        assert heartbeat_calls == [{'force': True}]
        feedback.yb_db.open_connection.assert_not_called()
    else:
        session.coordinator.finish()
        assert heartbeat_calls == [{'force': True}, {'write_lsn': 198, 'flush_lsn': 198, 'reply': True, 'force': True}]
    session.cursor.read_message.assert_not_called()
    session.conn.close.assert_called_once_with()


@pytest.mark.parametrize('fail', [False, True])
def test_metadata_wait_callback_is_restored_after_success_or_error(managed_session, fail):
    session = managed_session
    original_callback = feedback.extensions.get_wait_callback()
    callback_seen = []

    def execute(*_):
        callback_seen.append(feedback.extensions.get_wait_callback())
        if fail:
            raise psycopg2.OperationalError('metadata failure')

    session.metadata_cursor.execute.side_effect = execute
    if fail:
        with pytest.raises(feedback.FinalFeedbackError, match='Connection failed'):
            session.coordinator.finish()
    else:
        session.coordinator.finish()
    assert callback_seen
    assert all(callback is not original_callback for callback in callback_seen)
    assert feedback.extensions.get_wait_callback() is original_callback


@pytest.mark.parametrize('poll_state', [feedback.extensions.POLL_READ, feedback.extensions.POLL_WRITE])
def test_blackholed_metadata_socket_has_monotonic_deadline_and_restores_callback(
        managed_session, monkeypatch, poll_state):
    session = managed_session
    conn = Mock()
    conn.poll.return_value = poll_state
    original_callback = feedback.extensions.get_wait_callback()
    monkeypatch.setattr(feedback.time, 'monotonic', Mock(side_effect=[1, 2, 3]))

    with pytest.raises(feedback.FinalFeedbackError, match='Timed out'), session.coordinator._metadata_deadline(3):
        feedback.extensions.get_wait_callback()(conn)

    assert feedback.extensions.get_wait_callback() is original_callback
    assert conn.poll.call_count == 2
    readers = [conn] if poll_state == feedback.extensions.POLL_READ else []
    writers = [conn] if poll_state == feedback.extensions.POLL_WRITE else []
    assert feedback.select.call_args_list == [call(readers, writers, [], 2), call(readers, writers, [], 1)]


def test_server_confirmation_must_arrive_before_deadline(managed_session, monkeypatch):
    session = managed_session
    session.metadata_cursor.fetchone.return_value = (False,)
    session.coordinator.timeout_seconds = 6
    monkeypatch.setattr(feedback.time, 'monotonic', Mock(side_effect=range(20)))
    with pytest.raises(feedback.FinalFeedbackError, match='Timed out'):
        session.coordinator.finish()
    session.cursor.send_feedback.assert_called_once()
    session.metadata_conn.close.assert_called_once()


def test_snapshots_session_config_and_seals_once(managed_session):
    session = managed_session
    session.config['dbname'] = 'changed_after_retain'
    session.coordinator.finish()
    session.coordinator.finish()
    feedback.seal_singer_output.assert_called_once_with()
    assert feedback.yb_db.open_connection.call_args.args[0]['dbname'] == 'first_database'
    assert feedback.yb_db.open_connection.call_args.kwargs == {'connect_timeout': 30}


def test_empty_coordinator_does_not_close_output(monkeypatch):
    seal = Mock()
    monkeypatch.setattr(feedback, 'seal_singer_output', seal)
    feedback.FinalFeedbackCoordinator('state.json').finish()
    seal.assert_not_called()


def test_environment_opt_in_requires_state_file(monkeypatch):
    monkeypatch.delenv(feedback.FINAL_FEEDBACK_ENV, raising=False)
    assert feedback.FinalFeedbackCoordinator.from_environment(None) is None
    monkeypatch.setenv(feedback.FINAL_FEEDBACK_ENV, 'true')
    assert feedback.FinalFeedbackCoordinator.from_environment(None) is None
    monkeypatch.setenv(feedback.FINAL_FEEDBACK_ENV, '1')
    with pytest.raises(feedback.FinalFeedbackError, match='requires a target state file'):
        feedback.FinalFeedbackCoordinator.from_environment(None)


def test_unsupported_stdout_fails_without_touching_fd_one(monkeypatch):
    monkeypatch.setattr(feedback.sys, 'stdout', SimpleNamespace(fileno=lambda: 42))
    dup2 = Mock()
    monkeypatch.setattr(feedback.os, 'dup2', dup2)
    with pytest.raises(feedback.FinalFeedbackError, match='OS pipe descriptor 1'):
        feedback.seal_singer_output()
    dup2.assert_not_called()


CHILD_PROCESS = '''
import json
import os
import sys
from types import SimpleNamespace
from tap_yugabyte.final_feedback import FinalFeedbackCoordinator

state_path, feedback_path = sys.argv[1:]
read_fd, write_fd = os.pipe()

class Cursor:
    def fileno(self):
        return read_fd
    def read_message(self):
        return None
    def send_feedback(self, **values):
        with open(feedback_path, 'w') as handle:
            json.dump(values, handle)
    def close(self):
        os.close(read_fd)
        os.close(write_fd)

coordinator = FinalFeedbackCoordinator(state_path, timeout_seconds=15, hold_seconds=0)
coordinator.retain(SimpleNamespace(close=lambda: None), Cursor(), {}, [{'tap_stream_id': 'first'}], 200, 'slot')
coordinator._confirm_receipt = lambda *_: True
print(json.dumps({'type': 'STATE', 'value': {'bookmarks': {'first': {'lsn': 200}}}}), flush=True)
coordinator.finish()
'''


@pytest.mark.parametrize('terminate', [False, True])
def test_actual_os_eof_while_process_waits_and_real_sigterm(tmp_path, terminate):
    state_file, feedback_file = tmp_path / 'state.json', tmp_path / 'feedback.json'
    state_file.write_text(json.dumps(state_at(first=100)), encoding='utf-8')
    process = subprocess.Popen([sys.executable, '-c', CHILD_PROCESS, str(state_file), str(feedback_file)],
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                               cwd=Path(__file__).resolve().parents[2])
    try:
        with ThreadPoolExecutor(max_workers=1) as reader:
            output = reader.submit(process.stdout.read).result(timeout=5)
        assert output, process.stderr.read() if process.poll() is not None else 'Child emitted no STATE message'
        assert json.loads(output)['value']['bookmarks']['first']['lsn'] == 200
        assert process.poll() is None  # EOF is observable before source process or session termination.
        assert not feedback_file.exists()
        if terminate:
            process.send_signal(signal.SIGTERM)
            assert process.wait(timeout=5) == -signal.SIGTERM
            assert not feedback_file.exists()
        else:
            state_file.write_text(json.dumps(state_at(first=900)), encoding='utf-8')
            assert process.wait(timeout=5) == 0, process.stderr.read()
            assert json.loads(feedback_file.read_text(encoding='utf-8')) == {
                'write_lsn': 198, 'flush_lsn': 198, 'reply': True, 'force': True}
    finally:
        if process.poll() is None:
            process.kill()
        process.communicate(timeout=5)


@pytest.mark.parametrize('fails', [False, True])
def test_main_finishes_only_after_sync_and_closes_on_failure(monkeypatch, fails):
    coordinator = Mock()
    args = SimpleNamespace(config={'host': 'host', 'user': 'user', 'password': 'password', 'port': 5433,
                                   'dbname': 'source'}, discover=False, properties={'streams': []},
                           catalog=None, state={}, state_file='state.json')
    events = []
    monkeypatch.setattr(tap_yugabyte, 'parse_args', lambda _: args)
    monkeypatch.setattr(feedback.FinalFeedbackCoordinator, 'from_environment', lambda *_, **__: coordinator)

    def do_sync(*_, **kwargs):
        assert kwargs['final_feedback'] is coordinator
        coordinator.finish.assert_not_called()
        events.extend(['first_group', 'second_group'])
        if fails:
            raise RuntimeError('sync failed')

    coordinator.finish.side_effect = lambda: events.append('finish')
    coordinator.close.side_effect = lambda: events.append('close')
    monkeypatch.setattr(tap_yugabyte, 'do_sync', do_sync)
    if fails:
        with pytest.raises(RuntimeError, match='sync failed'):
            tap_yugabyte.main_impl()
        assert events == ['first_group', 'second_group', 'close']
    else:
        tap_yugabyte.main_impl()
        assert events == ['first_group', 'second_group', 'finish', 'close']


def test_main_unconfirmed_final_feedback_does_not_fail_the_run(monkeypatch):
    coordinator = Mock()
    coordinator.finish.side_effect = feedback.FinalFeedbackError(
        'Timed out waiting for durable target state and YugabyteDB final feedback')
    args = SimpleNamespace(config={'host': 'host', 'user': 'user', 'password': 'password', 'port': 5433,
                                   'dbname': 'source'}, discover=False, properties={'streams': []},
                           catalog=None, state={}, state_file='state.json')
    warning = Mock()
    monkeypatch.setattr(tap_yugabyte, 'parse_args', lambda _: args)
    monkeypatch.setattr(feedback.FinalFeedbackCoordinator, 'from_environment', lambda *_, **__: coordinator)
    monkeypatch.setattr(tap_yugabyte, 'do_sync', Mock())
    monkeypatch.setattr(tap_yugabyte.LOGGER, 'warning', warning)

    # Durable target state is unchanged; the previous lifecycle must not become a failed run.
    tap_yugabyte.main_impl()

    coordinator.finish.assert_called_once_with()
    coordinator.close.assert_called_once_with()
    warning.assert_called_once_with('%s. The next run resumes from the durable target state.',
                                    coordinator.finish.side_effect)


class FakeClock:
    """Monotonic clock advanced only by the mocked select, so hold tests run instantly."""

    def __init__(self):
        self.now = 0.0

    def monotonic(self):
        return self.now

    def wait(self, *args):
        self.now += args[3]
        return [], [], []


def test_holds_confirmed_session_with_status_only_replies_then_closes(managed_session, monkeypatch):
    session = managed_session
    clock = FakeClock()
    monkeypatch.setattr(feedback.time, 'monotonic', clock.monotonic)
    feedback.select.side_effect = clock.wait
    session.coordinator.hold_seconds = 20
    session.cursor.read_message.side_effect = AssertionError('must not consume WAL while holding')
    events = []
    session.cursor.send_feedback.side_effect = lambda **values: events.append((clock.now, values))
    session.conn.close.side_effect = lambda: events.append((clock.now, 'closed'))

    session.coordinator.finish()

    acknowledgement = {'write_lsn': 198, 'flush_lsn': 198, 'reply': True, 'force': True}
    assert events[0] == (0.0, acknowledgement)
    # YugabyteDB saves a tablet's checkpoint on a read at least 15 s after its last save, so the session must
    # stay open past that interval after the confirmed acknowledgement.
    assert events[-1] == (20.0, 'closed')
    status_replies = [values for _, values in events[1:-1]]
    assert status_replies and all(values == {'force': True} for values in status_replies)
    session.cursor.read_message.assert_not_called()


def test_zero_hold_closes_straight_after_confirmation(managed_session, monkeypatch):
    session = managed_session
    clock = FakeClock()
    monkeypatch.setattr(feedback.time, 'monotonic', clock.monotonic)
    feedback.select.side_effect = clock.wait
    session.coordinator.finish()
    session.cursor.send_feedback.assert_called_once_with(write_lsn=198, flush_lsn=198, reply=True, force=True)
    assert clock.now == 0.0
    session.conn.close.assert_called_once_with()


def test_hold_failure_warns_without_failing_and_closes(managed_session, monkeypatch):
    session = managed_session
    clock = FakeClock()
    monkeypatch.setattr(feedback.time, 'monotonic', clock.monotonic)
    feedback.select.side_effect = clock.wait
    session.coordinator.hold_seconds = 20

    def send_feedback(**values):
        if values == {'force': True}:
            raise psycopg2.OperationalError('private connection detail')

    session.cursor.send_feedback.side_effect = send_feedback
    warning = Mock()
    monkeypatch.setattr(feedback.LOGGER, 'warning', warning)

    session.coordinator.finish()

    warning.assert_called_once()
    assert 'private' not in str(warning.call_args)
    session.conn.close.assert_called_once_with()
    session.metadata_conn.close.assert_called_once_with()


def test_hold_does_not_start_before_server_confirms(managed_session, monkeypatch):
    session = managed_session
    clock = FakeClock()
    monkeypatch.setattr(feedback.time, 'monotonic', clock.monotonic)
    feedback.select.side_effect = clock.wait
    session.coordinator.hold_seconds = 20
    session.coordinator.timeout_seconds = 5
    session.metadata_cursor.fetchone.return_value = (False,)

    with pytest.raises(feedback.FinalFeedbackError, match='Timed out'):
        session.coordinator.finish()

    # The target state is already durable, so a status-only reply here could only come from the hold.
    session.cursor.send_feedback.assert_called_once_with(write_lsn=198, flush_lsn=198, reply=True, force=True)
    session.conn.close.assert_called_once_with()


@pytest.mark.parametrize('value, expected', [(None, feedback.DEFAULT_CHECKPOINT_HOLD_SECONDS), (0, 0.0),
                                             ('30', 30.0), (12.5, 12.5)])
def test_parse_hold_seconds_accepts_numbers(value, expected):
    assert feedback.parse_hold_seconds(value) == expected


@pytest.mark.parametrize('value', [True, -1, 'soon', float('nan'), float('inf'), [20]])
def test_parse_hold_seconds_rejects_invalid_values(value):
    with pytest.raises(ValueError, match='final_feedback_hold_seconds'):
        feedback.parse_hold_seconds(value)


@pytest.mark.parametrize('row, expected', [((True,), True), ((False,), False), (None, False)])
def test_slot_has_confirmed_position_reads_slot_and_closes(monkeypatch, row, expected):
    conn, cursor = Mock(), Mock()
    conn.cursor.return_value.__enter__ = Mock(return_value=cursor)
    conn.cursor.return_value.__exit__ = Mock(return_value=False)
    cursor.fetchone.return_value = row
    monkeypatch.setattr(feedback.yb_db, 'open_connection', Mock(return_value=conn))

    assert feedback.slot_has_confirmed_position({'dbname': 'db'}, 'slot') is expected

    cursor.execute.assert_called_once_with(
        'SELECT confirmed_flush_lsn > %s::pg_lsn FROM pg_replication_slots WHERE slot_name = %s', ('0/2', 'slot'))
    conn.close.assert_called_once_with()


def test_slot_has_confirmed_position_treats_errors_as_unconfirmed(monkeypatch):
    monkeypatch.setattr(feedback.yb_db, 'open_connection',
                        Mock(side_effect=psycopg2.OperationalError('private host detail')))
    warning = Mock()
    monkeypatch.setattr(feedback.LOGGER, 'warning', warning)
    assert feedback.slot_has_confirmed_position({}, 'slot') is False
    assert 'private' not in str(warning.call_args)


def test_main_passes_configured_hold_to_coordinator(monkeypatch):
    seen = {}
    args = SimpleNamespace(config={'host': 'host', 'user': 'user', 'password': 'password', 'port': 5433,
                                   'dbname': 'source', 'final_feedback_hold_seconds': '30'},
                           discover=False, properties={'streams': []}, catalog=None, state={},
                           state_file='state.json')
    monkeypatch.setattr(tap_yugabyte, 'parse_args', lambda _: args)
    monkeypatch.setattr(feedback.FinalFeedbackCoordinator, 'from_environment',
                        lambda state_file, hold_seconds: seen.update(state_file=state_file, hold=hold_seconds))
    monkeypatch.setattr(tap_yugabyte, 'do_sync', Mock())
    tap_yugabyte.main_impl()
    assert seen == {'state_file': 'state.json', 'hold': 30.0}
