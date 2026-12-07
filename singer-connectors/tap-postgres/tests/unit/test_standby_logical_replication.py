import json
import time
from collections import namedtuple
from unittest.mock import Mock, PropertyMock, call, patch

import pytest
import singer

from tap_postgres.sync_strategies import logical_replication

WalMessage = namedtuple('WalMessage', ['payload', 'data_start'])
CONN_INFO = {
    'host': 'standby', 'dbname': 'orders', 'user': 'reader', 'password': 'secret', 'port': 5432,
    'use_secondary': False, 'tap_id': 'orders_tap', 'max_run_seconds': 60, 'break_at_end_lsn': True,
    'logical_poll_total_seconds': 60, 'logical_replication_on_standby': True,
}
STREAMS = [{
    'tap_stream_id': 'public-orders', 'stream': 'orders', 'table_name': 'orders', 'schema': {'properties': {}},
    'metadata': [{'breadcrumb': [], 'metadata': {'schema-name': 'public'}}],
}]


def message(action, lsn):
    return WalMessage(json.dumps({'action': action}), lsn)


def consume(streams, state, msg, *_, message_payload=None, **__):
    """Record row positions as the real consumer does, so the test proves the final state replaces them."""
    if message_payload.get('action') in {'I', 'U', 'D'}:
        singer.write_bookmark(state, streams[0]['tap_stream_id'], 'lsn', msg.data_start)
    return state


def run_standby(reads, wal_ends=(), target_saved_lsn=100, fence_lsn=300, slot_lsn=100, **conn_changes):
    """Run one standby session over scripted replication reads with a managed final-feedback coordinator."""
    state = {'bookmarks': {'public-orders': {'lsn': 100, 'version': 1}}}
    coordinator = Mock()
    with patch.object(logical_replication, 'verify_standby_slot', return_value=(fence_lsn, slot_lsn)), \
            patch.object(logical_replication, 'FEEDBACK_POLL_INTERVAL', 0), \
            patch.object(logical_replication, 'select', side_effect=lambda *_: time.sleep(0.1)), \
            patch.object(logical_replication, 'consume_message', side_effect=consume), \
            patch.object(logical_replication, '_read_target_acknowledged_lsn', return_value=target_saved_lsn), \
            patch.object(logical_replication.sync_common, 'send_schema_message'), \
            patch.object(logical_replication.singer, 'write_message') as write_message, \
            patch('psycopg2.connect') as connect:
        connect.return_value.server_version = 160004
        cursor = connect.return_value.cursor.return_value
        cursor.read_message.side_effect = reads
        type(cursor).wal_end = PropertyMock(side_effect=wal_ends)
        logical_replication.sync_tables_on_standby(
            {**CONN_INFO, **conn_changes}, STREAMS, state, 'state.json', final_feedback=coordinator)
    saved = [entry.args[0].value['bookmarks']['public-orders']['lsn'] for entry in write_message.call_args_list]
    return cursor, coordinator, saved


@pytest.mark.parametrize('reads, conn_changes', [
    ([message('B', 200), message('I', 250), message('C', 320)], {}),
    # A run capped below the fence still hands its last commit to the saved-state acknowledgement.
    ([message('C', 320), None], {'logical_poll_total_seconds': 0.05}),
])
def test_standby_run_hands_its_last_commit_to_final_feedback(reads, conn_changes):
    cursor, coordinator, saved = run_standby(
        reads, wal_ends=[320], fence_lsn=1000 if conn_changes else 300, **conn_changes)

    assert saved == [320]
    cursor.send_feedback.assert_not_called()
    assert cursor.start_replication.call_args.kwargs['status_interval'] == \
        logical_replication.STANDBY_STATUS_INTERVAL_SECONDS
    assert cursor.execute.call_args_list[0] == call('SET SESSION wal_sender_timeout = 0')
    assert coordinator.retain.call_args.args[4:] == (320, 'pipelinewise_orders_orders_tap')
    assert coordinator.retain.call_args.kwargs == {'send_status': False}


def test_standby_idle_keepalive_past_replay_position_becomes_the_saved_boundary():
    # The target saved commit 150. Feedback waits for a later message between transactions, so psycopg2 never
    # adopts an idle keepalive position the target has not saved.
    reads = [message('B', 110), message('C', 150), None, message('B', 160), message('C', 200), None]

    cursor, coordinator, saved = run_standby(
        reads, wal_ends=[150, 1200], target_saved_lsn=150, fence_lsn=1000, slot_lsn=50)

    assert cursor.send_feedback.call_args_list == [call(write_lsn=150, flush_lsn=150, force=True)]
    assert saved == [1200]
    assert coordinator.retain.call_args.args[4] == 1200


def slot_row(**changes):
    row = {'database': 'orders', 'plugin': 'wal2json', 'slot_type': 'logical', 'temporary': False, 'active': False,
           'wal_status': 'reserved', 'conflicting': False, 'restart_missing': False, 'confirmed': '0/64',
           'synced': False}
    return tuple({**row, **changes}.values())


@pytest.mark.parametrize('rows, error', [
    ([(False, 160004)], 'not in recovery'),
    ([(True, 150008)], 'PostgreSQL 16 or later'),
    ([(True, 160004), None], 'is missing'),
    ([(True, 160004), slot_row(plugin='pgoutput')], 'does not belong'),
    ([(True, 160004), slot_row(synced=True)], 'created on the standby'),
    ([(True, 160004), slot_row(active=True)], 'in use'),
    ([(True, 160004), slot_row(conflicting=True)], 'invalidated'),
    ([(True, 160004), slot_row(confirmed='0/1F4')], 'after the earliest saved'),
    ([(True, 160004), slot_row(), ('0/12C',)], None),
])
def test_verify_standby_slot_refuses_promoted_hosts_and_unsafe_slots(rows, error):
    with patch('psycopg2.connect') as connect:
        connect.return_value.server_version = 160004
        connect.return_value.cursor.return_value.__enter__.return_value.fetchone.side_effect = rows
        if error is None:
            assert logical_replication.verify_standby_slot(CONN_INFO, 'slot', 100) == (300, 100)
        else:
            with pytest.raises(logical_replication.StandbyReplicationError, match=error):
                logical_replication.verify_standby_slot(CONN_INFO, 'slot', 100)
        connect.return_value.close.assert_called_once_with()
