"""Caching of information_schema.columns metadata across binlog rotations and unselected tables."""

import struct
from unittest.mock import patch

import pytest
from pymysql.protocol import MysqlPacket
from pymysqlreplication.constants import (
    FIELD_TYPE,
    QUERY_EVENT,
    ROTATE_EVENT,
    TABLE_MAP_EVENT,
    WRITE_ROWS_EVENT_V2,
)
from pymysqlreplication.event import QueryEvent
from singer import CatalogEntry, RecordMessage, Schema

from tap_mysql.sync_strategies import binlog


def _column(name: str, ordinal: int) -> dict[str, object]:
    return {
        'COLUMN_NAME': name,
        'COLLATION_NAME': None,
        'CHARACTER_SET_NAME': None,
        'COLUMN_COMMENT': '',
        'COLUMN_TYPE': 'int(11)',
        'COLUMN_KEY': 'PRI' if ordinal == 1 else '',
        'ORDINAL_POSITION': ordinal,
        'DATA_TYPE': 'int',
        'CHARACTER_OCTET_LENGTH': None,
    }


def _packet(event_type: int, body: bytes, log_pos: int, timestamp: int = 1_700_000_000) -> MysqlPacket:
    header = struct.pack('<cIBIIIH', b'\x00', timestamp, event_type, 1, 19 + len(body), log_pos, 0)
    return MysqlPacket(header + body, 'utf8')


def _table_map_packet(
    table_id: int,
    schema: str,
    table: str,
    column_count: int,
    log_pos: int,
    column_types: bytes | None = None,
    column_meta: bytes = b'',
) -> MysqlPacket:
    schema_bytes = schema.encode()
    table_bytes = table.encode()
    types_bytes = bytes([FIELD_TYPE.LONG] * column_count) if column_types is None else column_types
    null_bitmap = bytes((column_count + 7) // 8)
    body = (
        table_id.to_bytes(6, 'little')
        + struct.pack('<HB', 0, len(schema_bytes))
        + schema_bytes
        + b'\x00'
        + struct.pack('<B', len(table_bytes))
        + table_bytes
        + b'\x00'
        + struct.pack('<B', column_count)
        + types_bytes
        + struct.pack('<B', len(column_meta))
        + column_meta
        + null_bitmap
    )
    return _packet(TABLE_MAP_EVENT, body, log_pos)


def _write_rows_packet(
    table_id: int, row_values: list[int], log_pos: int, flags: int = 1,
) -> MysqlPacket:
    column_count = len(row_values)
    present_bitmap = bytes([(1 << column_count) - 1])
    null_bitmap = bytes((column_count + 7) // 8)
    row_bytes = b''.join(struct.pack('<i', value) for value in row_values)
    body = (
        table_id.to_bytes(6, 'little')
        + struct.pack('<HHB', flags, 2, column_count)
        + present_bitmap
        + null_bitmap
        + row_bytes
    )
    return _packet(WRITE_ROWS_EVENT_V2, body, log_pos)


def _rotate_packet(next_binlog: str, next_pos: int, log_pos: int, timestamp: int = 1_700_000_000) -> MysqlPacket:
    body = struct.pack('<Q', next_pos) + next_binlog.encode()
    return _packet(ROTATE_EVENT, body, log_pos, timestamp=timestamp)


def _query_packet(query: str, log_pos: int, schema: str = 'db') -> MysqlPacket:
    schema_bytes = schema.encode()
    query_bytes = query.encode()
    body = struct.pack('<IIBHH', 7, 0, len(schema_bytes), 0, 0) + schema_bytes + b'\x00' + query_bytes
    return _packet(QUERY_EVENT, body, log_pos)


def _eof_packet() -> MysqlPacket:
    return MysqlPacket(b'\xfe\x00\x00\x02\x00', 'utf8')


class _FakeControlCursor:
    def __init__(self, metadata_by_table: dict[tuple[str, str], list[dict[str, object]]], calls: list[tuple[str, str]]):
        self._metadata_by_table = metadata_by_table
        self._calls = calls
        self._rows: list[dict[str, object]] = []

    def execute(self, _sql: str, params: tuple[str, str]) -> None:
        self._calls.append(params)
        self._rows = list(self._metadata_by_table.get(params, []))

    def fetchall(self) -> list[dict[str, object]]:
        return self._rows

    def close(self) -> None:
        pass


class _FakeControlConnection:
    charset = 'utf8'

    def __init__(self, metadata_by_table: dict[tuple[str, str], list[dict[str, object]]], calls: list[tuple[str, str]]):
        self._metadata_by_table = metadata_by_table
        self._calls = calls
        self.closed = False

    def cursor(self) -> _FakeControlCursor:
        return _FakeControlCursor(self._metadata_by_table, self._calls)

    def close(self) -> None:
        self.closed = True


class _FakeStreamConnection:
    def __init__(self, packets: list[MysqlPacket]):
        self._packets = iter(packets)

    def _read_packet(self) -> MysqlPacket:
        return next(self._packets)

    def close(self) -> None:
        pass


def _make_reader(
    packets: list[MysqlPacket],
    metadata_by_table: dict[tuple[str, str], list[dict[str, object]]],
    calls: list[tuple[str, str]],
    selected_tables: frozenset[tuple[str, str]] | None = None,
    use_gtid: bool = False,
    cache_metadata: bool = True,
):
    def fake_wrapper(**kwargs):
        if kwargs.get('db') == 'information_schema':
            return _FakeControlConnection(metadata_by_table, calls)
        raise AssertionError('Stream connection should be injected in unit tests')

    config = {
        'engine': 'mariadb',
        'use_gtid': use_gtid,
        'server_id': 123,
        'cache_binlog_table_metadata': cache_metadata,
    }
    with patch.object(binlog, 'make_connection_wrapper', return_value=fake_wrapper):
        if use_gtid:
            reader = binlog.create_binlog_stream_reader(config, None, None, '0-1-1')
        else:
            reader = binlog.create_binlog_stream_reader(config, 'mysql-bin.000001', 4, None)
    if selected_tables is not None and cache_metadata:
        binlog._install_table_metadata_cache(reader, selected_tables)
    reader._stream_connection = _FakeStreamConnection(packets)
    reader._BinLogStreamReader__connected_stream = True
    return reader


def _stream_entry(schema: str, table: str) -> CatalogEntry:
    stream_id = f'{schema}-{table}'
    return CatalogEntry(
        table=table,
        stream=stream_id,
        tap_stream_id=stream_id,
        schema=Schema(properties={
            'id': Schema(type=['integer']),
            '_sdc_deleted_at': Schema(type=['null', 'string'], format='date-time'),
        }),
        metadata=[{'breadcrumb': [], 'metadata': {
            'database-name': schema, 'table-key-properties': ['id'],
        }}],
    )


def test_binlog_rotation_reuses_cached_column_metadata_and_skips_unselected_pair_lookups():
    calls: list[tuple[str, str]] = []
    metadata_by_table = {
        ('db1', 'orders'): [_column('id', 1)],
        ('db2', 'customers'): [_column('id', 1)],
    }
    # Crossed unselected pairs (db1.customers, db2.orders) are absent from metadata_by_table
    # and must neither query information_schema.columns nor trigger TableMetadataUnavailableError.
    packets = [
        _table_map_packet(10, 'db1', 'orders', 1, log_pos=100),
        _write_rows_packet(10, [1], log_pos=120),
        _table_map_packet(11, 'db1', 'customers', 1, log_pos=140),
        _write_rows_packet(11, [999], log_pos=160),
        _table_map_packet(12, 'db2', 'orders', 1, log_pos=180),
        _write_rows_packet(12, [888], log_pos=200),
        _rotate_packet('mysql-bin.000002', 4, log_pos=220),
        # Same table_id=10 for db1.orders across normal binlog rotation (no DDL or restart).
        _table_map_packet(10, 'db1', 'orders', 1, log_pos=260),
        _write_rows_packet(10, [2], log_pos=280),
        _table_map_packet(100, 'db2', 'customers', 1, log_pos=300),
        _write_rows_packet(100, [3], log_pos=320),
        _table_map_packet(101, 'db2', 'orders', 1, log_pos=340),
        _write_rows_packet(101, [777], log_pos=360),
        _eof_packet(),
    ]
    entry_orders = _stream_entry('db1', 'orders')
    entry_customers = _stream_entry('db2', 'customers')
    streams = {
        'db1-orders': {'catalog_entry': entry_orders, 'desired_columns': set(entry_orders.schema.properties)},
        'db2-customers': {'catalog_entry': entry_customers, 'desired_columns': set(entry_customers.schema.properties)},
    }
    state = {'bookmarks': {
        sid: {'log_file': 'mysql-bin.000001', 'log_pos': 4, 'version': 1} for sid in streams
    }}
    reader = _make_reader(
        packets, metadata_by_table, calls, selected_tables=binlog._selected_binlog_table_pairs(streams),
    )

    emitted = []
    with patch.object(binlog.singer, 'write_message', side_effect=emitted.append):
        binlog._run_binlog_sync(
            None, reader, streams, state, {'engine': 'mariadb', 'use_gtid': False}, 'mysql-bin.000002', 360,
        )

    records = [(msg.stream, msg.record['id']) for msg in emitted if isinstance(msg, RecordMessage)]
    assert records == [('db1-orders', 1), ('db1-orders', 2), ('db2-customers', 3)]
    assert 11 not in reader.table_map
    assert 12 not in reader.table_map
    assert 10 in reader.table_map
    assert calls == [('db1', 'orders'), ('db2', 'customers')]
    # Standalone unselected suffix at log_pos=360 still advances the file/position checkpoint.
    assert state['bookmarks']['db1-orders']['log_file'] == 'mysql-bin.000002'
    assert state['bookmarks']['db1-orders']['log_pos'] == 360


def test_zero_timestamp_rotation_table_id_reuse_does_not_misattribute_rows():
    calls: list[tuple[str, str]] = []
    metadata_by_table = {
        ('db', 'orders'): [_column('id', 1)],
    }
    packets = [
        _table_map_packet(10, 'db', 'orders', 1, log_pos=100),
        _write_rows_packet(10, [1], log_pos=120),
        # Artificial zero-timestamp ROTATE_EVENT after an unclean server restart.
        _rotate_packet('mysql-bin.000002', 4, log_pos=140, timestamp=0),
        # Unselected table reuses table_id=10 in the new binlog file.
        _table_map_packet(10, 'db', 'other', 1, log_pos=180),
        _write_rows_packet(10, [999], log_pos=200),
        # Selected table arrives on a new table_id in the new file.
        _table_map_packet(11, 'db', 'orders', 1, log_pos=240),
        _write_rows_packet(11, [2], log_pos=260),
        _eof_packet(),
    ]
    entry = _stream_entry('db', 'orders')
    streams = {'db-orders': {'catalog_entry': entry, 'desired_columns': set(entry.schema.properties)}}
    state = {'bookmarks': {'db-orders': {'log_file': 'mysql-bin.000001', 'log_pos': 4, 'version': 1}}}
    reader = _make_reader(
        packets, metadata_by_table, calls, selected_tables=binlog._selected_binlog_table_pairs(streams),
    )

    emitted = []
    with patch.object(binlog.singer, 'write_message', side_effect=emitted.append):
        binlog._run_binlog_sync(
            None, reader, streams, state, {'engine': 'mariadb', 'use_gtid': False}, 'mysql-bin.000002', 260,
        )

    records = [(msg.stream, msg.record['id']) for msg in emitted if isinstance(msg, RecordMessage)]
    assert records == [('db-orders', 1), ('db-orders', 2)]
    assert reader.table_map[10].table == 'other'
    # New table_id=11 after restart forces a fresh lookup instead of trusting pre-restart cache.
    assert calls == [('db', 'orders'), ('db', 'orders')]


def test_gtid_zero_timestamp_rotation_reused_table_id_clears_stale_schema():
    calls: list[tuple[str, str]] = []
    metadata_by_table = {
        ('db', 'orders'): [_column('id', 1)],
        ('db', 'customers'): [_column('customer_id', 1)],
    }
    packets = [
        _rotate_packet('mysql-bin.000001', 4, log_pos=4, timestamp=0),
        _table_map_packet(10, 'db', 'orders', 1, log_pos=100),
        # Timestamped rotation rebinds reader.table_map = {}; verify re-wrapping still protects
        # a subsequent zero-timestamp ROTATE_EVENT consumed inside fetchone() in GTID mode.
        _rotate_packet('mysql-bin.000002', 4, log_pos=120),
        _table_map_packet(10, 'db', 'orders', 1, log_pos=140),
        _rotate_packet('mysql-bin.000003', 4, log_pos=160, timestamp=0),
        _table_map_packet(10, 'db', 'customers', 1, log_pos=180),
        _write_rows_packet(10, [42], log_pos=200),
        _eof_packet(),
    ]
    reader = _make_reader(
        packets,
        metadata_by_table,
        calls,
        selected_tables=frozenset({('db', 'orders'), ('db', 'customers')}),
        use_gtid=True,
    )

    events = list(reader)

    rows_events = [event for event in events if hasattr(event, 'rows')]
    assert len(rows_events) == 1
    assert rows_events[0].table == 'customers'
    assert [col.name for col in rows_events[0].columns] == ['customer_id']
    assert rows_events[0].rows == [{'values': {'customer_id': 42}}]
    assert type(reader.table_map) is dict
    assert bool(reader.table_map) is True
    assert calls == [('db', 'orders'), ('db', 'customers')]


def test_incomplete_selected_stream_metadata_disables_unselected_placeholder():
    complete = _stream_entry('db', 'orders')
    incomplete = CatalogEntry(
        table=None,
        stream='db-legacy',
        tap_stream_id='db-legacy',
        schema=Schema(properties={
            'id': Schema(type=['integer']),
            '_sdc_deleted_at': Schema(type=['null', 'string'], format='date-time'),
        }),
        metadata=[],
    )
    streams = {
        'db-orders': {'catalog_entry': complete, 'desired_columns': set(complete.schema.properties)},
        'db-legacy': {'catalog_entry': incomplete, 'desired_columns': set(incomplete.schema.properties)},
    }
    assert binlog._selected_binlog_table_pairs(streams) is None

    calls: list[tuple[str, str]] = []
    metadata_by_table = {('db', 'legacy'): [_column('id', 1)]}
    packets = [
        _table_map_packet(10, 'db', 'legacy', 1, log_pos=100),
        _write_rows_packet(10, [42], log_pos=120),
        _eof_packet(),
    ]
    state = {'bookmarks': {
        'db-orders': {'log_file': 'mysql-bin.000001', 'log_pos': 4, 'version': 1},
        'db-legacy': {'log_file': 'mysql-bin.000001', 'log_pos': 4, 'version': 1},
    }}
    reader = _make_reader(
        packets, metadata_by_table, calls, selected_tables=binlog._selected_binlog_table_pairs(streams),
    )

    emitted = []
    with patch.object(binlog.singer, 'write_message', side_effect=emitted.append):
        binlog._run_binlog_sync(
            None, reader, streams, state, {'engine': 'mariadb', 'use_gtid': False}, 'mysql-bin.000001', 120,
        )

    records = [(msg.stream, msg.record) for msg in emitted if isinstance(msg, RecordMessage)]
    assert records == [('db-legacy', {'id': 42})]
    assert calls == [('db', 'legacy')]


def test_ddl_invalidates_retained_table_map_on_same_table_id_reuse():
    calls: list[tuple[str, str]] = []
    metadata_by_table = {('db', 'orders'): [_column('id', 1)]}
    packets = [
        _table_map_packet(10, 'db', 'staging', 1, log_pos=100),
        _write_rows_packet(10, [42], log_pos=120),
        _query_packet('RENAME TABLE staging TO orders', log_pos=140),
        # Selected table reuses the same table_id=10 in the same binlog file after DDL.
        _table_map_packet(10, 'db', 'orders', 1, log_pos=160),
        _write_rows_packet(10, [43], log_pos=180),
        _eof_packet(),
    ]
    entry = _stream_entry('db', 'orders')
    streams = {'db-orders': {'catalog_entry': entry, 'desired_columns': set(entry.schema.properties)}}
    state = {'bookmarks': {'db-orders': {'log_file': 'mysql-bin.000001', 'log_pos': 4, 'version': 1}}}
    reader = _make_reader(
        packets, metadata_by_table, calls, selected_tables=binlog._selected_binlog_table_pairs(streams),
    )

    emitted = []
    with patch.object(binlog.singer, 'write_message', side_effect=emitted.append):
        binlog._run_binlog_sync(
            None, reader, streams, state, {'engine': 'mariadb', 'use_gtid': False}, 'mysql-bin.000001', 180,
        )

    records = [(msg.stream, msg.record) for msg in emitted if isinstance(msg, RecordMessage)]
    assert records == [('db-orders', {'id': 43})]
    assert calls == [('db', 'orders')]


def test_hyphenated_stream_id_collision_skips_unselected_rows_without_empty_record():
    calls: list[tuple[str, str]] = []
    metadata_by_table = {('db-test', 'orders'): [_column('id', 1)]}
    packets = [
        _table_map_packet(10, 'db-test', 'orders', 1, log_pos=100),
        _write_rows_packet(10, [7], log_pos=120),
        # Unselected table whose schema + '-' + table collides with 'db-test-orders'.
        _table_map_packet(11, 'db', 'test-orders', 1, log_pos=140),
        _write_rows_packet(11, [99], log_pos=160),
        _eof_packet(),
    ]
    entry = _stream_entry('db-test', 'orders')
    streams = {'db-test-orders': {'catalog_entry': entry, 'desired_columns': set(entry.schema.properties)}}
    state = {'bookmarks': {'db-test-orders': {'log_file': 'mysql-bin.000001', 'log_pos': 4, 'version': 1}}}
    reader = _make_reader(
        packets, metadata_by_table, calls, selected_tables=binlog._selected_binlog_table_pairs(streams),
    )

    emitted = []
    with patch.object(binlog.singer, 'write_message', side_effect=emitted.append):
        binlog._run_binlog_sync(
            None, reader, streams, state, {'engine': 'mariadb', 'use_gtid': False}, 'mysql-bin.000001', 160,
        )

    records = [(msg.stream, msg.record) for msg in emitted if isinstance(msg, RecordMessage)]
    assert records == [('db-test-orders', {'id': 7})]
    assert calls == [('db-test', 'orders')]
    assert state['bookmarks']['db-test-orders']['log_pos'] == 160


def test_gtid_same_filename_stream_reconnect_clears_table_map_cache_and_ctl_connection():
    old_calls: list[tuple[str, str]] = []
    new_calls: list[tuple[str, str]] = []
    old_ctl = _FakeControlConnection({('db', 'orders'): [_column('id', 1)]}, old_calls)
    new_ctl = _FakeControlConnection({('db', 'orders'): [_column('id', 1), _column('extra', 2)]}, new_calls)
    ctl_conns = iter([old_ctl, new_ctl])
    first_conn = _FakeStreamConnection([
        _rotate_packet('mysql-bin.000001', 4, log_pos=4, timestamp=0),
        _table_map_packet(20, 'db', 'orders', 1, log_pos=80),
        _table_map_packet(10, 'db', 'staging', 1, log_pos=100),
        _write_rows_packet(10, [1], log_pos=120),
    ])
    # Failover target uses the exact same binlog filename, reuses table_id=10 for db.orders
    # and reuses table_id=20 with a post-DDL schema from a rolling sql_log_bin=0 ALTER.
    second_conn = _FakeStreamConnection([
        _rotate_packet('mysql-bin.000001', 4, log_pos=4, timestamp=0),
        _table_map_packet(10, 'db', 'orders', 2, log_pos=160),
        _table_map_packet(20, 'db', 'orders', 2, log_pos=180),
        _eof_packet(),
    ])
    stream_conns = iter([first_conn, second_conn])

    def fake_wrapper(**kwargs):
        if kwargs.get('db') == 'information_schema':
            return next(ctl_conns)
        return next(stream_conns)

    entry = _stream_entry('db', 'orders')
    streams = {'db-orders': {'catalog_entry': entry, 'desired_columns': set(entry.schema.properties)}}
    config = {
        'engine': 'mariadb',
        'use_gtid': True,
        'server_id': 123,
        'cache_binlog_table_metadata': True,
    }
    with patch.object(binlog, 'make_connection_wrapper', return_value=fake_wrapper):
        reader = binlog.create_binlog_stream_reader(config, None, None, '0-1-1')
    binlog._install_table_metadata_cache(reader, binlog._selected_binlog_table_pairs(streams))

    reader._stream_connection = reader.pymysql_wrapper()
    reader._BinLogStreamReader__connected_stream = True
    first_events = [reader.fetchone(), reader.fetchone(), reader.fetchone()]
    assert [e.table for e in first_events] == ['orders', 'staging', 'staging']
    assert old_calls == [('db', 'orders')]
    assert old_ctl.closed is False

    # Simulate GTID failover to a promoted replica while old_ctl is still reachable.
    reader._stream_connection = reader.pymysql_wrapper()
    assert old_ctl.closed is True
    list(reader)

    assert [col.name for col in reader.table_map[10].columns] == ['id', 'extra']
    assert [col.name for col in reader.table_map[20].columns] == ['id', 'extra']
    assert old_calls == [('db', 'orders')]
    assert new_calls == [('db', 'orders'), ('db', 'orders')]


def test_new_table_id_without_ddl_query_event_refetches_metadata():
    calls: list[tuple[str, str]] = []
    metadata_by_table = {('db', 'orders'): [_column('id', 1)]}
    packets = [
        _table_map_packet(10, 'db', 'orders', 1, log_pos=100),
        _rotate_packet('mysql-bin.000002', 4, log_pos=140),
        # No QueryEvent logged (e.g. sql_log_bin=0 or binlog-do-db), but table_id changed to 11.
        _table_map_packet(11, 'db', 'orders', 2, log_pos=180),
        _eof_packet(),
    ]
    reader = _make_reader(
        packets, metadata_by_table, calls, selected_tables=frozenset({('db', 'orders')}),
    )

    first_event = reader.fetchone()
    assert [col.name for col in first_event.columns] == ['id']
    metadata_by_table[('db', 'orders')] = [_column('id', 1), _column('extra', 2)]
    list(reader)

    assert [col.name for col in reader.table_map[11].columns] == ['id', 'extra']
    assert calls == [('db', 'orders'), ('db', 'orders')]


def test_same_table_name_in_different_schemas_uses_separate_cache_entries():
    calls: list[tuple[str, str]] = []
    metadata_by_table = {
        ('db1', 'orders'): [_column('id', 1)],
        ('db2', 'orders'): [_column('order_key', 1)],
    }
    packets = [
        _table_map_packet(10, 'db1', 'orders', 1, log_pos=100),
        _table_map_packet(11, 'db2', 'orders', 1, log_pos=150),
        _rotate_packet('mysql-bin.000002', 4, log_pos=200),
        _table_map_packet(10, 'db1', 'orders', 1, log_pos=300),
        _table_map_packet(11, 'db2', 'orders', 1, log_pos=350),
        _eof_packet(),
    ]
    reader = _make_reader(
        packets, metadata_by_table, calls, selected_tables=frozenset({('db1', 'orders'), ('db2', 'orders')}),
    )

    list(reader)

    assert [col.name for col in reader.table_map[10].columns] == ['id']
    assert [col.name for col in reader.table_map[11].columns] == ['order_key']
    assert calls == [('db1', 'orders'), ('db2', 'orders')]


@pytest.mark.parametrize('ddl_query', [
    'ALTER TABLE orders ADD COLUMN extra INT',
    'ALTER ONLINE IGNORE TABLE orders ADD COLUMN extra INT',
    '/*!50000 ALTER TABLE orders ADD COLUMN extra INT */',
    'BEGIN; ALTER TABLE orders ADD COLUMN extra INT',
])
def test_ddl_query_event_invalidates_cache_while_non_table_and_unselected_queries_preserve_it(ddl_query: str):
    calls: list[tuple[str, str]] = []
    metadata_by_table = {
        ('db', 'orders'): [_column('id', 1)],
    }
    packets = [
        _query_packet('START TRANSACTION WITH CONSISTENT SNAPSHOT;', log_pos=90),
        _table_map_packet(10, 'db', 'orders', 1, log_pos=100),
        _query_packet('SAVEPOINT sp1', log_pos=120),
        _query_packet('RELEASE SAVEPOINT sp1', log_pos=140),
        _query_packet('ROLLBACK TO SAVEPOINT sp1', log_pos=160),
        _query_packet('COMMIT AND NO CHAIN /* app */', log_pos=180),
        _query_packet('BEGIN WORK;', log_pos=190),
        _query_packet('ROLLBACK WORK AND CHAIN;', log_pos=200),
        # Non-table administrative queries and unselected-schema DDL must not evict selected cache.
        _query_packet('GRANT SELECT ON db.* TO app_ro', schema='db', log_pos=205),
        _query_packet('FLUSH TABLES', schema='db', log_pos=208),
        _query_packet('ANALYZE TABLE orders', schema='db', log_pos=210),
        _query_packet('DROP TEMPORARY TABLE IF EXISTS tmp_work', schema='db', log_pos=212),
        _query_packet('ALTER TABLE unrelated ADD COLUMN y INT', schema='other_db', log_pos=215),
        _query_packet('ALTER TABLE other_db.orders ADD COLUMN y INT', schema='db', log_pos=217),
        _rotate_packet('mysql-bin.000002', 4, log_pos=220),
        _table_map_packet(10, 'db', 'orders', 1, log_pos=240),
        _query_packet(ddl_query, schema='db', log_pos=260),
        _query_packet('BEGIN', log_pos=270),
        _table_map_packet(10, 'db', 'orders', 2, log_pos=280),
        _query_packet('COMMIT RELEASE', log_pos=300),
        _eof_packet(),
    ]
    reader = _make_reader(
        packets, metadata_by_table, calls, selected_tables=frozenset({('db', 'orders')}),
    )

    original_fetchone = reader.fetchone

    def advancing_fetchone():
        event = original_fetchone()
        if isinstance(event, QueryEvent) and event.query == ddl_query:
            metadata_by_table[('db', 'orders')] = [_column('id', 1), _column('extra', 2)]
        return event

    reader.fetchone = advancing_fetchone

    entry = _stream_entry('db', 'orders')
    streams = {'db-orders': {'catalog_entry': entry, 'desired_columns': set(entry.schema.properties)}}
    state = {'bookmarks': {'db-orders': {'log_file': 'mysql-bin.000001', 'log_pos': 4, 'version': 1}}}
    config = {'engine': 'mariadb', 'use_gtid': False}

    with patch.object(binlog.singer, 'write_message'):
        binlog._run_binlog_sync(None, reader, streams, state, config, 'mysql-bin.000002', 300)

    assert [col.name for col in reader.table_map[10].columns] == ['id', 'extra']
    assert calls == [('db', 'orders'), ('db', 'orders')]
    assert state['bookmarks']['db-orders']['log_file'] == 'mysql-bin.000002'
    assert state['bookmarks']['db-orders']['log_pos'] == 300


def test_cross_schema_ddl_evicts_only_targeted_selected_schema():
    calls: list[tuple[str, str]] = []
    metadata_by_table = {
        ('db1', 'orders'): [_column('id', 1)],
        ('db2', 'customers'): [_column('id', 1)],
    }
    packets = [
        _table_map_packet(10, 'db1', 'orders', 1, log_pos=100),
        _table_map_packet(11, 'db2', 'customers', 1, log_pos=120),
        # Default database is unselected other_db, but statement alters selected db1.orders.
        _query_packet('ALTER TABLE db1.orders ADD COLUMN extra INT', schema='other_db', log_pos=140),
        _table_map_packet(10, 'db1', 'orders', 2, log_pos=160),
        _table_map_packet(11, 'db2', 'customers', 1, log_pos=180),
        _eof_packet(),
    ]
    entry_orders = _stream_entry('db1', 'orders')
    entry_customers = _stream_entry('db2', 'customers')
    streams = {
        'db1-orders': {'catalog_entry': entry_orders, 'desired_columns': set(entry_orders.schema.properties)},
        'db2-customers': {'catalog_entry': entry_customers, 'desired_columns': set(entry_customers.schema.properties)},
    }
    state = {'bookmarks': {
        sid: {'log_file': 'mysql-bin.000001', 'log_pos': 4, 'version': 1} for sid in streams
    }}
    reader = _make_reader(
        packets, metadata_by_table, calls, selected_tables=binlog._selected_binlog_table_pairs(streams),
    )

    original_fetchone = reader.fetchone

    def advancing_fetchone():
        event = original_fetchone()
        if isinstance(event, QueryEvent):
            metadata_by_table[('db1', 'orders')] = [_column('id', 1), _column('extra', 2)]
        return event

    reader.fetchone = advancing_fetchone

    with patch.object(binlog.singer, 'write_message'):
        binlog._run_binlog_sync(
            None, reader, streams, state, {'engine': 'mariadb', 'use_gtid': False}, 'mysql-bin.000001', 180,
        )

    assert [col.name for col in reader.table_map[10].columns] == ['id', 'extra']
    assert [col.name for col in reader.table_map[11].columns] == ['id']
    # db1.orders refetched once; db2.customers stayed cached across the db1 DDL.
    assert calls == [('db1', 'orders'), ('db2', 'customers'), ('db1', 'orders')]


def test_quoted_escaped_schema_ddl_evicts_matching_schema_and_ignores_table_name_collisions():
    calls: list[tuple[str, str]] = []
    metadata_by_table = {
        ('db`one', 'items'): [_column('id', 1)],
        ('orders', 'items'): [_column('id', 1)],
    }
    packets = [
        _table_map_packet(10, 'db`one', 'items', 1, log_pos=100),
        _table_map_packet(11, 'orders', 'items', 1, log_pos=120),
        # Table name 'orders' in unselected other_db must not evict selected schema 'orders'.
        _query_packet('ALTER TABLE other_db.orders ADD COLUMN x INT', schema='', log_pos=140),
        # Backtick-escaped schema qualifier must match selected schema "db`one".
        _query_packet('ALTER TABLE `db``one`.items ADD COLUMN extra INT', schema='other_db', log_pos=160),
        _table_map_packet(10, 'db`one', 'items', 2, log_pos=180),
        _table_map_packet(11, 'orders', 'items', 1, log_pos=200),
        _eof_packet(),
    ]
    entry_quoted = _stream_entry('db`one', 'items')
    entry_orders = _stream_entry('orders', 'items')
    streams = {
        'db`one-items': {'catalog_entry': entry_quoted, 'desired_columns': set(entry_quoted.schema.properties)},
        'orders-items': {'catalog_entry': entry_orders, 'desired_columns': set(entry_orders.schema.properties)},
    }
    state = {'bookmarks': {
        sid: {'log_file': 'mysql-bin.000001', 'log_pos': 4, 'version': 1} for sid in streams
    }}
    reader = _make_reader(
        packets, metadata_by_table, calls, selected_tables=binlog._selected_binlog_table_pairs(streams),
    )

    original_fetchone = reader.fetchone

    def advancing_fetchone():
        event = original_fetchone()
        if isinstance(event, QueryEvent) and '`db``one`' in event.query:
            metadata_by_table[('db`one', 'items')] = [_column('id', 1), _column('extra', 2)]
        return event

    reader.fetchone = advancing_fetchone

    with patch.object(binlog.singer, 'write_message'):
        binlog._run_binlog_sync(
            None, reader, streams, state, {'engine': 'mariadb', 'use_gtid': False}, 'mysql-bin.000001', 200,
        )

    assert [col.name for col in reader.table_map[10].columns] == ['id', 'extra']
    assert [col.name for col in reader.table_map[11].columns] == ['id']
    assert calls == [('db`one', 'items'), ('orders', 'items'), ('db`one', 'items')]


@pytest.mark.parametrize(('ddl_query', 'event_schema'), [
    ('ALTER TABLE other_db.staging RENAME TO db1.orders', 'other_db'),
    ('ALTER TABLE other_db.staging RENAME TO orders', 'db1'),
    ('ALTER TABLE other_db.t1 EXCHANGE PARTITION p0 WITH TABLE db1.orders', 'other_db'),
])
def test_cross_schema_alter_rename_and_exchange_evict_target_schema(ddl_query: str, event_schema: str):
    calls: list[tuple[str, str]] = []
    metadata_by_table = {('db1', 'orders'): [_column('id', 1)]}
    packets = [
        _table_map_packet(10, 'other_db', 'staging', 1, log_pos=100),
        _write_rows_packet(10, [1], log_pos=120),
        _query_packet(ddl_query, schema=event_schema, log_pos=140),
        # Selected db1.orders reuses table_id=10 in the same binlog file.
        _table_map_packet(10, 'db1', 'orders', 1, log_pos=160),
        _write_rows_packet(10, [42], log_pos=180),
        _eof_packet(),
    ]
    entry = _stream_entry('db1', 'orders')
    streams = {'db1-orders': {'catalog_entry': entry, 'desired_columns': set(entry.schema.properties)}}
    state = {'bookmarks': {'db1-orders': {'log_file': 'mysql-bin.000001', 'log_pos': 4, 'version': 1}}}
    reader = _make_reader(
        packets, metadata_by_table, calls, selected_tables=binlog._selected_binlog_table_pairs(streams),
    )

    emitted = []
    with patch.object(binlog.singer, 'write_message', side_effect=emitted.append):
        binlog._run_binlog_sync(
            None, reader, streams, state, {'engine': 'mariadb', 'use_gtid': False}, 'mysql-bin.000001', 180,
        )

    records = [(msg.stream, msg.record) for msg in emitted if isinstance(msg, RecordMessage)]
    assert records == [('db1-orders', {'id': 42})]
    assert calls == [('db1', 'orders')]


def test_unselected_multi_column_table_placeholder_parses_variable_metadata_types():
    calls: list[tuple[str, str]] = []
    metadata_by_table = {('db', 'orders'): [_column('id', 1)]}
    # 3-column unselected table: LONG (0 meta bytes), VARCHAR(255) (2 bytes), BLOB(2) (1 byte).
    packets = [
        _table_map_packet(
            10,
            'db',
            'wide_unselected',
            3,
            log_pos=100,
            column_types=bytes([FIELD_TYPE.LONG, FIELD_TYPE.VARCHAR, FIELD_TYPE.BLOB]),
            column_meta=struct.pack('<HB', 255, 2),
        ),
        _table_map_packet(11, 'db', 'orders', 1, log_pos=140),
        _eof_packet(),
    ]
    reader = _make_reader(
        packets, metadata_by_table, calls, selected_tables=frozenset({('db', 'orders')}),
    )

    list(reader)

    assert [col.name for col in reader.table_map[10].columns] == [
        '__dropped_col_0__', '__dropped_col_1__', '__dropped_col_2__',
    ]
    assert [col.name for col in reader.table_map[11].columns] == ['id']
    assert calls == [('db', 'orders')]


def test_empty_metadata_lookup_is_not_cached():
    calls: list[tuple[str, str]] = []
    metadata_by_table: dict[tuple[str, str], list[dict[str, object]]] = {
        ('db', 'orders'): [],
    }
    reader = _make_reader(
        [_eof_packet()], metadata_by_table, calls, selected_tables=frozenset({('db', 'orders')}),
    )

    assert reader._BinLogStreamReader__get_table_information('db', 'orders') == []
    metadata_by_table[('db', 'orders')] = [_column('id', 1)]
    assert [c['COLUMN_NAME'] for c in reader._BinLogStreamReader__get_table_information('db', 'orders')] == ['id']
    assert calls == [('db', 'orders'), ('db', 'orders')]


@pytest.mark.parametrize('flag_config', [
    {},
    {'cache_binlog_table_metadata': False},
    {'cache_binlog_table_metadata': 'true'},
])
def test_metadata_cache_is_disabled_by_default_and_preserves_rotation_lookups(flag_config: dict[str, object]):
    calls: list[tuple[str, str]] = []
    metadata_by_table = {
        ('db', 'orders'): [_column('id', 1)],
        ('db', 'unselected'): [_column('id', 1)],
    }
    packets = [
        _table_map_packet(10, 'db', 'orders', 1, log_pos=100),
        _table_map_packet(11, 'db', 'unselected', 1, log_pos=120),
        _rotate_packet('mysql-bin.000002', 4, log_pos=140),
        _table_map_packet(10, 'db', 'orders', 1, log_pos=160),
        _eof_packet(),
    ]

    def fake_wrapper(**kwargs):
        if kwargs.get('db') == 'information_schema':
            return _FakeControlConnection(metadata_by_table, calls)
        raise AssertionError('Stream connection should be injected in unit tests')

    config = {'engine': 'mariadb', 'use_gtid': False, 'server_id': 123, **flag_config}
    with patch.object(binlog, 'make_connection_wrapper', return_value=fake_wrapper):
        reader = binlog.create_binlog_stream_reader(config, 'mysql-bin.000001', 4, None)
    reader._stream_connection = _FakeStreamConnection(packets)
    reader._BinLogStreamReader__connected_stream = True

    assert not hasattr(reader, '_table_metadata_cache')
    list(reader)

    assert calls == [('db', 'orders'), ('db', 'unselected'), ('db', 'orders')]


def test_sync_binlog_stream_installs_cache_only_when_flag_enabled():
    entry = _stream_entry('db', 'orders')
    streams = {'db-orders': {'catalog_entry': entry, 'desired_columns': set(entry.schema.properties)}}
    base_state = {'bookmarks': {'db-orders': {'log_file': 'mysql-bin.000001', 'log_pos': 4, 'version': 1}}}

    def run_with_flag(flag_enabled: bool):
        installed: list[frozenset[tuple[str, str]] | None] = []

        class _DummyReader:
            def close(self) -> None:
                pass

        with (
            patch.object(binlog, 'verify_binlog_config'),
            patch.object(binlog, 'calculate_bookmark', return_value=('mysql-bin.000001', 4)),
            patch.object(binlog, 'recover_legacy_binlog_checkpoint', return_value=4),
            patch.object(binlog, 'create_binlog_stream_reader', return_value=_DummyReader()),
            patch.object(
                binlog,
                '_install_table_metadata_cache',
                side_effect=lambda reader, selected=None: (installed.append(selected), reader)[1],
            ),
            patch.object(binlog, 'fetch_current_log_file_and_pos', return_value=('mysql-bin.000001', 4)),
            patch.object(binlog, '_run_binlog_sync', return_value=('mysql-bin.000001', 4)),
            patch.object(binlog.singer, 'write_message'),
        ):
            config = {'engine': 'mariadb', 'use_gtid': False, 'cache_binlog_table_metadata': flag_enabled}
            binlog.sync_binlog_stream(None, config, streams, {'bookmarks': dict(base_state['bookmarks'])})
        return installed

    assert run_with_flag(False) == []
    assert run_with_flag(True) == [frozenset({('db', 'orders')})]


def test_generate_streams_map_rejects_ambiguous_hyphenated_tap_stream_ids():
    first = _stream_entry('db', 'test-orders')
    second = _stream_entry('db-test', 'orders')
    assert first.tap_stream_id == second.tap_stream_id == 'db-test-orders'

    with pytest.raises(ValueError, match='Ambiguous binlog tap_stream_id'):
        binlog.generate_streams_map([first, second])


def test_quoted_semicolon_schema_ddl_evicts_target_and_qualified_drop_preserves_other_schemas():
    calls: list[tuple[str, str]] = []
    metadata_by_table = {
        ('sales;archive', 'orders'): [_column('id', 1)],
        ('db2', 'customers'): [_column('id', 1)],
    }
    packets = [
        _table_map_packet(10, 'sales;archive', 'orders', 1, log_pos=100),
        _table_map_packet(11, 'db2', 'customers', 1, log_pos=120),
        # Qualified single-table DROP in unselected schema with empty event_schema must not flush db2 or sales;archive.
        _query_packet('DROP TABLE IF EXISTS other_db.staging', schema='', log_pos=140),
        # Quoted schema containing ';' must stay intact and evict only sales;archive.
        _query_packet('ALTER TABLE `sales;archive`.`orders` ADD COLUMN note INT', schema='other_db', log_pos=160),
        _table_map_packet(10, 'sales;archive', 'orders', 2, log_pos=180),
        _table_map_packet(11, 'db2', 'customers', 1, log_pos=200),
        _eof_packet(),
    ]
    entry_sales = _stream_entry('sales;archive', 'orders')
    entry_db2 = _stream_entry('db2', 'customers')
    streams = {
        'sales;archive-orders': {'catalog_entry': entry_sales, 'desired_columns': set(entry_sales.schema.properties)},
        'db2-customers': {'catalog_entry': entry_db2, 'desired_columns': set(entry_db2.schema.properties)},
    }
    state = {'bookmarks': {
        sid: {'log_file': 'mysql-bin.000001', 'log_pos': 4, 'version': 1} for sid in streams
    }}
    reader = _make_reader(
        packets, metadata_by_table, calls, selected_tables=binlog._selected_binlog_table_pairs(streams),
    )

    original_fetchone = reader.fetchone

    def advancing_fetchone():
        event = original_fetchone()
        if isinstance(event, QueryEvent) and '`sales;archive`' in event.query:
            metadata_by_table[('sales;archive', 'orders')] = [_column('id', 1), _column('note', 2)]
        return event

    reader.fetchone = advancing_fetchone

    with patch.object(binlog.singer, 'write_message'):
        binlog._run_binlog_sync(
            None, reader, streams, state, {'engine': 'mariadb', 'use_gtid': False}, 'mysql-bin.000001', 200,
        )

    assert [col.name for col in reader.table_map[10].columns] == ['id', 'note']
    assert [col.name for col in reader.table_map[11].columns] == ['id']
    assert calls == [('sales;archive', 'orders'), ('db2', 'customers'), ('sales;archive', 'orders')]


def test_normalize_sql_preserves_escaped_single_quoted_strings_and_boundary_matches_start_transaction():
    normalized = binlog._normalize_sql_query(
        r"ALTER TABLE `db1`.`orders` COMMENT 'it\'s; /*!50000 literal */ # not a comment -- still string'",
    )
    assert "'it\\'s; /*!50000 literal */ # not a comment -- still string'" in normalized
    assert binlog._split_sql_statements(normalized) == [normalized]

    tx_start, tx_open, last_boundary = binlog._observe_binlog_boundary(
        ('mysql-bin.000001', 120, 'Query', 1, 150, b'START TRANSACTION READ WRITE;'),
        None,
        False,
        100,
    )
    assert (tx_start, tx_open, last_boundary) == (120, True, 100)

    tx_start, tx_open, last_boundary = binlog._observe_binlog_boundary(
        ('mysql-bin.000001', 180, 'Query', 1, 210, b'COMMIT AND CHAIN;'),
        tx_start,
        tx_open,
        last_boundary,
    )
    assert (tx_start, tx_open, last_boundary) == (None, False, 180)
