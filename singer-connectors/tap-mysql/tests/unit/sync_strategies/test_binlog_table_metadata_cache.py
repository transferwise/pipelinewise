"""Caching of information_schema.columns metadata across binlog rotations and unselected tables."""

import struct
from unittest.mock import Mock, patch

import pytest
from pymysql.protocol import MysqlPacket
from pymysqlreplication.constants import FIELD_TYPE, QUERY_EVENT, ROTATE_EVENT, TABLE_MAP_EVENT
from pymysqlreplication.event import QueryEvent
from singer import CatalogEntry, Schema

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
    table_id: int, schema: str, table: str, column_count: int, log_pos: int,
) -> MysqlPacket:
    schema_bytes = schema.encode()
    table_bytes = table.encode()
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
        + bytes([FIELD_TYPE.LONG] * column_count)
        + b'\x00'
        + null_bitmap
    )
    return _packet(TABLE_MAP_EVENT, body, log_pos)


def _rotate_packet(next_binlog: str, next_pos: int, log_pos: int) -> MysqlPacket:
    body = struct.pack('<Q', next_pos) + next_binlog.encode()
    return _packet(ROTATE_EVENT, body, log_pos)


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

    def cursor(self) -> _FakeControlCursor:
        return _FakeControlCursor(self._metadata_by_table, self._calls)

    def close(self) -> None:
        pass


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
    only_tables: list[str] | None = None,
    only_schemas: list[str] | None = None,
):
    def fake_wrapper(**kwargs):
        if kwargs.get('db') == 'information_schema':
            return _FakeControlConnection(metadata_by_table, calls)
        raise AssertionError('Stream connection should be injected in unit tests')

    config = {'engine': 'mariadb', 'use_gtid': False, 'server_id': 123}
    with patch.object(binlog, 'make_connection_wrapper', return_value=fake_wrapper):
        reader = binlog.create_binlog_stream_reader(
            config, 'mysql-bin.000001', 4, None, only_tables=only_tables, only_schemas=only_schemas,
        )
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


def test_binlog_rotation_reuses_cached_column_metadata_and_skips_unselected_tables():
    calls: list[tuple[str, str]] = []
    metadata_by_table = {
        ('db', 'orders'): [_column('id', 1)],
        ('db', 'other_table'): [_column('id', 1)],
        ('other_db', 'orders'): [_column('id', 1)],
    }
    packets = [
        _table_map_packet(10, 'db', 'orders', 1, log_pos=100),
        _table_map_packet(11, 'db', 'other_table', 1, log_pos=150),
        _table_map_packet(12, 'other_db', 'orders', 1, log_pos=175),
        _rotate_packet('mysql-bin.000002', 4, log_pos=200),
        # New table_id after rotation/restart for the same table.
        _table_map_packet(99, 'db', 'orders', 1, log_pos=300),
        _table_map_packet(100, 'db', 'other_table', 1, log_pos=350),
        _table_map_packet(101, 'other_db', 'orders', 1, log_pos=375),
        _eof_packet(),
    ]
    reader = _make_reader(packets, metadata_by_table, calls, only_tables=['orders'], only_schemas=['db'])

    events = list(reader)

    assert len(events) == 3  # TableMap(10), Rotate, TableMap(99); unselected tables and schemas filtered out
    assert 10 not in reader.table_map
    assert 99 in reader.table_map
    assert [col.name for col in reader.table_map[99].columns] == ['id']
    assert calls == [('db', 'orders')]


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
        _table_map_packet(20, 'db1', 'orders', 1, log_pos=300),
        _table_map_packet(21, 'db2', 'orders', 1, log_pos=350),
        _eof_packet(),
    ]
    reader = _make_reader(packets, metadata_by_table, calls, only_tables=['orders'])

    list(reader)

    assert [col.name for col in reader.table_map[20].columns] == ['id']
    assert [col.name for col in reader.table_map[21].columns] == ['order_key']
    assert calls == [('db1', 'orders'), ('db2', 'orders')]


@pytest.mark.parametrize('ddl_query', [
    'ALTER TABLE orders ADD COLUMN extra INT',
    '/*!50000 ALTER TABLE orders ADD COLUMN extra INT */',
    'BEGIN; ALTER TABLE orders ADD COLUMN extra INT',
])
def test_ddl_query_event_invalidates_cache_while_transaction_control_preserves_it(ddl_query: str):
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
        _query_packet('COMMIT /* app */', log_pos=180),
        _query_packet('BEGIN WORK;', log_pos=190),
        _query_packet('COMMIT;', log_pos=200),
        _rotate_packet('mysql-bin.000002', 4, log_pos=220),
        _table_map_packet(11, 'db', 'orders', 1, log_pos=240),
        _query_packet(ddl_query, log_pos=260),
        _query_packet('BEGIN', log_pos=270),
        _table_map_packet(12, 'db', 'orders', 2, log_pos=280),
        _query_packet('COMMIT /* end */', log_pos=300),
        _eof_packet(),
    ]
    reader = _make_reader(packets, metadata_by_table, calls, only_tables=['orders'], only_schemas=['db'])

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

    assert [col.name for col in reader.table_map[12].columns] == ['id', 'extra']
    assert calls == [('db', 'orders'), ('db', 'orders')]
    assert state['bookmarks']['db-orders']['log_file'] == 'mysql-bin.000002'
    assert state['bookmarks']['db-orders']['log_pos'] == 300


def test_empty_metadata_lookup_is_not_cached():
    calls: list[tuple[str, str]] = []
    metadata_by_table: dict[tuple[str, str], list[dict[str, object]]] = {
        ('db', 'orders'): [],
    }
    reader = _make_reader([_eof_packet()], metadata_by_table, calls, only_tables=['orders'])

    assert reader._BinLogStreamReader__get_table_information('db', 'orders') == []
    metadata_by_table[('db', 'orders')] = [_column('id', 1)]
    assert [c['COLUMN_NAME'] for c in reader._BinLogStreamReader__get_table_information('db', 'orders')] == ['id']
    assert calls == [('db', 'orders'), ('db', 'orders')]


def test_sync_binlog_stream_passes_selected_tables_to_reader():
    config = {'engine': 'mariadb', 'use_gtid': False}
    entry_b = _stream_entry('db', 'zeta')
    entry_a = _stream_entry('db', 'alpha')
    entry_dup = _stream_entry('other_db', 'alpha')
    streams = {
        'db-zeta': {'catalog_entry': entry_b, 'desired_columns': set(entry_b.schema.properties)},
        'db-alpha': {'catalog_entry': entry_a, 'desired_columns': set(entry_a.schema.properties)},
        'other_db-alpha': {'catalog_entry': entry_dup, 'desired_columns': set(entry_dup.schema.properties)},
    }
    state = {'bookmarks': {
        sid: {'log_file': 'mysql-bin.000001', 'log_pos': 10, 'version': 1} for sid in streams
    }}
    reader = Mock()

    with patch.object(binlog, 'verify_binlog_config'), \
            patch.object(binlog, 'calculate_bookmark', return_value=('mysql-bin.000001', 10)), \
            patch.object(binlog, 'verify_binlog_checkpoint'), \
            patch.object(binlog, 'create_binlog_stream_reader', return_value=reader) as create_reader, \
            patch.object(binlog, 'fetch_current_log_file_and_pos', return_value=('mysql-bin.000001', 20)), \
            patch.object(binlog, '_run_binlog_sync', return_value=('mysql-bin.000001', 20)), \
            patch.object(binlog.singer, 'write_message'):
        binlog.sync_binlog_stream(None, config, streams, state)

    create_reader.assert_called_once_with(
        config, 'mysql-bin.000001', 10, None, only_tables=['alpha', 'zeta'], only_schemas=['db', 'other_db'],
    )
