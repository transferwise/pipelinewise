"""Live-database integration tests for opt-in binlog column metadata caching."""

import copy

import pytest
import singer
from pymysql.err import OperationalError

from tap_mysql.connection import connect_with_backoff
from tap_mysql.sync_strategies import binlog

try:
    from tests.integration import utils as test_utils
except ImportError:
    import utils as test_utils


@pytest.fixture
def binlog_source():
    connection = test_utils.get_test_connection()
    with connect_with_backoff(connection) as source:
        with source.cursor() as cursor:
            cursor.execute(
                'CREATE TABLE cached_selected (id INT PRIMARY KEY, content VARCHAR(64)) ENGINE=InnoDB',
            )
            cursor.execute(
                'CREATE TABLE cached_unselected (id INT PRIMARY KEY, content VARCHAR(64)) ENGINE=InnoDB',
            )
            cursor.execute("INSERT INTO cached_selected VALUES (0, 'seed')")
            cursor.execute("INSERT INTO cached_unselected VALUES (0, 'seed')")
        source.commit()
    return connection


def _flush_binary_logs(cursor) -> None:
    try:
        cursor.execute('FLUSH BINARY LOGS')
    except OperationalError as exc:
        if exc.args[0] != 1227:
            raise
        pytest.skip(
            'Binlog rotation requires RELOAD; run with TAP_MYSQL_USER/TAP_MYSQL_PASSWORD '
            'for a dedicated integration account with that privilege.',
        )


def _replication_setup(connection, use_gtid: bool, cache_metadata: bool):
    engine = test_utils.get_source_engine(connection)
    config = {
        **test_utils.get_db_config(),
        'engine': engine,
        'use_gtid': use_gtid,
        'filter_dbs': test_utils.DB_NAME,
    }
    if cache_metadata:
        config['cache_binlog_table_metadata'] = True
    catalog = test_utils.discover_catalog(connection, config)
    stream = next(entry for entry in catalog.streams if entry.table == 'cached_selected')
    stream.stream = stream.tap_stream_id
    log_file, log_pos = binlog.fetch_current_log_file_and_pos(connection)
    bookmark = {'log_file': log_file, 'log_pos': log_pos, 'version': 1}
    if use_gtid:
        bookmark.update(gtid=binlog.fetch_current_gtid_pos(connection, engine), gtid_complete=True)
    return config, binlog.generate_streams_map([stream]), {'bookmarks': {stream.tap_stream_id: bookmark}}


def _spy_information_schema_lookups(monkeypatch) -> list[tuple[str, str]]:
    """Record every live information_schema.columns lookup made by BinLogStreamReader."""
    lookups: list[tuple[str, str]] = []
    original_factory = binlog.make_connection_wrapper

    def spying_factory(config):
        wrapped = original_factory(config)

        def spying_wrapper(*args, **kwargs):
            conn = wrapped(*args, **kwargs)
            if kwargs.get('db') != 'information_schema':
                return conn
            original_cursor = conn.cursor

            def spying_cursor(*c_args, **c_kwargs):
                cur = original_cursor(*c_args, **c_kwargs)
                original_execute = cur.execute

                def spying_execute(sql, params=None):
                    if isinstance(sql, str) and 'information_schema.columns' in sql.lower() and params:
                        lookups.append((str(params[0]), str(params[1])))
                    return original_execute(sql, params)

                cur.execute = spying_execute
                return cur

            conn.cursor = spying_cursor
            return conn

        return spying_wrapper

    monkeypatch.setattr(binlog, 'make_connection_wrapper', spying_factory)
    return lookups


@pytest.mark.parametrize('use_gtid', [False, True])
def test_binlog_metadata_cache_rotations_ddl_and_unselected_in_single_sync(
    binlog_source, use_gtid: bool, monkeypatch,
):
    connection = binlog_source
    config, streams, state = _replication_setup(connection, use_gtid=use_gtid, cache_metadata=True)
    lookups = _spy_information_schema_lookups(monkeypatch)

    with connect_with_backoff(connection) as source:
        with source.cursor() as cursor:
            cursor.execute("INSERT INTO cached_selected VALUES (1, 'before_rotate')")
            cursor.execute("INSERT INTO cached_unselected VALUES (10, 'ignored_before_rotate')")
            source.commit()

            _flush_binary_logs(cursor)
            cursor.execute("INSERT INTO cached_selected VALUES (2, 'after_rotate_1')")
            cursor.execute("INSERT INTO cached_unselected VALUES (11, 'ignored_after_rotate_1')")
            source.commit()

            _flush_binary_logs(cursor)
            cursor.execute("INSERT INTO cached_selected VALUES (3, 'after_rotate_2')")
            source.commit()

            cursor.execute('ALTER TABLE cached_selected ADD COLUMN note VARCHAR(64)')
            cursor.execute("INSERT INTO cached_selected (id, content, note) VALUES (4, 'after_alter', 'ddl_ok')")
            source.commit()

            _flush_binary_logs(cursor)
            cursor.execute("INSERT INTO cached_selected (id, content, note) VALUES (5, 'after_alter_rotate', 'cached')")
            cursor.execute("INSERT INTO cached_unselected VALUES (12, 'ignored_after_alter_rotate')")
            source.commit()

    expected_file, expected_pos = binlog.fetch_current_log_file_and_pos(connection)
    expected_gtid = binlog.fetch_current_gtid_pos(connection, config['engine']) if use_gtid else None

    persisted = copy.deepcopy(state)
    records: list[tuple[str, dict]] = []

    def capture_output(message):
        nonlocal persisted
        if isinstance(message, singer.StateMessage):
            persisted = copy.deepcopy(message.value)
        elif isinstance(message, singer.RecordMessage):
            records.append((message.stream, message.record))

    monkeypatch.setattr(singer, 'write_message', capture_output)
    binlog.sync_binlog_stream(connection, config, streams, copy.deepcopy(state))

    # 1 initial lookup reused across rotations #1 and #2 + 1 refetch after ALTER TABLE reused across rotation #3;
    # 0 lookups for cached_unselected across all four binlog files.
    assert lookups == [
        (test_utils.DB_NAME, 'cached_selected'),
        (test_utils.DB_NAME, 'cached_selected'),
    ]
    assert [(stream_id, rec['id'], rec['content']) for stream_id, rec in records] == [
        (f'{test_utils.DB_NAME}-cached_selected', 1, 'before_rotate'),
        (f'{test_utils.DB_NAME}-cached_selected', 2, 'after_rotate_1'),
        (f'{test_utils.DB_NAME}-cached_selected', 3, 'after_rotate_2'),
        (f'{test_utils.DB_NAME}-cached_selected', 4, 'after_alter'),
        (f'{test_utils.DB_NAME}-cached_selected', 5, 'after_alter_rotate'),
    ]
    bookmark = next(iter(persisted['bookmarks'].values()))
    assert (bookmark['log_file'], bookmark['log_pos']) == (expected_file, expected_pos)
    if use_gtid:
        assert bookmark['gtid'] == expected_gtid

    # After re-discovery, a follow-up sync emits the added column cleanly.
    refreshed_catalog = test_utils.discover_catalog(connection, config)
    refreshed_stream = next(entry for entry in refreshed_catalog.streams if entry.table == 'cached_selected')
    refreshed_stream.stream = refreshed_stream.tap_stream_id
    refreshed_streams = binlog.generate_streams_map([refreshed_stream])
    with connect_with_backoff(connection) as source:
        with source.cursor() as cursor:
            cursor.execute("INSERT INTO cached_selected (id, content, note) VALUES (6, 'next_sync', 'visible')")
        source.commit()

    records.clear()
    binlog.sync_binlog_stream(connection, config, refreshed_streams, copy.deepcopy(persisted))
    assert [(rec['id'], rec['content'], rec['note']) for _, rec in records] == [
        (6, 'next_sync', 'visible'),
    ]


def test_binlog_metadata_cache_disabled_by_default_preserves_per_rotation_lookups(binlog_source, monkeypatch):
    connection = binlog_source
    config, streams, state = _replication_setup(connection, use_gtid=False, cache_metadata=False)
    lookups = _spy_information_schema_lookups(monkeypatch)

    with connect_with_backoff(connection) as source:
        with source.cursor() as cursor:
            cursor.execute("INSERT INTO cached_selected VALUES (1, 'file_1')")
            cursor.execute("INSERT INTO cached_unselected VALUES (10, 'unselected_file_1')")
            source.commit()

            _flush_binary_logs(cursor)
            cursor.execute("INSERT INTO cached_selected VALUES (2, 'file_2')")
            source.commit()

    monkeypatch.setattr(singer, 'write_message', lambda _msg: None)
    binlog.sync_binlog_stream(connection, config, streams, copy.deepcopy(state))

    assert lookups.count((test_utils.DB_NAME, 'cached_selected')) >= 2
    assert lookups.count((test_utils.DB_NAME, 'cached_unselected')) >= 1
