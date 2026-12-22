"""Live-database integration tests for opt-in binlog column metadata caching."""

import copy
import time

import pytest
import singer
from pymysql.err import OperationalError
from pymysqlreplication.event import QueryEvent
from pymysqlreplication.row_event import WriteRowsEvent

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


def _spy_information_schema_lookups(
    monkeypatch, stream_read_timeout: float | None = None,
) -> list[tuple[str, str, list[str]]]:
    """Record every live information_schema.columns lookup and returned column names."""
    lookups: list[tuple[str, str, list[str]]] = []
    original_factory = binlog.make_connection_wrapper

    def spying_factory(config):
        wrapped = original_factory(config)

        def spying_wrapper(*args, **kwargs):
            conn = wrapped(*args, **kwargs)
            if kwargs.get('db') != 'information_schema':
                if stream_read_timeout is not None:
                    sock = getattr(conn, '_sock', None)
                    if sock is not None:
                        sock.settimeout(stream_read_timeout)
                return conn
            original_cursor = conn.cursor

            def spying_cursor(*c_args, **c_kwargs):
                cur = original_cursor(*c_args, **c_kwargs)
                original_execute = cur.execute
                original_fetchall = cur.fetchall
                last_target: list[tuple[str, str] | None] = [None]

                def spying_execute(sql, params=None):
                    if isinstance(sql, str) and 'information_schema.columns' in sql.lower() and params:
                        last_target[0] = (str(params[0]), str(params[1]))
                    else:
                        last_target[0] = None
                    return original_execute(sql, params)

                def spying_fetchall():
                    rows = original_fetchall()
                    if last_target[0] is not None:
                        schema, table = last_target[0]
                        col_names = [
                            row['COLUMN_NAME'] if isinstance(row, dict) else row[0]
                            for row in rows
                        ]
                        lookups.append((schema, table, col_names))
                        last_target[0] = None
                    return rows

                cur.execute = spying_execute
                cur.fetchall = spying_fetchall
                return cur

            conn.cursor = spying_cursor
            return conn

        return spying_wrapper

    monkeypatch.setattr(binlog, 'make_connection_wrapper', spying_factory)
    return lookups


@pytest.mark.parametrize('use_gtid', [False, True])
def test_sync_binlog_stream_caches_across_rotations_and_skips_unselected(
    binlog_source, use_gtid: bool, monkeypatch,
):
    """Exercise the production sync_binlog_stream entry point across binlog rotations."""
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

    emitted_records: list[dict] = []

    def capture_message(msg):
        if isinstance(msg, singer.RecordMessage):
            emitted_records.append({k: msg.record[k] for k in ('id', 'content')})

    monkeypatch.setattr(singer, 'write_message', capture_message)
    binlog.sync_binlog_stream(connection, config, streams, copy.deepcopy(state))

    assert lookups == [
        (test_utils.DB_NAME, 'cached_selected', ['id', 'content']),
    ]
    assert emitted_records == [
        {'id': 1, 'content': 'before_rotate'},
        {'id': 2, 'content': 'after_rotate_1'},
        {'id': 3, 'content': 'after_rotate_2'},
    ]


@pytest.mark.parametrize('use_gtid', [False, True])
def test_binlog_metadata_cache_rotations_mid_sync_ddl_and_unselected(
    binlog_source, use_gtid: bool, monkeypatch,
):
    connection = binlog_source
    config, streams, state = _replication_setup(connection, use_gtid=use_gtid, cache_metadata=True)
    lookups = _spy_information_schema_lookups(monkeypatch, stream_read_timeout=10.0)
    bookmark = next(iter(state['bookmarks'].values()))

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

    reader = binlog.create_binlog_stream_reader(
        config,
        None if use_gtid else bookmark['log_file'],
        None if use_gtid else bookmark['log_pos'],
        bookmark.get('gtid') if use_gtid else None,
    )
    # Keep the dump stream open across the mid-sync ALTER TABLE instead of racing BINLOG_DUMP_NON_BLOCK EOF;
    # stream_read_timeout=10.0 and a wall-clock deadline prevent hanging if expected events fail to arrive.
    reader._BinLogStreamReader__blocking = True
    binlog._install_table_metadata_cache(reader, binlog._selected_binlog_table_pairs(streams))
    selected_key = (test_utils.DB_NAME, 'cached_selected')

    decoded_rows: list[dict] = []
    deadline = time.monotonic() + 15.0
    try:
        # Phase 1: consume 3 binlog files (2 rotations) on the live reader before any DDL exists.
        for event in reader:
            if isinstance(event, WriteRowsEvent) and event.table == 'cached_selected':
                decoded_rows.extend(row['values'] for row in event.rows)
            if len(decoded_rows) == 3:
                break
            if time.monotonic() > deadline:
                pytest.fail(f'Timed out waiting for Phase 1 events; decoded_rows={decoded_rows!r}')

        assert lookups == [
            (test_utils.DB_NAME, 'cached_selected', ['id', 'content']),
        ]
        assert selected_key in reader._table_metadata_cache
        assert decoded_rows == [
            {'id': 1, 'content': 'before_rotate'},
            {'id': 2, 'content': 'after_rotate_1'},
            {'id': 3, 'content': 'after_rotate_2'},
        ]

        # Phase 2: run ALTER TABLE + post-DDL writes + rotation while the SAME reader stays open.
        with connect_with_backoff(connection) as source:
            with source.cursor() as cursor:
                cursor.execute('ALTER TABLE cached_selected ADD COLUMN note VARCHAR(64)')
                cursor.execute("INSERT INTO cached_selected (id, content, note) VALUES (4, 'after_alter', 'ddl_ok')")
                source.commit()

                _flush_binary_logs(cursor)
                cursor.execute(
                    "INSERT INTO cached_selected (id, content, note) VALUES (5, 'after_alter_rotate', 'cached')",
                )
                cursor.execute("INSERT INTO cached_unselected VALUES (12, 'ignored_after_alter_rotate')")
                source.commit()

        seen_post_alter_unselected = False
        saw_ddl_eviction = False
        for event in reader:
            if isinstance(event, QueryEvent):
                normalized = binlog._normalize_sql_query(event.query)
                was_cached = selected_key in reader._table_metadata_cache
                binlog._invalidate_table_metadata_for_query(reader, event, normalized)
                if was_cached and 'ALTER TABLE' in normalized.upper():
                    assert selected_key not in reader._table_metadata_cache
                    saw_ddl_eviction = True
            elif isinstance(event, WriteRowsEvent) and event.table == 'cached_selected':
                decoded_rows.extend(row['values'] for row in event.rows)
            elif isinstance(event, WriteRowsEvent) and event.table == 'cached_unselected':
                seen_post_alter_unselected = True
            if len(decoded_rows) == 5 and seen_post_alter_unselected:
                break
            if time.monotonic() > deadline:
                pytest.fail(
                    f'Timed out waiting for Phase 2 events; decoded_rows={decoded_rows!r}, '
                    f'seen_post_alter_unselected={seen_post_alter_unselected}',
                )
        assert saw_ddl_eviction is True
    finally:
        reader.close()

    # Lookup #1 saw 2 columns and stayed cached across rotations #1 and #2;
    # lookup #2 refetched 3 columns after live ALTER TABLE and stayed cached across rotation #3;
    # cached_unselected had 0 lookups across all four binlog files.
    assert lookups == [
        (test_utils.DB_NAME, 'cached_selected', ['id', 'content']),
        (test_utils.DB_NAME, 'cached_selected', ['id', 'content', 'note']),
    ]
    assert decoded_rows == [
        {'id': 1, 'content': 'before_rotate'},
        {'id': 2, 'content': 'after_rotate_1'},
        {'id': 3, 'content': 'after_rotate_2'},
        {'id': 4, 'content': 'after_alter', 'note': 'ddl_ok'},
        {'id': 5, 'content': 'after_alter_rotate', 'note': 'cached'},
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

    tables_queried = [(schema, table) for schema, table, _ in lookups]
    assert tables_queried.count((test_utils.DB_NAME, 'cached_selected')) >= 2
    assert tables_queried.count((test_utils.DB_NAME, 'cached_unselected')) >= 1
