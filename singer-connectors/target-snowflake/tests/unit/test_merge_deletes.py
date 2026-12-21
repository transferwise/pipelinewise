"""Exercise delete routing from Singer input to the Snowflake cursor."""

import json
from pathlib import Path
from unittest.mock import MagicMock, Mock

import pytest

import target_snowflake
from target_snowflake.db_sync import DbSync
from target_snowflake.file_format import FileFormatTypes


STREAM = 'public-items'
STATE = {'bookmarks': {STREAM: {'position': 7}}}
PATCH_RECORDS = [
    {'id': 1, 'payload': 'live'},
    {'id': 2, '_sdc_deleted_at': ''},
    {'id': 3, '_sdc_deleted_at': 'not a timestamp'},
    {'id': 4, 'payload': None},
    {'id': 5},
]
KEYLESS_DELETE = 'DELETE FROM PUBLIC."ITEMS" WHERE _sdc_deleted_at IS NOT NULL'
MATCHED_DELETE = 'WHEN MATCHED AND s."_SDC_DELETED_AT" IS NOT NULL THEN DELETE '
LIVE_CONDITION = ' AND s."_SDC_DELETED_AT" IS NULL'


@pytest.fixture
def snowflake_load(monkeypatch):
    """Capture staged files and SQL while leaving the load and flush logic real."""
    connection = MagicMock()
    cursor = connection.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value
    cursor.fetchall.return_value = []
    staged_files = {}

    def upload(filename, *_args, **_kwargs):
        stage_key = f'file-{len(staged_files) + 1}.csv'
        staged_files[stage_key] = Path(filename).read_text(encoding='utf-8')
        return stage_key

    monkeypatch.setattr(DbSync, 'create_schema_if_not_exists', Mock())
    monkeypatch.setattr(DbSync, 'sync_table', Mock())
    monkeypatch.setattr(DbSync, 'open_connection', connection)
    monkeypatch.setattr(DbSync, 'put_to_stage', Mock(side_effect=upload))
    monkeypatch.setattr(DbSync, 'delete_from_stage', Mock())
    return cursor, staged_files


def persist_patch(tmp_path, records, *, keyed):
    config = {
        'account': 'account', 'dbname': 'DB', 'user': 'user', 'private_key': 'unused',
        'warehouse': 'WH', 'default_target_schema': 'PUBLIC', 'file_format': 'FORMAT',
        'primary_key_required': keyed, 'parallelism': 1, 'no_compression': True, 'temp_dir': str(tmp_path),
    }
    messages = [
        {
            'type': 'SCHEMA', 'stream': STREAM, 'key_properties': ['id'] if keyed else [],
            'schema': {
                'x-pipelinewise-record-update-mode': 'PATCH',
                'properties': {'id': {'type': ['integer']}, 'payload': {'type': ['null', 'string']}},
            },
        },
        *({'type': 'RECORD', 'stream': STREAM, 'record': record} for record in records),
        {'type': 'STATE', 'value': STATE},
    ]
    target_snowflake.persist_lines(config, map(json.dumps, messages), file_format_type=FileFormatTypes.CSV)


@pytest.mark.parametrize('keyed', [True, False], ids=['keyed', 'keyless'])
def test_delete_routing_executes_one_load_per_patch_file(snowflake_load, tmp_path, capsys, keyed):
    cursor, staged_files = snowflake_load

    persist_patch(tmp_path, PATCH_RECORDS, keyed=keyed)

    statements = [execution.args[0] for execution in cursor.execute.call_args_list]
    if not keyed:
        assert statements.pop() == KEYLESS_DELETE
    assert len(statements) == len(staged_files) == 2

    for stage_key, sql in zip(staged_files, statements, strict=True):
        assert f'/{stage_key}' in sql
        if not keyed:
            assert sql.startswith('COPY INTO PUBLIC."ITEMS" ')
            continue
        assert sql.startswith('MERGE INTO PUBLIC."ITEMS" ')
        assert f'ON s."ID" = t."ID" {MATCHED_DELETE}WHEN MATCHED{LIVE_CONDITION} THEN UPDATE SET ' in sql
        assert f'WHEN NOT MATCHED{LIVE_CONDITION} THEN ' in sql
        assert 'INSERT ("_SDC_BATCHED_AT", "_SDC_DELETED_AT", "_SDC_EXTRACTED_AT", "ID", "PAYLOAD") ' in sql
        assert 'VALUES (s."_SDC_BATCHED_AT", s."_SDC_DELETED_AT", s."_SDC_EXTRACTED_AT", s."ID", s."PAYLOAD")' in sql
    if keyed:
        assert '"PAYLOAD"=s."PAYLOAD"' in statements[0]
        assert '"PAYLOAD"=s."PAYLOAD"' not in statements[1]

    # Ignore the generated batch timestamp; the marker, including quoted empty string, must reach the stage.
    staged_rows = [[row.split(',', 1)[1] for row in contents.splitlines()] for contents in staged_files.values()]
    assert staged_rows == [[',,1,"live"', ',,4,'], ['"",,2,', '"not a timestamp",,3,', ',,5,']]
    assert not list(tmp_path.iterdir())
    assert json.loads(capsys.readouterr().out) == STATE


@pytest.mark.parametrize('keyed', [True, False], ids=['keyed', 'keyless'])
def test_upsert_only_flush_keeps_delete_routing(snowflake_load, tmp_path, keyed):
    cursor, staged_files = snowflake_load

    persist_patch(tmp_path, [PATCH_RECORDS[0]], keyed=keyed)

    assert len(staged_files) == 1
    statements = [execution.args[0] for execution in cursor.execute.call_args_list]
    if keyed:
        merge, = statements
        assert merge.startswith('MERGE INTO PUBLIC."ITEMS" ')
        assert MATCHED_DELETE in merge
    else:
        copy, delete = statements
        assert copy.startswith('COPY INTO PUBLIC."ITEMS" ')
        assert delete == KEYLESS_DELETE


@pytest.mark.parametrize('keyed', [True, False], ids=['keyed', 'keyless'])
def test_schema_and_state_alone_do_not_load_or_sweep(snowflake_load, tmp_path, capsys, keyed):
    cursor, staged_files = snowflake_load

    persist_patch(tmp_path, [], keyed=keyed)

    cursor.execute.assert_not_called()
    assert not staged_files
    assert json.loads(capsys.readouterr().out) == STATE


def test_failed_second_merge_does_not_acknowledge_state_or_fall_back(snowflake_load, tmp_path, capsys):
    cursor, staged_files = snowflake_load
    cursor.execute.side_effect = [None, RuntimeError('second MERGE failed')]

    with pytest.raises(RuntimeError, match='second MERGE failed'):
        persist_patch(tmp_path, PATCH_RECORDS, keyed=True)

    first, second = [execution.args[0] for execution in cursor.execute.call_args_list]
    assert all(sql.startswith('MERGE INTO PUBLIC."ITEMS" ') and MATCHED_DELETE in sql for sql in (first, second))
    assert len(staged_files) == 2
    DbSync.delete_from_stage.assert_called_once_with(STREAM, 'file-1.csv')
    assert capsys.readouterr().out == ''
