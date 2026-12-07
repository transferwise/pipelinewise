import json
import os
from unittest.mock import Mock

import pytest

from pipelinewise.cli.config import Config
from pipelinewise.cli.errors import InvalidConfigException
from pipelinewise.cli.pipelinewise import PipelineWise

CONNECTION = {'host': 'standby', 'port': 5432, 'dbname': 'orders', 'logical_replication_on_standby': True}
SNOWFLAKE = {'id': 'snowflake', 'type': 'target-snowflake'}


def standby_tap(tap_id='orders', **changes):
    tap = {
        'id': tap_id, 'type': 'tap-postgres', 'db_conn': dict(CONNECTION),
        'schemas': [{'source_schema': 'public',
                     'tables': [{'table_name': 'orders', 'replication_method': 'LOG_BASED'}]}],
    }
    for key, value in changes.items():
        target = tap['db_conn'] if key in {'replica_host', 'use_secondary', 'break_at_end_lsn'} else tap
        target[key] = value
    return tap


@pytest.mark.parametrize('tap, target, error', [
    (standby_tap(), SNOWFLAKE, None),
    (standby_tap(type='tap-mysql'), SNOWFLAKE, 'only tap-postgres'),
    (standby_tap(), {'id': 'pg', 'type': 'target-postgres'}, 'native Snowflake'),
    (standby_tap(target_table_format='iceberg'), SNOWFLAKE, 'native Snowflake'),
    (standby_tap(replica_host='replica'), SNOWFLAKE, 'Remove replica_host'),
    (standby_tap(use_secondary=True), SNOWFLAKE, 'Remove use_secondary'),
    (standby_tap(break_at_end_lsn=False), SNOWFLAKE, 'break_at_end_lsn'),
    (standby_tap(primary_key_required=False), SNOWFLAKE, 'primary keys'),
    (standby_tap(schemas=[{'source_schema': 'public', 'tables': [
        {'table_name': 'orders', 'replication_method': 'LOG_BASED', 'sync_start_from': {'column': 'id'}}]}]),
     SNOWFLAKE, 'full FastSync copy'),
])
def test_standby_opt_in_is_limited_to_its_supported_route(tap, target, error):
    if error is None:
        Config.validate_logical_replication_on_standby(tap, target)
    else:
        with pytest.raises(InvalidConfigException, match=error):
            Config.validate_logical_replication_on_standby(tap, target)


def test_standby_slot_name_cannot_match_another_taps_slot():
    # The legacy slot of database orders_x and the tap-specific slot of tap x on database orders share one name.
    legacy = {'id': 'legacy', 'type': 'tap-postgres', 'db_conn': {'dbname': 'orders_x'}}

    with pytest.raises(InvalidConfigException, match='pipelinewise_orders_x'):
        Config.validate_standby_slot_names({'x': standby_tap('x'), 'legacy': legacy})
    Config.validate_standby_slot_names({'orders': standby_tap(), 'legacy': legacy})


def test_import_locks_standby_taps_and_refuses_endpoint_changes_with_saved_lsns(tmp_path):
    tap_dir = tmp_path / 'snowflake' / 'orders'
    tap_dir.mkdir(parents=True)
    (tap_dir / 'config.json').write_text(json.dumps(CONNECTION), encoding='utf-8')
    (tap_dir / 'state.json').write_text(json.dumps({'bookmarks': {'public-orders': {'lsn': 42}}}), encoding='utf-8')
    pidfile_path = tap_dir / 'pipelinewise.pid'
    pipelinewise = PipelineWise.__new__(PipelineWise)
    pipelinewise.config_dir = str(tmp_path)
    pipelinewise._rendered_connector_configs = {}
    old_config = {'targets': [{'id': 'snowflake', 'taps': [{'id': 'orders', 'type': 'tap-postgres'}]}]}

    def imported(**changes):
        config = Config(str(tmp_path))
        config.targets = {'snowflake': {'taps': [{'id': 'orders', 'db_conn': {**CONNECTION, **changes}}]}}
        return config

    with pipelinewise._lock_standby_taps_for_import(imported(), ['*'], old_config):
        assert pidfile_path.read_text(encoding='utf-8') == str(os.getpid())
    assert not pidfile_path.exists()

    for changes in ({'host': 'other-standby'}, {'logical_replication_on_standby': False}):
        with pytest.raises(InvalidConfigException, match='cannot change'):
            pipelinewise._lock_standby_taps_for_import(imported(**changes), ['*'], old_config)
        assert not pidfile_path.exists()

    pidfile_path.write_text(str(os.getpid()), encoding='utf-8')
    with pytest.raises(InvalidConfigException, match='is running'):
        pipelinewise._lock_standby_taps_for_import(imported(), ['*'], old_config)


def test_reset_state_refuses_standby_taps_without_changing_state(tmp_path):
    config_path = tmp_path / 'config.json'
    config_path.write_text(json.dumps(CONNECTION), encoding='utf-8')
    state = {'bookmarks': {'public-orders': {'lsn': 42}}}
    state_path = tmp_path / 'state.json'
    state_path.write_text(json.dumps(state), encoding='utf-8')
    pipelinewise = PipelineWise.__new__(PipelineWise)
    pipelinewise.logger = Mock()
    pipelinewise.tap = {'type': 'tap-postgres', 'files': {'config': str(config_path), 'state': str(state_path)}}

    with pytest.raises(SystemExit):
        pipelinewise.reset_state()

    assert json.loads(state_path.read_text(encoding='utf-8')) == state
