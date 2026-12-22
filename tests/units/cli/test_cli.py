import json
import os
import re
import signal
import subprocess
import sys
import time
import psutil
import pidfile
import psycopg2
import pytest
import shutil

from pathlib import Path
from unittest.mock import MagicMock, Mock, PropertyMock, patch, call
from typing import Callable, Optional
from slack import WebClient

from tests.units.cli.cli_args import CliArgs
from tests.units.process_helpers import wait_until_gone
from pipelinewise import cli
from pipelinewise.cli.constants import ConnectorType
from pipelinewise.cli.config import Config
from pipelinewise.cli.fastsync_capabilities import FastSyncCapabilities
from pipelinewise.cli import pipelinewise as pipelinewise_module
from pipelinewise.cli.pipelinewise import FASTSYNC_PAIRS, PipelineWise
from pipelinewise.fastsync.commons import utils as fastsync_utils
from pipelinewise.fastsync import postgres_to_snowflake, yugabyte_to_postgres, yugabyte_to_snowflake
from pipelinewise.cli.errors import (
    DuplicateConfigException,
    InvalidConfigException,
    InvalidTransformationException,
    PartialSyncNotSupportedTypeException,
    PreRunChecksException,
)

RESOURCES_DIR = f'{os.path.dirname(__file__)}/resources'
CONFIG_DIR = f'{RESOURCES_DIR}/sample_json_config'
VIRTUALENVS_DIR = './virtualenvs-dummy'
TEST_PROJECT_NAME = 'test-project'
TEST_PROJECT_DIR = f'{os.getcwd()}/{TEST_PROJECT_NAME}'
PROFILING_DIR = './profiling'
SLOT_RESET_SOURCES = [
    (ConnectorType.TAP_POSTGRES.value, 'FastSyncTapPostgres'),
    (ConnectorType.TAP_YUGABYTE.value, 'FastSyncTapYugabyte'),
]
OTHER_SLOT_CLASS = {'FastSyncTapPostgres': 'FastSyncTapYugabyte', 'FastSyncTapYugabyte': 'FastSyncTapPostgres'}


def _pipelinewise_with_pidfile(tmp_path):
    ppw = PipelineWise(CliArgs(target='target_one', tap='tap_one'), CONFIG_DIR, VIRTUALENVS_DIR)
    ppw.tap['files']['pidfile'] = str(tmp_path / 'pipelinewise.pid')
    return ppw


def _write_pidfile(ppw, pid):
    with open(ppw.tap['files']['pidfile'], 'w', encoding='utf-8') as pid_file:
        pid_file.write(str(pid))


def _spawn(code, *args):
    return subprocess.Popen([sys.executable, '-c', code, *args], stdout=subprocess.PIPE)


def _recorded_tap_is_running(is_running):
    return patch.object(pidfile.PIDFile, 'is_running', new_callable=PropertyMock, return_value=is_running)


# Can't inherit from unittest.TestCase because it breaks pytest fixture
# https://github.com/pytest-dev/pytest/issues/2504#issuecomment-308828149


class TestCli:
    """
    Unit Tests for PipelineWise CLI executable
    """

    def setup_method(self):
        """Create CLI arguments"""
        self.args = CliArgs(log='coverage.log')
        self.pipelinewise = PipelineWise(
            self.args, CONFIG_DIR, VIRTUALENVS_DIR, PROFILING_DIR
        )
        if os.path.exists('/tmp/pwtest'):
            shutil.rmtree('/tmp/pwtest')

    def teardown_method(self):
        """Delete test directories"""
        try:
            shutil.rmtree(TEST_PROJECT_DIR)
            shutil.rmtree(os.path.join(CONFIG_DIR, 'target_one/tap_one/log'))
        except Exception:
            pass

    @staticmethod
    def _init_for_sync_tables_states_cleanup(tables_arg: str = None) -> PipelineWise:
        temp_path = '/tmp/pwtest/'
        args = CliArgs(target='target_one', tap='tap_one', tables=tables_arg)
        pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)
        pipelinewise.tap['files']['state'] = f'{temp_path}state.json'
        pipelinewise.venv_dir = temp_path

        # Making a test tap bin file
        os.makedirs(f'{temp_path}pipelinewise/bin')
        with open(f'{temp_path}pipelinewise/bin/mysql-to-snowflake', 'a', encoding='UTF-8'):
            pass

        pipelinewise.tap['files']['properties'] = f'{temp_path}properties.json'
        with open(pipelinewise.tap['files']['properties'], 'w', encoding='UTF-8') as properties_file:
            json.dump({'streams': [
                {'stream': name, 'metadata': [{'breadcrumb': [], 'metadata': {
                    'schema-name': 'db_test_mysql', 'selected': True,
                }}]}
                for name in ('table_one', 'table_two')
            ]}, properties_file)

        return pipelinewise

    @staticmethod
    def _make_sample_state_file(test_state_file: str, content=None) -> None:
        if content:
            sample_state_data = content
        else:
            sample_state_data = {
                'currently_syncing': None,
                'bookmarks': {
                    'table1': {'foo': 'bar'},
                    'table2': {'foo': 'bar'},
                    'table3': {'foo': 'bar'}
                }
            }
        with open(test_state_file, 'w', encoding='UTF-8') as state_file:
            json.dump(sample_state_data, state_file)

    @staticmethod
    def _assert_calling_sync_tables(pipelinewise: PipelineWise) -> None:
        with patch('pipelinewise.cli.pipelinewise.Process') as mocked_process:
            mocked_process.return_value.exception = None
            mocked_process.return_value.exitcode = 0
            pipelinewise.fast_sync()

        assert mocked_process.call_args_list == [
            call(target=pipelinewise.sync_tables_partial_sync, args=(
                {'db_test_mysql.table_one': {'column': 'id', 'value': '5'}},)),
            call(target=pipelinewise.sync_tables_fast_sync, args=(['db_test_mysql.table_two'],)),
        ]

    @staticmethod
    def _assert_calling_fastsync_tables(
            pipelinewise: PipelineWise, selected_tables, side_effect_method: Optional[Callable] = None) -> None:
        with patch('pipelinewise.cli.pipelinewise.PipelineWise.run_tap_fastsync') as mocked_fastsync:
            if side_effect_method:
                mocked_fastsync.side_effect = side_effect_method
            pipelinewise.sync_tables_fast_sync(selected_tables)
        mocked_fastsync.assert_called_once()

    def _assert_import_command(self, args):
        if '*' in args.taps.split(','):
            expected_taps = ['tap_one', 'tap_two', 'tap_three']
            expected_save_arg = ['*']
        else:
            expected_save_arg = expected_taps = args.taps.split(',')

        with patch.object(PipelineWise, '_discover_tap') as mocked_parallel:
            with patch.object(Config, 'save') as mocked_config_save:
                pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)
                mocked_parallel.return_value = None

                pipelinewise.import_project()

                mocked_config_save.assert_called_with(expected_save_arg)

                assert mocked_parallel.call_count == len(expected_taps)
                for call_arg in mocked_parallel.call_args_list:
                    assert call_arg[1]['tap']['id'] in expected_taps

    @staticmethod
    def _import_salesforce_iceberg(config_dir: Path) -> PipelineWise:
        args = CliArgs(dir=f'{RESOURCES_DIR}/test_salesforce_iceberg_config')
        pipelinewise = PipelineWise(args, str(config_dir), VIRTUALENVS_DIR)
        with patch.object(pipelinewise, '_discover_tap', return_value=None):
            pipelinewise.import_project()
        return pipelinewise

    def _assert_run_command_exit_with_error_1(self, command):
        with patch('pipelinewise.cli.pipelinewise.PipelineWise.run_tap_singer'):
            if command == 'fast_sync':
                pipelinewise = self._init_for_sync_tables_states_cleanup()
            else:
                args = CliArgs(target='target_one', tap='tap_one')
                pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)
            with pytest.raises(SystemExit) as pytest_wrapped_e:
                ppw_command = getattr(pipelinewise, command)
                ppw_command()
            assert pytest_wrapped_e.type is SystemExit
            assert pytest_wrapped_e.value.code == 1

    def test_target_dir(self):
        """Singer target connector config path must be relative to the project config dir"""
        assert self.pipelinewise.get_target_dir(
            'dummy-target'
        ) == f'{CONFIG_DIR}/dummy-target'

    def test_tap_dir(self):
        """Singer tap connector config path must be relative to the target connector config path"""
        assert self.pipelinewise.get_tap_dir(
            'dummy-target', 'dummy-tap'
        ) == f'{CONFIG_DIR}/dummy-target/dummy-tap'

    def test_tap_log_dir(self):
        """Singer tap log path must be relative to the tap connector config path"""
        assert self.pipelinewise.get_tap_log_dir(
            'dummy-target', 'dummy-tap'
        ) == f'{CONFIG_DIR}/dummy-target/dummy-tap/log'

    def test_connector_bin(self):
        """Singer connector binary must be at a certain location under PIPELINEWISE_HOME .virtualenvs dir"""
        assert self.pipelinewise.get_connector_bin(
            'dummy-type'
        ) == f'{VIRTUALENVS_DIR}/dummy-type/bin/dummy-type'

    def test_not_existing_config_dir(self):
        """Test with not existing config dir"""
        # Create a new pipelinewise object pointing to a not existing config directory
        pipelinewise_with_no_config = PipelineWise(
            self.args, 'not-existing-config-dir', VIRTUALENVS_DIR
        )

        # It should return and empty config with empty list targets
        # TODO: Make this scenario to fail with error message of "config dir not exists"
        assert pipelinewise_with_no_config.config == {}
        assert pipelinewise_with_no_config.get_targets() == []

    def test_get_targets(self):
        """Targets should be loaded from JSON as is"""
        assert self.pipelinewise.get_targets() == cli.utils.load_json(
            f'{CONFIG_DIR}/config.json'
        ).get('targets', [])

    def test_get_target(self):
        """Selecting target by ID should append connector files"""
        # Get target definitions from JSON file
        targets = cli.utils.load_json(f'{CONFIG_DIR}/config.json').get(
            'targets', []
        )
        exp_target_one = next(
            (item for item in targets if item['id'] == 'target_one'), False
        )
        exp_target_two = next(
            (item for item in targets if item['id'] == 'target_two'), False
        )

        # Append the connector file paths to the expected targets
        exp_target_one['files'] = Config.get_connector_files(
            f'{CONFIG_DIR}/target_one'
        )
        exp_target_two['files'] = Config.get_connector_files(
            f'{CONFIG_DIR}/target_two'
        )

        # Getting target by ID should match to original JSON and should contains the connector files list
        assert self.pipelinewise.get_target('target_one') == exp_target_one
        assert self.pipelinewise.get_target('target_two') == exp_target_two

    def test_get_taps(self):
        """Selecting taps by target ID should append tap statuses"""
        # Get target definitions from JSON file
        targets = cli.utils.load_json(f'{CONFIG_DIR}/config.json').get(
            'targets', []
        )
        target_one = next(
            (item for item in targets if item['id'] == 'target_one'), False
        )
        target_two = next(
            (item for item in targets if item['id'] == 'target_two'), False
        )

        # Append the tap statuses to every tap in target_one
        exp_tap_one = target_one['taps'][0]
        exp_tap_two = target_one['taps'][1]
        exp_tap_one['status'] = self.pipelinewise.detect_tap_status(
            'target_one', exp_tap_one['id']
        )
        exp_tap_two['status'] = self.pipelinewise.detect_tap_status(
            'target_one', exp_tap_two['id']
        )

        # Append the tap statuses to every tap in target_one
        exp_tap_three = target_two['taps'][0]
        exp_tap_three['status'] = self.pipelinewise.detect_tap_status(
            'target_two', exp_tap_three['id']
        )

        # Tap statuses should be appended to every tap
        assert self.pipelinewise.get_taps('target_one') == [exp_tap_one, exp_tap_two]
        assert self.pipelinewise.get_taps('target_two') == [exp_tap_three]

    def test_get_tap(self):
        """Getting tap by ID should return status, connector and target props as well"""
        # Get target definitions from JSON file
        targets = cli.utils.load_json(f'{CONFIG_DIR}/config.json').get(
            'targets', []
        )
        target_one = next(
            (item for item in targets if item['id'] == 'target_one'), False
        )

        # Append the tap status, files and target keys to the tap
        exp_tap_one = target_one['taps'][0]
        exp_tap_one['status'] = self.pipelinewise.detect_tap_status(
            'target_one', exp_tap_one['id']
        )
        exp_tap_one['files'] = Config.get_connector_files(
            f'{CONFIG_DIR}/target_one/tap_one'
        )
        exp_tap_one['target'] = self.pipelinewise.get_target('target_one')

        # Getting tap by ID should match to original JSON and should contain  status, connector files and target props
        assert self.pipelinewise.get_tap('target_one', 'tap_one') == exp_tap_one

    def test_get_not_existing_target(self):
        """Test getting not existing target"""

        # Getting not existing from should raise exception
        with pytest.raises(Exception):
            assert self.pipelinewise.get_target('not-existing-target') == {}

    def test_get_taps_from_wrong_target(self):
        """Test getting taps from not existing target"""

        # Getting not existing from should raise exception
        with pytest.raises(Exception):
            assert (
                self.pipelinewise.get_tap('not-existing-target', 'not-existing-tap')
                == {}
            )

    def test_get_not_existing_tap(self):
        """Test getting not existing tap from existing target"""

        # Getting not existing from should raise exception
        with pytest.raises(Exception):
            assert self.pipelinewise.get_tap('target_one', 'not-existing-tap') == {}

    def test_create_filtered_tap_props(self):
        """Test creating fastsync and singer specific properties file"""
        (
            tap_properties_fastsync,
            fastsync_stream_ids,
            tap_properties_singer,
            singer_stream_ids,
        ) = self.pipelinewise.create_filtered_tap_properties(
            ConnectorType.TARGET_SNOWFLAKE,
            ConnectorType.TAP_MYSQL,
            f'{os.path.dirname(__file__)}/resources/sample_json_config/target_one/tap_one/properties.json',
            f'{os.path.dirname(__file__)}/resources/sample_json_config/target_one/tap_one/state.json',
            {
                'selected': True,
                'tap_target_pairs': FASTSYNC_PAIRS,
                'initial_sync_required': True,
            },
            True,
        )

        # Fastsync and singer properties should be created
        assert os.path.isfile(tap_properties_fastsync)
        assert os.path.isfile(tap_properties_singer)

        # Delete generated properties file
        os.remove(tap_properties_fastsync)
        os.remove(tap_properties_singer)

        # Fastsync and singer properties should be created
        assert fastsync_stream_ids == [
            'db_test_mysql-table_one',
            'db_test_mysql-table_two',
        ]
        assert singer_stream_ids == [
            'db_test_mysql-table_one',
            'db_test_mysql-table_two',
        ]

    def test_create_filtered_tap_props_no_fastsync(self):
        """Test creating only singer specific properties file"""
        (
            tap_properties_fastsync,
            fastsync_stream_ids,
            tap_properties_singer,
            singer_stream_ids,
        ) = self.pipelinewise.create_filtered_tap_properties(
            target_type=ConnectorType.TARGET_SNOWFLAKE,
            tap_type=ConnectorType.TAP_MYSQL,
            tap_properties=f'{os.path.dirname(__file__)}/resources/sample_json_config/target_one/tap_one/properties.json',
            tap_state=f'{os.path.dirname(__file__)}/resources/sample_json_config/target_one/tap_one/state.json',
            filters={
                'selected': True,
                'tap_target_pairs': {},
                'initial_sync_required': True,
            },
            create_fallback=True,
        )

        # fastsync and singer properties should be created
        assert os.path.isfile(tap_properties_fastsync)
        assert os.path.isfile(tap_properties_singer)

        # Delete generated properties file
        os.remove(tap_properties_fastsync)
        os.remove(tap_properties_singer)

        # only singer properties should be created
        assert fastsync_stream_ids == []
        assert singer_stream_ids == [
            'db_test_mysql-table_one',
            'db_test_mysql-table_two',
        ]

    def test_create_filtered_tap_props_rejects_missing_catalog(self, tmp_path):
        """A missing catalog should produce an actionable error."""
        missing_catalog = tmp_path / 'properties.json'

        with pytest.raises(
            Exception,
            match=(
                f'Tap catalog is missing or invalid: {missing_catalog}. '
                'Run discover_tap before run_tap.'
            ),
        ):
            self.pipelinewise.create_filtered_tap_properties(
                target_type=ConnectorType.TARGET_SNOWFLAKE,
                tap_type=ConnectorType.TAP_MYSQL,
                tap_properties=str(missing_catalog),
                tap_state=f'{RESOURCES_DIR}/sample_json_config/target_one/tap_one/state.json',
                filters={},
            )

    def test_create_filtered_tap_props_rejects_catalog_without_streams(self, tmp_path):
        """A catalog without a streams list should fail before filtering."""
        invalid_catalog = tmp_path / 'properties.json'
        invalid_catalog.write_text('{}', encoding='utf-8')

        with pytest.raises(
            Exception,
            match=(
                f'Tap catalog is missing or invalid: {invalid_catalog}. '
                'Run discover_tap before run_tap.'
            ),
        ):
            self.pipelinewise.create_filtered_tap_properties(
                target_type=ConnectorType.TARGET_SNOWFLAKE,
                tap_type=ConnectorType.TAP_MYSQL,
                tap_properties=str(invalid_catalog),
                tap_state=f'{RESOURCES_DIR}/sample_json_config/target_one/tap_one/state.json',
                filters={},
            )

    def test_merge_empty_catalog(self):
        """Merging two empty singer schemas should be another empty"""
        # TODO: Check if pipelinewise.merge_schemas is required at all or not
        assert self.pipelinewise.merge_schemas({}, {}) == {}

    def test_merge_empty_stream_catalog(self):
        """Merging empty schemas should be empty"""
        # TODO: Check if pipelinewise.merge_schemas is required at all or not
        assert self.pipelinewise.merge_schemas({'streams': []}, {'streams': []}) == {
            'streams': []
        }

    def test_merge_same_catalog(self):
        """Test merging not empty schemas"""
        # TODO: Check if pipelinewise.merge_schemas is required at all or not
        tap_one_catalog = cli.utils.load_json(
            f'{os.path.dirname(__file__)}/resources/sample_json_config/target_one/tap_one/properties.json'
        )

        assert (
            self.pipelinewise.merge_schemas(tap_one_catalog, tap_one_catalog)
            == tap_one_catalog
        )

    def test_merge_updated_catalog(self):
        """Test merging not empty schemas"""
        tap_one_catalog = cli.utils.load_json(
            f'{os.path.dirname(__file__)}/resources/sample_json_config/target_one/tap_one/properties.json'
        )
        tap_one_updated_catalog = cli.utils.load_json(
            f'{os.path.dirname(__file__)}/resources/sample_json_config/target_one/tap_one/properties_updated.json'
        )

        assert (
            self.pipelinewise.merge_schemas(tap_one_catalog, tap_one_updated_catalog)
            == tap_one_catalog
        )

    def test_make_default_selection(self):
        """Test if streams selected correctly in catalog JSON"""
        tap_one_catalog = cli.utils.load_json(
            f'{os.path.dirname(__file__)}/resources/sample_json_config/target_one/tap_one/properties.json'
        )
        tap_one_selection_file = (
            f'{os.path.dirname(__file__)}/resources/sample_json_config/target_one/tap_one/selection.json'
        )

        # Update catalog selection
        tap_one_with_selection = self.pipelinewise.make_default_selection(
            tap_one_catalog, tap_one_selection_file
        )

        # Table one has to be selected with LOG_BASED replication method
        assert (
            tap_one_with_selection['streams'][0]['metadata'][0]['metadata']['selected']
            is True
        )
        assert (
            tap_one_with_selection['streams'][0]['metadata'][0]['metadata'][
                'replication-method'
            ]
            == 'LOG_BASED'
        )

        # Table two has to be selected with INCREMENTAL replication method
        assert (
            tap_one_with_selection['streams'][1]['metadata'][0]['metadata']['selected']
            is True
        )
        assert (
            tap_one_with_selection['streams'][1]['metadata'][0]['metadata'][
                'replication-method'
            ]
            == 'INCREMENTAL'
        )
        assert (
            tap_one_with_selection['streams'][1]['metadata'][0]['metadata'][
                'replication-key'
            ]
            == 'id'
        )

        # Table three should not be selected
        assert (
            tap_one_with_selection['streams'][2]['metadata'][0]['metadata']['selected']
            is False
        )

    def test_target_config(self):
        """Test merging target config.json and inheritable_config.json"""
        target_config = f'{os.path.dirname(__file__)}/resources/target-config.json'
        tap_inheritable_config = f'{os.path.dirname(__file__)}/resources/tap-inheritable-config.json'

        # The merged JSON written into a temp file
        temp_file = self.pipelinewise.create_consumable_target_config(
            target_config, tap_inheritable_config
        )
        cons_targ_config = cli.utils.load_json(temp_file)

        # The merged object needs
        assert cons_targ_config == {
            'account': 'foo',
            'aws_access_key_id': 'secret',
            'aws_secret_access_key': 'secret/',
            'client_side_encryption_master_key': 'secret=',
            'dbname': 'my_db',
            'file_format': 'my_file_format',
            'password': 'secret',
            's3_bucket': 'foo',
            's3_key_prefix': 'foo/',
            'stage': 'my_stage',
            'user': 'user',
            'warehouse': 'MY_WAREHOUSE',
            'batch_size_rows': 5000,
            'data_flattening_max_level': 0,
            'default_target_schema': 'jira_clear',
            'default_target_schema_select_permissions': ['grp_power'],
            'primary_key_required': True,
            'schema_mapping': {
                'jira': {
                    'target_schema': 'jira_clear',
                    'target_schema_select_permissions': ['grp_power'],
                }
            },
        }

        # Remove temp file with merged JSON
        os.remove(temp_file)

    @pytest.mark.parametrize('value', [True, False, None, 'false'])
    @pytest.mark.parametrize('location', ['target', 'inheritable'])
    def test_runtime_config_accepts_legacy_hard_delete(self, tmp_path, value, location):
        """Old imported configurations continue to produce consumable target JSON."""
        configs = {'target': {}, 'inheritable': {}}
        configs[location]['hard_delete'] = value
        paths = []
        for name, settings in configs.items():
            path = tmp_path / f'{name}.json'
            path.write_text(json.dumps(settings), encoding='utf-8')
            paths.append(str(path))

        merged_path = tmp_path / 'merged.json'
        with patch('pipelinewise.cli.utils.create_temp_file', return_value=(None, str(merged_path))):
            self.pipelinewise.create_consumable_target_config(*paths)
        assert json.loads(merged_path.read_text(encoding='utf-8'))['hard_delete'] == value

    def test_invalid_target_config(self):
        """Test merging invalid target config.json and inheritable_config.json"""
        target_config = f'{os.path.dirname(__file__)}/resources/invalid.json'
        tap_inheritable_config = 'not-existing-json'

        # Merging invalid or not existing JSONs should raise exception
        with pytest.raises(Exception):
            self.pipelinewise.create_consumable_target_config(
                target_config, tap_inheritable_config
            )

    def test_send_alert(self):
        """Test if alert"""
        with patch(
            'pipelinewise.cli.alert_sender.AlertSender.send_to_all_handlers'
        ) as alert_sender_mock:
            alert_sender_mock.return_value = {'sent': 1}
            # Should send alert and should return stats if alerting enabled on the tap
            self.pipelinewise.tap = self.pipelinewise.get_tap('target_one', 'tap_one')
            assert self.pipelinewise.send_alert('test-message') == {'sent': 1}

        # Should not send alert and should return none if alerting disabled on the tap
        self.pipelinewise.tap = self.pipelinewise.get_tap('target_one', 'tap_two')
        assert self.pipelinewise.send_alert('test-message') == {'sent': 0}

    def test_send_alert_to_tap_specific_slack_channel(self):
        """Test if sends alert to the tap specific channel"""
        config_dir = f'{RESOURCES_DIR}/sample_json_config_for_specific_slack_channel'

        pipelinewise = PipelineWise(
            self.args, config_dir, VIRTUALENVS_DIR, PROFILING_DIR
        )
        pipelinewise.tap = pipelinewise.get_tap('target_one', 'tap_one')
        with patch.object(WebClient, 'chat_postMessage') as mocked_slack:
            pipelinewise.send_alert('test-message')

            # Assert if alert is sent to the the main channel and also to the tap channel
            mocked_slack.assert_has_calls(
                [
                    call(
                        channel=pipelinewise.alert_sender.alert_handlers['slack']['channel'],
                        text=None,
                        attachments=[{'color': 'danger', 'title': 'test-message'}]
                    ),
                    call(
                        channel=pipelinewise.tap['slack_alert_channel'],
                        text=None,
                        attachments=[{'color': 'danger', 'title': 'test-message'}]
                    )
                ]
            )

    def test_command_encrypt_string(self, capsys):
        """Test vault encryption command output"""
        secret_path = f'{os.path.dirname(__file__)}/resources/vault-secret.txt'

        args = CliArgs(string='plain text', secret=secret_path)
        pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)

        # Encrypted string should be printed to stdout
        pipelinewise.encrypt_string()
        stdout, stderr = capsys.readouterr()
        assert not stderr.strip()
        assert stdout.startswith('!vault |') and '$ANSIBLE_VAULT;' in stdout

    def test_command_init(self):
        """Test init command"""
        args = CliArgs(name=TEST_PROJECT_NAME)
        pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)

        # Init new project
        pipelinewise.init()

        # The test project should contain every sample YAML file
        for sample_yaml in os.listdir(
            f'{os.path.dirname(__file__)}/../../../pipelinewise/cli/samples'
        ):
            assert os.path.isfile(os.path.join(TEST_PROJECT_DIR, sample_yaml))

        # Re-creating project should raise exception of directory not empty
        with pytest.raises(SystemExit) as pytest_wrapped_e:
            pipelinewise.init()
        assert pytest_wrapped_e.type is SystemExit
        assert pytest_wrapped_e.value.code == 1

    def test_command_import_all_taps(self):
        """Test import_config command for all taps"""
        args = CliArgs(dir=f'{os.path.dirname(__file__)}/resources/test_import_command')
        self._assert_import_command(args)

    def test_command_import_selected_taps(self):
        """Test import_config command for selected taps"""
        args = CliArgs(dir=f'{os.path.dirname(__file__)}/resources/test_import_command', taps='tap_one,tap_three')
        self._assert_import_command(args)

    def test_command_import_wildcard_with_selected_tap(self):
        """A wildcard combined with a tap still imports every tap."""
        args = CliArgs(
            dir=f'{os.path.dirname(__file__)}/resources/test_import_command',
            taps='*,tap_one',
        )
        self._assert_import_command(args)

    def test_import_accepts_salesforce_iceberg_and_generates_target_runtime(self, tmp_path):
        """Singer-only Iceberg settings are generated for target-snowflake, not the tap."""
        config_dir = tmp_path / 'runtime'
        self._import_salesforce_iceberg(config_dir)

        tap_dir = config_dir / 'test_snowflake_target' / 'salesforce_iceberg'
        source_config = cli.utils.load_json(str(tap_dir / 'config.json'))
        target_runtime = cli.utils.load_json(str(tap_dir / 'inheritable_config.json'))
        main_config = cli.utils.load_json(str(config_dir / 'config.json'))
        imported_tap = main_config['targets'][0]['taps'][0]

        assert 'target_table_format' not in source_config
        assert 'iceberg_version' not in source_config
        assert target_runtime['target_table_format'] == 'iceberg'
        assert target_runtime['iceberg_version'] == 3
        assert target_runtime['data_flattening_max_level'] == 10
        assert 'hard_delete' not in target_runtime
        assert imported_tap['target_table_format'] == 'iceberg'
        assert imported_tap['iceberg_version'] == 3

    @pytest.mark.parametrize(
        ('fixture_name', 'reserved_key'),
        [
            ('test_removed_iceberg_create', 'iceberg_create'),
            ('test_removed_target_root_format', 'target_table_format'),
            ('test_removed_tap_iceberg_create', 'iceberg_create'),
            ('test_removed_tap_db_conn_format', 'iceberg_version'),
        ],
    )
    def test_import_rejects_reserved_format_placements_before_saving(
        self, fixture_name, reserved_key
    ):
        """import_config rejects shared, misplaced, and removed format settings."""
        args = CliArgs(dir=f'{RESOURCES_DIR}/{fixture_name}')
        pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)

        with patch.object(Config, 'save') as save:
            with pytest.raises(InvalidConfigException, match=reserved_key):
                pipelinewise.import_project()

        save.assert_not_called()

    def test_command_status(self, capsys):
        """Test status command output"""
        # Status table should be printed to stdout
        self.pipelinewise.status()
        stdout, stderr = capsys.readouterr()
        assert not stderr.strip()

        # Exact output match

        assert (
            stdout
            == """Tap ID     Tap Type      Target ID    Target Type       Enabled    Status          Last Sync    Last Sync Result
---------  ------------  -----------  ----------------  ---------  --------------  -----------  ------------------
tap_one    tap-mysql     target_one   target-snowflake  True       ready                        unknown
tap_two    tap-postgres  target_one   target-snowflake  True       ready                        unknown
tap_three  tap-mysql     target_two   target-s3-csv     True       not-configured               unknown
3 pipeline(s)
"""
        )

    def test_command_discover_tap(self):
        """Test discover tap command"""
        args = CliArgs(target='target_one', tap='tap_one')
        pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)

        # Running discovery mode should detect the tap type and path to the connector
        # Since the executable is not available in this test then it should fail
        with pytest.raises(SystemExit) as pytest_wrapped_e:
            pipelinewise.discover_tap()

        assert pytest_wrapped_e.value.code == 1

    def test_command_discover_tap_returns_when_worker_succeeds(self):
        """Successful standalone discovery should return normally."""
        args = CliArgs(target='target_one', tap='tap_one')
        pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)

        with patch.object(pipelinewise, '_discover_tap', return_value=None) as discover:
            pipelinewise.discover_tap()

        discover.assert_called_once_with(pipelinewise.tap, pipelinewise.target)

    def test_command_discover_tap_exits_when_worker_returns_an_error(self):
        """Standalone discovery must not silently discard worker failures."""
        args = CliArgs(target='target_one', tap='tap_one')
        pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)

        with patch.object(
            pipelinewise,
            '_discover_tap',
            return_value='Post import tap checks failed',
        ), patch.object(pipelinewise, 'logger') as logger:
            with pytest.raises(SystemExit) as pytest_wrapped_e:
                pipelinewise.discover_tap()

        assert pytest_wrapped_e.value.code == 1
        logger.error.assert_called_once_with('Post import tap checks failed')

    def test_command_run_tap(self):
        """Test run tap command"""
        args = CliArgs(target='target_one', tap='tap_one')
        pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)

        # Running run mode should detect the tap type and path to the connector
        # Since the executable is not available in this test then it should fail
        with pytest.raises(SystemExit) as pytest_wrapped_e:
            pipelinewise.run_tap()
        assert pytest_wrapped_e.type is SystemExit
        assert pytest_wrapped_e.value.code == 1

    def test_run_tap_routes_full_table_salesforce_iceberg_to_singer(self, tmp_path):
        """A FULL_TABLE Singer-only source must not enter the Iceberg FastSync path."""
        config_dir = tmp_path / 'runtime'
        self._import_salesforce_iceberg(config_dir)
        tap_dir = config_dir / 'test_snowflake_target' / 'salesforce_iceberg'
        cli.utils.save_json(
            {
                'streams': [
                    {
                        'tap_stream_id': 'Account',
                        'table_name': 'Account',
                        'schema': {
                            'type': 'object',
                            'properties': {'Id': {'type': ['null', 'string']}},
                        },
                        'metadata': [
                            {
                                'breadcrumb': [],
                                'metadata': {
                                    'selected': True,
                                    'replication-method': 'FULL_TABLE',
                                    'table-key-properties': ['Id'],
                                },
                            }
                        ],
                    }
                ]
            },
            str(tap_dir / 'properties.json'),
        )
        cli.utils.save_json({}, str(tap_dir / 'state.json'))

        runner = PipelineWise(
            CliArgs(target='test_snowflake_target', tap='salesforce_iceberg'),
            str(config_dir),
            VIRTUALENVS_DIR,
        )
        captured = {}

        def capture_singer(*, tap, target, **_kwargs):
            captured['properties'] = cli.utils.load_json(tap.properties)
            captured['target_config'] = cli.utils.load_json(target.config)

        with patch(
            'pipelinewise.cli.pipelinewise.pidfile.PIDFile'
        ), patch.object(
            runner, 'do_sync_tables'
        ) as fastsync, patch.object(
            runner, 'run_tap_singer', side_effect=capture_singer
        ) as singer:
            runner.run_tap()

        fastsync.assert_not_called()
        singer.assert_called_once()
        stream_metadata = captured['properties']['streams'][0]['metadata'][0]['metadata']
        assert stream_metadata['selected'] is True
        assert captured['target_config']['target_table_format'] == 'iceberg'
        assert captured['target_config']['iceberg_version'] == 3
        assert captured['target_config']['data_flattening_max_level'] == 10

    def test_command_stop_tap(self, tmp_path):
        """Test stop tap command"""
        args = CliArgs(target='target_one', tap='tap_one')
        pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)
        pipelinewise.tap_run_log_file = str(tmp_path / 'test-tap-run-dummy.log')
        pipelinewise.tap['files']['pidfile'] = str(tmp_path / 'pipelinewise.pid')

        # Tap is not running, pid file not exist, should exit with error
        with pytest.raises(SystemExit) as pytest_wrapped_e:
            pipelinewise.stop_tap()
        assert pytest_wrapped_e.type is SystemExit
        assert pytest_wrapped_e.value.code == 1

        Path(f'{pipelinewise.tap_run_log_file}.running').touch()

        # Stop tap command should stop all the child processes
        # 1. Start the pipelinewise mock executable that's running
        #    linux piped dummy tap and target connectors
        with pidfile.PIDFile(pipelinewise.tap['files']['pidfile']):
            os.spawnl(
                os.P_NOWAIT,
                f'{RESOURCES_DIR}/test_stop_tap/scheduler-mock.sh',
                'test_stop_tap/scheduler-mock.sh',
            )
            # Wait 5 seconds making sure the dummy tap is running
            time.sleep(5)

            # Send the stop_tap command
            with pytest.raises(SystemExit):
                pipelinewise.stop_tap()

        # Should not have any remaining Pipelinewise related linux process
        for proc in psutil.process_iter(['cmdline']):
            full_command = ' '.join(proc.info['cmdline']) if proc.info['cmdline'] else ''
            assert re.match('scheduler|pipelinewise|tap|target', full_command) is None

        # Graceful exit should rename log file from running status to terminated
        assert os.path.isfile(f'{pipelinewise.tap_run_log_file}.terminated')

    def test_signal_without_pidfile_still_stops_children(self, tmp_path):
        ppw = _pipelinewise_with_pidfile(tmp_path)
        child = _spawn('import time; time.sleep(60)')
        try:
            with pytest.raises(SystemExit):
                ppw.stop_tap(signal.SIGTERM, None)

            assert wait_until_gone(child.pid, timeout=0)
        finally:
            child.kill()
            child.wait()
            child.stdout.close()

    def test_forked_sync_process_keeps_pidfile_and_uses_its_shorter_timeout(self, tmp_path):
        ppw = _pipelinewise_with_pidfile(tmp_path)
        _write_pidfile(ppw, os.getpid())
        ppw._owner_pid = os.getpid() + 1

        with patch.object(ppw, '_terminate_process_tree') as terminate, pytest.raises(SystemExit):
            ppw.stop_tap(signal.SIGTERM, None)

        terminate.assert_called_once_with(os.getpid(), pipelinewise_module.STOP_TAP_CHILD_TIMEOUT_SECONDS)
        assert os.path.isfile(ppw.tap['files']['pidfile'])

    def test_owner_keeps_pidfile_until_shutdown_output_is_written(self, tmp_path):
        ppw = _pipelinewise_with_pidfile(tmp_path)
        pidfile_path = ppw.tap['files']['pidfile']
        pidfile_present = []

        def stop_on_first_line(line):
            if line == 'started\n':
                ppw.stop_tap(signal.SIGTERM, None)
            pidfile_present.append(os.path.isfile(pidfile_path))
            return line

        script = tmp_path / 'tap.py'
        script.write_text(
            'import time\n'
            'print("started", flush=True)\n'
            'time.sleep(0.2)\n'
            'print(\'{"type": "STATE", "value": {}}\', flush=True)\n',
            encoding='utf-8',
        )
        with patch.object(ppw, '_terminate_process_tree') as terminate, pytest.raises(SystemExit):
            with pidfile.PIDFile(pidfile_path):
                pipelinewise_module.commands.run_command(
                    f'{sys.executable} "{script}"', str(tmp_path / 'tap.log'), stop_on_first_line
                )

        terminate.assert_called_once_with(os.getpid(), pipelinewise_module.STOP_TAP_TIMEOUT_SECONDS)
        # Only the shutdown STATE line reaches the append; the first line exits inside stop_tap.
        assert pidfile_present == [True]
        assert not os.path.isfile(pidfile_path)

    def test_command_signals_the_recorded_tap_process(self, tmp_path):
        ppw = _pipelinewise_with_pidfile(tmp_path)
        marker = tmp_path / 'sigterm-received'
        tap = _spawn(
            'import signal, sys, time\n'
            'def stop(signum, frame):\n'
            '    open(sys.argv[1], "w").close()\n'
            '    sys.exit(0)\n'
            'signal.signal(signal.SIGTERM, stop)\n'
            'print("ready", flush=True)\n'
            'time.sleep(60)\n',
            str(marker),
        )
        try:
            tap.stdout.readline()
            _write_pidfile(ppw, tap.pid)

            with _recorded_tap_is_running(True), pytest.raises(SystemExit) as exc:
                ppw.stop_tap()

            assert exc.value.code == 1
            assert marker.is_file()
            # The stopped run removes its own pidfile; the command must not delete a live run's pidfile.
            assert os.path.isfile(ppw.tap['files']['pidfile'])
        finally:
            tap.kill()
            tap.wait()
            tap.stdout.close()

    def test_command_kills_the_tap_process_tree_after_timeout(self, tmp_path, monkeypatch):
        monkeypatch.setattr(pipelinewise_module, 'STOP_TAP_COMMAND_TIMEOUT_SECONDS', 0.5)
        ppw = _pipelinewise_with_pidfile(tmp_path)
        tap = _spawn(
            'import signal, subprocess, sys, time\n'
            'signal.signal(signal.SIGTERM, signal.SIG_IGN)\n'
            'child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])\n'
            'print(child.pid, flush=True)\n'
            'time.sleep(60)\n'
        )
        grandchild_pid = None
        try:
            grandchild_pid = int(tap.stdout.readline())
            _write_pidfile(ppw, tap.pid)

            with _recorded_tap_is_running(True), pytest.raises(SystemExit):
                ppw.stop_tap()

            assert tap.wait(timeout=5) == -signal.SIGKILL
            assert wait_until_gone(grandchild_pid)
        finally:
            tap.kill()
            tap.wait()
            tap.stdout.close()
            if grandchild_pid is not None and not wait_until_gone(grandchild_pid, timeout=0):
                os.kill(grandchild_pid, signal.SIGKILL)

    def test_command_does_not_signal_a_stale_pid(self, tmp_path):
        ppw = _pipelinewise_with_pidfile(tmp_path)
        _write_pidfile(ppw, os.getpid() + 1)

        with _recorded_tap_is_running(False), \
                patch.object(pipelinewise_module.psutil.Process, 'terminate') as terminate, \
                patch.object(pipelinewise_module.psutil.Process, 'kill') as kill, \
                pytest.raises(SystemExit):
            ppw.stop_tap()

        terminate.assert_not_called()
        kill.assert_not_called()

    def test_command_run_tap_exit_with_error_1_if_fastsync_exception(self):
        """Test if run_tap command returns error 1 if exception in fastsync"""
        with patch('pipelinewise.cli.pipelinewise.PipelineWise.run_tap_fastsync') as mocked_fastsync:
            mocked_fastsync.side_effect = Exception('FOO')
            self._assert_run_command_exit_with_error_1('run_tap')

    def test_command_run_tap_exit_with_error_1_if_partial_sync_exception(self):
        """Test if run_tap command returns error 1 if exception in partialsync"""
        with patch('pipelinewise.cli.pipelinewise.PipelineWise.run_tap_partialsync') as mocked_partial_sync:
            mocked_partial_sync.side_effect = Exception('FOO')
            self._assert_run_command_exit_with_error_1('run_tap')

    def test_command_fast_sync_exit_with_error_1_if_fast_sync_exception(self):
        """Test if fast_sync command returns error 1 if exception in fastsync"""
        with patch('pipelinewise.cli.pipelinewise.PipelineWise.run_tap_fastsync') as mocked_fastsync:
            mocked_fastsync.side_effect = Exception('FOO')
            self._assert_run_command_exit_with_error_1('fast_sync')

    def test_command_fast_sync_exit_with_error_1_if_partial_sync_exception(self):
        """Test if fast_sync command returns error 1 if exception in partial sync"""
        with patch('pipelinewise.cli.pipelinewise.PipelineWise.run_tap_partialsync') as mocked_partial_sync:
            mocked_partial_sync.side_effect = Exception('FOO')
            self._assert_run_command_exit_with_error_1('fast_sync')

    def test_command_sync_tables(self):
        """Test run tap command"""
        args = CliArgs(target='target_one', tap='tap_one')
        pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)

        # Running sync_tables should detect the tap type and path to the connector
        # Since the executable is not available in this test then it should fail
        # TODO: sync discover_tap and run_tap behaviour. run_tap sys.exit but discover_tap does not.
        all_sync_methods = (pipelinewise.sync_tables_partial_sync, pipelinewise.sync_tables_fast_sync)

        for sync_method in all_sync_methods:
            with pytest.raises(SystemExit) as pytest_wrapped_e:
                sync_method(['foo'])
            assert pytest_wrapped_e.type is SystemExit
            assert pytest_wrapped_e.value.code == 1

    def test_command_sync_tables_cleanup_state_if_file_not_exists_and_no_tables_argument(self):
        """Testing sync_tables cleanup state if file not exists and there is no tables argument"""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        self._assert_calling_sync_tables(pipelinewise)

    def test_command_sync_tables_cleanup_state_if_file_not_exists_and_tables_argument(self):
        """Testing sync_tables cleanup state if file not exists and there is tables argument"""
        pipelinewise = self._init_for_sync_tables_states_cleanup(
            tables_arg='db_test_mysql.table_one,db_test_mysql.table_two')
        self._assert_calling_sync_tables(pipelinewise)

    @pytest.mark.parametrize(
        'force, tables, replication_method_only, tap_type, replication_method, expected_reset',
        [
            pytest.param(True, None, '*', 'tap-postgres', 'LOG_BASED', True, id='forced-whole-postgres-tap'),
            pytest.param(True, 'public.one,public.two', '*', 'tap-postgres', 'LOG_BASED', False,
                         id='forced-explicit-tables'),
            pytest.param(False, None, '*', 'tap-postgres', 'LOG_BASED', True, id='ordinary-whole-postgres-tap'),
            pytest.param(True, None, 'LOG_BASED', 'tap-postgres', 'LOG_BASED', False,
                         id='forced-replication-method-filter'),
            pytest.param(True, None, '*', 'tap-mysql', 'LOG_BASED', False, id='forced-whole-mysql-tap'),
            pytest.param(True, None, '*', 'tap-postgres', 'FULL_TABLE', False,
                         id='postgres-tap-without-log-based-tables'),
            pytest.param(False, None, '*', 'tap-yugabyte', 'LOG_BASED', True, id='whole-yugabyte-tap'),
            pytest.param(False, 'public.one', '*', 'tap-yugabyte', 'LOG_BASED', False,
                         id='yugabyte-explicit-tables'),
            pytest.param(False, None, 'LOG_BASED', 'tap-yugabyte', 'LOG_BASED', False,
                         id='yugabyte-replication-method-filter'),
            pytest.param(False, None, '*', 'tap-yugabyte', 'FULL_TABLE', False,
                         id='yugabyte-tap-without-log-based-tables'),
        ],
    )
    def test_fast_sync_requests_source_slot_reset_only_for_unfiltered_whole_tap(
        self, force, tables, replication_method_only, tap_type, replication_method, expected_reset,
    ):
        """An unfiltered PostgreSQL or YugabyteDB resync resets its LOG_BASED slot with or without force."""
        args = CliArgs(
            target='target_one',
            tap='tap_one',
            force=force,
            tables=tables,
            replication_method_only=replication_method_only,
        )
        pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)
        pipelinewise.tap['type'] = tap_type

        with patch('pipelinewise.cli.pipelinewise.pidfile.PIDFile'), patch(
            'pipelinewise.cli.pipelinewise.PipelineWise._get_sync_tables_setting_from_selection_file',
            return_value={
                'full_sync': ['public.one'] if replication_method == 'LOG_BASED' else [], 'partial_sync': {},
            },
        ), patch.object(pipelinewise, 'do_sync_tables') as do_sync_tables:
            pipelinewise.fast_sync()

        do_sync_tables.assert_called_once_with(reset_source_slot=expected_reset)

    @pytest.mark.parametrize('tap_type', [ConnectorType.TAP_POSTGRES.value, ConnectorType.TAP_YUGABYTE.value])
    @pytest.mark.parametrize('selected', [False, True])
    def test_source_slot_reset_requires_an_enabled_log_based_table(self, selected, tap_type):
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['type'] = tap_type
        properties_path = pipelinewise.tap['files']['properties']
        with open(properties_path, encoding='UTF-8') as properties_file:
            properties = json.load(properties_file)
        properties['streams'][0]['metadata'][0]['metadata']['selected'] = selected
        with open(properties_path, 'w', encoding='UTF-8') as properties_file:
            json.dump(properties, properties_file)

        assert pipelinewise._should_reset_source_slot_for_fast_sync() is selected

    @pytest.mark.parametrize('tap_type, slot_class', SLOT_RESET_SOURCES)
    @pytest.mark.parametrize('catalog_state', ['missing', 'disabled', 'empty-selection'])
    def test_implicit_fast_sync_without_eligible_tables_preserves_state_and_slot(
        self, catalog_state, tap_type, slot_class,
    ):
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['type'] = tap_type
        state_path = pipelinewise.tap['files']['state']
        self._make_sample_state_file(state_path)
        original_state = Path(state_path).read_bytes()
        properties_path = pipelinewise.tap['files']['properties']
        with open(properties_path, encoding='UTF-8') as properties_file:
            properties = json.load(properties_file)
        if catalog_state == 'missing':
            properties['streams'] = []
        elif catalog_state == 'disabled':
            for stream in properties['streams']:
                stream['metadata'][0]['metadata']['selected'] = False
        else:
            pipelinewise.tap['files']['selection'] = '/tmp/pwtest/selection.json'
            Path(pipelinewise.tap['files']['selection']).write_text('{"selection": []}', encoding='UTF-8')
        with open(properties_path, 'w', encoding='UTF-8') as properties_file:
            json.dump(properties, properties_file)

        with patch('pipelinewise.cli.pipelinewise.pidfile.PIDFile'), patch.object(
            pipelinewise, '_preflight_source_slot_reset',
        ) as preflight, patch(
            f'pipelinewise.cli.pipelinewise.{slot_class}.reset_slot',
        ) as reset_slot, patch('pipelinewise.cli.pipelinewise.Process') as process:
            pipelinewise.fast_sync()

        preflight.assert_not_called()
        reset_slot.assert_not_called()
        process.assert_not_called()
        assert Path(state_path).read_bytes() == original_state

    @pytest.mark.parametrize('tap_type, slot_class', SLOT_RESET_SOURCES)
    @pytest.mark.parametrize('force', [False, True])
    def test_fast_sync_resets_slot_once_before_mixed_workers_with_or_without_force(self, force, tap_type, slot_class):
        """Reset once before workers, preserving sync_start_from regardless of force."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['type'] = tap_type
        pipelinewise.args.force = force
        calls = Mock()
        with patch('pipelinewise.cli.pipelinewise.pidfile.PIDFile'), patch.object(
            pipelinewise, '_preflight_source_slot_reset', return_value=({'tap': 'config'}, {}),
        ), patch.object(
            pipelinewise, '_clear_tap_bookmarks_before_source_slot_reset',
        ) as clear_bookmarks, patch(
            f'pipelinewise.cli.pipelinewise.{slot_class}.reset_slot',
        ) as reset_slot, patch(
            f'pipelinewise.cli.pipelinewise.{OTHER_SLOT_CLASS[slot_class]}.reset_slot',
        ) as other_reset_slot, patch(
            'pipelinewise.cli.pipelinewise.Process',
        ) as process:
            calls.attach_mock(clear_bookmarks, 'clear_bookmarks')
            calls.attach_mock(reset_slot, 'reset_slot')
            calls.attach_mock(process, 'process')
            reset_slot.side_effect = lambda _config, *, before_reset: before_reset()
            process.return_value.exception = None
            process.return_value.exitcode = 0
            pipelinewise.fast_sync()

        reset_slot.assert_called_once_with({'tap': 'config'}, before_reset=clear_bookmarks)
        other_reset_slot.assert_not_called()
        assert calls.mock_calls[:2] == [
            call.reset_slot({'tap': 'config'}, before_reset=clear_bookmarks),
            call.clear_bookmarks(),
        ]
        assert process.call_args_list == [
            call(target=pipelinewise.sync_tables_partial_sync, args=(
                {'db_test_mysql.table_one': {'column': 'id', 'value': '5'}},
            )),
            call(target=pipelinewise.sync_tables_fast_sync, args=(['db_test_mysql.table_two'],)),
        ]

    @pytest.mark.parametrize('force', [False, True])
    def test_slot_reset_preflight_checks_size_limit_before_state_or_source_changes(self, force):
        """An oversized FullSync blocks the whole resync unless the size guard is overridden."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['type'] = ConnectorType.TAP_POSTGRES.value
        pipelinewise.force_fast_sync = force
        pipelinewise.config['allowed_resync_max_size'] = {'table_mb': 10}
        tap_config = dict.fromkeys(postgres_to_snowflake.REQUIRED_CONFIG_KEYS['tap'], 'test')
        target_config = dict.fromkeys(postgres_to_snowflake.REQUIRED_CONFIG_KEYS['target'], 'test')
        selected = {'full_sync': ['public.full'], 'partial_sync': {'public.partial': {'column': 'id', 'value': '5'}}}
        state_path = pipelinewise.tap['files']['state']
        self._make_sample_state_file(state_path)
        original_state = fastsync_utils.load_json(state_path)
        with patch.object(pipelinewise, '_check_if_complete_tap_configuration') as check_executable, patch.object(
            pipelinewise, '_get_sync_tables_setting_from_selection_file', return_value=selected,
        ), patch.object(
            pipelinewise, '_load_required_json_object',
            side_effect=[tap_config, target_config, {}, {'streams': []}],
        ), patch.object(
            fastsync_utils, 'get_tables_from_properties', return_value=['public.full', 'public.partial'],
        ), patch(
            'pipelinewise.fastsync.postgres_to_snowflake.get_tables_size',
            return_value=[{'table_name': 'public.full', 'table_size': 11},
                          {'table_name': 'public.partial', 'table_size': 100}],
        ) as sizes, patch('pipelinewise.cli.pipelinewise.FastSyncTapPostgres.reset_slot') as reset_slot, patch(
            'pipelinewise.cli.pipelinewise.Process',
        ) as process:
            process.return_value.exception = None
            process.return_value.exitcode = 0
            if force:
                pipelinewise.do_sync_tables(reset_source_slot=True)
                reset_slot.assert_called_once()
                sizes.assert_not_called()
                assert process.call_count == 2
            else:
                with pytest.raises(PreRunChecksException, match='No source or state changes were made'):
                    pipelinewise.do_sync_tables(reset_source_slot=True)
                sizes.assert_called_once()
                reset_slot.assert_not_called()
                process.assert_not_called()
                assert fastsync_utils.load_json(state_path) == original_state

        assert check_executable.call_args_list == [
            call(f'{pipelinewise.venv_dir}pipelinewise/bin/{binary}', 'tap-postgres', 'target-snowflake')
            for binary in ('partial-postgres-to-snowflake', 'postgres-to-snowflake')
        ]

    @pytest.mark.parametrize('target_type, route', [
        (ConnectorType.TARGET_SNOWFLAKE.value, yugabyte_to_snowflake),
        (ConnectorType.TARGET_POSTGRES.value, yugabyte_to_postgres),
    ])
    def test_yugabyte_slot_reset_preflight_uses_yugabyte_route_and_snowflake_size_limit(self, target_type, route):
        """YugabyteDB checks its own route keys; allowed_resync_max_size applies only to Snowflake."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['type'] = ConnectorType.TAP_YUGABYTE.value
        pipelinewise.target['type'] = target_type
        pipelinewise.force_fast_sync = False
        pipelinewise.config['allowed_resync_max_size'] = {'table_mb': 10}
        tap_config, target_config = {'tap': 'config'}, {'target': 'config'}
        with patch.object(pipelinewise, '_check_if_complete_tap_configuration') as check_executable, patch.object(
            pipelinewise, '_load_required_json_object', side_effect=[tap_config, target_config, {}, {'streams': []}],
        ), patch.object(
            fastsync_utils, 'get_tables_from_properties', return_value=['public.full'],
        ), patch.object(fastsync_utils, 'check_config') as check_config, patch.object(
            route, 'REQUIRED_CONFIG_KEYS', {'tap': ['yb_tap_key'], 'target': ['yb_target_key']},
        ), patch(
            'pipelinewise.fastsync.commons.snowflake_iceberg_routes.validate_route_config',
        ), patch(
            'pipelinewise.fastsync.yugabyte_to_snowflake.get_resync_size_errors', return_value=[],
        ) as size_errors, patch('pipelinewise.fastsync.postgres_to_snowflake.get_resync_size_errors') as pg_size_errors:
            assert pipelinewise._preflight_source_slot_reset(
                {'full_sync': ['public.full'], 'partial_sync': {}},
            ) == (tap_config, target_config)

        assert check_config.call_args_list == [
            call(tap_config, ['yb_tap_key']), call(target_config, ['yb_target_key']),
        ]
        pg_size_errors.assert_not_called()
        if target_type == ConnectorType.TARGET_SNOWFLAKE.value:
            size_errors.assert_called_once_with(tap_config, ['public.full'], 10)
        else:
            size_errors.assert_not_called()
        target = target_type.replace('target-', '')
        check_executable.assert_called_once_with(
            f'{pipelinewise.venv_dir}fastsync-yugabyte/bin/yugabyte-to-{target}', 'tap-yugabyte', target_type,
        )

    def test_yugabyte_slot_reset_preflight_blocks_postgres_replica_identity(self):
        """A reset would fix CHANGE into the new slot, so a PostgreSQL target rejects it before any change."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['type'] = ConnectorType.TAP_YUGABYTE.value
        pipelinewise.target['type'] = ConnectorType.TARGET_POSTGRES.value
        tap_config = dict.fromkeys(yugabyte_to_postgres.REQUIRED_CONFIG_KEYS['tap'], 'test')
        target_config = dict.fromkeys(yugabyte_to_postgres.REQUIRED_CONFIG_KEYS['target'], 'test')
        properties = {'streams': []}
        with patch.object(pipelinewise, '_check_if_complete_tap_configuration'), patch.object(
            pipelinewise, '_load_required_json_object', side_effect=[tap_config, target_config, {}, properties],
        ), patch.object(
            fastsync_utils, 'get_tables_from_properties', return_value=['public.full'],
        ), patch.object(
            yugabyte_to_postgres, 'check_replica_identity',
            side_effect=RuntimeError('needs REPLICA IDENTITY DEFAULT or FULL: public.full (CHANGE).'),
        ) as check:
            with pytest.raises(PreRunChecksException, match=r'public\.full \(CHANGE\)\. No source or state changes'):
                pipelinewise._preflight_source_slot_reset({'full_sync': ['public.full'], 'partial_sync': {}})

        check.assert_called_once_with(tap_config, properties, ['public.full'])

    @pytest.mark.parametrize('force, expected_limit', [(False, 10), (True, None)])
    def test_yugabyte_slot_reset_preflight_blocks_oversized_snowflake_resync(self, force, expected_limit):
        """An oversized or unsized YugabyteDB table blocks the reset unless --force lifts the limit."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['type'] = ConnectorType.TAP_YUGABYTE.value
        pipelinewise.target['type'] = ConnectorType.TARGET_SNOWFLAKE.value
        pipelinewise.force_fast_sync = force
        pipelinewise.config['allowed_resync_max_size'] = {'table_mb': 10}
        tap_config = dict.fromkeys(yugabyte_to_snowflake.REQUIRED_CONFIG_KEYS['tap'], 'test')
        target_config = dict.fromkeys(yugabyte_to_snowflake.REQUIRED_CONFIG_KEYS['target'], 'test')
        size_errors = [] if force else ['re-sync can not be done because size of table `public.full` is greater']
        with patch.object(pipelinewise, '_check_if_complete_tap_configuration'), patch.object(
            pipelinewise, '_load_required_json_object', side_effect=[tap_config, target_config, {}, {'streams': []}],
        ), patch.object(
            fastsync_utils, 'get_tables_from_properties', return_value=['public.full'],
        ), patch(
            'pipelinewise.fastsync.commons.snowflake_iceberg_routes.validate_route_config',
        ), patch(
            'pipelinewise.fastsync.yugabyte_to_snowflake.get_resync_size_errors', return_value=size_errors,
        ) as get_size_errors:
            if force:
                assert pipelinewise._preflight_source_slot_reset(
                    {'full_sync': ['public.full'], 'partial_sync': {}},
                ) == (tap_config, target_config)
            else:
                with pytest.raises(PreRunChecksException, match='public.full.*No source or state changes were made'):
                    pipelinewise._preflight_source_slot_reset({'full_sync': ['public.full'], 'partial_sync': {}})

        get_size_errors.assert_called_once_with(tap_config, ['public.full'], expected_limit)

    @pytest.mark.parametrize('tap_type, target_type, expected', [
        ('tap-mysql', 'target-snowflake', 10),
        ('tap-postgres', 'target-snowflake', 10),
        ('tap-yugabyte', 'target-snowflake', 10),
        ('tap-yugabyte', 'target-postgres', None),
        ('tap-postgres', 'target-postgres', None),
        ('tap-mongodb', 'target-snowflake', None),
    ])
    def test_fastsync_size_limit_covers_rdbms_to_snowflake_routes(self, tap_type, target_type, expected):
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.config['allowed_resync_max_size'] = {'table_mb': 10}
        pipelinewise.force_fast_sync = False
        assert pipelinewise._get_fastsync_size_limit(tap_type, target_type) == expected
        pipelinewise.force_fast_sync = True
        assert pipelinewise._get_fastsync_size_limit(tap_type, target_type) is None

    def test_yugabyte_slot_reset_preflight_names_source_for_unsupported_target(self):
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['type'] = ConnectorType.TAP_YUGABYTE.value
        pipelinewise.target['type'] = ConnectorType.TARGET_S3_CSV.value
        with patch.object(pipelinewise, '_check_if_complete_tap_configuration'), patch.object(
            pipelinewise, '_load_required_json_object', side_effect=[{}, {}, {}, {'streams': []}],
        ), patch.object(fastsync_utils, 'get_tables_from_properties', return_value=['public.full']):
            with pytest.raises(PreRunChecksException, match='Unsupported target for YugabyteDB slot reset'):
                pipelinewise._preflight_source_slot_reset({'full_sync': ['public.full'], 'partial_sync': {}})

    @pytest.mark.parametrize('failure, invalidated', [
        ('inspect', False), ('legacy', False), ('backup', False), ('save_state', False),
        ('drop', True), ('create', True),
    ])
    def test_yugabyte_slot_reset_failures_preserve_safe_state(self, tmp_path, failure, invalidated):
        """Run the real YugabyteDB reset and state helpers; inject only source/filesystem failures."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['type'] = ConnectorType.TAP_YUGABYTE.value
        state_path = tmp_path / 'state.json'
        pipelinewise.tap['files']['state'] = str(state_path)
        original = {'bookmarks': {'public-table': {'lsn': 123}}, 'currently_syncing': 'public-table'}
        fastsync_utils.save_dict_to_json(state_path, original)
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = [('pipelinewise_my_db_my_tap', 'my_db', 'wal2json', False)]
        if failure == 'legacy':
            cursor.fetchall.return_value.append(('pipelinewise_my_db', 'my_db', 'wal2json', False))

        def execute(sql, _params):
            if 'FROM pg_replication_slots' in sql:
                assert fastsync_utils.load_json(state_path) == original
                if failure == 'inspect':
                    raise psycopg2.OperationalError('source inspection failed')
            else:
                assert fastsync_utils.load_json(state_path) == {'bookmarks': {}, 'currently_syncing': None}
                if f'pg_{failure}_' in sql:
                    raise psycopg2.errors.InsufficientPrivilege(f'{failure} denied')

        def save_state(path, state):
            if failure == 'backup' or failure == 'save_state' and path == str(state_path):
                raise OSError('state persistence failed')
            save_json(path, state)

        cursor.execute.side_effect = execute
        save_json = fastsync_utils.save_dict_to_json
        with patch.object(
            pipelinewise, '_preflight_source_slot_reset',
            return_value=({'dbname': 'my_db', 'tap_id': 'my_tap'}, {}),
        ), patch(
            'pipelinewise.cli.pipelinewise.FastSyncTapYugabyte.get_connection', return_value=connection,
        ), patch(
            'pipelinewise.cli.pipelinewise.FastSyncTapPostgres.reset_slot',
        ) as postgres_reset_slot, patch(
            'pipelinewise.cli.pipelinewise.Process',
        ) as process, patch.object(fastsync_utils, 'save_dict_to_json', side_effect=save_state):
            with pytest.raises((RuntimeError, psycopg2.Error, OSError)) as error:
                pipelinewise.do_sync_tables(reset_source_slot=True)

        postgres_reset_slot.assert_not_called()
        process.assert_not_called()
        state = fastsync_utils.load_json(state_path)
        assert state == ({'bookmarks': {}, 'currently_syncing': None} if invalidated else original)
        backups = list(tmp_path.glob('state.json.before-slot-reset-*.bak'))
        assert len(backups) == int(invalidated or failure == 'save_state')
        if invalidated:
            assert fastsync_utils.load_json(backups[0]) == original
            assert f'YugabyteDB slot reset failed during {failure}' in str(error.value)
            assert str(backups[0]) in str(error.value)
        connection.close.assert_called_once_with()

    @pytest.mark.parametrize(
        'failure, invalidated, statement_count',
        [
            ('connect', False, 0), ('inspect', False, 1), ('legacy', False, 1),
            ('active', False, 1), ('backup', False, 1), ('save_state', False, 1),
            ('drop', True, 2), ('drop_response', True, 2), ('create', True, 3), ('create_response', True, 3),
        ],
    )
    def test_postgres_slot_reset_failures_preserve_safe_state(
        self, tmp_path, failure, invalidated, statement_count,
    ):
        """Run the real reset and state helpers; inject only source/filesystem failures."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['type'] = ConnectorType.TAP_POSTGRES.value
        state_path = tmp_path / 'state.json'
        pipelinewise.tap['files']['state'] = str(state_path)
        original = {'bookmarks': {'public-table': {'lsn': 123}}, 'currently_syncing': 'public-table'}
        fastsync_utils.save_dict_to_json(state_path, original)
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = [('pipelinewise_my_db_my_tap', 'my_db', 'wal2json', failure == 'active')]
        if failure == 'legacy':
            cursor.fetchall.return_value.append(('pipelinewise_my_db', 'my_db', 'wal2json', False))

        def execute(sql, _params):
            state = fastsync_utils.load_json(state_path)
            if 'FROM pg_replication_slots' in sql:
                assert state == original
                if failure == 'inspect':
                    raise psycopg2.OperationalError('source inspection failed')
            else:
                assert state == {'bookmarks': {}, 'currently_syncing': None}
                backups = list(tmp_path.glob('state.json.before-slot-reset-*.bak'))
                assert len(backups) == 1
                assert fastsync_utils.load_json(backups[0]) == original
                if failure == 'drop' and 'pg_drop_' in sql:
                    raise psycopg2.errors.ObjectInUse('slot became active after preflight')
                if failure == 'create' and 'pg_create_' in sql:
                    raise psycopg2.errors.InsufficientPrivilege('creation denied')
                if failure.removesuffix('_response') in sql and failure.endswith('_response'):
                    raise psycopg2.OperationalError('server response lost')

        def save_state(path, state):
            if failure == 'backup' or failure == 'save_state' and path == str(state_path):
                raise OSError('state persistence failed')
            save_json(path, state)

        cursor.execute.side_effect = execute
        save_json = fastsync_utils.save_dict_to_json
        with patch.object(
            pipelinewise, '_preflight_source_slot_reset',
            return_value=({'dbname': 'my_db', 'tap_id': 'my_tap'}, {}),
        ), patch(
            'pipelinewise.cli.pipelinewise.FastSyncTapPostgres.get_connection', return_value=connection,
        ) as connect, patch(
            'pipelinewise.cli.pipelinewise.Process',
        ) as process, patch.object(fastsync_utils, 'save_dict_to_json', side_effect=save_state):
            if failure == 'connect':
                connect.side_effect = psycopg2.OperationalError('connection failed')
            with pytest.raises((RuntimeError, psycopg2.Error, OSError)) as error:
                pipelinewise.do_sync_tables(reset_source_slot=True)

        process.assert_not_called()
        assert cursor.execute.call_count == statement_count
        state = fastsync_utils.load_json(state_path)
        assert state == ({'bookmarks': {}, 'currently_syncing': None} if invalidated else original)
        backups = list(tmp_path.glob('state.json.before-slot-reset-*.bak'))
        assert len(backups) == int(invalidated or failure == 'save_state')
        if invalidated:
            assert f'failed during {failure.split("_")[0]}' in str(error.value)
            assert 'Do not restore old LOG_BASED bookmarks' in str(error.value)
            assert str(backups[0]) in str(error.value)
        if failure != 'connect':
            connection.close.assert_called_once_with()

    @pytest.mark.parametrize('tap_type, slot_class', SLOT_RESET_SOURCES)
    def test_do_sync_tables_does_not_reset_slot_when_preflight_fails(self, tap_type, slot_class):
        """A disabled tap fails before Singer state or its source slot changes."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['type'] = tap_type
        pipelinewise.tap['enabled'] = False

        with patch.object(
            pipelinewise, '_clear_tap_bookmarks_before_source_slot_reset'
        ) as clear_bookmarks, patch(
            f'pipelinewise.cli.pipelinewise.{slot_class}.reset_slot'
        ) as reset_slot, patch(
            'pipelinewise.cli.pipelinewise.Process'
        ) as process:
            with pytest.raises(PreRunChecksException):
                pipelinewise.do_sync_tables(reset_source_slot=True)

        clear_bookmarks.assert_not_called()
        reset_slot.assert_not_called()
        process.assert_not_called()

    @pytest.mark.parametrize('tap_type', ['tap-mysql', 'tap-postgres'])
    def test_fastsync_invalid_target_config_does_not_clear_bookmarks(self, tmp_path, tap_type):
        """The worker loads target JSON before clearing replication bookmarks."""
        pipelinewise = self._init_for_sync_tables_states_cleanup(tables_arg='db_test_mysql.table_one')
        pipelinewise.tap['type'] = tap_type
        path = tmp_path / 'inheritable.json'
        path.write_text('invalid JSON', encoding='utf-8')
        pipelinewise.tap['files']['inheritable_config'] = str(path)
        self._make_sample_state_file(pipelinewise.tap['files']['state'])
        original_state = Path(pipelinewise.tap['files']['state']).read_bytes()
        with patch.object(pipelinewise, '_check_if_complete_tap_configuration'), patch.object(
            pipelinewise, 'send_alert',
        ), patch('pipelinewise.cli.pipelinewise.Process') as process:
            with pytest.raises(Exception, match='Cannot merge JSON files'):
                pipelinewise.sync_tables_fast_sync(['db_test_mysql.table_one'])
        assert Path(pipelinewise.tap['files']['state']).read_bytes() == original_state
        process.assert_not_called()

    def test_postgres_slot_reset_preflight_rejects_stale_catalog(self):
        """Every requested table must still be selected in the Singer catalog."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['type'] = ConnectorType.TAP_POSTGRES.value
        pipelinewise.target['type'] = ConnectorType.TARGET_POSTGRES.value
        properties = {'streams': [{
            'stream': 'other_table',
            'metadata': [{'breadcrumb': [], 'metadata': {'selected': True, 'schema-name': 'public'}}],
        }]}

        with patch.object(
            pipelinewise, '_check_if_complete_tap_configuration'
        ), patch.object(
            pipelinewise,
            '_load_required_json_object',
            side_effect=[{}, {}, {}, properties],
        ):
            with pytest.raises(
                fastsync_utils.NotSelectedTableException,
                match='public.table_one',
            ):
                pipelinewise._preflight_source_slot_reset(
                    {'full_sync': ['public.table_one'], 'partial_sync': {}}
                )

    @pytest.mark.parametrize('pending, manifest_reads, pointer_reads', [
        ('conversion', 1, 0), ('fastsync', 1, 1), (None, 2, 2),
    ])
    def test_do_sync_tables_checks_iceberg_recovery_under_target_locks(self, pending, manifest_reads, pointer_reads):
        """Lock all targets and check both recovery stores before allowing a reset."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['type'] = ConnectorType.TAP_POSTGRES.value
        target_config = {
            'target_table_format': Config.TABLE_FORMAT_ICEBERG,
            'dbname': 'target_db',
            'default_target_schema': 'target_schema',
        }
        coordinator = MagicMock()
        store = coordinator.recovery_store.return_value
        store.load_locked.return_value = object() if pending == 'conversion' else None
        store.load_fastsync_target_pointer.return_value = object() if pending == 'fastsync' else None
        with patch(
            'pipelinewise.fastsync.commons.snowflake_iceberg_coordination.RecoveryCoordinator',
            return_value=coordinator,
        ), patch.object(
            pipelinewise, '_preflight_source_slot_reset', return_value=({}, target_config),
        ), patch.object(
            pipelinewise, '_clear_tap_bookmarks_before_source_slot_reset'
        ) as clear_bookmarks, patch(
            'pipelinewise.cli.pipelinewise.FastSyncTapPostgres.reset_slot'
        ) as reset_slot, patch('pipelinewise.cli.pipelinewise.Process') as process:
            process.return_value.exception = None
            process.return_value.exitcode = 0
            if pending:
                with pytest.raises(PreRunChecksException, match='Iceberg publication or conversion attempt is pending'):
                    pipelinewise.do_sync_tables(reset_source_slot=True)
                clear_bookmarks.assert_not_called()
                reset_slot.assert_not_called()
                process.assert_not_called()
            else:
                pipelinewise.do_sync_tables(reset_source_slot=True)
                reset_slot.assert_called_once()
                assert process.call_count == 2

        targets = [lock_call.args[0] for lock_call in coordinator.table_lock.call_args_list]
        assert [target.key for target in targets] == [
            'TARGET_DB.TARGET_SCHEMA.TABLE_ONE', 'TARGET_DB.TARGET_SCHEMA.TABLE_TWO',
        ]
        assert [entry[0] for entry in coordinator.mock_calls[:4]] == [
            'table_lock', 'table_lock().__enter__', 'table_lock', 'table_lock().__enter__',
        ]
        assert store.load_locked.call_count == manifest_reads
        assert store.load_fastsync_target_pointer.call_count == pointer_reads
        assert coordinator.table_lock.return_value.__exit__.call_count == 2

    def test_clear_tap_bookmarks_before_source_slot_reset(self):
        """A failed worker launch cannot leave state pointing before the new slot."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        state_path = pipelinewise.tap['files']['state']
        self._make_sample_state_file(state_path)
        original = fastsync_utils.load_json(state_path)

        backup_path = pipelinewise._clear_tap_bookmarks_before_source_slot_reset()

        with open(state_path, encoding='utf-8') as state_file:
            state = json.load(state_file)
        assert state == {'bookmarks': {}, 'currently_syncing': None}
        assert fastsync_utils.load_json(backup_path) == original
        retry_backup = pipelinewise._clear_tap_bookmarks_before_source_slot_reset()
        assert retry_backup != backup_path
        assert fastsync_utils.load_json(backup_path) == original
        assert fastsync_utils.load_json(retry_backup) == state

    @pytest.mark.parametrize('tap_type, slot_class', SLOT_RESET_SOURCES)
    def test_automatic_initial_sync_retains_source_slot(self, tap_type, slot_class):
        """Automatic initial FastSync does not request a whole-tap slot reset."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['type'] = tap_type

        with patch(
            f'pipelinewise.cli.pipelinewise.{slot_class}.reset_slot'
        ) as reset_slot, patch(
            'pipelinewise.cli.pipelinewise.Process'
        ) as process:
            process.return_value.exception = None
            process.return_value.exitcode = 0
            pipelinewise.do_sync_tables(
                fastsync_stream_ids=[
                    'db_test_mysql-table_one',
                    'db_test_mysql-table_two',
                ]
            )

        reset_slot.assert_not_called()

    @pytest.mark.parametrize('tap_type, slot_class', SLOT_RESET_SOURCES)
    def test_partial_sync_retains_source_slot(self, tap_type, slot_class):
        """Standalone PartialSync never resets the logical replication slot."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['type'] = tap_type

        with patch.object(
            pipelinewise, '_check_if_complete_tap_configuration'
        ), patch.object(
            pipelinewise, 'run_tap_partialsync'
        ), patch(
            f'pipelinewise.cli.pipelinewise.{slot_class}.reset_slot'
        ) as reset_slot:
            pipelinewise.sync_tables_partial_sync(
                {
                    'db_test_mysql.table_one': {
                        'column': 'id',
                        'static_value': '5',
                    }
                }
            )

        reset_slot.assert_not_called()

    def test_do_sync_tables_reset_state_file_for_partial_sync(self):
        """Testing if selected partial sync tables are filtered from state file if sync_tables run"""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        test_state_file = pipelinewise.tap['files']['state']
        state_content = {
            'currently_syncing': None,
            'bookmarks': {
                'tb1': {'foo': 'bar'},
                'db_test_mysql-table_one': {'column': 'id', 'value': '5'}
            }
        }
        self._make_sample_state_file(test_state_file, content=state_content)
        with patch('pipelinewise.cli.pipelinewise.Process') as mocked_process:
            mocked_process.return_value.exception = None
            mocked_process.return_value.exitcode = 0
            pipelinewise.do_sync_tables()

        with open(test_state_file, 'r', encoding='utf-8') as state_file:
            bookmarks = json.load(state_file)

        assert bookmarks == {'bookmarks': {'tb1': {'foo': 'bar'}}, 'currently_syncing': None}

    def test_do_sync_tables_allows_supported_iceberg_routes(self):
        """Supported RDBMS-to-Snowflake Iceberg selections launch their workers."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['target_table_format'] = 'iceberg'
        pipelinewise.tap['iceberg_version'] = 3

        with patch.object(
            pipelinewise, '_reset_state_file_for_partial_sync'
        ) as reset_state, patch.object(
            pipelinewise, '_check_fastsync_targets_are_iceberg'
        ) as check_targets, patch(
            'pipelinewise.cli.pipelinewise.Process'
        ) as process:
            process.return_value.exception = None
            process.return_value.exitcode = 0
            pipelinewise.do_sync_tables()

        reset_state.assert_called_once()
        check_targets.assert_called_once()
        assert process.call_count == 2

    @pytest.mark.parametrize(
        'tap_type',
        [ConnectorType.TAP_MONGODB.value, ConnectorType.TAP_SALESFORCE.value],
    )
    def test_do_sync_tables_rejects_unsupported_iceberg_before_mutation(self, tap_type):
        """Unsupported Iceberg routes fail before state cleanup or child launch."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['target_table_format'] = 'iceberg'
        pipelinewise.tap['iceberg_version'] = 3
        pipelinewise.tap['type'] = tap_type

        with patch.object(
            pipelinewise, '_reset_state_file_for_partial_sync'
        ) as reset_state, patch(
            'pipelinewise.cli.pipelinewise.Process'
        ) as process:
            with pytest.raises(PreRunChecksException, match='No target changes'):
                pipelinewise.do_sync_tables()

        reset_state.assert_not_called()
        process.assert_not_called()

    def test_do_sync_tables_allows_singer_only_iceberg_run(self):
        """Explicit Iceberg does not block a launch with no FastSync selection."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['target_table_format'] = 'iceberg'
        pipelinewise.tap['iceberg_version'] = 3

        with patch.object(
            pipelinewise,
            '_get_sync_tables_setting_from_selection_file',
            return_value={'full_sync': [], 'partial_sync': {}},
        ), patch('pipelinewise.cli.pipelinewise.Process') as process:
            pipelinewise.do_sync_tables()

        process.assert_not_called()

    def test_direct_fastsync_allows_supported_iceberg_route(self):
        """The defensive FullSync seam accepts an implemented Iceberg route."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['target_table_format'] = 'iceberg'
        pipelinewise.tap['iceberg_version'] = 3

        with patch.object(pipelinewise, '_cleanup_tap_state_file') as cleanup, patch.object(
            pipelinewise, 'run_tap_fastsync'
        ) as run_fastsync:
            pipelinewise.sync_tables_fast_sync(['db_test_mysql.table_one'])

        cleanup.assert_called_once()
        run_fastsync.assert_called_once()

    def test_direct_fastsync_rejects_unsupported_native_route_before_mutation(self):
        """A synthetic native executable cannot bypass the capability policy."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['type'] = ConnectorType.TAP_SALESFORCE.value

        with patch.object(
            pipelinewise, '_check_if_tap_is_enabled'
        ) as check_enabled, patch.object(
            pipelinewise, '_check_if_complete_tap_configuration'
        ) as check_configuration, patch.object(
            pipelinewise, '_cleanup_tap_state_file'
        ) as cleanup, patch.object(
            pipelinewise, 'run_tap_fastsync'
        ) as run_fastsync:
            with pytest.raises(PreRunChecksException, match='No target changes'):
                pipelinewise.sync_tables_fast_sync(['source.table'])

        check_enabled.assert_not_called()
        check_configuration.assert_not_called()
        cleanup.assert_not_called()
        run_fastsync.assert_not_called()

    def test_direct_partial_sync_allows_supported_iceberg_route(self):
        """The standalone PartialSync seam accepts an implemented Iceberg route."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['target_table_format'] = 'iceberg'
        pipelinewise.tap['iceberg_version'] = 3

        pipelinewise._check_target_table_format_supports_fastsync()
        pipelinewise._check_supporting_tap_and_target_for_partial_sync()

    def test_iceberg_format_guard_requires_the_requested_operation(self):
        """An asymmetric future capability cannot enter the wrong lifecycle."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['target_table_format'] = 'iceberg'
        capabilities = FastSyncCapabilities(partial_sync=True)

        with patch(
            'pipelinewise.cli.pipelinewise.resolve_fastsync_capabilities',
            return_value=capabilities,
        ):
            pipelinewise._check_target_table_format_supports_fastsync(
                'partial_sync'
            )
            with pytest.raises(PreRunChecksException, match='No target changes'):
                pipelinewise._check_target_table_format_supports_fastsync(
                    'full_sync'
                )

    def test_partial_sync_guard_rejects_singer_only_iceberg_route(self):
        """Singer-only Iceberg routes cannot enter PartialSync directly."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.tap['target_table_format'] = 'iceberg'
        pipelinewise.tap['iceberg_version'] = 3
        pipelinewise.tap['type'] = ConnectorType.TAP_MONGODB.value

        with pytest.raises(PartialSyncNotSupportedTypeException):
            pipelinewise._check_supporting_tap_and_target_for_partial_sync()

    def test_fast_sync_tables_cleanup_state_for_selected_tables(self):
        """Testing sync_tables cleanup state if file exists and there is no table argument"""
        def _assert_state_file(*args, **kwargs):

            with open(test_state_file, 'r', encoding='utf-8') as state_file:
                bookmarks = json.load(state_file)

            assert bookmarks == {'bookmarks': {'table2': {'foo': 'bar'}},  'currently_syncing': None}

        pipelinewise = self._init_for_sync_tables_states_cleanup()
        test_state_file = pipelinewise.tap['files']['state']
        self._make_sample_state_file(test_state_file)

        # TODO: fix side effect!
        original_bookmarks = {
            'bookmarks': {
                'table1': {'foo': 'bar'},
                'table2': {'foo': 'bar'},
                'table3': {'foo': 'bar'}
            },
            'currently_syncing': None
        }
        with open(test_state_file, 'r', encoding='utf-8') as state_file:
            bookmarks = json.load(state_file)

        assert bookmarks == original_bookmarks
        self._assert_calling_fastsync_tables(pipelinewise, ['table1', 'table3'], _assert_state_file)

    def test_command_sync_tables_cleanup_state_if_file_empty_and_table_argument(self):
        """Testing sync_tables cleanup state if file empty and there is table argument"""
        pipelinewise = self._init_for_sync_tables_states_cleanup(
            tables_arg='db_test_mysql.table_one,db_test_mysql.table_two')
        test_state_file = pipelinewise.tap['files']['state']
        with open(test_state_file, 'a', encoding='UTF-8'):
            pass
        self._assert_calling_sync_tables(pipelinewise)

    def test_defined_partial_sync_preserves_zero_static_boundary(self):
        """A YAML numeric zero must remain aligned with its selected table."""
        pipelinewise = self._init_for_sync_tables_states_cleanup()
        pipelinewise.args.table = '*'
        defined_tables = {
            'db_test_mysql.table_one': {
                'column': 'id',
                'static_value': 0,
                'drop_target_table': False,
            }
        }

        with patch.object(
            pipelinewise, '_check_if_complete_tap_configuration'
        ), patch.object(
            pipelinewise,
            'create_consumable_target_config',
            return_value=pipelinewise.target['files']['config'],
        ), patch.object(
            pipelinewise, 'get_tap_log_dir', return_value='/tmp'
        ), patch.object(
            pipelinewise, 'run_tap_partialsync'
        ) as run_partial_sync, patch(
            'pipelinewise.cli.pipelinewise.utils.silentremove'
        ):
            pipelinewise.sync_tables_partial_sync(defined_tables)

        assert pipelinewise.args.start_value == '<S>0'
        run_partial_sync.assert_called_once()

    def test_validate_command_1(self):
        """Test validate command should fail because of missing replication key for incremental"""
        test_validate_command_dir =\
            f'{os.path.dirname(__file__)}/resources/test_validate_command/missing_replication_key_incremental'

        args = CliArgs(dir=test_validate_command_dir)
        pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)

        with pytest.raises(InvalidConfigException):
            pipelinewise.validate()

    def test_validate_command_2(self):
        """Test validate command should succeed"""
        test_validate_command_dir =\
            f'{os.path.dirname(__file__)}/resources/test_validate_command/missing_replication_key'

        args = CliArgs(dir=test_validate_command_dir)
        pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)

        pipelinewise.validate()

    def test_validate_command_3(self):
        """Test validate command should fail because of invalid target in tap config"""
        test_validate_command_dir = f'{os.path.dirname(__file__)}/resources/test_validate_command/invalid_target'

        args = CliArgs(dir=test_validate_command_dir)
        pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)

        with pytest.raises(InvalidConfigException):
            pipelinewise.validate()

    def test_validate_command_4(self):
        """Test validate command should fail because of duplicate targets"""
        test_validate_command_dir =\
            f'{os.path.dirname(__file__)}/resources/test_validate_command/test_yaml_config_two_targets'

        args = CliArgs(dir=test_validate_command_dir)
        pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)

        with pytest.raises(DuplicateConfigException):
            pipelinewise.validate()

    def test_validate_command_5(self):
        """
        Test validate command should fail because of transformation on json properties for a tap-target combo that
        has Fastsync
        """
        test_validate_command_dir = \
            f'{os.path.dirname(__file__)}/resources/test_validate_command/json_transformation_in_fastsync'

        args = CliArgs(dir=test_validate_command_dir)
        pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)

        with pytest.raises(InvalidTransformationException):
            pipelinewise.validate()

    def test_validate_allows_json_transformation_for_singer_only_iceberg(
        self, tmp_path
    ):
        """A Singer-only Iceberg route must not inherit FastSync restrictions."""
        source_dir = Path(
            f'{RESOURCES_DIR}/test_validate_command/json_transformation_in_fastsync'
        )
        yaml_dir = tmp_path / 'json_transformation_in_singer_only_iceberg'
        shutil.copytree(source_dir, yaml_dir)
        tap_path = yaml_dir / 'tap_test.yml'
        tap_yaml = tap_path.read_text(encoding='utf-8').replace(
            'type: "tap-postgres"',
            'type: "tap-mongodb"\ntarget_table_format: iceberg\niceberg_version: 3',
        )
        tap_path.write_text(tap_yaml, encoding='utf-8')

        pipelinewise = PipelineWise(
            CliArgs(dir=str(yaml_dir)), CONFIG_DIR, VIRTUALENVS_DIR
        )

        pipelinewise.validate()

    def test_validate_rejects_removed_iceberg_create(self):
        """validate rejects the removed flag even when the target has no taps."""
        args = CliArgs(dir=f'{RESOURCES_DIR}/test_removed_iceberg_create')
        pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)

        with pytest.raises(InvalidConfigException, match='iceberg_create'):
            pipelinewise.validate()

    def test_post_import_checks(self):
        """Test post import checks"""
        args = CliArgs()
        pipelinewise = PipelineWise(args, CONFIG_DIR, VIRTUALENVS_DIR)
        test_files_dir = f'{os.path.dirname(__file__)}/resources/test_post_import_checks'

        tap_pk_required = cli.utils.load_json(
            f'{test_files_dir}/tap_config_pk_required.json'
        )
        tap_pk_not_required = cli.utils.load_json(
            f'{test_files_dir}/tap_config_pk_not_required.json'
        )
        tap_pk_not_defined = cli.utils.load_json(
            f'{test_files_dir}/tap_config_pk_not_defined.json'
        )
        tap_with_pk = cli.utils.load_json(
            f'{test_files_dir}//tap_properties_with_pk.json'
        )
        tap_with_no_pk_full_table = cli.utils.load_json(
            f'{test_files_dir}//tap_properties_with_no_pk_full_table.json'
        )
        tap_with_no_pk_incremental = cli.utils.load_json(
            f'{test_files_dir}//tap_properties_with_no_pk_incremental.json'
        )
        tap_with_no_pk_log_based = cli.utils.load_json(
            f'{test_files_dir}//tap_properties_with_no_pk_log_based.json'
        )
        tap_with_no_pk_not_selected = cli.utils.load_json(
            f'{test_files_dir}//tap_properties_with_no_pk_not_selected.json'
        )

        with patch(
            'pipelinewise.cli.pipelinewise.commands.run_command'
        ) as run_command_mock:
            # Test scenarios when post import checks should pass
            assert (
                pipelinewise._run_post_import_tap_checks(
                    tap_pk_required, tap_with_pk, 'snowflake'
                )
                == []
            )
            assert (
                pipelinewise._run_post_import_tap_checks(
                    tap_pk_not_required, tap_with_pk, 'snowflake'
                )
                == []
            )
            assert (
                pipelinewise._run_post_import_tap_checks(
                    tap_pk_required, tap_with_no_pk_full_table, 'snowflake'
                )
                == []
            )
            assert (
                pipelinewise._run_post_import_tap_checks(
                    tap_pk_not_required, tap_with_no_pk_incremental, 'snowflake'
                )
                == []
            )
            assert (
                pipelinewise._run_post_import_tap_checks(
                    tap_pk_not_required, tap_with_no_pk_log_based, 'snowflake'
                )
                == []
            )
            assert (
                pipelinewise._run_post_import_tap_checks(
                    tap_pk_required, tap_with_no_pk_not_selected, 'snowflake'
                )
                == []
            )
            assert (
                pipelinewise._run_post_import_tap_checks(
                    tap_pk_not_defined, tap_with_no_pk_full_table, 'snowflake'
                )
                == []
            )

            # Test scenarios when post import checks should fail due to primary keys not exists
            assert (
                len(
                    pipelinewise._run_post_import_tap_checks(
                        tap_pk_required, tap_with_no_pk_incremental, 'snowflake'
                    )
                )
                == 1
            )
            assert (
                len(
                    pipelinewise._run_post_import_tap_checks(
                        tap_pk_required, tap_with_no_pk_log_based, 'snowflake'
                    )
                )
                == 1
            )
            assert (
                len(
                    pipelinewise._run_post_import_tap_checks(
                        tap_pk_not_defined, tap_with_no_pk_incremental, 'snowflake'
                    )
                )
                == 1
            )
            assert (
                len(
                    pipelinewise._run_post_import_tap_checks(
                        tap_pk_not_defined, tap_with_no_pk_log_based, 'snowflake'
                    )
                )
                == 1
            )

            # Test scenarios when post import checks should fail due to transformations validation command fails
            tap_with_trans = cli.utils.load_json(
                f'{test_files_dir}/tap_config_with_transformations.json'
            )

            run_command_mock.return_value = (
                1,
                None,
                'transformation `HASH` cannot be applied',
            )

            assert (
                len(
                    pipelinewise._run_post_import_tap_checks(
                        tap_with_trans, tap_with_no_pk_not_selected, 'snowflake'
                    )
                )
                == 1
            )

            assert (
                len(
                    pipelinewise._run_post_import_tap_checks(
                        tap_with_trans, tap_with_no_pk_incremental, 'snowflake'
                    )
                )
                == 2
            )

            # mock successful transformation validation command
            run_command_mock.return_value = (0, None, None)

            assert (
                len(
                    pipelinewise._run_post_import_tap_checks(
                        tap_with_trans, tap_with_no_pk_not_selected, 'snowflake'
                    )
                )
                == 0
            )

            assert (
                len(
                    pipelinewise._run_post_import_tap_checks(
                        tap_with_trans, tap_with_no_pk_incremental, 'snowflake'
                    )
                )
                == 1
            )

            assert run_command_mock.call_count == 4

    def test_get_sync_tables_setting_from_selection_file(self):
        """Test if the method for getting list of tables for syncing works as expected"""
        tables = 'foo_1_2,foo_bar,par_foo,bar_baz'
        with patch('pipelinewise.cli.pipelinewise.utils.load_json') as mocked_load_json:
            self.pipelinewise.tap = {
                'files': {
                    'selection': 'foo.json'
                }
            }
            mocked_load_json.return_value = {
                'selection': [
                    {'tap_stream_id': 'foo'},
                    {'tap_stream_id': 'foo_bar'},
                    {'tap_stream_id': 'foo_bar_baz'},
                    {'tap_stream_id': 'bar_baz'},
                    {'tap_stream_id': 'bar'},
                    {'tap_stream_id': 'par', 'sync_start_from': 'PARTIAL_par'},
                    {'tap_stream_id': 'par_foo', 'sync_start_from': 'PARTIAL_par_foo'},
                ]
            }
            actual_selected_tables = self.pipelinewise._get_sync_tables_setting_from_selection_file(tables)
            expected_selected_tables = {
                'full_sync': ['foo_bar', 'bar_baz'],
                'partial_sync': {'par_foo': 'PARTIAL_par_foo'}
            }
            assert actual_selected_tables == expected_selected_tables

    def test_get_sync_tables_setting_from_selection_file_if_tables_parameter_is_none(self):
        """Test if the method for getting list of tables for syncing works as expected while input parameter is None"""
        tables = None
        with patch('pipelinewise.cli.pipelinewise.utils.load_json') as mocked_load_json:
            self.pipelinewise.tap = {
                'files': {
                    'selection': 'foo.json', 'properties': 'properties.json',
                }
            }
            mocked_load_json.side_effect = [{
                'selection': [
                    {'tap_stream_id': 'foo'},
                    {'tap_stream_id': 'bar'},
                    {'tap_stream_id': 'baz', 'sync_start_from': 'PARTIAL'},
                    {'tap_stream_id': 'par', 'sync_start_from': 'PARTIAL_par'},
                ]
            }, {'streams': [
                {'stream': name, 'metadata': [{'breadcrumb': [], 'metadata': {'selected': True}}]}
                for name in ('foo', 'bar', 'baz', 'par')
            ]}]
            actual_selected_tables = self.pipelinewise._get_sync_tables_setting_from_selection_file(tables)
            expected_selected_tables = {
                'full_sync': ['foo', 'bar'],
                'partial_sync': {'baz': 'PARTIAL', 'par': 'PARTIAL_par'}
            }
            assert actual_selected_tables == expected_selected_tables

    @pytest.mark.parametrize('schema_key', ['schema-name', 'database-name'])
    @pytest.mark.parametrize('method', ['*', 'full_table'])
    def test_implicit_fast_sync_uses_only_enabled_catalog_tables(self, tmp_path, schema_key, method):
        boundary = {'column': 'id', 'value': '5'}
        selection = {'selection': [
            {'tap_stream_id': 'db-One-Table', 'replication_method': 'FULL_TABLE'},
            {'tap_stream_id': 'db-Two', 'replication_method': 'LOG_BASED', 'sync_start_from': boundary},
            {'tap_stream_id': 'db-disabled', 'replication_method': 'FULL_TABLE'},
            {'tap_stream_id': 'db-missing', 'replication_method': 'LOG_BASED', 'sync_start_from': boundary},
        ]}
        properties = {'streams': [
            {'stream': name, 'metadata': [
                {'breadcrumb': [], 'metadata': {schema_key: 'db', 'selected': selected}},
                {'breadcrumb': ['properties', 'id'], 'metadata': {'selected': True}},
            ]}
            for name, selected in [('One-Table', True), ('Two', True), ('disabled', False)]
        ]}
        self.pipelinewise.tap = {'files': {}}
        for name, content in [('selection', selection), ('properties', properties)]:
            path = tmp_path / f'{name}.json'
            path.write_text(json.dumps(content), encoding='utf-8')
            self.pipelinewise.tap['files'][name] = str(path)

        assert self.pipelinewise._get_sync_tables_setting_from_selection_file(None, method) == {
            'full_sync': ['db.One-Table'],
            'partial_sync': {'db.Two': boundary} if method == '*' else {},
        }
        assert self.pipelinewise._get_sync_tables_setting_from_selection_file('db.disabled') == {
            'full_sync': ['db.disabled'], 'partial_sync': {},
        }

    def test_get_sync_tables_if_using_replication_method_only(self):
        """Test if the method for getting list of tables for syncing returns only tables with selected
        replication method"""
        tables = 'foo,foo_bar,foo_bar_baz,bar_baz,bar,par,par_foo'
        with patch('pipelinewise.cli.pipelinewise.utils.load_json') as mocked_load_json:
            self.pipelinewise.tap = {
                'files': {
                    'selection': 'foo.json'
                }
            }
            mocked_load_json.return_value = {
                'selection': [
                    {'tap_stream_id': 'foo', 'replication_method': 'FULL_TABLE'},
                    {'tap_stream_id': 'foo_bar', 'replication_method': 'LOG_BASED'},
                    {'tap_stream_id': 'foo_bar_baz', 'replication_method': 'INCREMENTAL'},
                    {'tap_stream_id': 'bar_baz', 'replication_method': 'FULL_TABLE'},
                    {'tap_stream_id': 'bar', 'replication_method': 'LOG_BASED'},
                    {'tap_stream_id': 'par', 'sync_start_from': 'PARTIAL_par', 'replication_method': 'INCREMENTAL'},
                    {'tap_stream_id': 'par_foo', 'sync_start_from': 'PARTIAL_par_foo',
                     'replication_method': 'LOG_BASED'}
                ]
            }
            actual_selected_tables = self.pipelinewise._get_sync_tables_setting_from_selection_file(
                tables, replication_method_only='log_based')
            expected_selected_tables = {
                'full_sync': ['foo_bar', 'bar'],
                'partial_sync': {'par_foo': 'PARTIAL_par_foo'}
            }
            assert actual_selected_tables == expected_selected_tables

    @staticmethod
    def _colliding_catalog(selected_first=False, selected_second=False):
        def make_stream(schema_name, table_name, col_name, selected):
            return {
                'tap_stream_id': f'{schema_name}-{table_name}',
                'stream': table_name,
                'table_name': table_name,
                'metadata': [
                    {
                        'breadcrumb': [],
                        'metadata': {
                            'database-name': schema_name,
                            'selected': selected,
                            'replication-method': 'LOG_BASED',
                            'table-key-properties': ['id'],
                        },
                    },
                    {
                        'breadcrumb': ['properties', 'id'],
                        'metadata': {'selected': True, 'inclusion': 'automatic'},
                    },
                    {
                        'breadcrumb': ['properties', col_name],
                        'metadata': {'selected': True, 'inclusion': 'available'},
                    },
                ],
                'schema': {
                    'type': 'object',
                    'properties': {
                        'id': {'type': ['null', 'integer']},
                        col_name: {'type': ['null', 'string']},
                    },
                },
            }

        return {
            'streams': [
                make_stream('sales', 'prod-orders', 'sku', selected_first),
                make_stream('sales-prod', 'orders', 'order_total', selected_second),
            ]
        }

    @pytest.mark.parametrize(('sel_schema', 'sel_table'), [
        ('sales-prod', 'orders'),
        ('SALES-PROD', 'ORDERS'),
    ])
    def test_make_default_selection_disambiguates_colliding_stream_ids_by_physical_table(
        self, tmp_path, sel_schema, sel_table
    ):
        selection_path = tmp_path / 'selection.json'
        selection_path.write_text(json.dumps({
            'selection': [{
                'tap_stream_id': f'{sel_schema}-{sel_table}',
                'source_schema': sel_schema,
                'table_name': sel_table,
                'replication_method': 'LOG_BASED',
            }]
        }), encoding='utf-8')

        catalog = self.pipelinewise.make_default_selection(self._colliding_catalog(), str(selection_path))

        assert catalog['streams'][0]['metadata'][0]['metadata']['selected'] is False
        assert catalog['streams'][1]['metadata'][0]['metadata']['selected'] is True

    def test_make_default_selection_prefers_exact_case_physical_match(self, tmp_path):
        catalog = {
            'streams': [
                {
                    'tap_stream_id': 'Sales-orders',
                    'stream': 'orders',
                    'table_name': 'orders',
                    'metadata': [{'breadcrumb': [], 'metadata': {'database-name': 'Sales', 'selected': False}}],
                    'schema': {'type': 'object', 'properties': {}},
                },
                {
                    'tap_stream_id': 'sales-orders',
                    'stream': 'orders',
                    'table_name': 'orders',
                    'metadata': [{'breadcrumb': [], 'metadata': {'database-name': 'sales', 'selected': False}}],
                    'schema': {'type': 'object', 'properties': {}},
                },
            ]
        }
        selection_path = tmp_path / 'selection.json'
        selection_path.write_text(json.dumps({
            'selection': [{
                'tap_stream_id': 'sales-orders',
                'source_schema': 'sales',
                'table_name': 'orders',
                'replication_method': 'LOG_BASED',
            }]
        }), encoding='utf-8')

        result = self.pipelinewise.make_default_selection(catalog, str(selection_path))

        assert result['streams'][0]['metadata'][0]['metadata']['selected'] is False
        assert result['streams'][1]['metadata'][0]['metadata']['selected'] is True

    def test_merge_schemas_keeps_colliding_physical_tables_independent(self):
        old_catalog = self._colliding_catalog(selected_first=False, selected_second=True)
        old_catalog['streams'][0]['metadata'][2]['metadata']['selected'] = False
        new_catalog = self._colliding_catalog(selected_first=False, selected_second=False)

        merged = self.pipelinewise.merge_schemas(old_catalog, new_catalog)

        assert merged['streams'][0]['metadata'][0]['metadata']['selected'] is False
        assert merged['streams'][0]['metadata'][2]['metadata']['selected'] is False
        assert merged['streams'][1]['metadata'][0]['metadata']['selected'] is True
        assert merged['streams'][1]['metadata'][2]['metadata']['selected'] is True

    def test_post_import_checks_reject_remaining_selected_stream_id_collisions(self, tmp_path):
        tap = {'id': 'mysql_tap', 'primary_key_required': True, 'files': {}}

        # Selecting only one of the colliding physical tables passes post-import checks.
        single_selected = self._colliding_catalog(selected_first=False, selected_second=True)
        assert self.pipelinewise._run_post_import_tap_checks(tap, single_selected, 'snowflake') == []

        # Legacy selection.json (without source_schema/table_name) selects both colliding tables;
        # post-import checks must catch the collision before a scheduled sync fails.
        legacy_selection = tmp_path / 'selection.json'
        legacy_selection.write_text(json.dumps({
            'selection': [{'tap_stream_id': 'sales-prod-orders', 'replication_method': 'LOG_BASED'}]
        }), encoding='utf-8')
        colliding_selected = self.pipelinewise.make_default_selection(
            self._colliding_catalog(), str(legacy_selection),
        )
        errors = self.pipelinewise._run_post_import_tap_checks(tap, colliding_selected, 'snowflake')
        assert len(errors) == 1
        assert 'Ambiguous tap_stream_id "sales-prod-orders"' in errors[0]
        assert 'sales.prod-orders' in errors[0]
        assert 'sales-prod.orders' in errors[0]

    def test_get_sync_tables_preserves_hyphenated_source_schema_from_selection(self, tmp_path):
        selection_path = tmp_path / 'selection.json'
        properties_path = tmp_path / 'properties.json'
        selection_path.write_text(json.dumps({
            'selection': [{
                'tap_stream_id': 'sales-prod-orders',
                'source_schema': 'sales-prod',
                'table_name': 'orders',
                'replication_method': 'LOG_BASED',
            }]
        }), encoding='utf-8')
        properties_path.write_text(
            json.dumps(self._colliding_catalog(selected_first=False, selected_second=True)),
            encoding='utf-8',
        )
        self.pipelinewise.tap = {'files': {
            'selection': str(selection_path),
            'properties': str(properties_path),
        }}

        assert self.pipelinewise._get_sync_tables_setting_from_selection_file(None) == {
            'full_sync': ['sales-prod.orders'],
            'partial_sync': {},
        }
        # Automatic FastSync dispatch from run_tap() passes tap_stream_id list ['sales-prod-orders'];
        # _resolve_fastsync_stream_ids_to_tables must preserve 'sales-prod.orders' (including case-variant selection).
        resolved_tables = self.pipelinewise._resolve_fastsync_stream_ids_to_tables(['sales-prod-orders'])
        assert resolved_tables == 'sales-prod.orders'
        assert self.pipelinewise._resolve_fastsync_stream_ids_to_tables(['SALES-PROD-ORDERS']) == 'sales-prod.orders'
        assert self.pipelinewise._get_sync_tables_setting_from_selection_file(resolved_tables) == {
            'full_sync': ['sales-prod.orders'],
            'partial_sync': {},
        }

    def test_make_default_selection_rejects_ambiguous_case_insensitive_physical_match(self, tmp_path):
        catalog = {'streams': [
            {
                'tap_stream_id': 'db-orders',
                'table_name': 'orders',
                'metadata': [{'breadcrumb': [], 'metadata': {'database-name': 'db', 'selected': False}}],
            },
            {
                'tap_stream_id': 'db-Orders',
                'table_name': 'Orders',
                'metadata': [{'breadcrumb': [], 'metadata': {'database-name': 'db', 'selected': False}}],
            },
        ]}
        selection_path = tmp_path / 'selection.json'
        selection_path.write_text(json.dumps({
            'selection': [{
                'tap_stream_id': 'DB-ORDERS',
                'source_schema': 'DB',
                'table_name': 'ORDERS',
                'replication_method': 'LOG_BASED',
            }]
        }), encoding='utf-8')

        with pytest.raises(ValueError, match='Ambiguous selection "DB.ORDERS"'):
            self.pipelinewise.make_default_selection(catalog, str(selection_path))
