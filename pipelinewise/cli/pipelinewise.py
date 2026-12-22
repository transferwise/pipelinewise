"""
PipelineWise CLI - Pipelinewise class
"""
import atexit
import logging
import os
import shutil
import signal
import sys
import json
import copy
from contextlib import ExitStack, contextmanager

import psutil
import pidfile

from datetime import UTC, datetime
from time import sleep, time
from uuid import uuid4
from typing import Dict, Optional, List, Any, NoReturn, Tuple
from joblib import Parallel, delayed, parallel_backend
from tabulate import tabulate
from singer.logger import configure_log_redaction

from . import utils
from . import fastsync_capabilities as fastsync_capability_policy
from . import mysql_float_conditions
from .constants import ConnectorType
from . import commands
from .commands import TapParams, TargetParams, TransformParams
from .config import Config
from pipelinewise.cli.source_table_metadata import get_source_table_details
from .fastsync_capabilities import (
    FastSyncOperation,
    resolve_fastsync_capabilities,
)
from .alert_sender import AlertSender
from .alert_handlers.base_alert_handler import BaseAlertHandler
from .errors import (
    InvalidTransformationException, DuplicateConfigException,
    InvalidConfigException, NativeToIcebergConversionException,
    PartialSyncNotSupportedTypeException, PreRunChecksException
)

from pipelinewise.fastsync.commons.tap_postgres import FastSyncTapPostgres
from pipelinewise.fastsync.commons.tap_yugabyte import FastSyncTapYugabyte
from pipelinewise.fastsync.commons import utils as fastsync_utils
from pipelinewise.cli.multiprocess import Process
from pipelinewise.data_diff.coverage import FAILED_STATUSES
from pipelinewise.data_diff.alerts import format_data_diff_alert, format_data_diff_index_warning
from pipelinewise.data_diff.repository import DataDiffRepository, index_warning_id
from pipelinewise.data_diff.runner import rerun_failed_check, run_due_checks
from pipelinewise.data_diff.runtime import RuntimeConnectorConfigLoader


# Deprecated Python API compatibility views; policy remains in the resolver.
FASTSYNC_PAIRS = fastsync_capability_policy.FASTSYNC_PAIRS
ICEBERG_FASTSYNC_PAIRS = fastsync_capability_policy.ICEBERG_FASTSYNC_PAIRS
PARTIAL_SYNC_PAIRS = fastsync_capability_policy.PARTIAL_SYNC_PAIRS

_SLOT_RESET_SOURCES = {
    ConnectorType.TAP_POSTGRES.value: FastSyncTapPostgres,
    ConnectorType.TAP_YUGABYTE.value: FastSyncTapYugabyte,
}
_SLOT_RESET_SOURCE_NAMES = {
    ConnectorType.TAP_POSTGRES.value: 'PostgreSQL',
    ConnectorType.TAP_YUGABYTE.value: 'YugabyteDB',
}

MYSQL_BINLOG_DISCONNECT_MARKER = {
    'type': 'PIPELINEWISE_CONTROL',
    'component': 'tap-mysql',
    'event': 'binlog_stream_disconnected',
    'version': 1,
}
MYSQL_BINLOG_DISCONNECT_CONTROL_PREFIX = 'PIPELINEWISE_CONTROL:'
MYSQL_BINLOG_DISCONNECT_RETRY_DELAYS_SECONDS = (30, 60)
MYSQL_BINLOG_DISCONNECT_MAX_ATTEMPTS = len(MYSQL_BINLOG_DISCONNECT_RETRY_DELAYS_SECONDS) + 1
MYSQL_BINLOG_RETRY_PENDING_ENV = 'PIPELINEWISE_MYSQL_BINLOG_RETRY_PENDING'
# Forked sync processes stop their own children first, then drain the children's output into the run log.
STOP_TAP_CHILD_TIMEOUT_SECONDS = 10
STOP_TAP_TIMEOUT_SECONDS = STOP_TAP_CHILD_TIMEOUT_SECONDS + commands.SHUTDOWN_OUTPUT_DRAIN_SECONDS + 5
STOP_TAP_COMMAND_TIMEOUT_SECONDS = STOP_TAP_TIMEOUT_SECONDS + 5


def _persist_singer_state(path: str, state: str) -> None:
    fastsync_utils.save_dict_to_json(path, json.loads(state), log_level=logging.DEBUG)


def _iso(value) -> str:
    """Render an optional timestamp for a table cell; unset shows as blank."""
    return value.isoformat() if value is not None else ''


def _is_retryable_mysql_disconnect(
        tap_type: str,
        line: str) -> bool:
    if (
        tap_type != ConnectorType.TAP_MYSQL.value
        or MYSQL_BINLOG_DISCONNECT_CONTROL_PREFIX not in line
    ):
        return False
    marker_text = line.rpartition(MYSQL_BINLOG_DISCONNECT_CONTROL_PREFIX)[2]
    try:
        marker = json.loads(marker_text)
        return marker == MYSQL_BINLOG_DISCONNECT_MARKER and type(marker['version']) is int
    except (ValueError, TypeError):
        return False


def _stream_table_metadata(stream: dict) -> dict:
    for meta in stream.get('metadata', []):
        if isinstance(meta, dict) and meta.get('breadcrumb') == []:
            return meta.get('metadata') or {}
    return {}


def _stream_physical_pair(stream: dict) -> tuple[str, str] | None:
    table_meta = _stream_table_metadata(stream)
    schema_name = table_meta.get('schema-name') or table_meta.get('database-name')
    table_name = stream.get('table_name')
    if isinstance(schema_name, str) and schema_name and isinstance(table_name, str) and table_name:
        return (schema_name, table_name)
    return None


def _selection_physical_pair(sel: dict) -> tuple[str, str] | None:
    schema_name = sel.get('source_schema')
    table_name = sel.get('table_name')
    if isinstance(schema_name, str) and schema_name and isinstance(table_name, str) and table_name:
        return (schema_name, table_name)
    return None


def _check_ambiguous_case_insensitive_selection(
    selection: list[dict],
    discovered_exact_pairs: set[tuple[str, str]],
) -> None:
    """Reject a physical selection entry that matches multiple case-variant discovered tables."""
    folded_to_exact: dict[tuple[str, str], set[tuple[str, str]]] = {}
    for pair in discovered_exact_pairs:
        folded_to_exact.setdefault((pair[0].casefold(), pair[1].casefold()), set()).add(pair)
    for sel in selection:
        sel_pair = _selection_physical_pair(sel)
        if sel_pair is None or sel_pair in discovered_exact_pairs:
            continue
        matches = folded_to_exact.get((sel_pair[0].casefold(), sel_pair[1].casefold()), set())
        if len(matches) > 1:
            labels = ', '.join(f'{schema}.{table}' for schema, table in sorted(matches))
            raise ValueError(
                f'Ambiguous selection "{sel_pair[0]}.{sel_pair[1]}" matches multiple discovered '
                f'tables: {labels}. Specify the exact schema and table casing in YAML.'
            )


def _selection_matches_stream(
    sel: dict,
    stream: dict,
    discovered_exact_pairs: set[tuple[str, str]] | None = None,
) -> bool:
    tap_stream_id = stream.get('tap_stream_id')
    sel_stream_id = sel.get('tap_stream_id')
    if not isinstance(tap_stream_id, str) or not isinstance(sel_stream_id, str):
        return False
    if tap_stream_id.casefold() != sel_stream_id.casefold():
        return False
    sel_pair = _selection_physical_pair(sel)
    stream_pair = _stream_physical_pair(stream)
    if sel_pair is not None and stream_pair is not None:
        if discovered_exact_pairs is not None and sel_pair in discovered_exact_pairs:
            return stream_pair == sel_pair
        return (
            stream_pair[0].casefold() == sel_pair[0].casefold()
            and stream_pair[1].casefold() == sel_pair[1].casefold()
        )
    return True


def _find_selected_stream_id_collisions(streams: list[dict]) -> list[str]:
    """Return error messages when multiple selected streams share a colliding tap_stream_id."""
    errors: list[str] = []
    seen_exact: dict[str, tuple[str, str] | None] = {}
    seen_folded: dict[str, tuple[str, tuple[str, str] | None]] = {}

    for stream in streams:
        if not isinstance(stream, dict):
            continue
        if not _stream_table_metadata(stream).get('selected', False):
            continue
        tap_stream_id = stream.get('tap_stream_id')
        if not isinstance(tap_stream_id, str):
            continue
        physical_pair = _stream_physical_pair(stream)
        label = f'{physical_pair[0]}.{physical_pair[1]}' if physical_pair else tap_stream_id

        if tap_stream_id in seen_exact:
            prev_pair = seen_exact[tap_stream_id]
            prev_label = f'{prev_pair[0]}.{prev_pair[1]}' if prev_pair else tap_stream_id
            errors.append(
                f'Ambiguous tap_stream_id "{tap_stream_id}" selected by multiple tables: '
                f'{prev_label} and {label}. Re-run import_config to refresh selection metadata, '
                'remove or rename one of the colliding tables, or split them into separate taps.'
            )
            continue
        seen_exact[tap_stream_id] = physical_pair

        folded_id = tap_stream_id.casefold()
        prev_entry = seen_folded.get(folded_id)
        if prev_entry is not None and physical_pair is not None and prev_entry[1] is not None:
            prev_id, prev_pair = prev_entry
            if (prev_pair[0].casefold(), prev_pair[1].casefold()) != (
                physical_pair[0].casefold(), physical_pair[1].casefold()
            ):
                errors.append(
                    f'Ambiguous tap_stream_id "{prev_id}" / "{tap_stream_id}" selected by multiple tables: '
                    f'{prev_pair[0]}.{prev_pair[1]} and {label}. Re-run import_config to refresh selection metadata, '
                    'remove or rename one of the colliding tables, or split them into separate taps.'
                )
                continue
        seen_folded[folded_id] = (tap_stream_id, physical_pair)

    return errors


class PipelineWise:
    """PipelineWise main Class"""

    INCREMENTAL = 'INCREMENTAL'
    LOG_BASED = 'LOG_BASED'
    FULL_TABLE = 'FULL_TABLE'
    STATUS_SUCCESS = 'SUCCESS'
    STATUS_FAILED = 'FAILED'
    TRANSFORM_FIELD_CONNECTOR_NAME = 'transform-field'

    def __init__(self, args, config_dir, venv_dir, profiling_dir=None):

        self.profiling_mode = args.profiler
        self.profiling_dir = profiling_dir
        self.args = args
        self.logger = logging.getLogger(__name__)
        self.config_dir = config_dir
        self.venv_dir = venv_dir
        self.extra_log = args.extra_log
        self.pipelinewise_bin = os.path.join(
            self.venv_dir, 'cli', 'bin', 'pipelinewise'
        )
        self.config_path = os.path.join(self.config_dir, 'config.json')
        self.config = {}
        self._rendered_connector_configs = {}
        atexit.register(self._remove_rendered_connector_configs)
        self.load_config()
        self.alert_sender = AlertSender(self.config.get('alert_handlers'))

        data_diff_commands = {
            'list_data_diff_checks',
            'run_data_diff_checks',
            'rerun_data_diff_check',
        }
        is_data_diff_command = getattr(args, 'command', None) in data_diff_commands

        if args.tap != '*' and not is_data_diff_command and args.command != 'tap_info':
            self.tap = self.get_tap(args.target, args.tap)
            self.tap_bin = self.get_connector_bin(self.tap['type'])
            self.tap_python_bin = self.get_connector_python_bin(self.tap['type'])

        if args.target != '*' and not is_data_diff_command and args.command != 'tap_info':
            self.target = self.get_target(args.target)
            self.target_bin = self.get_connector_bin(self.target['type'])
            self.target_python_bin = self.get_connector_python_bin(self.target['type'])

        self.transform_field_bin = self.get_connector_bin(
            self.TRANSFORM_FIELD_CONNECTOR_NAME
        )
        self.transform_field_python_bin = self.get_connector_python_bin(
            self.TRANSFORM_FIELD_CONNECTOR_NAME
        )
        self.tap_run_log_file = None
        self.force_fast_sync = True
        self._owner_pid = os.getpid()

        # Catch SIGINT and SIGTERM to exit gracefully
        if not is_data_diff_command:
            # A feasibility report can run beside the tap and is not a tap run, so a signal only ends it.
            signal_handler = (
                self.stop_tap
                if hasattr(self, 'tap') and args.command != 'copy_native_to_iceberg'
                else self._stop_command_on_signal
            )
            for sig in [signal.SIGINT, signal.SIGTERM]:
                signal.signal(sig, signal_handler)

    def send_alert(
        self, message: str, level: str = BaseAlertHandler.ERROR, exc: Exception = None
    ) -> dict:
        """
        Send alert messages to every alert handler if sender is not disabled for the tap

        Args:
            message: the alert message
            level: alert level
            exc: optional exception that triggered the alert

        Returns:
            Dictionary with number of successfully sent alerts
        """
        stats = {'sent': 0}

        send_alert = self.tap.get('send_alert', True)
        if send_alert:
            tap_slack_channel = self.tap.get('slack_alert_channel')
            stats = self.alert_sender.send_to_all_handlers(
                message=message, level=level, exc=exc, tap_slack_channel=tap_slack_channel
            )

        return stats

    @staticmethod
    def _validate_tap_catalog(properties: Any, tap_properties: str) -> None:
        """Reject a missing or malformed Singer catalog before filtering."""
        if not isinstance(properties, dict) or not isinstance(
            properties.get('streams'), list
        ):
            raise ValueError(
                f'Tap catalog is missing or invalid: {tap_properties}. '
                'Run discover_tap before run_tap.'
            )

    def create_consumable_target_config(self, target_config, tap_inheritable_config):
        """
        Create consumable target config by appending "inheritable" config to the common target config
        """
        dict_a, dict_b = {}, {}
        try:
            dict_a = utils.load_json(target_config)
            dict_b = utils.load_json(tap_inheritable_config)

            # Copy everything from dictB into dictA - Not a real merge
            dict_a.update(dict_b)

            # Save the new dict as JSON into a temp file
            tempfile_path = utils.create_temp_file(
                dir=self.get_temp_dir(), prefix='target_config_', suffix='.json'
            )[1]
            utils.save_json(dict_a, tempfile_path)

            return tempfile_path
        except Exception as exc:
            raise Exception(
                f'Cannot merge JSON files {dict_a} {dict_b} - {exc}'
            ) from exc

    def create_filtered_tap_properties(
        self,
        target_type: ConnectorType,
        tap_type: ConnectorType,
        tap_properties: str,
        tap_state: str,
        filters: Dict[str, Any],
        create_fallback=False,
    ):
        """
        Create a filtered version of tap properties file based on specific filter conditions.

        Return values:
            1) A temporary JSON file where only those tables are selected to
                sync which meet the filter criteria
            2) List of tap_stream_ids where filter criteria matched
            3) OPTIONAL when create_fallback is True:
                Temporary JSON file with table that don't meet the
                filter criteria
            4) OPTIONAL when create_fallback is True:
                List of tap_stream_ids where filter criteria don't match
        """
        # Get filter conditions with default values from input dictionary
        # Nothing selected by default
        f_selected: bool = filters.get('selected', False)
        f_fastsync_supported = self._fastsync_filter_is_supported(
            target_type, tap_type, filters
        )
        f_replication_method = filters.get('replication_method', None)
        f_initial_sync_required: bool = filters.get('initial_sync_required', False)

        # Lists of tables that meet and don't meet the filter criteria
        filtered_tap_stream_ids = []
        fallback_filtered_stream_ids = []

        self.logger.debug('Filtering properties JSON by conditions: %s', filters)
        try:
            # Load JSON files
            properties = utils.load_json(tap_properties)
            state = utils.load_json(tap_state)

            self._validate_tap_catalog(properties, tap_properties)

            # Create a dictionary for tables that don't meet filter criteria
            fallback_properties = copy.deepcopy(properties) if create_fallback else {}

            # Foreach stream (table) in the original properties
            for stream_idx, stream in enumerate(properties['streams']):
                initial_sync_required = False

                # Collect required properties from the properties file
                tap_stream_id = stream.get('tap_stream_id')
                table_name = stream.get('table_name')
                metadata = stream.get('metadata', [])

                # Collect further properties from the properties file under the metadata key
                table_meta = {}
                meta_idx = 0
                for meta_idx, meta in enumerate(metadata):
                    if isinstance(meta, dict) and len(meta.get('breadcrumb', [])) == 0:
                        table_meta = meta.get('metadata')
                        break

                # Can we make sure that the stream has the right metadata?
                # To be safe, check if no right metadata has been found, then throw an exception.
                if not table_meta:
                    self.logger.error(
                        'Stream %s has no metadata with no breadcrumbs: %s.',
                        tap_stream_id,
                        metadata,
                    )
                    raise Exception(f'Missing metadata in stream {tap_stream_id}')

                selected = table_meta.get('selected', False)
                replication_method = table_meta.get('replication-method', None)

                # Detect if initial sync is required. Look into the state file, get the bookmark
                # for the current stream (table) and if valid bookmark doesn't exist then
                # initial sync is required
                bookmarks = (
                    state.get('bookmarks', {}) if isinstance(state, dict) else {}
                )

                new_stream = False

                # if stream not in bookmarks, then it's a new table
                if tap_stream_id not in bookmarks:
                    new_stream = True
                    initial_sync_required = True
                else:
                    stream_bookmark = bookmarks[tap_stream_id]

                    if self._is_initial_sync_required(
                        replication_method, stream_bookmark
                    ):
                        initial_sync_required = True

                # Compare actual values to the filter conditions.
                # Set the "selected" key to True if actual values meet the filter criteria
                # Set the "selected" key to False if the actual values don't meet the filter criteria

                if (
                    (f_selected is None or selected == f_selected)
                    and f_fastsync_supported
                    and (
                        f_replication_method is None
                        or replication_method in f_replication_method
                    )
                    and (
                        f_initial_sync_required is None
                        or initial_sync_required == f_initial_sync_required
                    )
                ):
                    self.logger.debug(
                        """Filter condition(s) matched:
                        Table              : %s
                        Tap Stream ID      : %s
                        Selected           : %s
                        Replication Method : %s
                        Init Sync Required : %s
                    """,
                        table_name,
                        tap_stream_id,
                        selected,
                        replication_method,
                        initial_sync_required,
                    )

                    # Filter condition matched: mark table as selected to sync
                    properties['streams'][stream_idx]['metadata'][meta_idx]['metadata'][
                        'selected'
                    ] = True
                    filtered_tap_stream_ids.append(tap_stream_id)

                    # Filter condition matched:
                    # if the stream is a new table and is a singer stream, then mark it as selected to sync in the
                    # the fallback properties as well if the table is selected in the original properties.
                    # Otherwise, mark it as not selected
                    if create_fallback:
                        if new_stream and replication_method in [
                            self.INCREMENTAL,
                            self.LOG_BASED,
                        ]:
                            fallback_properties['streams'][stream_idx]['metadata'][
                                meta_idx
                            ]['metadata']['selected'] = True
                            if selected:
                                fallback_filtered_stream_ids.append(tap_stream_id)
                        else:
                            fallback_properties['streams'][stream_idx]['metadata'][
                                meta_idx
                            ]['metadata']['selected'] = False
                else:
                    # Filter condition didn't match: mark table as not selected to sync
                    properties['streams'][stream_idx]['metadata'][meta_idx]['metadata'][
                        'selected'
                    ] = False

                    # Filter condition didn't match: mark table as selected to sync in the fallback properties
                    # Fallback only if the table is selected in the original properties
                    if create_fallback and selected is True:
                        fallback_properties['streams'][stream_idx]['metadata'][
                            meta_idx
                        ]['metadata']['selected'] = True
                        fallback_filtered_stream_ids.append(tap_stream_id)

            # Save the generated properties file(s) and return
            # Fallback required: Save filtered and fallback properties JSON
            if create_fallback:
                # Save to files: filtered and fallback properties
                temp_properties_path = utils.create_temp_file(
                    dir=self.get_temp_dir(), prefix='properties_', suffix='.json'
                )[1]
                utils.save_json(properties, temp_properties_path)

                temp_fallback_properties_path = utils.create_temp_file(
                    dir=self.get_temp_dir(), prefix='properties_', suffix='.json'
                )[1]
                utils.save_json(fallback_properties, temp_fallback_properties_path)

                return (
                    temp_properties_path,
                    filtered_tap_stream_ids,
                    temp_fallback_properties_path,
                    fallback_filtered_stream_ids,
                )

            # Fallback not required: Save only the filtered properties JSON
            temp_properties_path = utils.create_temp_file(
                dir=self.get_temp_dir(), prefix='properties_', suffix='.json'
            )[1]
            utils.save_json(properties, temp_properties_path)
            return temp_properties_path, filtered_tap_stream_ids

        except Exception as exc:
            raise Exception(f'Cannot create JSON file - {exc}') from exc

    @staticmethod
    def _fastsync_filter_is_supported(
        target_type: ConnectorType,
        tap_type: ConnectorType,
        filters: Dict[str, Any],
    ) -> bool:
        configured_support = filters.get('fastsync_supported')
        if configured_support is not None:
            return bool(configured_support)
        tap_target_pairs = filters.get('tap_target_pairs', {})
        return tap_target_pairs is None or target_type in tap_target_pairs.get(
            tap_type, frozenset()
        )

    def load_config(self):
        """
        Load ppw main configuration at ~/.pipelinewise/config.json
        """
        self.logger.debug('Loading main config at %s', self.config_path)
        config = utils.load_json_with_env_vars(self.config_path)

        if config:
            self.config = config

    def get_temp_dir(self):
        """
        Returns the tap specific temp directory
        """
        return os.path.join(self.config_dir, 'tmp')

    def get_tap_dir(self, target_id, tap_id):
        """
        Get absolute path of a tap directory
        """
        return os.path.join(self.config_dir, target_id, tap_id)

    def get_tap_log_dir(self, target_id, tap_id):
        """
        Get absolute path of a tap log directory
        """
        return os.path.join(self.get_tap_dir(target_id, tap_id), 'log')

    def get_target_dir(self, target_id):
        """
        Get absolute path of a target directory
        """
        return os.path.join(self.config_dir, target_id)

    def get_connector_bin(self, connector_type):
        """
        Get absolute path of a connector executable
        """
        return os.path.join(self.venv_dir, connector_type, 'bin', connector_type)

    def get_connector_python_bin(self, connector_type):
        """
        Get absolute path of a connector python command
        """
        return os.path.join(self.venv_dir, connector_type, 'bin', 'python')

    def get_targets(self):
        """
        Get every target
        """
        self.logger.debug('Getting targets from %s', self.config_path)
        self.load_config()
        try:
            targets = self.config.get('targets', [])
        except Exception as exc:
            raise Exception('Targets not defined') from exc

        return targets

    def get_target(self, target_id: str) -> Dict:
        """
        Get target by id
        """
        self.logger.debug('Getting %s target', target_id)
        targets = self.get_targets()

        target = next((item for item in targets if item['id'] == target_id), None)

        if not target:
            raise Exception(f'Cannot find {target_id} target')

        target_dir = self.get_target_dir(target_id)
        if os.path.isdir(target_dir):
            target['files'] = self._with_rendered_config(Config.get_connector_files(target_dir))
        else:
            raise Exception(f'Cannot find target at {target_dir}')

        return target

    def get_taps(self, target_id):
        """
        Get every tap from a specific target
        """
        self.logger.debug('Getting taps from %s target', target_id)
        target = self.get_target(target_id)

        try:
            taps = target['taps']

            # Add tap status
            for tap_idx, tap in enumerate(taps):
                taps[tap_idx]['status'] = self.detect_tap_status(target_id, tap['id'])

        except Exception as exc:
            raise Exception(f'No taps defined for {target_id} target') from exc

        return taps

    def get_tap(self, target_id: str, tap_id: str) -> Dict:
        """
        Get tap by id from a specific target
        """
        self.logger.debug('Getting %s tap from target %s', tap_id, target_id)
        taps = self.get_taps(target_id)

        tap = next((item for item in taps if item['id'] == tap_id), None)

        if not tap:
            raise Exception(f'Cannot find {tap_id} tap in {target_id} target')

        tap_dir = self.get_tap_dir(target_id, tap_id)
        if os.path.isdir(tap_dir):
            tap['files'] = self._with_rendered_config(Config.get_connector_files(tap_dir))
        else:
            raise Exception(f'Cannot find tap at {tap_dir}')

        # Add target and status details
        tap['target'] = self.get_target(target_id)
        tap['status'] = self.detect_tap_status(target_id, tap_id)

        return tap

    def _with_rendered_config(self, files: Dict) -> Dict:
        """
        Point files['config'] at a rendered copy when the connector config holds env_var lookups.

        Connectors read the config file themselves, so they need the values written out. The copy
        holds secrets: mkstemp makes it readable by its owner only, and it is removed on exit.
        """
        source = files['config']
        if source not in self._rendered_connector_configs:
            self._rendered_connector_configs[source] = self._render_connector_config(source)
        return {**files, 'config': self._rendered_connector_configs[source]}

    def _render_connector_config(self, source: str) -> str:
        """
        Path of the rendered copy of a connector config, or the config itself if it has no lookups
        """
        if not os.path.isfile(source):
            return source
        with open(source, encoding='utf-8') as config_file:
            text = config_file.read()
        if not utils.ENV_VAR_LOOKUP.search(text):
            return source
        try:
            rendered = utils.render_env_var_lookups(text)
            json.loads(rendered)
        except Exception as exc:
            raise Exception(f'Cannot render env_var lookups in {source}: {exc}') from exc
        file_descriptor, path = utils.create_temp_file(
            dir=self.get_temp_dir(), prefix='connector_config_', suffix='.json'
        )
        with os.fdopen(file_descriptor, 'w', encoding='utf-8') as rendered_file:
            rendered_file.write(rendered)
        return path

    def _remove_rendered_connector_configs(self):
        """
        Delete the rendered connector config copies
        """
        for source, rendered in self._rendered_connector_configs.items():
            if rendered != source:
                utils.silentremove(rendered)

    # TODO: This method is too complex! make its complexity less than 15!

    def merge_schemas(self, old_schema, new_schema):  # noqa: C901
        """
        Merge two schemas
        """
        schema_with_diff = new_schema

        if not old_schema:
            schema_with_diff = new_schema
        else:
            new_streams = new_schema['streams']
            old_streams = old_schema['streams']
            for new_stream_idx, new_stream in enumerate(new_streams):
                new_tap_stream_id = new_stream['tap_stream_id']
                new_pair = _stream_physical_pair(new_stream)

                old_stream = next(
                    (
                        item
                        for item in old_streams
                        if item['tap_stream_id'] == new_tap_stream_id
                        and (
                            new_pair is None
                            or _stream_physical_pair(item) is None
                            or _stream_physical_pair(item) == new_pair
                        )
                    ),
                    None,
                )

                # Is this a new stream?
                if not old_stream:
                    new_schema['streams'][new_stream_idx]['is-new'] = True

                # Copy stream selection from the old properties
                else:
                    # Find table specific metadata entries in the old and new streams
                    new_stream_table_mdata_idx = 0
                    old_stream_table_mdata_idx = 0
                    try:
                        new_stream_table_mdata_idx = [
                            i
                            for i, md in enumerate(new_stream['metadata'])
                            if md['breadcrumb'] == []
                        ][0]
                        old_stream_table_mdata_idx = [
                            i
                            for i, md in enumerate(old_stream['metadata'])
                            if md['breadcrumb'] == []
                        ][0]
                    except Exception:
                        pass

                    # Copy is-new flag from the old stream
                    try:
                        new_schema['streams'][new_stream_idx]['is-new'] = old_stream[
                            'is-new'
                        ]
                    except Exception:
                        pass

                    # Copy selected from the old stream
                    try:
                        new_schema['streams'][new_stream_idx]['metadata'][
                            new_stream_table_mdata_idx
                        ]['metadata']['selected'] = old_stream['metadata'][
                            old_stream_table_mdata_idx
                        ][
                            'metadata'
                        ][
                            'selected'
                        ]
                    except Exception:
                        pass

                    # Copy replication method from the old stream
                    try:
                        new_schema['streams'][new_stream_idx]['metadata'][
                            new_stream_table_mdata_idx
                        ]['metadata']['replication-method'] = old_stream['metadata'][
                            old_stream_table_mdata_idx
                        ][
                            'metadata'
                        ][
                            'replication-method'
                        ]
                    except Exception:
                        pass

                    # Copy replication key from the old stream
                    try:
                        new_schema['streams'][new_stream_idx]['metadata'][
                            new_stream_table_mdata_idx
                        ]['metadata']['replication-key'] = old_stream['metadata'][
                            old_stream_table_mdata_idx
                        ][
                            'metadata'
                        ][
                            'replication-key'
                        ]
                    except Exception:
                        pass

                    # Is this new or modified field?
                    new_fields = new_schema['streams'][new_stream_idx]['schema'][
                        'properties'
                    ]
                    old_fields = old_stream['schema']['properties']
                    for new_field_key in new_fields:
                        new_field = new_fields[new_field_key]
                        new_field_mdata_idx = -1

                        # Find new field metadata index
                        for i, mdata in enumerate(
                            new_schema['streams'][new_stream_idx]['metadata']
                        ):
                            if (
                                len(mdata['breadcrumb']) == 2
                                and mdata['breadcrumb'][0] == 'properties'
                                and mdata['breadcrumb'][1] == new_field_key
                            ):
                                new_field_mdata_idx = i

                        # Field exists
                        if new_field_key in old_fields.keys():
                            old_field = old_fields[new_field_key]
                            old_field_mdata_idx = -1

                            # Find old field metadata index
                            for i, mdata in enumerate(old_stream['metadata']):
                                if (
                                    len(mdata['breadcrumb']) == 2
                                    and mdata['breadcrumb'][0] == 'properties'
                                    and mdata['breadcrumb'][1] == new_field_key
                                ):
                                    old_field_mdata_idx = i

                            new_mdata = new_schema['streams'][new_stream_idx][
                                'metadata'
                            ][new_field_mdata_idx]['metadata']
                            old_mdata = old_stream['metadata'][old_field_mdata_idx][
                                'metadata'
                            ]

                            # Copy is-new flag from the old properties
                            try:
                                new_mdata['is-new'] = old_mdata['is-new']
                            except Exception:
                                pass

                            # Copy is-modified flag from the old properties
                            try:
                                new_mdata['is-modified'] = old_mdata['is-modified']
                            except Exception:
                                pass

                            # Copy field selection from the old properties
                            try:
                                new_mdata['selected'] = old_mdata['selected']
                            except Exception:
                                pass

                            # Field exists and type is the same - Do nothing more in the schema
                            if new_field == old_field:
                                self.logger.debug(
                                    'Field exists in %s stream with the same type: %s: %s',
                                    new_tap_stream_id,
                                    new_field_key,
                                    new_field,
                                )

                            # Field exists but types are different - Mark the field as modified in the metadata
                            else:
                                self.logger.debug(
                                    'Field exists in %s stream but types are different: %s: %s}',
                                    new_tap_stream_id,
                                    new_field_key,
                                    new_field,
                                )
                                try:
                                    new_schema['streams'][new_stream_idx]['metadata'][
                                        new_field_mdata_idx
                                    ]['metadata']['is-modified'] = True
                                    new_schema['streams'][new_stream_idx]['metadata'][
                                        new_field_mdata_idx
                                    ]['metadata']['is-new'] = False
                                except Exception:
                                    pass

                        # New field - Mark the field as new in the metadata
                        else:
                            self.logger.debug(
                                'New field in stream %s: %s: %s',
                                new_tap_stream_id,
                                new_field_key,
                                new_field,
                            )
                            try:
                                new_schema['streams'][new_stream_idx]['metadata'][
                                    new_field_mdata_idx
                                ]['metadata']['is-new'] = True
                            except Exception:
                                pass

            schema_with_diff = new_schema

        return schema_with_diff

    def make_default_selection(self, schema, selection_file):
        """
        Select the streams to sync in schema from a selection JSON file
        """
        if os.path.isfile(selection_file):
            self.logger.debug('Loading pre defined selection from %s', selection_file)
            tap_selection = utils.load_json(selection_file)
            selection = tap_selection['selection']

            streams = schema['streams']
            discovered_exact_pairs = {
                pair for stream in streams
                if (pair := _stream_physical_pair(stream)) is not None
            }
            _check_ambiguous_case_insensitive_selection(selection, discovered_exact_pairs)
            for stream_idx, stream in enumerate(streams):
                tap_stream_id = stream.get('tap_stream_id')
                tap_stream_sel = None
                for sel in selection:
                    if _selection_matches_stream(sel, stream, discovered_exact_pairs):
                        tap_stream_sel = sel

                # Find table specific metadata entries in the old and new streams
                try:
                    stream_table_mdata_idx = [
                        i
                        for i, md in enumerate(stream['metadata'])
                        if md['breadcrumb'] == []
                    ][0]
                except Exception as exc:
                    raise Exception(
                        f'Metadata of stream {tap_stream_id} doesn\'t have an empty breadcrumb'
                    ) from exc

                if tap_stream_sel:
                    self.logger.debug(
                        'Mark %s tap_stream_id as selected with properties %s',
                        tap_stream_id,
                        tap_stream_sel,
                    )
                    schema['streams'][stream_idx]['metadata'][stream_table_mdata_idx][
                        'metadata'
                    ]['selected'] = True
                    if 'replication_method' in tap_stream_sel:
                        schema['streams'][stream_idx]['metadata'][
                            stream_table_mdata_idx
                        ]['metadata']['replication-method'] = tap_stream_sel[
                            'replication_method'
                        ]
                    if 'replication_key' in tap_stream_sel:
                        schema['streams'][stream_idx]['metadata'][
                            stream_table_mdata_idx
                        ]['metadata']['replication-key'] = tap_stream_sel[
                            'replication_key'
                        ]
                else:
                    self.logger.debug(
                        'Mark %s tap_stream_id as not selected', tap_stream_id
                    )
                    schema['streams'][stream_idx]['metadata'][stream_table_mdata_idx][
                        'metadata'
                    ]['selected'] = False

        return schema

    def init(self):
        """
        Initialise and create a sample project. The project will contain sample YAML configuration for every
        supported tap and target connects.
        """
        self.logger.info('Initialising new project %s...', self.args.name)
        project_dir = os.path.join(os.getcwd(), self.args.name)

        # Create project dir if not exists
        if os.path.exists(project_dir):
            self.logger.error(
                'Directory exists and cannot create new project: %s', self.args.name
            )
            sys.exit(1)
        else:
            os.mkdir(project_dir)

        for yaml in sorted(utils.get_sample_file_paths()):
            yaml_basename = os.path.basename(yaml)
            dst = os.path.join(project_dir, yaml_basename)

            self.logger.info('Creating %s...', yaml_basename)
            shutil.copyfile(yaml, dst)

    def test_tap_connection(self):
        """
        Test the tap connection. It will connect to the data source that is defined in the tap and will return
        success if it’s available.
        """
        tap_id = self.tap['id']
        tap_type = self.tap['type']
        target_id = self.target['id']
        target_type = self.target['type']

        self.logger.info(
            'Testing %s (%s) tap connection in %s (%s) target',
            tap_id,
            tap_type,
            target_id,
            target_type,
        )

        # Generate and run the command to run the tap directly
        # We will use the discover option to test connection
        tap_config = self.tap['files']['config']
        command = f'{self.tap_bin} --config {tap_config} --discover'

        if self.profiling_mode:
            dump_file = os.path.join(self.profiling_dir, f'tap_{tap_id}.pstat')
            command = f'{self.tap_python_bin} -m cProfile -o {dump_file} {command}'

        result = commands.run_command(command)

        # Get output and errors from tap

        returncode, new_schema, tap_output = result

        if returncode != 0:
            self.logger.error(
                'Testing tap connection (%s - %s) FAILED', target_id, tap_id
            )
            sys.exit(1)

        # If the connection success then the response needs to be a valid JSON string
        if not utils.is_json(new_schema):
            self.logger.error(
                'Schema discovered by %s (%s) is not a valid JSON.', tap_id, tap_type
            )
            sys.exit(1)
        else:
            self.logger.info(
                'Testing tap connection (%s - %s) PASSED', target_id, tap_id
            )

    def discover_tap(self):
        """Run discovery for the tap selected by the CLI."""
        error = self._discover_tap(self.tap, self.target)
        if error:
            self.logger.error(error)
            raise SystemExit(1)

    def _discover_tap(self, tap, target):
        """
        Discover a tap and return an error string so imports can aggregate failures.
        """
        # Define tap props
        tap_id = tap.get('id')
        tap_type = tap.get('type')
        tap_config_file = tap.get('files', {}).get('config')
        tap_properties_file = tap.get('files', {}).get('properties')
        tap_selection_file = tap.get('files', {}).get('selection')
        tap_bin = self.get_connector_bin(tap_type)
        tap_python_bin = self.get_connector_python_bin(tap_type)

        # Define target props
        target_id = target.get('id')
        target_type = target.get('type')

        self.logger.info(
            'Discovering %s (%s) tap in %s (%s) target...',
            tap_id,
            tap_type,
            target_id,
            target_type,
        )

        # Generate and run the command to run the tap directly
        command = f'{tap_bin} --config {tap_config_file} --discover'

        if self.profiling_mode:
            dump_file = os.path.join(self.profiling_dir, f'tap_{tap_id}.pstat')
            command = f'{tap_python_bin} -m cProfile -o {dump_file} {command}'

        self.logger.debug('Discovery command: %s', command)

        result = commands.run_command(command)

        # Get output and errors from tap

        returncode, new_schema, output = result

        if returncode != 0:
            return f'{target_id} - {tap_id}: {output}'

        # Convert JSON string to object
        try:
            new_schema = json.loads(new_schema)
        except Exception as exc:
            self.logger.exception(exc)
            return f'Schema discovered by {tap_id} ({tap_type}) is not a valid JSON.'

        # Merge the old and new schemas and diff changes
        old_schema = utils.load_json(tap_properties_file)
        if old_schema:
            schema_with_diff = self.merge_schemas(old_schema, new_schema)
        else:
            schema_with_diff = new_schema

        # Make selection from selection.json if exists
        try:
            schema_with_diff = utils.delete_keys_from_dict(
                self.make_default_selection(schema_with_diff, tap_selection_file),
                # Removing multipleOf json schema validations from properties.json,
                # that's causing run time issues
                ['multipleOf'],
            )

        except Exception as exc:
            return f'Cannot load selection JSON at {tap_selection_file}. {str(exc)}'

        # Post import checks
        post_import_errors = self._run_post_import_tap_checks(
            tap, schema_with_diff, target_id
        )
        if len(post_import_errors) > 0:
            return (
                f'Post import tap checks failed in tap {tap_id}: {post_import_errors}'
            )

        # Save the new catalog into the tap
        try:
            self.logger.info(
                'Writing new properties file with changes into %s', tap_properties_file
            )
            utils.save_json(schema_with_diff, tap_properties_file)
        except Exception as exc:
            return f'Cannot save file. {str(exc)}'

        try:
            self._round_mysql_float_conditions(tap, schema_with_diff)
        except Exception as exc:
            return f'Cannot update transformation file. {str(exc)}'

    def _round_mysql_float_conditions(self, tap: Dict, catalog: Optional[Dict] = None) -> None:
        """Round a tap-mysql tap's FLOAT equality literals to the exact FLOAT values the tap extracts.

        Args:
            tap: Tap definition with its generated file paths.
            catalog: Catalog that identifies FLOAT columns; defaults to the tap's saved properties file.
        """
        if tap.get('type') != ConnectorType.TAP_MYSQL.value:
            return
        files = tap.get('files', {})
        if catalog is None:
            catalog = utils.load_json(files.get('properties'))
        if mysql_float_conditions.round_transformation_file(files.get('transformation'), catalog):
            self.logger.info('Rounded FLOAT equality conditions to stored FLOAT values in %s', files['transformation'])

    def detect_tap_status(self, target_id, tap_id):
        """
        Detect status of a tap
        """
        self.logger.debug('Detecting %s tap status in %s target', tap_id, target_id)
        tap_dir = self.get_tap_dir(target_id, tap_id)
        log_dir = self.get_tap_log_dir(target_id, tap_id)
        connector_files = Config.get_connector_files(tap_dir)
        status = {
            'currentStatus': 'unknown',
            'lastStatus': 'unknown',
            'lastTimestamp': None,
        }

        # Tap exists but configuration not completed
        if not os.path.isfile(connector_files['config']):
            status['currentStatus'] = 'not-configured'

        # Tap exists and has log in running status
        elif (
            os.path.isdir(log_dir)
            and len(utils.search_files(log_dir, patterns=['*.log.running'])) > 0
        ):
            status['currentStatus'] = 'running'

        # Configured and not running
        else:
            status['currentStatus'] = 'ready'

        # Get last run instance
        if os.path.isdir(log_dir):
            log_files = utils.search_files(
                log_dir, patterns=['*.log.success', '*.log.failed'], sort=True
            )
            if len(log_files) > 0:
                last_log_file = log_files[0]
                log_attr = utils.extract_log_attributes(last_log_file)
                status['lastStatus'] = log_attr['status']
                status['lastTimestamp'] = log_attr['timestamp']

        return status

    def status(self):
        """
        Prints a status summary table of every imported pipeline with their tap and target.
        """
        targets = self.get_targets()

        tab_headers = [
            'Tap ID',
            'Tap Type',
            'Target ID',
            'Target Type',
            'Enabled',
            'Status',
            'Last Sync',
            'Last Sync Result',
        ]
        tab_body = []
        pipelines = 0
        for target in targets:
            taps = self.get_taps(target['id'])

            for tap in taps:
                tab_body.append(
                    [
                        tap.get('id', '<Unknown>'),
                        tap.get('type', '<Unknown>'),
                        target.get('id', '<Unknown>'),
                        target.get('type', '<Unknown>'),
                        tap.get('enabled', '<Unknown>'),
                        tap.get('status', {}).get('currentStatus', '<Unknown>'),
                        tap.get('status', {}).get('lastTimestamp', '<Unknown>'),
                        tap.get('status', {}).get('lastStatus', '<Unknown>'),
                    ]
                )
                pipelines += 1

        print(tabulate(tab_body, headers=tab_headers, tablefmt='simple'))
        print(f'{pipelines} pipeline(s)')

    def run_tap_singer(
        self,
        tap: TapParams,
        target: TargetParams,
        transform: TransformParams,
        stream_buffer_size: int = 0,
    ) -> str:
        """
        Generate and run piped shell command to sync tables using singer taps and targets
        """
        start = None
        state = None
        retryable_disconnect = False
        final_feedback = commands.final_feedback_env(tap, target) is not None

        def update_state_file(line: str) -> str:
            nonlocal start, state, retryable_disconnect
            if _is_retryable_mysql_disconnect(tap.type, line):
                retryable_disconnect = True

            # Update state variable with latest state
            if utils.is_state_message(line):
                # PostgreSQL and YugabyteDB taps can wait for this file while retaining their replication session.
                # Coalescing its last ACK until process exit would deadlock that handshake.
                if final_feedback or start is None or time() - start >= 2:
                    _persist_singer_state(tap.state, line)

                    # Update start time to be the current time.
                    start = time()

                # Other routes coalesce writes and persist their final state after process exit.
                state = line

            return line

        # Singer tap is running in subprocess.
        # Collect the formatted logs and log it in the main PipelineWise process as well.
        # Logs are already formatted at this stage so not using logging functions to avoid double formatting.
        def update_state_file_with_extra_log(line: str) -> str:
            sys.stdout.write(line)
            return update_state_file(line)

        line_callback = update_state_file_with_extra_log if self.extra_log else update_state_file

        for attempt in range(1, MYSQL_BINLOG_DISCONNECT_MAX_ATTEMPTS + 1):
            retryable_disconnect = False
            # Rebuild on every attempt because the previous target can have persisted newer state.
            command = commands.build_singer_command(
                tap=tap,
                target=target,
                transform=transform,
                stream_buffer_size=stream_buffer_size,
                stream_buffer_log_file=self.tap_run_log_file,
                profiling_mode=self.profiling_mode,
                profiling_dir=self.profiling_dir,
            )
            if tap.type == ConnectorType.TAP_MYSQL.value:
                retry_pending = int(attempt < MYSQL_BINLOG_DISCONNECT_MAX_ATTEMPTS)
                # The assignment applies only to the tap, not the remaining pipeline stages.
                command = f'{MYSQL_BINLOG_RETRY_PENDING_ENV}={retry_pending} {command}'

            try:
                commands.run_command(command, self.tap_run_log_file, line_callback)
                break
            except commands.RunCommandException:
                # The target emitted this state only after making the corresponding rows durable.
                if retryable_disconnect and state is not None:
                    _persist_singer_state(tap.state, state)

                if not retryable_disconnect or attempt == MYSQL_BINLOG_DISCONNECT_MAX_ATTEMPTS:
                    raise

                retry_delay = MYSQL_BINLOG_DISCONNECT_RETRY_DELAYS_SECONDS[attempt - 1]
                failed_log = commands.log_file_with_status(
                    self.tap_run_log_file, commands.STATUS_FAILED)
                if os.path.isfile(failed_log):
                    running_log = commands.log_file_with_status(self.tap_run_log_file, commands.STATUS_RUNNING)
                    os.replace(failed_log, running_log)
                    with open(running_log, 'a', encoding='utf-8') as logfile:
                        logfile.write(f'\nRetrying Singer pipeline: attempt {attempt + 1} '
                                      f'of {MYSQL_BINLOG_DISCONNECT_MAX_ATTEMPTS} '
                                      f'(waiting {retry_delay} seconds)\n')

                self.logger.warning(
                    'MySQL binlog connection lost; retrying the Singer pipeline from durable state in %s seconds '
                    '(attempt %s of %s).',
                    retry_delay,
                    attempt + 1,
                    MYSQL_BINLOG_DISCONNECT_MAX_ATTEMPTS,
                )
                sleep(retry_delay)

        # update the state file one last time to make sure it always has the last state message.
        if state is not None and not final_feedback:
            _persist_singer_state(tap.state, state)

    def run_tap_partialsync(self, tap: TapParams, target: TargetParams, transform: TransformParams):
        """Running the tap for partial sync table"""

        # Build the partial sync executable command
        command = commands.build_partialsync_command(
            tap=tap,
            target=target,
            transform=transform,
            venv_dir=self.venv_dir,
            temp_dir=self.get_temp_dir(),
            table=self.args.table,
            column=self.args.column,
            # all quote characters inside the value strings will be changed into a tag and then later they will be
            # changed back to the original value in the destination.
            # because shlex which is used to run the command, will split it and this causes it not be the correct
            # in the destination.
            start_value=self._quote_char_to_tag(self.args.start_value),
            end_value=self._quote_char_to_tag(self.args.end_value),
            drop_target_table=self.args.drop_target_table
        )

        def add_partialsync_output_to_main_logger(line: str) -> str:
            sys.stdout.write(line)
            return line

        if self.extra_log:
            # Run command and copy partialsync output to main logger
            commands.run_command(
                command, self.tap_run_log_file, add_partialsync_output_to_main_logger
            )
        else:
            # Run command
            commands.run_command(command, self.tap_run_log_file)

    def run_tap_fastsync(
        self, tap: TapParams, target: TargetParams, transform: TransformParams
    ):
        """
        Generating and running shell command to sync tables using the native fastsync components
        """
        # Build the fastsync executable command
        max_autoresync_table_size = self._get_fastsync_size_limit(tap.type, target.type)

        command = commands.build_fastsync_command(
            tap=tap,
            target=target,
            transform=transform,
            venv_dir=self.venv_dir,
            temp_dir=self.get_temp_dir(),
            tables=self.args.tables,
            profiling_mode=self.profiling_mode,
            profiling_dir=self.profiling_dir,
            autoresync_size=max_autoresync_table_size
        )

        # Fastsync is running in subprocess.
        # Collect the formatted logs and log it in the main PipelineWise process as well
        # Logs are already formatted at this stage so not using logging functions to avoid double formatting.
        def add_fastsync_output_to_main_logger(line: str) -> str:
            sys.stdout.write(line)
            return line

        if self.extra_log:
            # Run command and copy fastsync output to main logger
            commands.run_command(
                command, self.tap_run_log_file, add_fastsync_output_to_main_logger
            )
        else:
            # Run command
            commands.run_command(command, self.tap_run_log_file)

    def run_tap(self):
        """
        Generating command(s) to run tap to sync data from source to target

        The generated commands can use one or multiple commands of:
            1. Fastsync:
                    Native and optimised component to sync table from a
                    specific type of tap into a specific type of target.
                    This command will be used automatically when FULL_TABLE
                    replication method selected or when initial sync is required.

            2. Singer Taps and Targets:
                    Dynamic components following the singer specification to
                    sync tables from multiple sources to multiple targets.
                    This command will be used automatically when INCREMENTAL
                    and LOG_BASED replication method selected. FULL_TABLE
                    replication are not using the singer components because
                    they are too slow to sync large tables.
        """
        tap_id = self.tap['id']
        tap_type = self.tap['type']
        target_id = self.target['id']
        target_type = self.target['type']
        stream_buffer_size = self.tap.get(
            'stream_buffer_size', commands.DEFAULT_STREAM_BUFFER_SIZE
        )
        fastsync_capabilities = resolve_fastsync_capabilities(
            tap_type,
            target_type,
            self.tap.get('target_table_format'),
        )

        not_partial_syned_tables = set()

        self.force_fast_sync = True

        self.logger.info('Running %s tap in %s target', tap_id, target_id)

        # Run only if tap enabled
        if not self.tap.get('enabled', False):
            self.logger.info('Tap %s is not enabled.', self.tap['name'])
            sys.exit(1)

        # Generate and run the command to run the tap directly
        tap_config = self.tap['files']['config']
        tap_inheritable_config = self.tap['files']['inheritable_config']
        tap_properties = self.tap['files']['properties']
        tap_state = self.tap['files']['state']
        tap_transformation = self.tap['files']['transformation']
        target_config = self.target['files']['config']

        # Some target attributes can be passed and override by tap (aka. inheritable config)
        # We merge the two configs and use that with the target
        cons_target_config = self.create_consumable_target_config(
            target_config, tap_inheritable_config
        )

        # Output will be redirected into target and tap specific log directory
        log_dir = self.get_tap_log_dir(target_id, tap_id)
        current_time = datetime.utcnow().strftime('%Y%m%d_%H%M%S')

        # Conversion judges the freshness of this catalog read, not of a later one.
        self._catalog_read_mtime_ns = self._file_mtime_ns(tap_properties)
        # Create fastsync and singer specific filtered tap properties that contains only
        # the tables that needs to be synced by the specific command
        (
            tap_properties_fastsync,
            fastsync_stream_ids,
            tap_properties_singer,
            singer_stream_ids,
        ) = self.create_filtered_tap_properties(
            ConnectorType(target_type),
            ConnectorType(tap_type),
            tap_properties,
            tap_state,
            {
                'selected': True,
                'fastsync_supported': fastsync_capabilities.full_sync,
                'initial_sync_required': True,
            },
            create_fallback=True,
        )

        utils.create_backup_of_the_file(tap_state)
        start_time = datetime.now()
        try:
            with pidfile.PIDFile(self.tap['files']['pidfile']):
                # A saved catalog already makes tap-mysql read FLOAT exactly; do not wait for a new discovery.
                self._round_mysql_float_conditions(self.tap)

                target_params = TargetParams(
                    target_id=target_id,
                    type=target_type,
                    bin=self.target_bin,
                    python_bin=self.target_python_bin,
                    config=cons_target_config,
                )

                transform_params = TransformParams(
                    bin=self.transform_field_bin,
                    python_bin=self.transform_field_python_bin,
                    config=tap_transformation,
                    tap_id=tap_id,
                    target_id=target_id,
                )

                self._convert_native_tables_to_iceberg(fastsync_stream_ids + singer_stream_ids)

                # Run fastsync for FULL_TABLE replication method
                if len(fastsync_stream_ids) > 0:
                    self.logger.info(
                        'Table(s) selected to sync by fastsync/partialsync: %s', fastsync_stream_ids
                    )
                    self.do_sync_tables(fastsync_stream_ids)

                    # Finding out which partial syn tables are not synced yet for not running singer for them
                    try:
                        with open(tap_state, 'r', encoding='utf8') as state_file:
                            state_dict = json.load(state_file)
                    except Exception:
                        state_dict = {}
                    stored_bookmarks = state_dict.get('bookmarks', {})
                    stored_bookmarks_keys = set(stored_bookmarks.keys())
                    not_partial_syned_tables = set(singer_stream_ids).difference(stored_bookmarks_keys)

                else:
                    self.logger.info(
                        'No table available that needs to be sync by fastsync'
                    )

                # Run singer tap for INCREMENTAL and LOG_BASED replication methods
                if len(singer_stream_ids) > 0:
                    self.logger.info(
                        'Table(s) selected to sync by singer: %s', singer_stream_ids
                    )
                    self.tap_run_log_file = os.path.join(
                        log_dir, f'{target_id}-{tap_id}-{current_time}.singer.log'
                    )
                    tap_params = TapParams(
                        tap_id=tap_id,
                        type=tap_type,
                        bin=self.tap_bin,
                        python_bin=self.tap_python_bin,
                        config=tap_config,
                        properties=tap_properties_singer,
                        state=tap_state,
                    )

                    self._remove_not_partial_synced_tables_from_properties(tap_params, not_partial_syned_tables)

                    self.run_tap_singer(
                        tap=tap_params,
                        target=target_params,
                        transform=transform_params,
                        stream_buffer_size=stream_buffer_size,
                    )
                else:
                    self.logger.info(
                        'No table available that needs to be sync by singer'
                    )

        except pidfile.AlreadyRunningError:
            self.logger.error('Another instance of the tap is already running.')
            sys.exit(1)
        # Delete temp files if there is any
        except commands.RunCommandException as exc:
            self.logger.exception(exc)
            self._print_tap_run_summary(self.STATUS_FAILED, start_time, datetime.now())
            self.send_alert(message=f'{tap_id} tap failed', exc=exc)
            sys.exit(1)
        except NativeToIcebergConversionException as exc:
            self.logger.error('%s', exc)
            self._print_tap_run_summary(self.STATUS_FAILED, start_time, datetime.now())
            self.send_alert(message=f'{tap_id} tap failed: native-to-Iceberg conversion stopped', exc=exc)
            sys.exit(1)
        except Exception as exc:
            self._print_tap_run_summary(self.STATUS_FAILED, start_time, datetime.now())
            self.send_alert(message=f'{tap_id} tap failed', exc=exc)
            raise exc
        finally:
            utils.silentremove(cons_target_config)
            utils.silentremove(tap_properties_fastsync)
            utils.silentremove(tap_properties_singer)
        self._print_tap_run_summary(self.STATUS_SUCCESS, start_time, datetime.now())

    def _stop_command_on_signal(self, sig=None, frame=None):
        """Exit a target-only or configuration command without resolving a tap."""
        self.logger.info('Stopping command gracefully...')
        raise SystemExit(1)

    def stop_tap(self, sig=None, frame=None):
        """
        Stop running tap

        The stop_tap command sends SIGTERM to the PipelineWise process recorded in the tap pidfile. As a
        signal handler, it stops this process's children, marks its run log terminated and exits. The run's
        PIDFile context removes the pidfile only after shutdown output and state have been written.
        """
        if sig is None:
            self._signal_tap_from_pidfile()

        self.logger.info('Trying to stop tap gracefully...')
        is_owner = os.getpid() == self._owner_pid
        self._terminate_process_tree(
            os.getpid(), STOP_TAP_TIMEOUT_SECONDS if is_owner else STOP_TAP_CHILD_TIMEOUT_SECONDS
        )

        if self.tap_run_log_file:
            tap_run_log_file_running = f'{self.tap_run_log_file}.running'
            tap_run_log_file_terminated = f'{self.tap_run_log_file}.terminated'

            if os.path.isfile(tap_run_log_file_running):
                os.rename(tap_run_log_file_running, tap_run_log_file_terminated)

        sys.exit(1)

    def _signal_tap_from_pidfile(self) -> None:
        """Send SIGTERM to the tap process in the pidfile; return only if that process is this one."""
        pidfile_path = self.tap['files']['pidfile']
        try:
            with open(pidfile_path, encoding='utf-8') as pid_file:
                pid = int(pid_file.read())
        except FileNotFoundError:
            self.logger.error(
                'No pidfile found at %s. Tap does not seem to be running.', pidfile_path
            )
            sys.exit(1)

        if pid == os.getpid():
            return

        if not pidfile.PIDFile(pidfile_path).is_running:
            self.logger.error(
                'Pid %s not found. Is the tap running on this machine? '
                'Stopping taps remotely is not supported.',
                pid,
            )
            sys.exit(1)

        self.logger.info('Sending SIGTERM to tap pid %s...', pid)
        try:
            tap_process = psutil.Process(pid)
            tap_process.terminate()
            tap_process.wait(timeout=STOP_TAP_COMMAND_TIMEOUT_SECONDS)
        except psutil.NoSuchProcess:
            pass
        except psutil.TimeoutExpired:
            self.logger.warning(
                'Tap pid %s did not stop in %s seconds. Killing its process tree.',
                pid,
                STOP_TAP_COMMAND_TIMEOUT_SECONDS,
            )
            self._terminate_process_tree(pid, 0)
            try:
                tap_process.kill()
            except psutil.NoSuchProcess:
                pass
        sys.exit(1)

    def _terminate_process_tree(self, root_pid: int, timeout: float) -> None:
        """Send SIGTERM to the root's descendants in its process group, then SIGKILL survivors after timeout."""
        try:
            pgid = os.getpgid(root_pid)
            descendants = psutil.Process(root_pid).children(recursive=True)
        except (ProcessLookupError, psutil.NoSuchProcess):
            return

        signalled = []
        for child in descendants:
            try:
                if os.getpgid(child.pid) != pgid:
                    continue
                self.logger.info('Sending SIGTERM to child pid %s...', child.pid)
                child.terminate()
            except (ProcessLookupError, psutil.NoSuchProcess):
                continue
            signalled.append(child)

        _, alive = psutil.wait_procs(signalled, timeout=timeout)
        for child in alive:
            self.logger.warning('Child pid %s did not stop in %s seconds. Sending SIGKILL.', child.pid, timeout)
            try:
                child.kill()
            except psutil.NoSuchProcess:
                pass

    def fast_sync(self):
        """Entry point for the fast_sync CLI command."""
        self.force_fast_sync = self.args.force
        try:
            with pidfile.PIDFile(self.tap['files']['pidfile']):
                self._round_mysql_float_conditions(self.tap)
                self.do_sync_tables(
                    reset_source_slot=self._should_reset_source_slot_for_fast_sync()
                )
        except pidfile.AlreadyRunningError as exc:
            self.logger.error('Another instance of the tap is already running.')
            raise SystemExit(1) from exc

    def _get_fastsync_size_limit(self, tap_type, target_type):
        """Use the same size-limit policy for preflight and the FullSync worker."""
        if (
            tap_type in ('tap-mysql', 'tap-postgres', 'tap-yugabyte')
            and target_type == 'target-snowflake'
            and not self.force_fast_sync
        ):
            return self.config.get('allowed_resync_max_size', {}).get('table_mb')
        return None

    def _should_reset_source_slot_for_fast_sync(self) -> bool:
        """Return whether this command is an unfiltered PostgreSQL or YugabyteDB resync."""
        if (
            self.tap['type'] not in _SLOT_RESET_SOURCES
            or self.args.tables is not None
            or self.args.replication_method_only != '*'
        ):
            return False

        selected_tables = self._get_sync_tables_setting_from_selection_file(None, self.LOG_BASED)
        return bool(selected_tables['full_sync'] or selected_tables['partial_sync'])

    def _resolve_fastsync_stream_ids_to_tables(self, fastsync_stream_ids: list[str]) -> str:
        """Map tap_stream_id values to physical schema.table names using selection.json when available."""
        selection_data = utils.load_json(self.tap['files']['selection']) or {}
        selection = selection_data.get('selection') or []
        by_stream_id: dict[str, list[str]] = {}
        by_folded_stream_id: dict[str, list[str]] = {}
        for entry in selection:
            stream_id = entry.get('tap_stream_id')
            pair = _selection_physical_pair(entry)
            if isinstance(stream_id, str) and pair is not None:
                table_name = f'{pair[0]}.{pair[1]}'
                by_stream_id.setdefault(stream_id, []).append(table_name)
                by_folded_stream_id.setdefault(stream_id.casefold(), []).append(table_name)
        resolved: list[str] = []
        for stream_id in fastsync_stream_ids:
            physical = by_stream_id.get(stream_id)
            if physical and len(physical) == 1:
                resolved.append(physical[0])
                continue
            folded_physical = by_folded_stream_id.get(stream_id.casefold())
            if folded_physical and len(folded_physical) == 1:
                resolved.append(folded_physical[0])
            else:
                resolved.append(stream_id.replace('-', '.'))
        return ','.join(resolved)

    def do_sync_tables(self, fastsync_stream_ids=None, reset_source_slot: bool = False):
        """
        syncing tables by using fast sync
        """
        if fastsync_stream_ids:
            tables_to_sync = self._resolve_fastsync_stream_ids_to_tables(fastsync_stream_ids)
        else:
            tables_to_sync = self.args.tables

        selected_tables = self._get_sync_tables_setting_from_selection_file(
            tables_to_sync, self.args.replication_method_only)
        if not selected_tables['full_sync'] and not selected_tables['partial_sync']:
            return

        if selected_tables['partial_sync']:
            self._check_target_table_format_supports_fastsync('partial_sync')
        if selected_tables['full_sync']:
            self._check_target_table_format_supports_fastsync('full_sync')
        # A native target would be refused only after the slot reset and bookmark clearing.
        self._check_fastsync_targets_are_iceberg(selected_tables)

        if reset_source_slot:
            tap_config, target_config = self._preflight_source_slot_reset(selected_tables)
            with self._guard_source_slot_reset_from_iceberg_recovery(selected_tables, target_config):
                _SLOT_RESET_SOURCES[self.tap['type']].reset_slot(
                    tap_config,
                    before_reset=self._clear_tap_bookmarks_before_source_slot_reset,
                )

        processes_list = []
        if selected_tables['partial_sync']:
            self._reset_state_file_for_partial_sync(selected_tables)
            partial_sync_process = Process(
                target=self.sync_tables_partial_sync, args=(selected_tables['partial_sync'],))
            partial_sync_process.start()
            processes_list.append(partial_sync_process)

        if selected_tables['full_sync']:
            fast_sync_process = Process(
                target=self.sync_tables_fast_sync, args=(selected_tables['full_sync'], ))
            fast_sync_process.start()
            processes_list.append(fast_sync_process)

        for process in processes_list:
            process.join()
            if process.exception:
                error, _ = process.exception
                raise Exception(error)
            if process.exitcode != 0:
                raise SystemExit(process.exitcode)

    def _check_fastsync_targets_are_iceberg(self, selected_tables) -> None:
        """Refuse an Iceberg FastSync before any source or state change while a target is native."""
        if (
            self.target['type'] != ConnectorType.TARGET_SNOWFLAKE.value
            or self.tap.get('target_table_format') != Config.TABLE_FORMAT_ICEBERG
        ):
            return
        source_tables = sorted(set(selected_tables['full_sync']) | set(selected_tables['partial_sync']))
        self._run_in_child_process(self._assert_fastsync_targets_are_iceberg, source_tables)

    def _assert_fastsync_targets_are_iceberg(self, source_tables) -> None:
        from pipelinewise.cli import native_to_iceberg

        native_to_iceberg.assert_fastsync_targets_ready(
            self._iceberg_target_config(),
            self.get_target_dir(self.target['id']),
            source_tables,
        )

    def _convert_native_tables_to_iceberg(self, stream_ids) -> None:
        """Convert the tap's native Snowflake tables before any writer runs, or stop the tap."""
        from pipelinewise.cli import native_to_iceberg

        conversion = self.tap.get(Config.NATIVE_TO_ICEBERG_CONVERSION) or {}
        if conversion.get('enabled') is not True or not stream_ids:
            return
        with self._native_to_iceberg_log():
            target_config = self._iceberg_target_config()
            configure_log_redaction(target_config)
            # The main config enables conversion, but writers follow the tap's generated files.
            native_to_iceberg.assert_imported_for_conversion(target_config, self.tap['id'])
            self.logger.info('Checking %s selected streams for native Snowflake tables', len(stream_ids))
            try:
                self._run_in_child_process(
                    self._run_native_to_iceberg_conversion,
                    list(stream_ids),
                    conversion.get('conversion_warehouse'),
                    conversion.get('automatic_preflight', True),
                )
            except ChildProcessError as exc:
                raise NativeToIcebergConversionException(
                    f'Automatic native-to-Iceberg conversion stopped: {exc}. '
                    f'{native_to_iceberg.next_action(self.target["id"], self.tap["id"])}'
                ) from exc
            self.logger.info('Native-to-Iceberg conversion checks completed')

    @contextmanager
    def _native_to_iceberg_log(self):
        """Persist parent and forked-child conversion messages using the tap log lifecycle."""
        log_dir = self.get_tap_log_dir(self.target['id'], self.tap['id'])
        os.makedirs(log_dir, exist_ok=True)
        previous_log_file = self.tap_run_log_file
        timestamp = datetime.now(UTC).strftime('%Y%m%d_%H%M%S')
        self.tap_run_log_file = os.path.join(
            log_dir, f'{self.target["id"]}-{self.tap["id"]}-{timestamp}.conversion.log',
        )
        running_log = f'{self.tap_run_log_file}.running'
        logger = logging.getLogger('pipelinewise')
        handler = logging.FileHandler(running_log, encoding='utf-8')
        if logger.handlers:
            handler.setFormatter(logger.handlers[0].formatter)
        logger.addHandler(handler)
        status = commands.STATUS_FAILED
        try:
            yield
            status = commands.STATUS_SUCCESS
        except (SystemExit, KeyboardInterrupt):
            status = 'terminated'
            self.logger.info('Native-to-Iceberg conversion interrupted')
            raise
        except (NativeToIcebergConversionException, PreRunChecksException) as exc:
            self.logger.error('Native-to-Iceberg conversion failed: %s', exc)
            raise
        except Exception:
            self.logger.exception('Native-to-Iceberg conversion failed unexpectedly')
            raise
        finally:
            logger.removeHandler(handler)
            handler.close()
            # stop_tap may already have renamed the active log during signal handling.
            if os.path.isfile(running_log):
                os.rename(running_log, f'{self.tap_run_log_file}.{status}')
            self.tap_run_log_file = previous_log_file

    def _run_native_to_iceberg_conversion(
        self, stream_ids, conversion_warehouse, automatic_preflight: bool = True,
    ) -> None:
        from pipelinewise.cli import native_to_iceberg

        try:
            target_config = self._iceberg_target_config()
            catalog = self._load_required_json_object(self.tap['files']['properties'], 'tap catalog')
            fastsync_capable = resolve_fastsync_capabilities(
                self.tap['type'], self.target['type'], Config.TABLE_FORMAT_ICEBERG,
            ).full_sync
            targets = native_to_iceberg.tap_targets(
                catalog, target_config, fastsync_capable, stream_ids,
                transformation_config=utils.load_json(self.tap['files']['transformation']),
            )
            native_to_iceberg.convert_tap_tables(
                target_config,
                self.get_target_dir(self.target['id']),
                targets,
                conversion_warehouse,
                automatic_preflight=automatic_preflight,
                other_writers=self._other_writers(target_config, targets),
                tap_refusals=self._stale_catalog_reasons(),
                target_id=self.target['id'],
                tap_id=self.tap['id'],
            )
        except (NativeToIcebergConversionException, PreRunChecksException):
            raise
        except Exception:
            # Log before multiprocessing can replace an exception that cannot be rebuilt.
            self.logger.exception('Native-to-Iceberg conversion child failed unexpectedly')
            raise

    @staticmethod
    def _file_mtime_ns(path: str) -> Optional[int]:
        try:
            return os.stat(path).st_mtime_ns
        except OSError:
            return None

    def _stale_catalog_reasons(self) -> List[str]:
        """Return why the catalog this command read may predate the tap's imported settings, if it may."""
        current = self._file_mtime_ns(self.tap['files']['properties'])
        read = getattr(self, '_catalog_read_mtime_ns', None)
        read = current if read is None else read
        settings = self._file_mtime_ns(self.tap['files']['inheritable_config'])
        # import_config writes the settings first, and the catalog only when discovery succeeds.
        if read is None or settings is None or read < settings:
            return [
                'The tap catalog is older than its imported settings, so the last import_config did not '
                'rediscover the tap. Fix the import error and run import_config again before converting'
            ]
        if current != read:
            return ['The tap catalog changed after this run read it. Rerun run_tap so conversion uses it']
        return []

    def _other_writers(self, target_config: Dict, targets: List) -> List:
        """Find the streams of other imported taps that write one of the planned tables."""
        writers = []
        for target, base_config in self._snowflake_targets_sharing_database(target_config):
            for tap in target.get('taps', []):
                if (target['id'], tap['id']) != (self.target['id'], self.tap['id']):
                    writers.extend(self._tap_writers(target, tap, base_config, targets))
        return writers

    def _snowflake_targets_sharing_database(self, target_config: Dict) -> List[Tuple[Dict, Dict]]:
        """Return each imported Snowflake target, with its config, that writes the same database."""
        from pipelinewise.fastsync.commons.snowflake_iceberg_conversion_plan import same_snowflake_database

        sharing = []
        for target in self.get_targets():
            if target.get('type') != ConnectorType.TARGET_SNOWFLAKE.value:
                continue
            config_path = Config.get_connector_files(self.get_target_dir(target['id']))['config']
            try:
                config = self._load_rendered_json(config_path)
            except Exception as exc:  # another target's env_var lookups may not render in this process
                self.logger.warning('Cannot read target %s to look for other writers: %s', target['id'], exc)
                continue
            if isinstance(config, dict) and same_snowflake_database(config, target_config):
                sharing.append((target, config))
        return sharing

    @staticmethod
    def _load_rendered_json(path: str) -> Any:
        """Load a connector config with its env_var lookups rendered in memory, never in a copy."""
        if not os.path.isfile(path):
            return None
        with open(path, encoding='utf-8') as config_file:
            text = config_file.read()
        if utils.ENV_VAR_LOOKUP.search(text):
            # A forked child skips atexit, so a rendered copy holding secrets would stay behind.
            text = utils.render_env_var_lookups(text)
        return json.loads(text)

    def _tap_writers(self, target: Dict, tap: Dict, base_config: Dict, targets: List) -> List:
        """Describe one other tap's streams that write a planned table, and whether they block it."""
        from pipelinewise.cli import native_to_iceberg
        from pipelinewise.fastsync.commons.snowflake_iceberg_conversion_plan import plan_written_tables

        files = Config.get_connector_files(self.get_tap_dir(target['id'], tap['id']))
        selection = utils.load_json(files['selection'])
        inheritable_config = utils.load_json(files['inheritable_config'])
        if not isinstance(selection, dict) or not isinstance(inheritable_config, dict):
            return []  # a tap that was never imported writes nothing yet
        stream_ids = [
            item['tap_stream_id'] for item in selection.get('selection') or []
            if isinstance(item, dict) and isinstance(item.get('tap_stream_id'), str)
        ]
        config = {**base_config, **inheritable_config}
        capabilities = resolve_fastsync_capabilities(
            tap['type'], target['type'], inheritable_config.get('target_table_format'),
        )
        fastsync_capable = capabilities.full_sync or capabilities.partial_sync
        label = tap['id'] if target['id'] == self.target['id'] else f'{tap["id"]} of target {target["id"]}'
        refusal = self._other_writer_refusal(target, tap, inheritable_config)
        writers = native_to_iceberg.other_tap_writers(
            label, plan_written_tables({}, config, stream_ids, fastsync_capable), targets, refusal,
        )
        if writers and refusal is None:
            # Only a compatible writer's column classes matter, so only its catalog is read.
            catalog = utils.load_json(files['properties'])
            catalog = catalog if isinstance(catalog, dict) else {}
            writers = native_to_iceberg.other_tap_writers(
                label, plan_written_tables(
                    catalog, config, stream_ids, fastsync_capable,
                    transformation_config=utils.load_json(files['transformation']),
                ), targets,
            )
        return writers

    def _other_writer_refusal(self, target: Dict, tap: Dict, inheritable_config: Dict) -> Optional[str]:
        """Return why converting a table that another tap writes would break it, if it would."""
        if target['id'] != self.target['id']:
            # Each target keeps its own recovery locks, so nothing orders the two taps' runs.
            return (
                'writes it under another target, which cannot coordinate with this conversion; write the '
                'table from taps under one target only, or stop that tap writing it'
            )
        version = inheritable_config.get('iceberg_version')
        if (
            inheritable_config.get('target_table_format') != Config.TABLE_FORMAT_ICEBERG
            or version != Config.ICEBERG_VERSION
            or isinstance(version, bool)
        ):
            return (
                'does not write managed Iceberg v3 and would fail on the converted table; pause both taps and '
                'import it with Iceberg v3 and native_to_iceberg_conversion enabled too, or stop it writing the table'
            )
        if (tap.get(Config.NATIVE_TO_ICEBERG_CONVERSION) or {}).get('enabled') is not True:
            # Its run would start writers without first finishing or waiting for this table's conversion.
            return (
                'does not enable native_to_iceberg_conversion, so nothing keeps its writers out while the '
                'table name is absent during a cutover; enable it for that tap too (it needs '
                'data_flattening_max_level: 0) while both taps stay paused, or stop it writing the table'
            )
        return None

    def _iceberg_target_config(self) -> Dict:
        """Return the target config with the tap's inheritable overrides, like the writers see it."""
        target_config = self._load_required_json_object(self.target['files']['config'], 'target configuration')
        target_config.update(self._load_required_json_object(
            self.tap['files']['inheritable_config'], 'tap inheritable configuration',
        ))
        return target_config

    def _run_in_child_process(self, target, *args) -> None:
        """Run Snowflake work in a child so later FastSync forks inherit no connector state."""
        process = Process(target=self._run_with_command_signals, args=(target, *args))
        process.start()
        result = process.join_with_result()
        if result:
            error, traceback_text = result
            self.logger.debug('Child process traceback:\n%s', traceback_text)
            raise error
        if not process.result_received or process.exitcode != 0:
            # The child reports success explicitly, so silence is never treated as success.
            raise ChildProcessError(
                f'The child process exited with status {process.exitcode} without reporting a result'
            )

    def _run_with_command_signals(self, target, *args) -> None:
        # The inherited stop_tap handler would mark the parent's run log terminated; this child only exits.
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, self._stop_command_on_signal)
        target(*args)

    def _preflight_source_slot_reset(self, selected_tables):
        """Validate every local reset dependency before changing source or state."""

        self._check_if_tap_is_enabled()

        tap_type = self.tap['type']
        target_type = self.target['type']
        if selected_tables['partial_sync']:
            self._check_supporting_tap_and_target_for_partial_sync()
        for operation, get_bin in (
            ('partial_sync', utils.get_partialsync_bin),
            ('full_sync', utils.get_fastsync_bin),
        ):
            if selected_tables[operation]:
                self._check_if_complete_tap_configuration(
                    get_bin(self.venv_dir, tap_type, target_type), tap_type, target_type,
                )

        tap_config = self._load_required_json_object(self.tap['files']['config'], 'tap configuration')
        target_config = self._load_required_json_object(self.target['files']['config'], 'target configuration')
        target_config.update(self._load_required_json_object(
            self.tap['files']['inheritable_config'], 'tap inheritable configuration',
        ))
        properties = self._load_required_json_object(self.tap['files']['properties'], 'tap catalog')
        self._validate_tap_catalog(properties, self.tap['files']['properties'])
        catalog_tables = fastsync_utils.get_tables_from_properties(properties)
        requested_tables = set(selected_tables['full_sync']) | set(selected_tables['partial_sync'])
        for table in sorted(requested_tables):
            if table not in catalog_tables:
                raise fastsync_utils.NotSelectedTableException(table, catalog_tables)

        is_postgres = tap_type == ConnectorType.TAP_POSTGRES.value
        if target_type == ConnectorType.TARGET_SNOWFLAKE.value:
            # Local imports keep route entry points out of CLI module initialization.
            from pipelinewise.fastsync import postgres_to_snowflake, yugabyte_to_snowflake
            from pipelinewise.fastsync.commons import snowflake_iceberg_routes

            route = postgres_to_snowflake if is_postgres else yugabyte_to_snowflake
            snowflake_iceberg_routes.validate_route_config(target_config)
        elif target_type == ConnectorType.TARGET_POSTGRES.value:
            from pipelinewise.fastsync import postgres_to_postgres, yugabyte_to_postgres

            route = postgres_to_postgres if is_postgres else yugabyte_to_postgres
        else:
            raise PreRunChecksException(
                f'Unsupported target for {_SLOT_RESET_SOURCE_NAMES[tap_type]} slot reset: {target_type}'
            )

        fastsync_utils.check_config(tap_config, route.REQUIRED_CONFIG_KEYS['tap'])
        fastsync_utils.check_config(target_config, route.REQUIRED_CONFIG_KEYS['target'])
        if tap_type == ConnectorType.TAP_YUGABYTE.value and target_type == ConnectorType.TARGET_POSTGRES.value:
            try:
                route.check_replica_identity(tap_config, properties, selected_tables['full_sync'])
            except RuntimeError as exc:
                raise PreRunChecksException(f'{exc} No source or state changes were made.') from exc
        # allowed_resync_max_size applies only to Snowflake routes.
        if target_type == ConnectorType.TARGET_SNOWFLAKE.value:
            size_errors = route.get_resync_size_errors(
                tap_config, selected_tables['full_sync'], self._get_fastsync_size_limit(tap_type, target_type),
            )
            if size_errors:
                raise PreRunChecksException('\n'.join(size_errors) + ' No source or state changes were made.')
        return tap_config, target_config

    @staticmethod
    def _load_required_json_object(path, description):
        """Load a generated JSON object or fail before a source-side reset."""
        value = utils.load_json(path)
        if not isinstance(value, dict):
            raise PreRunChecksException(
                f'Missing or invalid {description}: {path}. No source changes were made.'
            )
        return value

    @contextmanager
    def _guard_source_slot_reset_from_iceberg_recovery(
        self, selected_tables, target_config,
    ):
        """Hold selected Iceberg target locks and reject persisted recovery state."""
        if target_config.get('target_table_format') != Config.TABLE_FORMAT_ICEBERG:
            yield
            return

        # Local imports avoid a CLI import cycle through FastSync state helpers.
        from pipelinewise.fastsync.commons.snowflake_iceberg_coordination import RecoveryCoordinator
        from pipelinewise.fastsync.commons.snowflake_iceberg_model import SnowflakeObjectName

        targets = sorted({
            SnowflakeObjectName(
                target_config['dbname'].upper(),
                fastsync_utils.get_target_schema(target_config, table).upper(),
                fastsync_utils.tablename_to_dict(table)['table_name'].upper(),
            )
            for table in set(selected_tables['full_sync']) | set(selected_tables['partial_sync'])
        }, key=lambda target: target.key)

        coordinator = RecoveryCoordinator(self.get_target_dir(self.target['id']))
        with ExitStack() as locks:
            for target in targets:
                locks.enter_context(coordinator.table_lock(target))

            for target in targets:
                store = coordinator.recovery_store(target)
                if store.load_locked() is not None or store.load_fastsync_target_pointer() is not None:
                    source_name = _SLOT_RESET_SOURCE_NAMES[self.tap['type']]
                    raise PreRunChecksException(
                        f'Cannot reset the {source_name} replication slot while an '
                        'Iceberg publication or conversion attempt is pending. '
                        'Complete it with the corresponding filtered FastSync or '
                        'conversion command, then rerun the unfiltered fast_sync. '
                        'No source or state changes were made.'
                    )
            yield

    def _clear_tap_bookmarks_before_source_slot_reset(self):
        """Durably back up and invalidate state before replacing the tap-wide slot."""
        state_path = self.tap['files']['state']
        if not os.path.exists(state_path):
            return None
        state = self._load_required_json_object(state_path, 'tap state')
        # Unique backups preserve the original bookmarks even after a failed reset is retried.
        backup_path = f'{state_path}.before-slot-reset-{uuid4().hex}.bak'
        fastsync_utils.save_dict_to_json(backup_path, state)
        self.logger.info('Pre-reset tap state backed up to %s', backup_path)
        state['bookmarks'] = {}
        state['currently_syncing'] = None
        fastsync_utils.save_dict_to_json(state_path, state)
        return backup_path

    def sync_tables_fast_sync(self, selected_tables):
        """
        Sync every or a list of selected tables from a specific tap.
        It performs an initial sync and resets the table bookmarks to their new location.

        The function is using the fastsync components hence it's only
        available for taps and targets where the native and optimised
        fastsync component is implemented.
        """
        self.args.tables = ','.join(f'"{x}"' for x in selected_tables)
        tap_id = self.tap['id']
        tap_type = self.tap['type']
        target_id = self.target['id']
        target_type = self.target['type']
        fastsync_bin = utils.get_fastsync_bin(self.venv_dir, tap_type, target_type)

        self.logger.info(
            'Syncing tables from %s (%s) to %s (%s)...',
            tap_id,
            tap_type,
            target_id,
            target_type,
        )

        cons_target_config = None
        try:
            self._check_target_table_format_supports_fastsync('full_sync')

            self._check_if_tap_is_enabled()

            self._check_if_complete_tap_configuration(fastsync_bin, tap_type, target_type)

            # Generate and run the command to run the tap directly
            tap_config = self.tap['files']['config']
            tap_inheritable_config = self.tap['files']['inheritable_config']
            tap_properties = self.tap['files']['properties']
            tap_state = self.tap['files']['state']
            tap_transformation = self.tap['files']['transformation']
            target_config = self.target['files']['config']

            # Some target attributes can be passed and override by tap (aka. inheritable config)
            # We merge the two configs and use that with the target
            cons_target_config = self.create_consumable_target_config(
                target_config, tap_inheritable_config
            )

            self._cleanup_tap_state_file()

            # Output will be redirected into target and tap specific log directory
            log_dir = self.get_tap_log_dir(target_id, tap_id)
            current_time = datetime.utcnow().strftime('%Y%m%d_%H%M%S')

            # sync_tables command always using fastsync
            self.tap_run_log_file = os.path.join(
                log_dir, f'{target_id}-{tap_id}-{current_time}.fastsync.log'
            )

            # Create parameters as NamedTuples
            tap_params = TapParams(
                tap_id=tap_id,
                type=tap_type,
                bin=self.tap_bin,
                python_bin=self.tap_python_bin,
                config=tap_config,
                properties=tap_properties,
                state=tap_state,
            )

            target_params = TargetParams(
                target_id=target_id,
                type=target_type,
                bin=self.target_bin,
                python_bin=self.target_python_bin,
                config=cons_target_config,
            )

            transform_params = TransformParams(
                bin=self.transform_field_bin,
                config=tap_transformation,
                python_bin=self.transform_field_python_bin,
                tap_id=tap_id,
                target_id=target_id,
            )

            self.run_tap_fastsync(
                tap=tap_params, target=target_params, transform=transform_params
            )

        except commands.RunCommandException as exc:
            self.logger.exception(exc)
            self.send_alert(message=f'Failed to sync tables in {tap_id} tap', exc=exc)
            raise SystemExit(1) from exc
        except PreRunChecksException as exc:
            raise exc
        except Exception as exc:
            self.send_alert(message=f'Failed to sync tables in {tap_id} tap', exc=exc)
            raise exc
        finally:
            if cons_target_config:
                utils.silentremove(cons_target_config)

    def validate(self):
        """
        Validates a project directory with YAML tap and target files.
        """
        yaml_dir = self.args.dir
        self.logger.info('Searching YAML config files in %s', yaml_dir)
        tap_yamls, target_yamls = utils.get_tap_target_names(yaml_dir)

        self.logger.info('Detected taps: %s', tap_yamls)
        self.logger.info('Detected targets: %s', target_yamls)

        target_schema = utils.load_schema('target')
        tap_schema = utils.load_schema('tap')
        global_config_schema = utils.load_schema('config')

        vault_secret = self.args.secret

        global_config_yaml = os.path.join(yaml_dir, 'config.yml')
        if os.path.exists(global_config_yaml):
            global_config = utils.load_yaml(global_config_yaml, vault_secret)
            utils.validate(global_config, global_config_schema)

        # dictionary of targets ID and type
        targets = {}

        # Validate target json schemas and that no duplicate IDs exist
        for yaml_file in target_yamls:
            self.logger.info('Started validating target file: %s', yaml_file)

            target_yml = utils.load_yaml(os.path.join(yaml_dir, yaml_file), vault_secret)
            utils.validate(target_yml, target_schema)

            if target_yml['id'] in targets:
                raise DuplicateConfigException(f'Duplicate target found "{target_yml["id"]}"')

            targets[target_yml['id']] = target_yml['type']

            self.logger.info('Finished validating target file: %s', yaml_file)

        tap_ids = set()

        # Validate tap json schemas, check that every tap has valid 'target' and that no duplicate IDs exist
        for yaml_file in tap_yamls:
            self.logger.info('Started validating %s ...', yaml_file)

            tap_yml = utils.load_yaml(os.path.join(yaml_dir, yaml_file), vault_secret)
            utils.validate(tap_yml, tap_schema)

            if tap_yml['id'] in tap_ids:
                raise DuplicateConfigException(f'Duplicate tap found "{tap_yml["id"]}"')

            if tap_yml['target'] not in targets:
                raise InvalidConfigException(
                    f"Can't find the target with the ID '{tap_yml['target']}' referenced in '{yaml_file}'."
                    f'Available target IDs: {list(targets.keys())}',
                    )

            tap_ids.add(tap_yml['id'])

            # FastSync supports top-level transformations only; nested JSON paths
            # remain unsupported regardless of where a route applies its rules.
            fastsync_capabilities = resolve_fastsync_capabilities(
                tap_yml['type'],
                targets[tap_yml['target']],
                tap_yml.get('target_table_format'),
            )
            if fastsync_capabilities.available:
                self.logger.debug('FastSync component found for tap %s', tap_yml['id'])

                # Load the transformations
                transformations = Config.generate_transformations(tap_yml)

                # check if transformations are using "field_paths" or "field_path" config, fail if so
                for transformation in transformations:
                    if transformation.get('field_paths') is not None:
                        raise InvalidTransformationException(
                            'This tap-target combo has FastSync component and is configuring a transformation on json '
                            'properties which are not supported by FastSync!\n'
                            f'Please omit "field_paths" from the transformation config of tap "{tap_yml["id"]}"'
                        )

                    if transformation['when'] is not None:
                        for condition in transformation['when']:
                            if condition.get('field_path') is not None:
                                raise InvalidTransformationException(
                                    'This tap-target combo has FastSync component and is configuring a transformation '
                                    'conditions on json properties which are not supported by FastSync!\n'
                                    f'Please omit "field_path" from the transformation config of tap "{tap_yml["id"]}"'
                                )

            self.logger.info('Finished validating %s', yaml_file)

        validated_config = Config.from_yamls(
            self.config_dir,
            yaml_dir,
            vault_secret,
        )
        validated_config.get_data_diff_definitions()
        validated_config.get_scheduled_job_definitions()
        self.logger.info('Validation successful')

    def import_project(self):
        """
        Take a list of YAML files from a directory and use it as the source to build
        singer compatible json files and organise them into pipeline directory structure
        """
        old_config = self.config.copy()

        # Read the YAML config files and transform/save into singer compatible
        # JSON files in a common directory structure
        config = Config.from_yamls(self.config_dir, self.args.dir, self.args.secret)
        selected_taps_id = self.args.taps.split(',')
        if '*' in selected_taps_id:
            selected_taps_id = ['*']
        data_diff_definitions = config.get_data_diff_definitions(selected_taps_id)
        config.save(selected_taps_id)

        # Activating tap stream selections
        #
        # Run every tap in discovery mode to generate the singer specific
        # properties.json files for the taps. The properties file than
        # updated to replicate only the tables that is defined in the YAML
        # files and to use the required replication methods
        #
        # The tap Discovery mode needs to connect to each source databases and
        # doing that sequentially is slow. For a better performance we do it
        # in parallel.
        self.logger.info('ACTIVATING TAP STREAM SELECTIONS...')
        total_targets = 0
        total_taps = 0
        discover_excs = []
        found_selected_taps = set()
        failed_tap_ids = set()

        # Import every tap from every target
        start_time = datetime.now()
        for target in config.targets.values():
            total_targets += 1
            selected_taps = []

            if selected_taps_id == ['*']:
                total_taps += len(target.get('taps'))
                selected_taps = target.get('taps')
            else:
                for tap in target.get('taps'):
                    if tap['id'] in selected_taps_id:
                        selected_taps.append(tap)
                        found_selected_taps.add(tap['id'])

            with parallel_backend('threading', n_jobs=-1):
                discovery_results = Parallel(verbose=100)(
                    delayed(self._discover_tap)(tap=tap, target=target)
                    for tap in selected_taps
                )

            for tap, error in zip(selected_taps, discovery_results, strict=True):
                if error:
                    self.logger.error('Tap discovery failed: %s', error)
                    discover_excs.append(error)
                    failed_tap_ids.add(tap['id'])

        if selected_taps_id != ['*']:
            total_taps = len(selected_taps_id)
            not_found_taps = set(selected_taps_id) - found_selected_taps
            for tap in not_found_taps:
                error = f'tap "{tap}" not found!'
                self.logger.error('Tap not found in project YAML: %s', tap)
                discover_excs.append(error)

        # reloading the new config
        self.load_config()
        deleted_taps_count = self.cleanup_after_deleted_config(old_config)

        data_diff_sync_failed = False
        historical_scans_pending = 'not configured'
        if config.global_config.get('backend_db'):
            try:
                with DataDiffRepository.from_backend_config(
                    config.global_config['backend_db']
                ) as repository:
                    sync_stats = repository.sync_definitions(
                        data_diff_definitions,
                        selected_taps=selected_taps_id,
                        excluded_taps=failed_tap_ids,
                    )
            except Exception as exc:
                data_diff_sync_failed = True
                historical_scans_pending = 'unavailable'
                self.logger.exception(
                    'Failed to reconcile data-diff definitions: %s', exc
                )
            else:
                historical_scans_pending = sync_stats['historical_scans_pending']
                self.logger.info(
                    'Persisted data-diff definitions: %s',
                    sync_stats,
                )

        end_time = datetime.now()

        # Log summary

        self.logger.info(
            """
            -------------------------------------------------------
            IMPORTING YAML CONFIGS FINISHED
            -------------------------------------------------------
                Total targets to import        : %s
                Total taps to import           : %s
                Taps imported successfully     : %s
                Taps deleted                   : %s
                Taps failed to import          : %s
                Initial data-diff scans pending: %s
                Runtime                        : %s
            -------------------------------------------------------
            """,
            total_targets,
            total_taps,
            total_taps - len(discover_excs),
            deleted_taps_count,
            str(discover_excs),
            historical_scans_pending,
            end_time - start_time,
        )
        if discover_excs or data_diff_sync_failed:
            sys.exit(1)

    def _data_diff_repository(self):
        backend_config = self.config.get('backend_db')
        if not backend_config:
            raise ValueError(
                'PipelineWise config must define backend_db for data-diff operations'
            )
        return DataDiffRepository.from_backend_config(backend_config)

    @staticmethod
    def _print_data_diff_summaries(summaries):
        rows = [
            [
                summary['check']['full_check_name'],
                summary['status'],
                summary.get('slot_status') or '',
                # A check that could not be scheduled has no window to report.
                _iso(summary['window_start']),
                _iso(summary['window_end']),
                str(summary.get('run_id') or ''),
                summary.get('error') or '',
            ]
            for summary in summaries
        ]
        if rows:
            print(
                tabulate(
                    rows,
                    headers=[
                        'Check', 'Status', 'Slot status', 'UTC start',
                        'UTC end', 'Run ID', 'Reason',
                    ],
                )
            )

    def _get_tap_alert_settings(self, target_id: str, tap_id: str) -> Tuple[bool, str]:
        """
        Look up a tap's alert settings from config.json.

        Unlike get_tap() this does not require the tap's connector directory, so it
        works for data-diff commands, which never resolve a single tap.

        Args:
            target_id: ID of the target the tap loads into
            tap_id: ID of the tap

        Returns:
            Tuple of (send_alert, slack_alert_channel). Defaults to (True, None) when
            the tap is not found, so an alert is never silently dropped.
        """
        for target in self.config.get('targets', []):
            if target.get('id') != target_id:
                continue
            for tap in target.get('taps', []):
                if tap.get('id') == tap_id:
                    return (
                        tap.get('send_alert', True),
                        tap.get('slack_alert_channel'),
                    )

        self.logger.warning(
            'Cannot find %s tap in %s target to resolve alert settings, alerting anyway',
            tap_id,
            target_id,
        )
        return True, None

    def _alert_data_diff_failures(self, summaries):
        """
        Send at most one alert per failed check in this invocation.

        Summarize failures with a representative ERROR, or the last FAIL. Keep
        every failed summary for exit-status handling and persisted attempt history.
        """
        failures = [
            summary
            for summary in summaries
            if summary['status'] in FAILED_STATUSES
        ]

        failures_by_check = {}
        for summary in failures:
            check = summary['check']
            key = (check['target_id'], check['tap_id'], check.get('check_id') or check['full_check_name'])
            failures_by_check.setdefault(key, []).append(summary)

        for check_failures in failures_by_check.values():
            summary = next(
                (failure for failure in reversed(check_failures) if failure['status'] == 'ERROR'),
                check_failures[-1],
            )
            check = summary['check']
            send_alert, tap_slack_channel = self._get_tap_alert_settings(
                check['target_id'], check['tap_id']
            )
            if not send_alert:
                continue

            message, details, next_action = format_data_diff_alert(summary, failures=check_failures)
            self.alert_sender.send_to_all_handlers(
                message=message,
                level=BaseAlertHandler.ERROR,
                tap_slack_channel=tap_slack_channel,
                details=details,
                next_action=next_action,
                data_diff=True,
            )

        return failures

    def _alert_data_diff_index_warnings(self, repository, summaries):
        """Send an index warning once for the latest observation of each source table."""
        observations = {}
        for summary in summaries:
            preflight = summary.get('preflight') or {}
            check = summary['check']
            if (
                'index_warning' in preflight
                and summary['status'] != 'SKIPPED'
                and check.get('is_current') is not False
            ):
                observations.setdefault(index_warning_id(check), []).append(summary)

        for table_summaries in observations.values():
            preflight = table_summaries[-1]['preflight']
            if preflight.get('status') != 'PASS' or preflight.get('index_warning') is not True:
                continue
            try:
                for summary in reversed(table_summaries):
                    check = summary['check']
                    send_alert, tap_slack_channel = self._get_tap_alert_settings(check['target_id'], check['tap_id'])
                    if send_alert:
                        break
                else:
                    continue
                with repository.index_warning_notification(check) as notification:
                    if not notification.pending:
                        continue
                    message, details, next_action = format_data_diff_index_warning(check, preflight)
                    delivery = self.alert_sender.send_to_all_handlers(
                        message=message,
                        level=BaseAlertHandler.WARNING,
                        tap_slack_channel=tap_slack_channel,
                        details=details,
                        next_action=next_action,
                        data_diff=True,
                        best_effort=True,
                    )
                    if delivery.get('sent', 0) > 0:
                        notification.mark_sent()
            except Exception as exc:
                self.logger.warning('Cannot send data-diff index warning for %s: %s', check['full_check_name'], exc)

    def list_data_diff_checks(self):
        """List persisted definitions, schedule state, and timestamp coverage."""
        with self._data_diff_repository() as repository:
            checks = repository.list_checks(
                target_id=self.args.target,
                tap_id=self.args.tap,
                include_versioned=self.args.include_versioned,
            )

        if self.args.output_format == 'json':
            print(json.dumps(checks, indent=2, default=str))
            return

        rows = [
            [
                str(check['check_id']),
                check['revision'],
                'yes' if check['is_current'] else 'no',
                check['target_id'],
                check['tap_id'],
                f"{check['source_schema']}.{check['source_table']}",
                ','.join(check['checks']),
                check['source_key_column'],
                check['source_timestamp_column'],
                ','.join(check.get('source_compare_columns', [])),
                check['frequency'],
                check['window_start_seconds'],
                check['window_end_seconds'],
                'yes' if check['initial_full_scan'] else 'no',
                'yes' if check['historical_scan_pending'] else 'no',
                check.get('verified_status') or '',
                _iso(check.get('verified_start')),
                _iso(check.get('verified_end')),
            ]
            for check in checks
        ]
        print(
            tabulate(
                rows,
                headers=[
                    'Check ID', 'Rev', 'Current', 'Target',
                    'Tap', 'Source table', 'Checks', 'Key', 'Timestamp',
                    'Compare columns', 'Frequency', 'Window start (s)',
                    'Window end (s)', 'Full scan', 'Initial scan pending',
                    'Verified status', 'Verified start', 'Verified end',
                ],
            )
        )

    def run_data_diff_checks(self):
        """Run due checks once."""
        target_id = None if getattr(self.args, 'all', False) else self.args.target
        tap_id = None if getattr(self.args, 'all', False) else self.args.tap

        with self._data_diff_repository() as repository:
            summaries = run_due_checks(
                repository,
                RuntimeConnectorConfigLoader(self.config_dir),
                target_id=target_id,
                tap_id=tap_id,
                check_filter=self.args.check,
                force=self.args.force,
            )
            self._alert_data_diff_index_warnings(repository, summaries)

        self._print_data_diff_summaries(summaries)
        if self._alert_data_diff_failures(summaries):
            raise SystemExit(1)

    def rerun_data_diff_check(self):
        """Rerun an exact failed window and preserve linked remediation evidence."""
        with self._data_diff_repository() as repository:
            summary = rerun_failed_check(
                repository,
                RuntimeConnectorConfigLoader(self.config_dir),
                self.args.run_id,
                self.args.remediation_ref,
            )
            self._alert_data_diff_index_warnings(repository, [summary])

        print(
            tabulate(
                [[
                    summary['check']['full_check_name'], summary['status'],
                    summary['attempt'],
                    _iso(summary['window_start']),
                    _iso(summary['window_end']), str(self.args.run_id),
                    str(summary['run_id']), self.args.remediation_ref,
                    summary.get('error') or '',
                ]],
                headers=[
                    'Check', 'Status', 'Attempt', 'UTC start', 'UTC end',
                    'Original run ID', 'Remediation run ID',
                    'Remediation reference', 'Reason',
                ],
            )
        )
        if self._alert_data_diff_failures([summary]):
            raise SystemExit(1)

    def encrypt_string(self):
        """
        Encrypt the supplied string using the provided vault secret
        """
        b_ciphertext = utils.vault_encrypt(self.args.string, self.args.secret)
        yaml_text = utils.vault_format_ciphertext_yaml(b_ciphertext)

        print(yaml_text)
        print('Encryption successful')

    def copy_native_to_iceberg(self):
        """Create or promote a managed Iceberg v3 copy of one native table, or report feasibility."""
        # Local imports avoid a cycle through FastSync state helpers and the CLI package.

        from pipelinewise.cli import native_to_iceberg
        from pipelinewise.fastsync.commons.snowflake_iceberg import (
            SnowflakeConversionQueryAdapter,
        )
        from pipelinewise.fastsync.commons.snowflake_iceberg_converter import (
            SnowflakeNativeToIcebergConverter,
        )

        if self.target['type'] != ConnectorType.TARGET_SNOWFLAKE.value:
            raise PreRunChecksException(
                'copy_native_to_iceberg requires a target-snowflake destination.'
            )

        target_config = utils.load_json(self.target['files']['config'])
        if getattr(self.args, 'preflight_only', False):
            print(self._native_to_iceberg_preflight(target_config))
            return
        # The writers refuse a TEXT/VARIANT change, so every imported tap's classes apply here too.
        writer_types, conflicts = native_to_iceberg.writer_classes_for_table(
            self.args.table, self._imported_tap_targets(target_config),
        )
        converter = SnowflakeNativeToIcebergConverter(
            SnowflakeConversionQueryAdapter(target_config, getattr(self.args, 'conversion_warehouse', None)),
            runtime_dir=self.get_target_dir(self.target['id']),
        )
        # Conflicts refuse the table only after an interrupted cutover has its name back.
        converter.convert(
            self.args.table,
            eventual=self.args.eventual,
            iceberg_version=self.args.iceberg_version,
            writer_types=writer_types,
            refusals=conflicts,
        )

    def _imported_tap_targets(self, target_config: Dict) -> List:
        """Plan the selected streams of every imported tap that writes to this target."""
        from pipelinewise.cli import native_to_iceberg

        targets = []
        for tap in self.target.get('taps', []):
            files = Config.get_connector_files(self.get_tap_dir(self.target['id'], tap['id']))
            catalog = utils.load_json(files['properties'])
            inheritable_config = utils.load_json(files['inheritable_config'])
            if not isinstance(catalog, dict) or not isinstance(inheritable_config, dict):
                continue  # a tap that was never imported writes nothing yet
            fastsync_capable = resolve_fastsync_capabilities(
                tap['type'], self.target['type'], Config.TABLE_FORMAT_ICEBERG,
            ).full_sync
            targets.extend(native_to_iceberg.tap_targets(
                catalog, {**target_config, **inheritable_config}, fastsync_capable,
                transformation_config=utils.load_json(files['transformation']),
            ))
        return targets

    def _native_to_iceberg_preflight(self, target_config: Dict) -> str:
        """Render a read-only conversion report for one tap or one table."""
        from pipelinewise.cli import native_to_iceberg

        blockers = []
        next_steps = []
        conversion_warehouse = getattr(self.args, 'conversion_warehouse', None)
        if hasattr(self, 'tap'):
            conversion = self.tap.get(Config.NATIVE_TO_ICEBERG_CONVERSION) or {}
            conversion_warehouse = conversion_warehouse or conversion.get('conversion_warehouse')
            target_config = self._iceberg_target_config()
            self._catalog_read_mtime_ns = self._file_mtime_ns(self.tap['files']['properties'])
            catalog = utils.load_json(self.tap['files']['properties'])
            self._validate_tap_catalog(catalog, self.tap['files']['properties'])
            fastsync_capable = resolve_fastsync_capabilities(
                self.tap['type'], self.target['type'], Config.TABLE_FORMAT_ICEBERG,
            ).full_sync
            targets = native_to_iceberg.tap_targets(
                catalog, target_config, fastsync_capable,
                transformation_config=utils.load_json(self.tap['files']['transformation']),
            )
            blockers, next_steps = native_to_iceberg.preflight_configuration(target_config, self.tap['type'], catalog)
            blockers += self._stale_catalog_reasons()
            other_writers = self._other_writers(target_config, targets)
        else:
            targets = native_to_iceberg.table_targets(
                self.args.table, self._imported_tap_targets(target_config),
            )
            other_writers = []
        target_config = {**target_config, 'iceberg_version': self.args.iceberg_version}
        reports = native_to_iceberg.preflight_report(
            target_config,
            self.get_target_dir(self.target['id']),
            targets,
            conversion_warehouse,
            other_writers=other_writers,
        )
        return native_to_iceberg.render_preflight_report(
            reports, blockers, self.args.output_format, next_steps,
        )

    def partial_sync_table(self):
        """
        This method calls partial sync if partial_sync_table command is chosen
        """
        try:
            with pidfile.PIDFile(self.tap['files']['pidfile']):
                # Keep the recovery identity's transformation fingerprint the same as run_tap and fast_sync use.
                self._round_mysql_float_conditions(self.tap)

                # this command allows only static values!
                if self.args.start_value:
                    self.args.start_value = f'<S>{self.args.start_value}'
                if self.args.end_value:
                    self.args.end_value = f'<S>{self.args.end_value}'

                self.sync_tables_partial_sync()
        except pidfile.AlreadyRunningError as exc:
            self.logger.error('Another instance of the tap is already running.')
            raise SystemExit(1) from exc

    def sync_tables_partial_sync(self, defined_tables=None):
        """
        Partial Sync Tables
        """

        cons_target_config = None

        # Continue only if tap and target is supported by partial sync
        try:
            self._check_target_table_format_supports_fastsync('partial_sync')

            self._check_supporting_tap_and_target_for_partial_sync()

            tap_id = self.tap['id']
            tap_type = self.tap['type']
            target_id = self.target['id']
            target_type = self.target['type']
            sync_bin = utils.get_partialsync_bin(self.venv_dir, tap_type, target_type)

            self.logger.info(
                'Partial syncing table from %s (%s) to %s (%s)...',
                tap_id,
                tap_type,
                target_id,
                target_type,
            )

            self._check_if_tap_is_enabled()

            self._check_if_complete_tap_configuration(sync_bin, tap_type, target_type)

            if self.args.table != '*':
                self._validate_selected_table_and_column()
                self._check_if_state_exists()
                self.args.drop_target_table = None
            else:
                table_names = []
                table_columns = []
                table_values = []
                table_drop_targets = []
                for table, sync_settings in defined_tables.items():
                    table_names.append(table)
                    table_columns.append(sync_settings['column'])
                    static_value = sync_settings.get('static_value')
                    dynamic_value = sync_settings.get('dynamic_value')
                    if static_value is not None and dynamic_value is not None:
                        raise Exception('It is not allowed to have both dynamic and static values!')
                    if static_value is not None:
                        table_values.append(f'<S>{str(static_value)}')
                    elif dynamic_value is not None:
                        table_values.append(f'<D>{str(dynamic_value)}')

                    table_drop_targets.append(sync_settings.get('drop_target_table'))

                self.args.table = ','.join(table_names)
                self.args.column = ','.join(table_columns)
                self.args.start_value = ','.join(table_values)
                self.args.drop_target_table = ','.join(map(str, table_drop_targets))

            # Generate and run the command to run the tap directly
            tap_config = self.tap['files']['config']
            tap_inheritable_config = self.tap['files']['inheritable_config']
            tap_properties = self.tap['files']['properties']
            tap_state = self.tap['files']['state']
            tap_transformation = self.tap['files']['transformation']
            target_config = self.target['files']['config']

            cons_target_config = self.create_consumable_target_config(
                target_config, tap_inheritable_config
            )

            # Output will be redirected into target and tap specific log directory
            log_dir = self.get_tap_log_dir(target_id, tap_id)
            current_time = datetime.utcnow().strftime('%Y%m%d_%H%M%S')

            self.tap_run_log_file = os.path.join(
                log_dir, f'{target_id}-{tap_id}-{current_time}.partialsync.log'
            )

            # Create parameters as NamedTuples
            tap_params = TapParams(
                tap_id=tap_id,
                type=tap_type,
                bin=self.tap_bin,
                python_bin=self.tap_python_bin,
                config=tap_config,
                properties=tap_properties,
                state=tap_state,
            )

            target_params = TargetParams(
                target_id=target_id,
                type=target_type,
                bin=self.target_bin,
                python_bin=self.target_python_bin,
                config=cons_target_config,
            )

            transform_params = TransformParams(
                bin=self.transform_field_bin,
                config=tap_transformation,
                python_bin=self.transform_field_python_bin,
                tap_id=tap_id,
                target_id=target_id,
            )

            self.run_tap_partialsync(tap=tap_params, target=target_params, transform=transform_params)

        # Delete temp file if there is any
        except commands.RunCommandException as exc:
            self.logger.exception(exc)
            self.send_alert(message=f'Failed to sync tables in {tap_id} tap', exc=exc)
            raise SystemExit(1) from exc
        except PartialSyncNotSupportedTypeException as exc:
            self.logger.error(exc)
            raise SystemExit(1) from exc
        except PreRunChecksException as exc:
            self.logger.error(exc)
            raise SystemExit(1) from exc
        except Exception as exc:
            self.send_alert(message=f'Failed to sync tables in {tap_id} tap', exc=exc)
            self.logger.exception(exc)
            raise exc
        finally:
            if cons_target_config:
                utils.silentremove(cons_target_config)

    def reset_state(self):
        """Reset state file"""
        if self.tap.get('type') == 'tap-postgres':
            state_items_to_update = [('lsn', 1), ]
        elif self.tap.get('type') == 'tap-mysql':
            state_items_to_update = self._get_data_from_switchover_file()
        else:
            self.logger.error('state reset is available only for PostgreSQL taps!')
            raise SystemExit(1)

        for state_item in state_items_to_update:
            self._update_state_file(state_item[0], state_item[1])
            self.logger.info('state file is reset for log based tables!')

    def tap_info(self):
        """Print JSON information for an imported tap under the selected target."""
        target_id = self.args.target
        tap_id = self.args.tap
        targets = self.get_targets()
        tap, target_id = utils.get_tap_target_id(tap_id, target_id, targets)

        if tap.get('type') not in {'tap-mysql', 'tap-postgres', 'tap-yugabyte'}:
            self.logger.error('This command only supports mysql, postgres and yugabyte taps')
            raise SystemExit(1)

        tap_dir = self.get_tap_dir(target_id, tap_id)
        tap_config_path = os.path.join(tap_dir, 'config.json')
        with open(tap_config_path, encoding='utf-8') as tap_config_file:
            tap_config = json.loads(utils.render_env_var_lookups(tap_config_file.read()))

        with open(os.path.join(tap_dir, 'selection.json'), encoding='utf-8') as selection_file:
            selection = json.load(selection_file)
        with open(os.path.join(tap_dir, 'properties.json'), encoding='utf-8') as catalog_file:
            catalog = json.load(catalog_file)
        catalog_streams = catalog['streams']
        discovered_exact_pairs = {
            pair for stream in catalog_streams
            if (pair := _stream_physical_pair(stream)) is not None
        }
        try:
            _check_ambiguous_case_insensitive_selection(
                selection['selection'], discovered_exact_pairs,
            )
        except ValueError as exc:
            self.logger.error('%s', exc)
            raise SystemExit(1) from exc
        matched_streams = []
        missing_streams = []
        for item in selection['selection']:
            stream = next(
                (s for s in catalog_streams if _selection_matches_stream(item, s, discovered_exact_pairs)),
                None,
            )
            if stream is None:
                missing_streams.append(item['tap_stream_id'])
            else:
                matched_streams.append((item, stream))
        if missing_streams:
            self.logger.error(
                'Selected streams are missing from the catalog for %s: %s. '
                'Check the source configuration and selection, then run '
                'pipelinewise discover_tap --tap %s --target %s to refresh the catalog.',
                tap_id, ', '.join(missing_streams), tap_id, target_id,
            )
            raise SystemExit(1)

        selected_tables = {}
        for item, stream in matched_streams:
            table_metadata = next(meta['metadata'] for meta in stream['metadata'] if meta['breadcrumb'] == [])
            schema_name = table_metadata.get('schema-name') or table_metadata['database-name']
            selected_tables.setdefault(schema_name, {})[stream['table_name']] = {
                'replication_method': item.get('replication_method', table_metadata.get('replication-method')),
            }

        tables = [(schema, table) for schema, entries in selected_tables.items() for table in entries]
        details = get_source_table_details(tap['type'], tap_config, tables)
        for (schema, table), metadata in details.items():
            table_info = selected_tables[schema][table]
            table_info.update({
                key: value for key, value in metadata.items() if key not in {'unique_constraints', 'foreign_keys'}
            })
            if metadata.get('primary_key') is not None:
                table_info['primary_key'] = {
                    field: metadata['primary_key'][field] for field in ['name', 'columns']
                }
            if 'indexes' in metadata:
                table_info['indexes'] = [
                    {'name': index['name'], 'columns': [column['name'] for column in index['columns']]}
                    for index in metadata['indexes']
                ]

        tap_information = {
            'tap_information': {
                'tap_id': tap_id,
                'target_id': target_id,
                'tap_type': tap['type'],
                'source_database': tap_config['host'],
                'selected_tables': selected_tables,
            }
        }
        print(json.dumps(tap_information, indent=4))

    def _get_data_from_switchover_file(self):
        new_log_file = None
        new_log_pos = None
        database_url = None
        try:
            with open(self.tap['files']['config'], 'r', encoding='utf-8') as tap_config_file:
                tap_config_content = json.load(tap_config_file)
                database_url = tap_config_content['host']

            with open(self.config.get('switch_over_data_file'), 'r', encoding='utf-8') as switchover_file:
                switchover_content = json.load(switchover_file)
                new_log_file = switchover_content.get(database_url, {}).get('new_binlog_filename')
                new_log_pos = switchover_content.get(database_url, {}).get('new_binlog_position')

        except Exception as exp:
            self.logger.error(str(exp))

        if new_log_file and new_log_pos:
            return [('log_file', new_log_file), ('log_pos', int(new_log_pos))]

        self.logger.error('There is no data for switchover %s!', self.tap['id'])
        raise SystemExit(1)

    def _update_state_file(self, table_property, new_value):
        tap_state = self.tap['files']['state']
        try:
            with open(tap_state, 'r', encoding='utf8') as state_file:
                state_content = json.load(state_file)
                bookmarks = state_content.get('bookmarks')
                for table, properties in bookmarks.items():
                    if table_property in properties:
                        bookmarks[table][table_property] = new_value
                state_content['bookmarks'] = bookmarks

            with open(tap_state, 'w', encoding='utf8') as state_file:
                json.dump(state_content, state_file, indent=4)

        except Exception as exp:
            self.logger.error(exp)
            raise SystemExit(1) from exp

    @staticmethod
    def _remove_not_partial_synced_tables_from_properties(tap_params, not_synced_tables):
        """" Remove partial sync table which are not synced yet from properties """
        with open(tap_params.properties, 'r', encoding='utf8') as properties_temp_file:
            properties_temp = json.load(properties_temp_file)
            streams = properties_temp.get('streams')
            filtered_streams = list(filter(lambda d: d['tap_stream_id'] not in not_synced_tables, streams))
            properties_temp['streams'] = filtered_streams
        with open(tap_params.properties, 'w', encoding='utf8') as properties_temp_file:
            json.dump(properties_temp, properties_temp_file)

    def _reset_state_file_for_partial_sync(self, selected_tables):
        tap_state = self.tap['files']['state']
        try:
            with open(tap_state, 'r', encoding='utf8') as state_file:
                state_content = json.load(state_file)
                bookmarks = state_content.get('bookmarks')
        except Exception:
            bookmarks = None
        if bookmarks:
            selected_partial_sync_tables = set(selected_tables['partial_sync'].keys())
            selected_partial_sync_tables = {sub.replace('.', '-') for sub in selected_partial_sync_tables}
            filtered_bookmarks = dict(filter(lambda k: k[0] not in selected_partial_sync_tables, bookmarks.items()))
            state_content['bookmarks'] = filtered_bookmarks
            with open(tap_state, 'w', encoding='utf8') as state_file:
                json.dump(state_content, state_file, indent=4)

    def _check_supporting_tap_and_target_for_partial_sync(self):
        capabilities = resolve_fastsync_capabilities(
            self.tap['type'],
            self.target['type'],
            self.tap.get('target_table_format'),
        )
        if not capabilities.supports('partial_sync'):
            self._raise_partial_sync_not_supported()

    def _check_target_table_format_supports_fastsync(
        self,
        operation: Optional[FastSyncOperation] = None,
    ):
        """Reject direct FastSync operations absent from the capability policy."""
        capabilities = resolve_fastsync_capabilities(
            self.tap['type'],
            self.target['type'],
            self.tap.get('target_table_format'),
        )
        if capabilities.supports(operation):
            return

        if self.tap.get('target_table_format') == Config.TABLE_FORMAT_ICEBERG:
            raise PreRunChecksException(
                'Snowflake Iceberg FastSync and PartialSync support only '
                'tap-mysql and tap-postgres sources. No target changes were made.'
            )
        if operation == 'partial_sync':
            self._raise_partial_sync_not_supported()
        raise PreRunChecksException(
            f'FastSync is not supported for {self.tap["type"]} to '
            f'{self.target["type"]}. No target changes were made.'
        )

    def _raise_partial_sync_not_supported(self) -> NoReturn:
        raise PartialSyncNotSupportedTypeException(
            f'Error! {self.tap["id"]}({self.tap["type"]})-'
            f'{self.target["id"]}({self.target["type"]}) pair is not '
            'supported for the partial sync!'
        )

    def _check_if_complete_tap_configuration(self, fastsync_bin, tap_type, target_type):
        # Tap exists but configuration not completed
        if not os.path.isfile(fastsync_bin):
            self.logger.error(
                'Table sync function is not implemented from %s datasources to %s type of targets',
                tap_type,
                target_type
            )
            raise SystemExit(1)

    def _check_if_tap_is_enabled(self):
        # Run only if tap enabled
        if not self.tap.get('enabled', False):
            self.logger.info('Tap %s is not enabled.', self.tap['name'])
            raise PreRunChecksException()

    def _check_if_state_exists(self):
        state_file = self.tap['files']['state']
        if os.path.exists(state_file):
            return
        self.logger.error('Could not find state file in "%s"!', state_file)
        raise PreRunChecksException()

    def _validate_selected_table_and_column(self):
        properties = utils.load_json(self.tap['files']['properties'])

        # because self.args.table is in this format <database>.<table_name>
        table_name = self.args.table.split('.')[-1]

        streams = properties['streams']

        table_in_properties = next(
            (item for item in streams if item['table_name'] == table_name), None
        )
        if table_in_properties is None:
            self.logger.error('Not found table "%s" in properties!', self.args.table)
            raise PreRunChecksException()

        self.__check_if_table_is_selected(table_in_properties)

        try:
            column_type = table_in_properties['schema']['properties'][self.args.column]['type']
            if 'boolean' in column_type:
                self.logger.error('column "%s" has invalid type for partial sync!', self.args.column)
                raise PreRunChecksException('Invalid type for partial sync!')
        except KeyError as exp:
            self.logger.error('Not found column "%s" in properties!', self.args.column)
            raise PreRunChecksException() from exp

    def _is_initial_sync_required(
        self, replication_method: str, stream_bookmark: Dict
    ) -> bool:
        """
            Detects if a stream needs initial sync or not.
            Initial sync is required for INCREMENTAL and LOG_BASED tables
            where the state file has no valid bookmark.

            Valid bookmark keys:
              'replication_key_value' key created for INCREMENTAL tables
              'log_pos' key created by MySQL LOG_BASED tables
              'lsn' key created by PostgreSQL LOG_BASED tables
              'modified_since' key created by CSV S3 INCREMENTAL tables
              'token' key created by MongoDB LOG_BASED tables

            FULL_TABLE replication method is taken as initial sync required
        :param replication_method: stream replication method
        :param stream_bookmark: stream state bookmark
        :return: Boolean, True if needs initial sync, False otherwise
        """
        return (
            replication_method == self.FULL_TABLE
            or (
                replication_method == self.INCREMENTAL
                and 'replication_key_value' not in stream_bookmark
                and 'modified_since' not in stream_bookmark
            )
            or (
                replication_method == self.LOG_BASED
                and 'lsn' not in stream_bookmark
                and 'log_file' not in stream_bookmark
                and 'log_pos' not in stream_bookmark
                and 'gtid' not in stream_bookmark
                and 'token' not in stream_bookmark
            )
        )

    def _print_tap_run_summary(self, status, start_time, end_time):
        summary = f"""
-------------------------------------------------------
TAP RUN SUMMARY
-------------------------------------------------------
    Status  : {status}
    Runtime : {end_time - start_time}
-------------------------------------------------------
"""

        # Print summary to stdout
        self.logger.info(summary)

        # Add summary to tap run log file
        if self.tap_run_log_file:
            tap_run_log_file_success = f'{self.tap_run_log_file}.success'
            tap_run_log_file_failed = f'{self.tap_run_log_file}.failed'

            # Find which log file we need to write the summary
            log_file_to_write_summary = None
            if os.path.isfile(tap_run_log_file_success):
                log_file_to_write_summary = tap_run_log_file_success
            elif os.path.isfile(tap_run_log_file_failed):
                log_file_to_write_summary = tap_run_log_file_failed

            # Append the summary to the right log file
            if log_file_to_write_summary:
                with open(log_file_to_write_summary, 'a', encoding='utf-8') as logfile:
                    logfile.write(summary)

    def _run_post_import_tap_checks(
        self, tap: Dict, catalog: Dict, target_id: str
    ) -> List:
        """
        Run post import checks on a tap.

        :param tap: dictionary containing all taps details
        :param catalog: tap properties object
        :param target_id: ID of the target used by the tap
        :return: List of errors. If no error returns an empty list
        """
        errors = []

        error = self.__validate_transformations(
            tap.get('files', {}).get('transformation'), catalog, tap['id'], target_id
        )

        if error:
            errors.append(error)

        streams = catalog.get('streams', catalog)
        errors.extend(_find_selected_stream_id_collisions(streams))

        # Foreach stream (table) in the original properties
        for stream_idx, stream in enumerate(streams):
            # Collect required properties from the properties file
            tap_stream_id = stream.get('tap_stream_id')
            metadata = stream.get('metadata', [])

            # Collect further properties from the tap and target properties
            table_meta = {}
            for meta_idx, meta in enumerate(metadata):
                if isinstance(meta, dict) and len(meta.get('breadcrumb', [])) == 0:
                    table_meta = meta.get('metadata')
                    break

            selected = table_meta.get('selected', False)
            replication_method = table_meta.get('replication-method')
            table_key_properties = table_meta.get('table-key-properties', [])
            primary_key_required = tap.get('primary_key_required', True)

            # Check if primary key is set for INCREMENTAL and LOG_BASED replications
            if (
                selected
                and replication_method in [self.INCREMENTAL, self.LOG_BASED]
                and len(table_key_properties) == 0
                and primary_key_required
            ):
                errors.append(
                    f'No primary key set for {tap_stream_id} stream ({replication_method})'
                )
                break

        return errors

    def _cleanup_tap_state_file(self) -> None:
        tables = self.args.tables
        state_file = self.tap['files']['state']
        if tables:
            self._clean_tables_from_bookmarks_in_state_file(state_file, tables)

    @staticmethod
    def _clean_tables_from_bookmarks_in_state_file(state_file_to_clean: str, tables: str) -> None:
        try:
            with open(state_file_to_clean, 'r+', encoding='UTF-8') as state_file:
                state_data = json.load(state_file)
                bookmarks = state_data.get('bookmarks')
                list_of_tables = tables.split(',')
                if bookmarks:
                    for table_name in list_of_tables:
                        bookmarks.pop(table_name.replace('"', ''), None)

                state_file.seek(0)
                json.dump(state_data, state_file, indent=4)
                state_file.truncate()

        except FileNotFoundError:
            pass
        except json.JSONDecodeError:
            pass

    @staticmethod
    def _get_fixed_name_of_table(stream_id):
        return stream_id.replace('-', '.', 1)

    def _get_sync_tables_setting_from_selection_file(self, tables, replication_method_only='*'):
        replication_method = replication_method_only.upper()
        selection = utils.load_json(self.tap['files']['selection'])
        selection = selection.get('selection')
        all_tables = {'full_sync': [], 'partial_sync': {}}
        tables_list = tables.split(',') if tables else tables
        if tables is None:
            properties_path = self.tap['files']['properties']
            properties = utils.load_json(properties_path)
            self._validate_tap_catalog(properties, properties_path)
            catalog_tables = fastsync_utils.get_tables_from_properties(properties)
        if selection:
            for table in selection:
                selection_pair = _selection_physical_pair(table)
                table_name = (
                    f'{selection_pair[0]}.{selection_pair[1]}'
                    if selection_pair is not None
                    else self._get_fixed_name_of_table(table['tap_stream_id'])
                )
                if tables is None and table_name not in catalog_tables:
                    continue
                if tables_list is None or table_name in tables_list:
                    if replication_method in ['*', table.get('replication_method')]:
                        if table.get('sync_start_from'):
                            all_tables['partial_sync'][table_name] = table['sync_start_from']
                        else:
                            all_tables['full_sync'].append(table_name)
        return all_tables

    def __check_if_table_is_selected(self, table_in_properties):
        table_metadata = table_in_properties.get('metadata', [])
        for metadata in table_metadata:
            metadata_properties = metadata.get('metadata', {})
            selected = metadata_properties.get('selected')
            if selected is True:
                return
            elif selected is False:
                break

        self.logger.error('table "%s" is not selected in properties!', self.args.table)
        raise PreRunChecksException()

    def __validate_transformations(
        self, transformation_file: str, catalog: Dict, tap_id: str, target_id: str
    ) -> Optional[str]:
        """
        Run validation of transformation config
        Args:
            transformation_file: path to transformation config
            catalog: Catalog object
            tap_id: The ID of the tap to which the transformations belong
            target_id: the ID of the target used by the tap

        Returns: error as string
        """
        if transformation_file:

            # create a temp file with the content being the given catalog object
            # we need this file to execute the validation cli command
            temp_catalog_file = utils.create_temp_file(
                dir=self.get_temp_dir(), prefix='properties_', suffix='.json'
            )[1]

            utils.save_json(catalog, temp_catalog_file)

            command = f"""
                {self.transform_field_bin} --validate --config {transformation_file} --catalog {temp_catalog_file}
                """

            if self.profiling_mode:
                dump_file = os.path.join(
                    self.profiling_dir, f'transformation_{tap_id}_{target_id}.pstat'
                )
                command = f'{self.transform_field_python_bin} -m cProfile -o {dump_file} {command}'

            self.logger.debug('Transformation validation command: %s', command)

            result = commands.run_command(command)

            # Get output and errors from command
            returncode, _, stderr = result

            if returncode != 0:
                return stderr

    def cleanup_after_deleted_config(self, old_config: Dict) -> int:
        """
        Running cleanup of all files/folders...etc after yaml config of a target or tap is deleted

        Args:
            old_config: old config dictionary representing targets and their taps

        Returns: Number of deleted taps
        """
        if not old_config:
            return 0

        old_config_dict = {}
        new_config_dict = {}

        for target in old_config.get('targets', []):
            if target['id'] not in old_config_dict:
                old_config_dict[target['id']] = {
                    tap['id']: tap['type']
                    for tap in target['taps']
                }

        for target in self.config.get('targets', []):
            if target['id'] not in new_config_dict:
                new_config_dict[target['id']] = {
                    tap['id']
                    for tap in target['taps']
                }

        deleted_taps_count = 0
        for target_id, taps in old_config_dict.items():

            if target_id not in new_config_dict:
                # target is no longer configured, thus we need to remove all its config and taps tied to it
                self._remove_target_config(target_id, taps)
                deleted_taps_count += len(taps)

            else:
                deleted_tap_ids = set(taps.keys()) - new_config_dict[target_id]

                for deleted_tap_id in deleted_tap_ids:
                    # we have taps whose config was deleted, thus need to clean up their files
                    self._remove_tap_config(deleted_tap_id, target_id, taps[deleted_tap_id])

                deleted_taps_count += len(deleted_tap_ids)

        return deleted_taps_count

    def _remove_tap_config(self, tap_id: str, target_id: str, tap_type: str) -> NoReturn:
        """
        Remove the tap config and do any necessary cleanup.
        Args:
            tap_id: ID of the tap to remove, also matches the name of the folder where the tap config lives.
            target_id:  ID of the target used by this tap.
            tap_type: the type of the tap, e.g: tap-postgres, tap-kafka..etc
        """
        self.logger.info('Deleting tap "%s" config', tap_id)

        if tap_type in ('tap-postgres', 'tap-yugabyte'):
            # drop the slot if it exists
            self.logger.info('Dropping tap "%s" slot on the DB', tap_id)
            tap_config = utils.load_json(Config.get_connector_config_file(
                self.get_tap_dir(target_id, tap_id)
            ))
            if tap_config:
                if tap_type == 'tap-postgres':
                    FastSyncTapPostgres.drop_slot(
                        tap_config,
                        allow_unsupported_version_for_config_removal=True,
                    )
                else:
                    # Slot cleanup runs in-process from the main pipelinewise venv, whose stock
                    # psycopg2-binary rejects the YugabyteDB driver's load balancing options.
                    FastSyncTapYugabyte.drop_slot({
                        key: value
                        for key, value in tap_config.items()
                        if key not in ('load_balance', 'topology_keys')
                    })

        utils.silentremove(self.get_tap_dir(target_id, tap_id))

    def _remove_target_config(self, target_id: str, taps: Dict[str, str]) -> NoReturn:
        """
        Remove all files and config and taps that are tied to the given target.

        Args:
            target_id: ID of the target whose config to remove, also matches the name of the folder where
                said config lives.
            taps: Dictionary of taps using this target, it's a dictionary of tap_id: tap_type
        """
        self.logger.info('Deleting target "%s" config and all its taps', target_id)

        for tap_id, tap_type in taps.items():
            self._remove_tap_config(tap_id, target_id, tap_type)

        utils.silentremove(self.get_target_dir(target_id))

    @staticmethod
    def _quote_char_to_tag(value_string: str) -> str:
        """converting all quote characters to quote tag"""
        if value_string:
            return value_string.replace("'", '<<quote>>')

        return value_string
