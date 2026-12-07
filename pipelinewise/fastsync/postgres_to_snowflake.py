#!/usr/bin/env python3
import os
import sys
import multiprocessing

from argparse import Namespace
from typing import Union
from functools import partial
from datetime import datetime

from ..logger import Logger
from .commons import utils
from .commons import rdbms_to_snowflake
from .commons import snowflake_iceberg_routes as iceberg_routes
from .commons.snowflake_types import SNOWFLAKE_MAX_VARCHAR
from .commons.source_numeric import postgres_decimal_type
from .commons.rdbms_source import RdbmsSnowflakeSource
from .commons.tap_postgres import FastSyncTapPostgres
from .commons.target_snowflake import FastSyncTargetSnowflake
from pipelinewise.utils import (get_tables_size,
                                filter_out_selected_tables,
                                get_maximum_value_from_list_of_dicts, get_schemas_of_tables_set)


LOGGER = Logger().get_logger(__name__)

REQUIRED_CONFIG_KEYS = {
    'tap': [
        'host',
        'port',
        'user',
        'password',
        'dbname',
        'tap_id',  # tap_id is required to generate unique replication slot names
    ],
    'target': [
        'account',
        'dbname',
        'user',
        'private_key',
        'warehouse',
        's3_bucket',
        'stage',
        'file_format',
    ],
}


def tap_type_to_target_type(
    pg_type, _character_length=None, numeric_precision=None, numeric_scale=None, *, is_key=False,
):
    """Data type mapping from Postgres to Snowflake"""
    if pg_type in ('numeric', 'decimal'):
        return postgres_decimal_type(numeric_precision, numeric_scale, 'snowflake', is_key=is_key)
    return {
        'char': SNOWFLAKE_MAX_VARCHAR,
        'character': SNOWFLAKE_MAX_VARCHAR,
        'varchar': SNOWFLAKE_MAX_VARCHAR,
        'character varying': SNOWFLAKE_MAX_VARCHAR,
        'text': SNOWFLAKE_MAX_VARCHAR,
        'bit': 'BOOLEAN',
        'varbit': 'NUMBER',
        'bit varying': 'NUMBER',
        'smallint': 'NUMBER',
        'int': 'NUMBER',
        'integer': 'NUMBER',
        'bigint': 'NUMBER',
        'smallserial': 'NUMBER',
        'serial': 'NUMBER',
        'bigserial': 'NUMBER',
        'double precision': 'FLOAT',
        'real': 'FLOAT',
        'bool': 'BOOLEAN',
        'boolean': 'BOOLEAN',
        'date': 'TIMESTAMP_NTZ',
        'timestamp': 'TIMESTAMP_NTZ',
        'timestamp without time zone': 'TIMESTAMP_NTZ',
        'timestamp with time zone': 'TIMESTAMP_NTZ',
        'time': 'TIME',
        'time without time zone': 'TIME',
        'time with time zone': 'TIME',
        # ARRAY is uppercase, because postgres stores it in this format in information_schema.columns.data_type
        'ARRAY': 'VARIANT',
        'json': 'VARIANT',
        'jsonb': 'VARIANT',
    }.get(pg_type, SNOWFLAKE_MAX_VARCHAR)


def _source_adapter():
    return RdbmsSnowflakeSource.postgres(
        FastSyncTapPostgres, tap_type_to_target_type
    )


def sync_table(table: str, args: Namespace) -> Union[bool, str]:
    """Sync one PostgreSQL table to Snowflake."""
    return rdbms_to_snowflake.sync_table(
        table,
        args,
        _source_adapter(),
        FastSyncTargetSnowflake,
        LOGGER,
        utils,
    )


def get_resync_size_errors(tap_config, tables, maximum_table_size):
    """Check selected FullSync tables before either slot reset or worker loading."""
    if not maximum_table_size or not tables:
        return []
    errors = []
    tap_obj = FastSyncTapPostgres(tap_config, tap_type_to_target_type)
    try:
        for schema in get_schemas_of_tables_set(tables):
            all_tables_in_this_schema = get_tables_size(schema, tap_obj)
            only_selected_tables = filter_out_selected_tables(all_tables_in_this_schema, tables)
            table_with_maximum_size = get_maximum_value_from_list_of_dicts(only_selected_tables, 'table_size')
            if table_with_maximum_size.get('table_size') > float(maximum_table_size):
                errors.append(
                    f're-sync can not be done because size of table '
                    f'`{table_with_maximum_size["table_name"]}` is greater than `{maximum_table_size}`!'
                    f' Use --force argument to force fast_sync!')
    finally:
        tap_obj.close_connection(silent=True)
    return errors


def _selected_log_based_tables(properties) -> set:
    tables = set()
    for stream in properties.get('streams', []):
        table_meta = next((item.get('metadata', {}) for item in stream.get('metadata', [])
                           if isinstance(item, dict) and not item.get('breadcrumb')), {})
        if table_meta.get('selected') and table_meta.get('replication-method') == 'LOG_BASED':
            tables.add(f"{table_meta.get('schema-name')}.{stream.get('table_name', stream['stream'])}")
    return tables


def prepare_standby_replication(args: Namespace) -> None:
    """Create or validate the standby slot once, before any worker reads a bookmark."""
    if not FastSyncTapPostgres.logical_replication_on_standby(args.tap):
        return
    log_based_tables = _selected_log_based_tables(args.properties)
    copied_tables = set(args.tables)
    if not log_based_tables & copied_tables:
        return
    state = utils.load_json(args.state) if args.state and os.path.exists(args.state) else {}
    # Bookmarks of tables copied now are replaced; the others must still be continuable from the slot.
    saved_lsns = [
        bookmark['lsn'] for stream_id, bookmark in (state.get('bookmarks') or {}).items()
        if stream_id.replace('-', '.', 1) in log_based_tables - copied_tables
        and isinstance(bookmark, dict) and type(bookmark.get('lsn')) is int
    ]
    FastSyncTapPostgres.prepare_standby_replication(
        args.tap, sorted(log_based_tables & copied_tables), min(saved_lsns, default=None))


def main_impl():
    """Main sync logic"""
    args = utils.parse_args(REQUIRED_CONFIG_KEYS)
    iceberg_routes.validate_route_config(args.target)
    pool_size = utils.get_pool_size(args.tap)
    start_time = datetime.now()

    # Log start info
    LOGGER.info(
        """
        -------------------------------------------------------
        STARTING SYNC
        -------------------------------------------------------
            Tables selected to sync        : %s
            Total tables selected to sync  : %s
            Pool size                      : %s
        -------------------------------------------------------
        """,
        args.tables,
        len(args.tables),
        pool_size,
    )

    table_sync_excs = get_resync_size_errors(args.tap, args.tables, args.autoresync_size)

    # Start loading tables in parallel in spawning processes
    if not table_sync_excs:
        prepare_standby_replication(args)
        with multiprocessing.Pool(pool_size) as proc:
            table_sync_excs = list(
                filter(
                    lambda x: not isinstance(x, bool),
                    proc.map(partial(sync_table, args=args), args.tables),
                )
            )

    # Log summary
    end_time = datetime.now()
    LOGGER.info(
        """
        -------------------------------------------------------
        SYNC FINISHED - SUMMARY
        -------------------------------------------------------
            Total tables selected to sync  : %s
            Tables loaded successfully     : %s
            Exceptions during table sync   : %s

            Pool size                      : %s
            Runtime                        : %s
        -------------------------------------------------------
        """,
        len(args.tables),
        len(args.tables) - len(table_sync_excs),
        str(table_sync_excs),
        pool_size,
        end_time - start_time,
    )

    if len(table_sync_excs) > 0:
        sys.exit(1)


def main():
    """Main entry point"""
    try:
        main_impl()
    except Exception as exc:
        LOGGER.critical(exc)
        raise exc
