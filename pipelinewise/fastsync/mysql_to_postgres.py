#!/usr/bin/env python3
import os
import sys
from functools import partial
from argparse import Namespace
import multiprocessing
from typing import Union

from datetime import datetime
from ..logger import Logger
from .commons import utils
from .commons.tap_mysql import (
    FastSyncTapMySql,
    install_mysql_sync_signal_handlers,
    install_mysql_worker_signal_handlers,
)
from .commons.target_postgres import FastSyncTargetPostgres
from .commons.source_numeric import mysql_decimal_type

LOGGER = Logger().get_logger(__name__)

REQUIRED_CONFIG_KEYS = {
    'tap': ['host', 'port', 'user', 'password'],
    'target': ['host', 'port', 'user', 'password'],
}

LOCK = multiprocessing.Lock()


def tap_type_to_target_type(mysql_type, mysql_column_type, *, is_key=False, postgres_version=None):
    """Data type mapping from MySQL to Postgres"""
    if mysql_type in ('decimal', 'numeric'):
        return mysql_decimal_type(mysql_column_type, 'postgres', is_key=is_key, postgres_version=postgres_version)
    is_unsigned = bool(mysql_column_type and 'unsigned' in mysql_column_type.lower())
    return {
        'char': 'CHARACTER VARYING',
        'varchar': 'CHARACTER VARYING',
        'binary': 'CHARACTER VARYING',
        'varbinary': 'CHARACTER VARYING',
        'blob': 'CHARACTER VARYING',
        'tinyblob': 'CHARACTER VARYING',
        'mediumblob': 'CHARACTER VARYING',
        'longblob': 'CHARACTER VARYING',
        'geometry': 'JSONB',
        'point': 'JSONB',
        'linestring': 'JSONB',
        'polygon': 'JSONB',
        'multipoint': 'JSONB',
        'multilinestring': 'JSONB',
        'multipolygon': 'JSONB',
        'geometrycollection': 'JSONB',
        'geomcollection': 'JSONB',
        'text': 'CHARACTER VARYING',
        'tinytext': 'CHARACTER VARYING',
        'mediumtext': 'CHARACTER VARYING',
        'longtext': 'CHARACTER VARYING',
        'enum': 'CHARACTER VARYING',
        'int': 'BIGINT NULL' if is_unsigned else 'INTEGER NULL',
        'tinyint': 'BOOLEAN'
        if mysql_column_type and mysql_column_type.startswith('tinyint(1)')
        else 'SMALLINT NULL',
        'smallint': 'INTEGER NULL' if is_unsigned else 'SMALLINT NULL',
        'mediumint': 'INTEGER NULL',
        'bigint': 'CHARACTER VARYING' if is_unsigned else 'BIGINT NULL',
        'bit': 'BOOLEAN',
        'double': 'DOUBLE PRECISION',
        'float': 'DOUBLE PRECISION',
        'bool': 'BOOLEAN',
        'boolean': 'BOOLEAN',
        'date': 'TIMESTAMP WITHOUT TIME ZONE',
        'datetime': 'TIMESTAMP WITHOUT TIME ZONE',
        'timestamp': 'TIMESTAMP WITHOUT TIME ZONE',
        'time': 'TIME WITHOUT TIME ZONE',
        'json': 'JSONB',
        'year': 'SMALLINT NULL',
    }.get(
        mysql_type,
        'CHARACTER VARYING',
    )


def sync_table(table: str, args: Namespace) -> Union[bool, str]:
    """Sync one table"""
    mysql = FastSyncTapMySql(args.tap, tap_type_to_target_type)
    postgres = FastSyncTargetPostgres(args.target, args.transform)

    try:
        filename = utils.gen_export_filename(
            tap_id=args.target.get('tap_id'), table=table
        )
        filepath = os.path.join(args.temp_dir, filename)
        target_schema = utils.get_target_schema(args.target, table)

        # Open connections
        mysql.open_connections()

        # Get bookmark - Binlog position or Incremental Key value
        bookmark = utils.get_bookmark_for_table(table, args.properties, mysql)

        # Exporting table data, get table definitions and close connection to avoid timeouts
        mysql.copy_table(table, filepath)
        postgres_types = mysql.map_column_types_to_target(table)

        mysql.close_connections()

        size_bytes = os.path.getsize(filepath)
        postgres_columns = postgres_types.get('columns', [])
        primary_key = postgres_types.get('primary_key')

        # Creating temp table in Postgres
        postgres.drop_table(target_schema, table, is_temporary=True)
        postgres.create_table(
            target_schema, table, postgres_columns, primary_key, is_temporary=True
        )

        # Load into Postgres table
        postgres.copy_to_table(
            filepath, target_schema, table, size_bytes, is_temporary=True
        )
        os.remove(filepath)

        # Obfuscate columns
        postgres.obfuscate_columns(target_schema, table, is_temporary=True)

        # Create target table and swap with the temp table in Postgres
        postgres.swap_tables(target_schema, table)

        # Save bookmark to singer state file
        # Lock to ensure that only one process writes the same state file at a time
        LOCK.acquire()
        try:
            utils.save_state_file(args.state, table, bookmark)
        finally:
            LOCK.release()

        # Table loaded, grant select on all tables in target schema
        grantees = utils.get_grantees(args.target, table)
        utils.grant_privilege(target_schema, grantees, postgres.grant_usage_on_schema)
        utils.grant_privilege(target_schema, grantees, postgres.grant_select_on_schema)

        return True

    except Exception as exc:
        LOGGER.exception(exc)
        return '{}: {}'.format(table, exc)

    finally:
        # try closing connections again just in case, silence errors
        mysql.close_connections(silent=True)


def main_impl():
    """Main sync logic"""
    args = utils.parse_args(REQUIRED_CONFIG_KEYS)
    pool_size = utils.get_pool_size(args.tap)
    start_time = datetime.now()
    table_sync_excs = []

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

    # Create target schemas sequentially, Postgres doesn't like it running in parallel
    postgres_target = FastSyncTargetPostgres(args.target, args.transform)
    postgres_target.create_schemas(args.tables)

    # Start loading tables in parallel in spawning processes
    with multiprocessing.Pool(
        pool_size, initializer=install_mysql_worker_signal_handlers
    ) as proc:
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
    install_mysql_sync_signal_handlers()
    try:
        main_impl()
    except Exception as exc:
        LOGGER.critical(exc)
        raise exc
