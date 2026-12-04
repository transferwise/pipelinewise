import argparse
import copy
import psycopg2
import psycopg2.extensions
import singer

from singer import utils, metadata, get_bookmark
from singer.catalog import Catalog

import tap_yugabyte.db as post_db
import tap_yugabyte.sync_strategies.common as sync_common

from tap_yugabyte import keyset
from tap_yugabyte.final_feedback import FinalFeedbackCoordinator, FinalFeedbackError, parse_hold_seconds

from tap_yugabyte.sync_strategies import logical_replication
from tap_yugabyte.sync_strategies import full_table
from tap_yugabyte.sync_strategies import incremental
from tap_yugabyte.discovery_utils import discover_db
from tap_yugabyte.stream_utils import (
    dump_catalog, clear_state_on_replication_change,
    is_selected_via_metadata, refresh_streams_schema, any_logical_streams)

LOGGER = singer.get_logger('tap_yugabyte')

REQUIRED_CONFIG_KEYS = [
    'dbname',
    'host',
    'port',
    'user',
    'password'
]


def parse_keyset_buckets(value):
    """Return the configured keyset bucket count as an int, rejecting values no bucket index can serve.

    The count is interpolated into scan SQL, so anything but a whole number is refused rather than coerced.
    """
    try:
        buckets = int(str(value))
    except ValueError:
        raise ValueError(f'keyset_buckets must be a whole number, got {value!r}') from None

    if not keyset.BUCKETS_MIN <= buckets <= keyset.BUCKETS_MAX:
        raise ValueError(f'keyset_buckets must be between {keyset.BUCKETS_MIN} and {keyset.BUCKETS_MAX}, '
                         f'got {buckets}')
    return buckets


def do_discovery(conn_config):
    """
    Run discovery mode to find all potential streams in the db cluster
    Args:
        conn_config: DB connection config

    Returns: list of discovered streams
    """
    with post_db.open_connection(conn_config) as conn:
        LOGGER.info("Discovering db %s", conn_config['dbname'])
        discovery_options = (
            {'decimal_target': conn_config['decimal_target']} if conn_config.get('decimal_target') else {}
        )
        streams = discover_db(conn, conn_config.get('filter_schemas'), **discovery_options)

    if len(streams) == 0:
        raise RuntimeError('0 tables were discovered across the entire cluster')

    dump_catalog(streams)
    return streams


def do_sync_full_table(conn_config, stream, state, desired_columns, md_map):
    """Run a FULL_TABLE sync for one stream."""
    LOGGER.info("Stream %s is using full_table replication", stream['tap_stream_id'])
    sync_common.send_schema_message(stream, [])
    if md_map.get((), {}).get('is-view'):
        state = full_table.sync_view(conn_config, stream, state, desired_columns, md_map)
    else:
        state = full_table.sync_table(conn_config, stream, state, desired_columns, md_map)
    return state


def do_sync_incremental(conn_config, stream, state, desired_columns, md_map):
    """Run an INCREMENTAL sync for one stream."""
    replication_key = md_map.get((), {}).get('replication-key')
    LOGGER.info("Stream %s is using incremental replication with replication key %s",
                stream['tap_stream_id'],
                replication_key)

    stream_state = state.get('bookmarks', {}).get(stream['tap_stream_id'])
    illegal_bk_keys = set(stream_state.keys()).difference(
        {'replication_key', 'replication_key_value', 'version', 'last_replication_method'})
    if len(illegal_bk_keys) != 0:
        raise Exception(f"invalid keys found in state: {illegal_bk_keys}")

    state = singer.write_bookmark(state, stream['tap_stream_id'], 'replication_key', replication_key)

    sync_common.send_schema_message(stream, [replication_key])
    state = incremental.sync_table(conn_config, stream, state, desired_columns, md_map)

    return state


def ensure_log_based_replica_identity(conn_config, streams, default_replication_method):
    """Reject LOG_BASED tables whose replica identity cannot replicate to the target.

    NOTHING streams no updates and deletes without key values. On PostgreSQL targets, YugabyteDB's default CHANGE
    streams only the changed columns of an update, and target-postgres writes NULL into the others.
    """
    tables = []
    for stream in streams:
        stream_md = metadata.to_map(stream['metadata']).get((), {})
        if stream_md.get('replication-method', default_replication_method) == 'LOG_BASED' \
                and not stream_md.get('is-view'):
            tables.append((stream_md.get('schema-name'), stream['table_name']))
    if not tables:
        return

    # PipelineWise sets decimal_target to the target type for PostgreSQL and Snowflake targets.
    postgres_target = conn_config.get('decimal_target') == 'postgres'
    with post_db.open_connection(conn_config) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT n.nspname, c.relname, c.relreplident FROM pg_class c '
                'JOIN pg_namespace n ON n.oid = c.relnamespace '
                "WHERE c.relreplident IN ('n', 'c') AND (n.nspname, c.relname) IN %s ORDER BY 1, 2",
                (tuple(tables),),
            )
            rows = cur.fetchall()
    nothing = [f'{schema_name}.{table_name}' for schema_name, table_name, identity in rows if identity == 'n']
    if nothing:
        allowed = 'DEFAULT or FULL' if postgres_target else 'DEFAULT, FULL or CHANGE'
        raise Exception(
            f'LOG_BASED replication cannot use REPLICA IDENTITY NOTHING: {", ".join(nothing)}. '
            f'Set REPLICA IDENTITY {allowed}, then rerun the unfiltered fast_sync '
            'so the replication slot is recreated with the new identity.'
        )
    change = [f'{schema_name}.{table_name}' for schema_name, table_name, identity in rows if identity == 'c']
    if postgres_target and change:
        raise Exception(
            f'LOG_BASED replication to PostgreSQL cannot use REPLICA IDENTITY CHANGE: {", ".join(change)}. '
            'CHANGE streams only the changed columns of an update, and the target would write NULL into '
            'the rest. Set REPLICA IDENTITY DEFAULT, then rerun the unfiltered fast_sync '
            'so the replication slot is recreated with the new identity.'
        )


def sync_method_for_streams(streams, state, default_replication_method):
    """
    Determines the replication method of each stream
    """
    lookup = {}
    traditional_streams = []
    logical_streams = []

    for stream in streams:
        stream_metadata = metadata.to_map(stream['metadata'])
        replication_method = stream_metadata.get((), {}).get('replication-method', default_replication_method)
        replication_key = stream_metadata.get((), {}).get('replication-key')

        state = clear_state_on_replication_change(state, stream['tap_stream_id'], replication_key, replication_method)

        if replication_method not in {'LOG_BASED', 'FULL_TABLE', 'INCREMENTAL'}:
            raise Exception(f"Unrecognized replication_method {replication_method}")

        md_map = metadata.to_map(stream['metadata'])
        desired_columns = [c for c in stream['schema']['properties'].keys() if
                           sync_common.should_sync_column(md_map, c)]
        desired_columns.sort()

        if len(desired_columns) == 0:
            LOGGER.warning('There are no columns selected for stream %s, skipping it', stream['tap_stream_id'])
            continue

        if replication_method == 'LOG_BASED' and stream_metadata.get((), {}).get('is-view'):
            raise Exception(f'Logical Replication is NOT supported for views. '
                            f'Please change the replication method for {stream["tap_stream_id"]}')

        if replication_method == 'FULL_TABLE':
            lookup[stream['tap_stream_id']] = 'full'
            traditional_streams.append(stream)
        elif replication_method == 'INCREMENTAL':
            lookup[stream['tap_stream_id']] = 'incremental'
            traditional_streams.append(stream)

        elif get_bookmark(state, stream['tap_stream_id'], 'bootstrap_in_progress') and \
                get_bookmark(state, stream['tap_stream_id'], 'lsn'):
            # finishing previously interrupted full-table (first stage of logical replication)
            lookup[stream['tap_stream_id']] = 'logical_initial_interrupted'
            traditional_streams.append(stream)

        # inconsistent state
        elif get_bookmark(state, stream['tap_stream_id'], 'bootstrap_in_progress') and \
                not get_bookmark(state, stream['tap_stream_id'], 'lsn'):
            raise Exception(
                "bootstrap_in_progress found in state implying full-table replication but no lsn is present")

        elif not get_bookmark(state, stream['tap_stream_id'], 'bootstrap_in_progress') and \
                not get_bookmark(state, stream['tap_stream_id'], 'lsn'):
            # initial full-table phase of logical replication
            lookup[stream['tap_stream_id']] = 'logical_initial'
            traditional_streams.append(stream)

        else:  # no bootstrap_in_progress but we have an lsn
            # initial stage of logical replication(full-table) has been completed. moving onto pure logical replication
            lookup[stream['tap_stream_id']] = 'pure_logical'
            logical_streams.append(stream)

    return lookup, traditional_streams, logical_streams


def register_type_adapters(conn_config):
    """Register psycopg2 array typecasters for types it would otherwise return as raw '{...}' text.

    Args:
        conn_config: Connection config used to look up the array type OIDs.
    """
    array_oids = []
    with post_db.open_connection(conn_config) as conn:
        with conn.cursor() as cur:
            for type_name in ('citext', 'bit', 'uuid', 'money'):
                cur.execute('SELECT typarray FROM pg_type WHERE typname = %s', (type_name,))
                row = cur.fetchone()
                # citext is an extension type, so it is absent unless the extension is installed.
                if row:
                    array_oids.append((row[0], f'{type_name.upper()}[]'))

            cur.execute('SELECT DISTINCT t.typarray FROM pg_type t JOIN pg_enum e ON t.oid = e.enumtypid')
            array_oids.extend((row[0], f'ENUM_{row[0]}[]') for row in cur.fetchall())

    for oid, name in array_oids:
        psycopg2.extensions.register_type(psycopg2.extensions.new_array_type((oid,), name, psycopg2.STRING))


def sync_traditional_stream(conn_config, stream, state, sync_method, end_lsn):
    """
    Sync INCREMENTAL and FULL_TABLE streams, and the full-table bootstrap stage of LOG_BASED streams
    """
    LOGGER.info("Beginning sync of stream(%s) with sync method(%s)", stream['tap_stream_id'], sync_method)
    md_map = metadata.to_map(stream['metadata'])
    desired_columns = [c for c in stream['schema']['properties'].keys() if sync_common.should_sync_column(md_map, c)]
    desired_columns.sort()

    if len(desired_columns) == 0:
        LOGGER.warning('There are no columns selected for stream %s, skipping it', stream['tap_stream_id'])
        return state

    register_type_adapters(conn_config)

    if sync_method == 'full':
        state = singer.set_currently_syncing(state, stream['tap_stream_id'])
        state = do_sync_full_table(conn_config, stream, state, desired_columns, md_map)
    elif sync_method == 'incremental':
        state = singer.set_currently_syncing(state, stream['tap_stream_id'])
        state = do_sync_incremental(conn_config, stream, state, desired_columns, md_map)
    elif sync_method == 'logical_initial':
        state = singer.set_currently_syncing(state, stream['tap_stream_id'])
        LOGGER.info("Performing initial full table sync")
        state = singer.write_bookmark(state, stream['tap_stream_id'], 'lsn', end_lsn)
        state = singer.write_bookmark(state, stream['tap_stream_id'], 'bootstrap_in_progress', True)

        sync_common.send_schema_message(stream, [])
        state = full_table.sync_table(conn_config, stream, state, desired_columns, md_map)
        state = singer.write_bookmark(state, stream['tap_stream_id'], 'bootstrap_in_progress', None)
    elif sync_method == 'logical_initial_interrupted':
        state = singer.set_currently_syncing(state, stream['tap_stream_id'])
        LOGGER.info("Initial stage of full table sync was interrupted. resuming...")
        sync_common.send_schema_message(stream, [])
        state = full_table.sync_table(conn_config, stream, state, desired_columns, md_map)
        state = singer.write_bookmark(state, stream['tap_stream_id'], 'bootstrap_in_progress', None)
    else:
        raise Exception(f"unknown sync method {sync_method} for stream {stream['tap_stream_id']}")

    state = singer.set_currently_syncing(state, None)
    singer.write_message(singer.StateMessage(value=copy.deepcopy(state)))
    return state


def sync_logical_streams(conn_config, logical_streams, state, end_lsn, state_file,
                         final_feedback: FinalFeedbackCoordinator | None = None):
    """
    Sync streams that use LOG_BASED method
    """
    if logical_streams:
        LOGGER.info("Pure Logical Replication upto lsn %s for (%s)", end_lsn,
                    [s['tap_stream_id'] for s in logical_streams])

        logical_streams = [logical_replication.add_automatic_properties(
            s, conn_config.get('debug_lsn', False)) for s in logical_streams]

        # Remove LOG_BASED stream bookmarks from state if it has been de-selected
        # This is to avoid sending very old starting and flushing positions to source
        selected_streams = set()
        for stream in logical_streams:
            selected_streams.add(stream['tap_stream_id'])

        new_state = dict(currently_syncing=state['currently_syncing'], bookmarks={})

        for stream, bookmark in state['bookmarks'].items():
            if bookmark == {} or bookmark.get('last_replication_method') != 'LOG_BASED' or stream in selected_streams:
                new_state['bookmarks'][stream] = bookmark
        state = new_state

        feedback_options = {'final_feedback': final_feedback} if final_feedback is not None else {}
        state = logical_replication.sync_tables(
            conn_config,
            logical_streams,
            state,
            end_lsn,
            state_file,
            **feedback_options,
        )

    return state


def do_sync(conn_config, catalog, default_replication_method, state, state_file=None,
            final_feedback: FinalFeedbackCoordinator | None = None):
    """
    Orchestrates sync of all streams
    """
    currently_syncing = singer.get_currently_syncing(state)
    streams = list(filter(is_selected_via_metadata, catalog['streams']))
    streams.sort(key=lambda s: s['tap_stream_id'])
    LOGGER.info("Selected streams: %s ", [s['tap_stream_id'] for s in streams])
    if any_logical_streams(streams, default_replication_method):
        logical_replication.ensure_replication_port(conn_config)
        ensure_log_based_replica_identity(conn_config, streams, default_replication_method)
        # Use of logical replication requires fetching an lsn
        end_lsn = logical_replication.fetch_current_lsn(conn_config)
        LOGGER.debug("end_lsn = %s ", end_lsn)
    else:
        end_lsn = None

    refresh_streams_schema(conn_config, streams)

    sync_method_lookup, traditional_streams, logical_streams = \
        sync_method_for_streams(streams, state, default_replication_method)

    if currently_syncing:
        LOGGER.debug("Found currently_syncing: %s", currently_syncing)

        currently_syncing_stream = list(filter(lambda s: s['tap_stream_id'] == currently_syncing, traditional_streams))

        if not currently_syncing_stream:
            LOGGER.warning("unable to locate currently_syncing(%s) amongst selected traditional streams(%s). "
                           "Will ignore",
                           currently_syncing,
                           {s['tap_stream_id'] for s in traditional_streams})

        other_streams = list(filter(lambda s: s['tap_stream_id'] != currently_syncing, traditional_streams))
        traditional_streams = currently_syncing_stream + other_streams
    else:
        LOGGER.info("No streams marked as currently_syncing in state file")

    for stream in traditional_streams:
        state = sync_traditional_stream(conn_config,
                                        stream,
                                        state,
                                        sync_method_lookup[stream['tap_stream_id']],
                                        end_lsn)

    if logical_streams:
        # Bootstrap scans can take hours; a fresh boundary lets this run drain the changes made meanwhile.
        logical_end_lsn = logical_replication.fetch_current_lsn(conn_config)
        feedback_options = {'final_feedback': final_feedback} if final_feedback is not None else {}
        state = sync_logical_streams(
            conn_config,
            logical_streams,
            state,
            logical_end_lsn,
            state_file,
            **feedback_options,
        )
    return state


def parse_args(required_config_keys):
    # fork function to be able to grab path of state file
    """Parse standard command-line args.

    Parses the command-line arguments mentioned in the SPEC and the
    BEST_PRACTICES documents:

    -c,--config     config file
    -s,--state      state file
    -d,--discover   Run in discover mode
    -p,--properties Properties file: DEPRECATED, please use --catalog instead
    --catalog       Catalog file

    Returns the parsed args object from argparse. For each argument that
    point to JSON files (config, state, properties), we will automatically
    load and parse the JSON file."""
    parser = argparse.ArgumentParser()

    parser.add_argument(
        '-c', '--config',
        help='Config file',
        required=True)

    parser.add_argument(
        '-s', '--state',
        help='state file')

    parser.add_argument(
        '-p', '--properties',
        help='Property selections: DEPRECATED, Please use --catalog instead')

    parser.add_argument(
        '--catalog',
        help='Catalog file')

    parser.add_argument(
        '-d', '--discover',
        action='store_true',
        help='Do schema discovery')

    args = parser.parse_args()
    if args.config:
        setattr(args, 'config_path', args.config)
        args.config = utils.load_json(args.config)
    if args.state:
        setattr(args, 'state_path', args.state)
        args.state_file = args.state
        args.state = utils.load_json(args.state)
    else:
        args.state_file = None
        args.state = {}
    if args.properties:
        setattr(args, 'properties_path', args.properties)
        args.properties = utils.load_json(args.properties)
    if args.catalog:
        setattr(args, 'catalog_path', args.catalog)
        args.catalog = Catalog.load(args.catalog)

    utils.check_config(args.config, required_config_keys)

    return args


def main_impl():
    """
    Main method
    """
    args = parse_args(REQUIRED_CONFIG_KEYS)

    limit = args.config.get('limit')
    conn_config = {
        # Required config keys
        'host': args.config['host'],
        'user': args.config['user'],
        'password': args.config['password'],
        'port': args.config['port'],
        'dbname': args.config['dbname'],

        # Optional config keys
        'tap_id': args.config.get('tap_id'),
        'filter_schemas': args.config.get('filter_schemas'),
        'load_balance': args.config.get('load_balance'),
        'topology_keys': args.config.get('topology_keys'),
        'debug_lsn': args.config.get('debug_lsn') == 'true',
        'max_run_seconds': args.config.get('max_run_seconds', 43200),
        'break_at_end_lsn': args.config.get('break_at_end_lsn', True),
        'logical_poll_total_seconds': float(args.config.get('logical_poll_total_seconds', 300)),
        'final_feedback_hold_seconds': parse_hold_seconds(args.config.get('final_feedback_hold_seconds')),
        'limit': int(limit) if limit else None
    }
    if args.config.get('keyset_buckets') is not None:
        conn_config['keyset_buckets'] = parse_keyset_buckets(args.config['keyset_buckets'])

    if args.config.get('decimal_target'):
        conn_config['decimal_target'] = args.config['decimal_target']

    if args.config.get('ssl') == 'true':
        conn_config['sslmode'] = 'require'

    post_db.CURSOR_ITER_SIZE = int(args.config.get('itersize', post_db.CURSOR_ITER_SIZE))

    if args.discover:
        do_discovery(conn_config)
    elif args.properties or args.catalog:
        state = args.state
        state_file = args.state_file
        final_feedback = FinalFeedbackCoordinator.from_environment(
            state_file, hold_seconds=conn_config['final_feedback_hold_seconds'])
        feedback_options = {'final_feedback': final_feedback} if final_feedback is not None else {}
        try:
            do_sync(conn_config, args.catalog.to_dict() if args.catalog else args.properties,
                    args.config.get('default_replication_method'), state, state_file, **feedback_options)
            if final_feedback is not None:
                try:
                    final_feedback.finish()
                except FinalFeedbackError as exc:
                    # Durable target state is unchanged, so an unconfirmed acknowledgement only repeats the
                    # previous lifecycle. A failed target still fails the pipeline through its own exit status.
                    LOGGER.warning('%s. The next run resumes from the durable target state.', exc)
        finally:
            if final_feedback is not None:
                final_feedback.close()
    else:
        LOGGER.info("No properties were selected")


def main():
    """
    main
    """
    try:
        main_impl()
    except Exception as exc:
        LOGGER.critical(exc)
        raise exc
