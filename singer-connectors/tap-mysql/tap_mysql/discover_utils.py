

import collections
import itertools
import pendulum
import pymysql

from typing import Optional, Dict, Tuple, Set, List
from singer import metadata, Schema, get_logger
from singer.catalog import Catalog, CatalogEntry
from singer.decimal_support import decimal_schema, decimal_sql_type, is_decimal_schema

from tap_mysql.connection import connect_with_backoff, MySQLConnection
from tap_mysql.sync_strategies import common

LOGGER = get_logger('tap_mysql')

Column = collections.namedtuple('Column', [
    "table_schema",
    "table_name",
    "column_name",
    "data_type",
    "character_maximum_length",
    "numeric_precision",
    "numeric_scale",
    "column_type",
    "column_key",
    "is_json_alias"], defaults=[False])

pymysql.converters.conversions[pendulum.DateTime] = pymysql.converters.escape_datetime

STRING_TYPES = {
    'char',
    'enum',
    'set',
    'tinytext',
    'longtext',
    'mediumtext',
    'text',
    'varchar'
}

BYTES_FOR_INTEGER_TYPE = {
    'tinyint': 1,
    'smallint': 2,
    'mediumint': 3,
    'int': 4,
    'bigint': 8
}

BOOL_TYPES = {'bit'}

JSON_TYPES = {'json'}

FLOAT_TYPES = {'float', 'double', 'decimal'}

DATETIME_TYPES = {'datetime', 'timestamp', 'time', 'date'}

BINARY_TYPES = {'binary', 'varbinary'}

BLOB_TYPES = {'tinyblob', 'blob', 'mediumblob', 'longblob'}

YEAR_TYPES = {'year'}

SPATIAL_TYPES = {'geometry', 'point', 'linestring',
                 'polygon', 'multipoint', 'multilinestring',
                 'multipolygon', 'geometrycollection', 'geomcollection'}

# A set of all supported column types listed above
SUPPORTED_COLUMN_TYPES_AGGREGATED = \
    STRING_TYPES \
        .union(FLOAT_TYPES) \
        .union(DATETIME_TYPES) \
        .union(BINARY_TYPES) \
        .union(BLOB_TYPES) \
        .union(YEAR_TYPES) \
        .union(SPATIAL_TYPES) \
        .union(BOOL_TYPES) \
        .union(JSON_TYPES) \
        .union(BYTES_FOR_INTEGER_TYPE.keys())


def is_supported_column_type(column_datatype: str) -> bool:
    """
    Checks if the given sql datatype is supported

    Args:
        column_datatype: Column sql data type from the catalog metadata

    Returns: True if column type is supported, False otherwise
    """
    return column_datatype in SUPPORTED_COLUMN_TYPES_AGGREGATED


def integer_schema(column, inclusion):
    """Build integer constraints, including MySQL's dedicated YEAR domain."""
    result = Schema(type=['null', 'integer'], inclusion=inclusion)
    data_type = column.data_type.lower()
    if data_type in YEAR_TYPES:
        result.format = 'singer.year'
        result.minimum = 0
        result.maximum = 2155
        return result
    bits = BYTES_FOR_INTEGER_TYPE[data_type] * 8
    if 'unsigned' in column.column_type.lower():
        result.minimum = 0
        result.maximum = 2 ** bits - 1
    else:
        result.minimum = 0 - 2 ** (bits - 1)
        result.maximum = 2 ** (bits - 1) - 1
    return result


def mariadb_json_aliases_enabled(config: Dict) -> bool:
    """Return whether resolved MariaDB aliases should use Snowflake JSON semantics."""
    return (
        str(config.get('engine', '')).lower() == 'mariadb'
        and bool(json_discovery_options(config))
    )


def json_discovery_options(config: dict) -> dict[str, object]:
    """Build JSON discovery options for Snowflake and older explicit-v3 runtimes."""
    iceberg_version = config.get('iceberg_version')
    iceberg_v3 = (
        config.get('target_table_format') == 'iceberg'
        and isinstance(iceberg_version, int)
        and iceberg_version == 3
    )
    supported_format = config.get('target_table_format') in (None, 'native') or iceberg_v3
    snowflake_json = config.get('json_target') == 'snowflake' and supported_format
    legacy_iceberg_json = 'json_target' not in config and iceberg_v3
    if not (snowflake_json or legacy_iceberg_json):
        return {}
    engine = str(config.get('engine', '')).lower()
    if engine not in ('mysql', 'mariadb'):
        raise ValueError('Snowflake JSON discovery requires a resolved MySQL or MariaDB source engine.')
    options: dict[str, object] = {'json_discovery_engine': engine}
    if engine == 'mariadb':
        options['detect_json_aliases'] = True
    return options


def should_run_discovery(column_names: Set[str], md_map: Dict[Tuple, Dict]) -> bool:
    """
    Checks if we need to run discovery using a given metadata mapping.

    This function is helpful to refresh a stream schema when we detect a new column while syncing.

    The discovery will run if one of the following conditions are met:
        - one of the given columns is not in the given metadata, ie we know nothing about this column
        - the column is selected by default and its type is among the supported sql types.

    Args:
        column_names: A set of column names as strings
        md_map: a stream metadata as a map, usually you get it by running:
        >> import singer
        >> md_map = singer.metadata.to_map(stream_catalog['metadata'])

    Returns: True if we should run discovery, False otherwise

    """
    LOGGER.debug('should_run_discovery with (%s)...', column_names)

    for column_name in column_names:
        md_properties = md_map.get(('properties', column_name))

        # this column doesn't exists in the metadata so we know nothing about it
        # so will have to run discovery
        if not md_properties:
            LOGGER.debug('Will run discovery because `%s` not in stream metadata', column_name)
            return True

        if md_properties['selected-by-default'] and is_supported_column_type(md_properties['datatype']):
            LOGGER.debug('Will run discovery because `%s` is selected by default and of supported type', column_name)
            return True

    return False


def discover_catalog(
        mysql_conn: MySQLConnection,
        dbs: str = None,
        tables: Optional[str] = None,
        detect_json_aliases: bool = False,
        decimal_target: Optional[str] = None,
        json_discovery_engine: str | None = None):
    """Returns a Catalog describing the structure of the database."""

    if json_discovery_engine is not None and json_discovery_engine not in ('mysql', 'mariadb'):
        raise ValueError('JSON discovery evidence requires a resolved MySQL or MariaDB source engine.')

    if dbs:
        filter_dbs_clause = ",".join([f"'{db_name}'" for db_name in dbs.split(",")])
        table_schema_clause = f"WHERE table_schema IN ({filter_dbs_clause})"
    else:
        table_schema_clause = """
        WHERE table_schema NOT IN (
        'information_schema',
        'performance_schema',
        'mysql',
        'sys'
        )"""

    tables_clause = ''

    if tables is not None and tables != '':
        filter_tables_clause = ",".join([f"'{table_name}'" for table_name in tables.split(",")])
        tables_clause = f" AND table_name IN ({filter_tables_clause})"

    json_alias_projection = ''
    columns_relation = 'information_schema.columns'
    if detect_json_aliases:
        json_alias_projection = """,
                       (c.data_type = 'longtext' AND EXISTS (
                           SELECT 1
                           FROM information_schema.table_constraints AS tc
                           JOIN information_schema.check_constraints AS cc
                             ON cc.constraint_schema = tc.constraint_schema
                            AND cc.constraint_name = tc.constraint_name
                            AND cc.table_name = tc.table_name
                           WHERE tc.table_schema = c.table_schema
                             AND tc.table_name = c.table_name
                             AND tc.constraint_type = 'CHECK'
                             AND LOWER(TRIM(cc.check_clause)) =
                                 CONCAT('json_valid(`',
                                        REPLACE(LOWER(c.column_name), '`', '``'),
                                        '`)')
                       )) AS is_json_alias"""
        columns_relation += ' AS c'

    with connect_with_backoff(mysql_conn) as open_conn:
        with open_conn.cursor() as cur:
            cur.execute(f"""
            SELECT table_schema,
                   table_name,
                   table_type,
                   table_rows
                FROM information_schema.tables
                {table_schema_clause}{tables_clause}
            """)

            table_info = {}

            for (db_name, table, table_type, rows) in cur.fetchall():
                if db_name not in table_info:
                    table_info[db_name] = {}

                table_info[db_name][table] = {
                    'row_count': rows,
                    'is_view': table_type == 'VIEW'
                }

            cur.execute(f"""
                SELECT table_schema,
                       table_name,
                       column_name,
                       data_type,
                       character_maximum_length,
                       numeric_precision,
                       numeric_scale,
                       column_type,
                       column_key{json_alias_projection}
                    FROM {columns_relation}
                    {table_schema_clause}{tables_clause}
                    ORDER BY table_schema, table_name
            """)

            columns = []
            rec = cur.fetchone()
            while rec is not None:
                columns.append(Column(*rec))
                rec = cur.fetchone()

            entries = []
            for (k, cols) in itertools.groupby(columns, lambda c: (c.table_schema, c.table_name)):
                cols = list(cols)
                (table_schema, table_name) = k

                schema = Schema(type='object',
                                properties={c.column_name: schema_for_column(c, decimal_target) for c in cols})
                mdata = create_column_metadata(cols)
                md_map = metadata.to_map(mdata)

                md_map = metadata.write(md_map,
                                        (),
                                        'database-name',
                                        table_schema)
                if json_discovery_engine is not None:
                    md_map = metadata.write(
                        md_map, (), 'mariadb-json-discovery', {'version': 1, 'engine': json_discovery_engine},
                    )

                is_view = table_info[table_schema][table_name]['is_view']

                if table_schema in table_info and table_name in table_info[table_schema]:
                    row_count = table_info[table_schema][table_name].get('row_count')

                    if row_count is not None:
                        md_map = metadata.write(md_map,
                                                (),
                                                'row-count',
                                                row_count)

                    md_map = metadata.write(md_map,
                                            (),
                                            'is-view',
                                            is_view)

                def column_is_key_prop(column, column_schema):
                    return (
                        column.column_key == 'PRI'
                        and column_schema.properties[column.column_name].inclusion != 'unsupported'
                    )

                key_properties = [c.column_name for c in cols if column_is_key_prop(c, schema)]

                if not is_view:
                    md_map = metadata.write(md_map,
                                            (),
                                            'table-key-properties',
                                            key_properties)

                entry = CatalogEntry(
                    table=table_name,
                    stream=table_name,
                    metadata=metadata.to_list(md_map),
                    tap_stream_id=common.generate_tap_stream_id(table_schema, table_name),
                    schema=schema)

                entries.append(entry)

    return Catalog(entries)


def schema_for_column(column, decimal_target=None):
    """Returns the Schema object for the given Column."""

    data_type = column.data_type.lower()
    column_type = column.column_type.lower()

    inclusion = 'available'
    # We want to automatically include all primary key columns
    if column.column_key.lower() == 'pri':
        inclusion = 'automatic'

    result = Schema(inclusion=inclusion)

    if data_type in BOOL_TYPES or column_type.startswith('tinyint(1)'):
        result.type = ['null', 'boolean']

    elif data_type in BYTES_FOR_INTEGER_TYPE or data_type in YEAR_TYPES:
        result = integer_schema(column, inclusion)

    elif data_type == 'decimal' and decimal_target:
        result = Schema.from_dict(decimal_schema(column.numeric_precision, column.numeric_scale))
        result.inclusion = inclusion

    elif data_type in FLOAT_TYPES:
        result.type = ['null', 'number']

        if data_type == 'decimal':
            result.multipleOf = 10 ** (0 - column.numeric_scale)

    elif column.is_json_alias:
        result.type = list(common.MARIADB_JSON_ROOT_TYPES)
        result.format = common.MARIADB_JSON_FORMAT

    elif data_type in JSON_TYPES:
        result.type = ['null', 'object']

    elif data_type in STRING_TYPES:
        result.type = ['null', 'string']
        result.maxLength = column.character_maximum_length

    elif data_type in DATETIME_TYPES:
        result.type = ['null', 'string']

        if data_type == 'time':
            result.format = 'time'
        else:
            result.format = 'date-time'

    elif data_type in BINARY_TYPES or data_type in BLOB_TYPES:
        result.type = ['null', 'string']
        result.format = 'binary'

    elif data_type in SPATIAL_TYPES:
        result.type = ['null', 'object']
        result.format = 'spatial'

    else:
        result = Schema(None,
                        inclusion='unsupported',
                        description=f'Unsupported column type {column_type}')
    return result


def create_column_metadata(cols: List[Column]):
    mdata = {}
    mdata = metadata.write(mdata, (), 'selected-by-default', False)
    for col in cols:
        schema = schema_for_column(col)
        mdata = metadata.write(mdata,
                               ('properties', col.column_name),
                               'selected-by-default', schema.inclusion != 'unsupported')

        mdata = metadata.write(mdata,
                               ('properties', col.column_name),
                               'sql-datatype', col.column_type.lower())

        data_type = 'json' if col.is_json_alias else col.data_type.lower()
        mdata = metadata.write(mdata,
                               ('properties', col.column_name),
                               'datatype', data_type
                               )

    return metadata.to_list(mdata)


def _with_live_column_types(saved_metadata, discovered_metadata, columns):
    """Describe the resolved columns with live discovery's types, keeping all other saved metadata.

    The resolved schema is live, so a saved type can describe an earlier column version: a column altered from
    DOUBLE to FLOAT before rediscovery would keep 'double' and load six-digit FLOAT text.

    Args:
        saved_metadata: Metadata list of the input catalog entry; it is not modified.
        discovered_metadata: Metadata list from live discovery of the same table.
        columns: Column names the resolved schema keeps.

    Returns:
        A new metadata list.
    """
    resolved = {breadcrumb: dict(values) for breadcrumb, values in metadata.to_map(saved_metadata).items()}
    discovered = metadata.to_map(discovered_metadata)
    for column in columns:
        breadcrumb = ('properties', column)
        live = discovered.get(breadcrumb, {})
        if breadcrumb in resolved:
            resolved[breadcrumb].update({key: live[key] for key in ('datatype', 'sql-datatype') if key in live})
        elif live:
            # A column the saved catalog never described, such as a new primary key, has no selection to keep.
            resolved[breadcrumb] = dict(live)
    return metadata.to_list(resolved)


def _build_discovered_stream_index(
    discovered_catalog: Catalog,
) -> tuple[dict[tuple[str, str], CatalogEntry], bool]:
    """Index discovered streams by physical (schema, table) once per catalog resolution."""
    by_pair: dict[tuple[str, str], CatalogEntry] = {}
    for stream in discovered_catalog.streams:
        database_name = common.get_database_name(stream)
        if database_name and stream.table:
            by_pair[(database_name, stream.table)] = stream
    return by_pair, bool(by_pair)


def _find_discovered_stream(
    discovered_catalog: Catalog,
    catalog_entry: CatalogEntry,
    discovered_by_pair: dict[tuple[str, str], CatalogEntry] | None = None,
    has_physical_discovery: bool | None = None,
) -> CatalogEntry | None:
    """Match a selected catalog entry by physical (schema, table) before falling back to tap_stream_id."""
    if discovered_by_pair is None or has_physical_discovery is None:
        discovered_by_pair, has_physical_discovery = _build_discovered_stream_index(discovered_catalog)
    database_name = common.get_database_name(catalog_entry)
    table_name = catalog_entry.table
    if database_name and table_name:
        matched = discovered_by_pair.get((database_name, table_name))
        if matched is not None:
            return matched
        # When live discovery carries physical (schema, table) identity and none match, the selected
        # table does not exist; falling back to tap_stream_id would resolve a colliding sibling table.
        if has_physical_discovery:
            return None
    return discovered_catalog.get_stream(catalog_entry.tap_stream_id)


def resolve_catalog(discovered_catalog, streams_to_sync, decimal_target=None):
    result = Catalog(streams=[])
    discovered_by_pair, has_physical_discovery = _build_discovered_stream_index(discovered_catalog)
    seen_stream_ids: dict[str, tuple[str | None, str | None]] = {}

    # Iterate over the streams in the input catalog and match each one up
    # with the same stream in the discovered catalog.
    for catalog_entry in streams_to_sync:
        catalog_metadata = metadata.to_map(catalog_entry.metadata)
        replication_key = catalog_metadata.get((), {}).get('replication-key')

        discovered_table = _find_discovered_stream(
            discovered_catalog, catalog_entry, discovered_by_pair, has_physical_discovery,
        )
        database_name = common.get_database_name(catalog_entry)

        if not discovered_table:
            LOGGER.warning('Database %s table %s was selected but does not exist',
                           database_name, catalog_entry.table)
            continue

        physical_pair = (database_name, catalog_entry.table)
        prev_pair = seen_stream_ids.get(catalog_entry.tap_stream_id)
        if prev_pair is not None and prev_pair != physical_pair:
            raise ValueError(
                f'Ambiguous tap_stream_id "{catalog_entry.tap_stream_id}" maps to multiple selected tables: '
                f'{prev_pair[0]}.{prev_pair[1]} and {database_name}.{catalog_entry.table}. '
                'Run import_config to refresh selection metadata, remove or rename one of the colliding '
                'tables, or split them into separate taps.'
            )
        seen_stream_ids[catalog_entry.tap_stream_id] = physical_pair

        selected = {k for k, v in catalog_entry.schema.properties.items()
                    if common.property_is_selected(catalog_entry, k) or k == replication_key}

        # These are the columns we need to select
        columns = desired_columns(selected, discovered_table.schema)
        if decimal_target:
            for column in columns:
                column_schema = discovered_table.schema.properties[column].to_dict()
                if is_decimal_schema(column_schema):
                    decimal_sql_type(column_schema, decimal_target)

        result.streams.append(CatalogEntry(
            tap_stream_id=catalog_entry.tap_stream_id,
            metadata=_with_live_column_types(catalog_entry.metadata, discovered_table.metadata, columns),
            stream=catalog_entry.tap_stream_id,
            table=catalog_entry.table,
            schema=Schema(
                type='object',
                properties={col: discovered_table.schema.properties[col]
                            for col in columns}
            )
        ))

    return result


def desired_columns(selected, table_schema) -> Set:
    """
    Return the set of column names we need to include in the SELECT.

    selected - set of column names marked as selected in the input catalog
    table_schema - the most recently discovered Schema for the table
    """
    all_columns = set()
    available = set()
    automatic = set()
    unsupported = set()

    for column, column_schema in table_schema.properties.items():
        all_columns.add(column)
        inclusion = column_schema.inclusion
        if inclusion == 'automatic':
            automatic.add(column)
        elif inclusion == 'available':
            available.add(column)
        elif inclusion == 'unsupported':
            unsupported.add(column)
        else:
            raise Exception(f'Unknown inclusion {inclusion}')

    selected_but_unsupported = selected.intersection(unsupported)
    if selected_but_unsupported:
        LOGGER.warning(
            'Columns %s were selected but are not supported. Skipping them.',
            selected_but_unsupported)

    selected_but_nonexistent = selected.difference(all_columns)
    if selected_but_nonexistent:
        LOGGER.warning(
            'Columns %s were selected but do not exist.',
            selected_but_nonexistent)

    not_selected_but_automatic = automatic.difference(selected)
    if not_selected_but_automatic:
        LOGGER.warning(
            'Columns %s are primary keys but were not selected. Adding them.',
            not_selected_but_automatic)

    return selected.intersection(available).union(automatic)
