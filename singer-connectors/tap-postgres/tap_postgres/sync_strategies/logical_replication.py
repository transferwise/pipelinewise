import datetime
import pytz
import decimal
import psycopg2
import copy
import json
import re
import singer
import warnings
import hashlib

from dataclasses import dataclass
from select import select
from psycopg2 import sql
from singer import metadata, utils
from singer.decimal_support import decimal_to_string, is_decimal_schema
from dateutil.parser import parse, UnknownTimezoneWarning, ParserError
from functools import reduce

import tap_postgres.db as post_db
import tap_postgres.sync_strategies.common as sync_common
from tap_postgres.stream_utils import refresh_streams_schema
from tap_postgres.discovery_utils import (
    FLOAT_ARRAY_TYPES, Column, allow_nonfinite_float_array_items, schema_for_column)
from tap_postgres.final_feedback import (
    FinalFeedbackCoordinator,
    minimum_acknowledged_lsn as _minimum_acknowledged_lsn,
    read_target_acknowledged_lsn as _read_target_acknowledged_lsn,
)

LOGGER = singer.get_logger('tap_postgres')

UPDATE_BOOKMARK_PERIOD = 10000
FEEDBACK_POLL_INTERVAL = 10
FALLBACK_DATETIME = '9999-12-31T23:59:59.999+00:00'
FALLBACK_DATE = '9999-12-31T00:00:00+00:00'
WAL_PROGRESS_MESSAGE_PREFIX = 'pipelinewise'
WAL_PROGRESS_MESSAGE_CONTENT = 'wal_progress'
STANDBY_MIN_SERVER_VERSION = 160000
# psycopg2 sends its flush position on this interval, including any keepalive wal_end it adopted after the last
# acknowledged message. The standby route sends feedback itself, only after the target saves the position.
STANDBY_STATUS_INTERVAL_SECONDS = 10 ** 7
# A sender timeout makes PostgreSQL request a reply, which psycopg2 answers with that same flush position.
STANDBY_WAL_SENDER_TIMEOUT_MS = 0


class ReplicationSlotNotFoundError(Exception):
    """Custom exception when replication slot not found"""


class StandbyReplicationError(RuntimeError):
    """The standby or its tap slot cannot continue the saved logical replication history."""


class UnsupportedPayloadKindError(Exception):
    """Custom exception when waljson payload is not insert, update nor delete"""


def lsn_to_int(lsn):
    """Convert pg_lsn to int"""

    if not lsn:
        return None

    file, index = lsn.split('/')
    lsni = (int(file, 16) << 32) + int(index, 16)
    return lsni


def int_to_lsn(lsni):
    """Convert int to pg_lsn"""

    if lsni is None:
        return None

    # Convert the integer to binary
    lsnb = f'{lsni:b}'

    # file is the binary before the 32nd character, converted to hex
    if len(lsnb) > 32:
        file = (format(int(lsnb[:-32], 2), 'x')).upper()
    else:
        file = '0'

    # index is the binary from the 32nd character, converted to hex
    index = (format(int(lsnb[-32:], 2), 'x')).upper()
    # Formatting
    lsn = f"{file}/{index}"
    return lsn


def fetch_current_lsn(conn_config):
    with post_db.open_connection(conn_config, False, True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_current_wal_lsn() AS current_lsn")

            current_lsn = cur.fetchone()[0]
            return lsn_to_int(current_lsn)


def emit_wal_progress_message(conn_info):
    """Emit a transactional marker through the portable three-argument API."""
    availability_query = """
        WITH function_check AS (
            SELECT COALESCE(
                pg_catalog.to_regprocedure(
                    'pg_catalog.pg_logical_emit_message(boolean,text,text,boolean)'
                ),
                pg_catalog.to_regprocedure(
                    'pg_catalog.pg_logical_emit_message(boolean,text,text)'
                )
            ) AS function_oid
        )
        SELECT CASE
                   WHEN function_oid IS NULL THEN FALSE
                   ELSE pg_catalog.has_function_privilege(current_user, function_oid, 'EXECUTE')
               END
          FROM function_check
    """

    conn = None
    try:
        conn = post_db.open_connection(conn_info, False, True)
        with conn:
            with conn.cursor() as cur:
                cur.execute(availability_query)
                available = cur.fetchone()
                if not available or available[0] is not True:
                    LOGGER.debug('Logical WAL progress messages are unavailable')
                    return None

                cur.execute(
                    'SELECT pg_catalog.pg_logical_emit_message(TRUE, %s, %s)',
                    (WAL_PROGRESS_MESSAGE_PREFIX, WAL_PROGRESS_MESSAGE_CONTENT)
                )
                emitted_lsn = cur.fetchone()
        marker_lsn = lsn_to_int(emitted_lsn[0]) if emitted_lsn else None
        return marker_lsn if marker_lsn is not None and marker_lsn > 0 else None
    except (
            psycopg2.errors.InsufficientPrivilege,
            psycopg2.errors.UndefinedFunction):
        LOGGER.debug('Logical WAL progress messages are unavailable')
        return None
    except psycopg2.Error as ex:
        LOGGER.warning('Unable to emit a logical WAL progress message; continuing without it: %s', ex)
        return None
    finally:
        if conn is not None:
            conn.close()


def add_automatic_properties(stream, debug_lsn: bool = False):
    stream['schema']['properties']['_sdc_deleted_at'] = {'type': ['null', 'string'], 'format': 'date-time'}

    if debug_lsn:
        LOGGER.debug('debug_lsn is ON')
        stream['schema']['properties']['_sdc_lsn'] = {'type': ['null', 'string']}
    else:
        LOGGER.debug('debug_lsn is OFF')

    return stream


def get_stream_version(tap_stream_id, state):
    stream_version = singer.get_bookmark(state, tap_stream_id, 'version')

    if stream_version is None:
        raise Exception(f"version not found for log miner {tap_stream_id}")

    return stream_version


def tuples_to_map(accum, t):
    accum[t[0]] = t[1]
    return accum


def create_hstore_elem_query(elem):
    return sql.SQL("SELECT hstore_to_array({})").format(sql.Literal(elem))


def create_hstore_elem(conn_info, elem):
    with post_db.open_connection(conn_info, False, True) as conn:
        with conn.cursor() as cur:
            query = create_hstore_elem_query(elem)
            cur.execute(query)
            res = cur.fetchone()[0]
            hstore_elem = reduce(tuples_to_map, [res[i:i + 2] for i in range(0, len(res), 2)], {})
            return hstore_elem


def create_array_elem(elem, sql_datatype, conn_info):  # noqa: C901
    if elem is None:
        return None

    with post_db.open_connection(conn_info, False, True) as conn:
        with conn.cursor() as cur:
            if sql_datatype == 'bit[]':
                cast_datatype = 'boolean[]'
            elif sql_datatype == 'boolean[]':
                cast_datatype = 'boolean[]'
            elif sql_datatype == 'character varying[]':
                cast_datatype = 'character varying[]'
            elif sql_datatype == 'cidr[]':
                cast_datatype = 'cidr[]'
            elif sql_datatype == 'citext[]':
                cast_datatype = 'text[]'
            elif sql_datatype == 'date[]':
                cast_datatype = 'text[]'
            elif sql_datatype == 'double precision[]':
                cast_datatype = 'double precision[]'
            elif sql_datatype == 'hstore[]':
                cast_datatype = 'text[]'
            elif sql_datatype == 'integer[]':
                cast_datatype = 'integer[]'
            elif sql_datatype == 'inet[]':
                cast_datatype = 'inet[]'
            elif sql_datatype == 'json[]':
                cast_datatype = 'text[]'
            elif sql_datatype == 'jsonb[]':
                cast_datatype = 'text[]'
            elif sql_datatype == 'macaddr[]':
                cast_datatype = 'macaddr[]'
            elif sql_datatype == 'money[]':
                cast_datatype = 'text[]'
            elif sql_datatype == 'numeric[]':
                cast_datatype = 'text[]'
            elif sql_datatype == 'real[]':
                cast_datatype = 'real[]'
            elif sql_datatype == 'smallint[]':
                cast_datatype = 'smallint[]'
            elif sql_datatype == 'text[]':
                cast_datatype = 'text[]'
            elif sql_datatype in ('time without time zone[]', 'time with time zone[]'):
                cast_datatype = 'text[]'
            elif sql_datatype in ('timestamp with time zone[]', 'timestamp without time zone[]'):
                cast_datatype = 'text[]'
            elif sql_datatype == 'uuid[]':
                cast_datatype = 'text[]'

            else:
                # custom datatypes like enums
                cast_datatype = 'text[]'

            sql_stmt = f"""SELECT $stitch_quote${elem}$stitch_quote$::{cast_datatype}"""
            cur.execute(sql_stmt)
            res = cur.fetchone()[0]
            return res


# array_out spells a numeric[] as optional bounds, then braces, commas and numeric_out values.
_NUMERIC_ARRAY_BOUNDS = re.compile(r'(?:\[-?\d+:-?\d+\])+=')
_NUMERIC_ARRAY_TOKENS = re.compile(r'[{},]|[^{},]+')
# numeric_out never writes an exponent, a plus sign, a leading zero or a negative zero.
_NUMERIC_OUT = re.compile(r'(?!-0(?:\.0+)?$)-?(?:0|[1-9]\d*)(?:\.\d+)?')
_NUMERIC_JSON_TOKENS = {'NULL': 'null', 'NaN': '"NaN"', 'Infinity': '"Infinity"', '-Infinity': '"-Infinity"'}


def numeric_array_json_text(elem, sql_datatype, stream_id, column):
    """Render a wal2json numeric[] literal as the server's array_to_json text, which FastSync exports.

    array_to_json copies each numeric_out value, quotes the nonfinite ones and drops the bounds, so the
    literal is rewritten here instead of on a server round trip. Text that array_out would not write is
    rejected rather than rendered differently from the server.
    """
    if elem is None:
        return None
    if sql_datatype != 'numeric[]' or not isinstance(elem, str):
        raise ValueError(f'Expected numeric[] text in WAL for stream {stream_id}, column {column}')
    bounds = _NUMERIC_ARRAY_BOUNDS.match(elem)
    tokens = _NUMERIC_ARRAY_TOKENS.findall(elem, bounds.end() if bounds else 0)
    parts, depth, previous = [], 0, None
    for token in tokens:
        if token == '{' and previous in (None, '{', ','):
            depth, part = depth + 1, '['
        elif token == '}' and depth and previous != ',':
            depth, part = depth - 1, ']'
        elif token == ',' and depth and previous not in ('{', ','):
            part = ','
        elif depth and previous in ('{', ',') and token in _NUMERIC_JSON_TOKENS:
            part = _NUMERIC_JSON_TOKENS[token]
        elif depth and previous in ('{', ',') and _NUMERIC_OUT.fullmatch(token):
            part = token
        else:
            break
        parts.append(part)
        previous = token
    if len(parts) != len(tokens) or depth or previous != '}':
        # The literal holds source values, so the message names only where it came from.
        raise ValueError(f'Unable to render numeric[] from WAL for stream {stream_id}, column {column}')
    return ''.join(parts)


def _float_to_singer_value(elem, conn_info):
    """Spell nonfinite floats as PostgreSQL tokens on decimal routes; other routes keep the float."""
    if (conn_info or {}).get('decimal_target'):
        return post_db.float_to_singer_value(elem, nonfinite_tokens=True)
    return elem


def selected_value_to_singer_value_impl(elem, og_sql_datatype, conn_info):  # noqa: C901
    sql_datatype = og_sql_datatype.replace('[]', '')

    if elem is None:
        return elem

    if sql_datatype == 'money':
        return elem

    if sql_datatype in ['json', 'jsonb']:
        return json.loads(elem)

    if sql_datatype == 'timestamp without time zone':
        if isinstance(elem, datetime.datetime):
            # we don't want a datetime like datetime(9999, 12, 31, 23, 59, 59, 999999) to be returned
            # compare the date in UTC tz to the max allowed
            if elem > datetime.datetime(9999, 12, 31, 23, 59, 59, 999000):
                return FALLBACK_DATETIME

            return elem.isoformat() + '+00:00'

        with warnings.catch_warnings():
            # we need to catch and handle this warning
            # github.com/
            #           dateutil/dateutil/blob/c496b4f872b50e8845c0f46b585a1e3830ed3648/dateutil/parser/_parser.py#L1213
            # otherwise ad date like this '0001-12-31 23:40:28 BC' would be parsed as
            # '0001-12-31T23:40:28+00:00' instead of using the fallback date
            warnings.filterwarnings('error')

            # parsing dates with era is not possible at moment
            # github.com/dateutil/dateutil/blob/c496b4f872b50e8845c0f46b585a1e3830ed3648/dateutil/parser/_parser.py#L297
            try:
                parsed = parse(elem)

                # compare the date in UTC tz to the max allowed
                if parsed > datetime.datetime(9999, 12, 31, 23, 59, 59, 999000):
                    return FALLBACK_DATETIME

                return parsed.isoformat() + '+00:00'
            except (ParserError, UnknownTimezoneWarning):
                return FALLBACK_DATETIME

    if sql_datatype == 'timestamp with time zone':
        if isinstance(elem, datetime.datetime):
            try:
                # compare the date in UTC tz to the max allowed
                utc_datetime = elem.astimezone(pytz.UTC).replace(tzinfo=None)
                if utc_datetime > datetime.datetime(9999, 12, 31, 23, 59, 59, 999000):
                    return FALLBACK_DATETIME

                return elem.isoformat()
            except OverflowError:
                return FALLBACK_DATETIME

        with warnings.catch_warnings():
            # we need to catch and handle this warning
            # github.com/
            #           dateutil/dateutil/blob/c496b4f872b50e8845c0f46b585a1e3830ed3648/dateutil/parser/_parser.py#L1213
            # otherwise ad date like this '0001-12-31 23:40:28 BC' would be parsed as
            # '0001-12-31T23:40:28+00:00' instead of using the fallback date
            warnings.filterwarnings('error')

            # parsing dates with era is not possible at moment
            # github.com/dateutil/dateutil/blob/c496b4f872b50e8845c0f46b585a1e3830ed3648/dateutil/parser/_parser.py#L297
            try:
                parsed = parse(elem)

                # compare the date in UTC tz to the max allowed
                if parsed.astimezone(pytz.UTC).replace(tzinfo=None) > \
                        datetime.datetime(9999, 12, 31, 23, 59, 59, 999000):
                    return FALLBACK_DATETIME

                return parsed.isoformat()

            except (ParserError, UnknownTimezoneWarning, OverflowError):
                return FALLBACK_DATETIME

    if sql_datatype == 'date':
        if isinstance(elem, datetime.date):
            # logical replication gives us dates as strings UNLESS they from an array
            return elem.isoformat() + 'T00:00:00+00:00'
        try:
            return parse(elem).isoformat() + "+00:00"
        except ValueError as e:
            match = re.match(r'year (\d+) is out of range', str(e))
            if match and int(match.group(1)) > 9999:
                LOGGER.warning('datetimes cannot handle years past 9999, returning %s for %s',
                               FALLBACK_DATE, elem)
                return FALLBACK_DATE
            raise
    if sql_datatype == 'time with time zone':
        # time with time zone values will be converted to UTC and time zone dropped
        # Replace hour=24 with hour=0
        if elem.startswith('24'):
            elem = elem.replace('24', '00', 1)
        # convert to UTC
        elem = elem + '00'
        elem_obj = datetime.datetime.strptime(elem, '%H:%M:%S%z')
        if elem_obj.utcoffset() != datetime.timedelta(seconds=0):
            LOGGER.warning('time with time zone values are converted to UTC: %s', og_sql_datatype)
        elem_obj = elem_obj.astimezone(pytz.utc)
        # drop time zone
        elem = elem_obj.strftime('%H:%M:%S')
        return parse(elem).isoformat().split('T')[1]
    if sql_datatype == 'time without time zone':
        # Replace hour=24 with hour=0
        if elem.startswith('24'):
            elem = elem.replace('24', '00', 1)
        return parse(elem).isoformat().split('T')[1]
    if sql_datatype == 'bit':
        # for arrays, elem will == True
        # for ordinary bits, elem will == '1'
        return elem == '1' or elem is True
    if sql_datatype == 'boolean':
        return elem
    if sql_datatype == 'hstore':
        return create_hstore_elem(conn_info, elem)
    if 'numeric' in sql_datatype:
        return decimal.Decimal(elem)
    if isinstance(elem, int):
        return elem
    if isinstance(elem, float):
        return _float_to_singer_value(elem, conn_info)
    if isinstance(elem, str):
        return elem

    raise Exception(f"do not know how to marshall value of type {type(elem)}")


def selected_array_to_singer_value(elem, sql_datatype, conn_info):
    if isinstance(elem, list):
        return list(map(lambda elem: selected_array_to_singer_value(elem, sql_datatype, conn_info), elem))

    return selected_value_to_singer_value_impl(elem, sql_datatype, conn_info)


def selected_value_to_singer_value(elem, sql_datatype, conn_info):
    # are we dealing with an array?
    if sql_datatype.find('[]') > 0:
        if elem is None and (conn_info or {}).get('decimal_target'):
            # FastSync exports a NULL array as SQL NULL; other routes keep the historical empty list.
            return None
        cleaned_elem = create_array_elem(elem, sql_datatype, conn_info)
        return list(map(lambda elem: selected_array_to_singer_value(elem, sql_datatype, conn_info),
                        (cleaned_elem or [])))

    return selected_value_to_singer_value_impl(elem, sql_datatype, conn_info)


def row_to_singer_message(stream, row, version, columns, time_extracted, md_map, conn_info):
    row_to_persist = ()
    md_map[('properties', '_sdc_deleted_at')] = {'sql-datatype': 'timestamp with time zone'}
    md_map[('properties', '_sdc_lsn')] = {'sql-datatype': "character varying"}

    for idx, elem in enumerate(row):
        sql_datatype = md_map.get(('properties', columns[idx])).get('sql-datatype')

        if not sql_datatype:
            LOGGER.info("No sql-datatype found for stream %s: %s", stream, columns[idx])
            raise Exception(f"Unable to find sql-datatype for stream {stream}")

        column_schema = stream.get('schema', {}).get('properties', {}).get(columns[idx], {})
        if is_decimal_schema(column_schema):
            cleaned_elem = decimal_to_string(elem, column_schema)
        elif post_db.is_json_text_schema(column_schema):
            cleaned_elem = numeric_array_json_text(elem, sql_datatype, stream['tap_stream_id'], columns[idx])
        else:
            if (conn_info or {}).get('decimal_target') and elem is not None:
                if sql_datatype in {'real', 'double precision'}:
                    elem = float(elem)
                elif sql_datatype in {'smallint', 'integer', 'bigint'}:
                    elem = int(elem)
            cleaned_elem = selected_value_to_singer_value(elem, sql_datatype, conn_info)
        row_to_persist += (cleaned_elem,)

    rec = dict(zip(columns, row_to_persist))

    return singer.RecordMessage(
        stream=post_db.calculate_destination_stream_name(stream, md_map),
        record=rec,
        version=version,
        time_extracted=time_extracted)


def parse_wal_payload(payload, conn_info):
    """Preserve decimal tokens before source-column conversion on enabled routes."""
    # Unbounded NUMERIC may exceed Python's integer digit limit on older wal2json.
    options = {'parse_float': decimal.Decimal, 'parse_int': str} if conn_info.get('decimal_target') else {}
    return json.loads(payload, **options)


def changed_decimal_columns(payload, stream):
    """Detect numeric typmod changes carried by wal2json on enabled routes."""
    changed = set()
    properties = stream['schema']['properties']
    for column in payload.get('columns', payload.get('identity', [])):
        sql_type = column.get('type', '')
        schema = properties.get(column['name'], {})
        if sql_type == 'numeric':
            dimensions = {'precision': None, 'scale': None}
        else:
            match = re.fullmatch(r'numeric\((\d+),\s*(-?\d+)\)', sql_type)
            if not match:
                if is_decimal_schema(schema) and sql_type:
                    changed.add(column['name'])
                continue
            dimensions = {'precision': int(match[1]), 'scale': int(match[2])}
        if not is_decimal_schema(schema) or schema['decimal'] != dimensions:
            changed.add(column['name'])
    return changed


def reconcile_wal_decimal_schema(payload, stream, previous_metadata, decimal_target):
    """Use event type metadata when live discovery cannot describe a WAL row."""
    unresolved = changed_decimal_columns(payload, stream)
    if not unresolved:
        return
    LOGGER.warning('Using WAL type metadata for stream %s, columns %s after schema discovery did not converge',
                   stream['tap_stream_id'], ', '.join(sorted(unresolved)))
    md_map = metadata.to_map(stream['metadata'])
    key_properties = md_map.get((), {}).get('table-key-properties', [])
    for column in payload.get('columns', payload.get('identity', [])):
        name = column['name']
        if name not in unresolved:
            continue
        sql_type = column['type']
        numeric = re.fullmatch(r'numeric(?:\((\d+),\s*(-?\d+)\))?', sql_type)
        type_modifier = re.search(r'\((\d+)\)', sql_type)
        sql_type = re.sub(r'\([^)]*\)', '', sql_type)
        precision = int(numeric[1]) if numeric and numeric[1] else {
            'smallint': 16, 'integer': 32, 'bigint': 64,
        }.get(sql_type)
        scale = int(numeric[2]) if numeric and numeric[2] else None
        description = Column(name, name in key_properties, sql_type,
                             int(type_modifier[1]) if type_modifier else None,
                             precision, scale, sql_type.endswith('[]'), False)
        column_schema = schema_for_column(description, decimal_target)
        stream['schema']['properties'][name] = column_schema or {'type': ['null', 'string']}
        if sql_type in FLOAT_ARRAY_TYPES:
            allow_nonfinite_float_array_items(stream['schema'])
        field_metadata = md_map.setdefault(('properties', name), dict(previous_metadata.get(('properties', name), {})))
        field_metadata.setdefault('inclusion', 'available')
        field_metadata['sql-datatype'] = sql_type
    stream['metadata'] = metadata.to_list(md_map)


def refresh_message_schema(stream, payload, conn_info):
    """Refresh a changed stream and reconcile decimal metadata before publication."""
    previous_metadata = metadata.to_map(stream['metadata'])
    refresh_streams_schema(conn_info, [stream])
    if conn_info.get('decimal_target'):
        reconcile_wal_decimal_schema(payload, stream, previous_metadata, conn_info['decimal_target'])
    add_automatic_properties(stream, conn_info.get('debug_lsn', False))
    sync_common.send_schema_message(stream, ['lsn'], record_update_mode=sync_common.PATCH_RECORD_UPDATE_MODE)


def consume_message(streams, state, msg, time_extracted, conn_info, *, message_payload=None):
    if message_payload is None:
        try:
            message_payload = parse_wal_payload(msg.payload, conn_info)
        except Exception:
            return state

    lsn = msg.data_start

    action = message_payload.get('action')
    # Action Types:
    # I = Insert
    # U = Update
    # D = Delete
    # B = Begin Transaction
    # C = Commit Transaction
    # M = Message
    # T = Truncate

    # Advance the slot LSN for non-row actions without doing any processing
    # This avoids the slot growing when the source has very busy tables that are NOT selected for replication
    if action not in {'I', 'U', 'D'}:
        LOGGER.debug('Skipping non-row wal2json message: action=%s, lsn=%s', action,
                     int_to_lsn(lsn) if isinstance(lsn, int) else lsn)
        return state

    streams_lookup = {s['tap_stream_id']: s for s in streams}

    tap_stream_id = post_db.compute_tap_stream_id(message_payload['schema'], message_payload['table'])
    if streams_lookup.get(tap_stream_id) is None:
        return state

    target_stream = streams_lookup[tap_stream_id]

    # Example of Insert payload:
    # {
    #   "action":"I",
    #   "schema":"public",
    #   "table":"awesome_table",
    #   "columns":[
    #       {"name":"a","type":"integer","value":1},
    #       {"name":"b","type":"character varying(30)","value":"Backup"}
    #    ]
    # }

    # Example of Delete payload:
    # {
    #   "action":"D",
    #   "schema":"public",
    #   "table":"awesome_table",
    #   "identity":[
    #       {"name":"a","type":"integer","value":1},
    #       {"name":"c","type":"timestamp without time zone","value":"2019-12-29 04:58:34.806671"}
    #   ]
    # }

    # Get the additional fields in payload that are not in schema properties:
    # only inserts and updates have the list of columns that can be used to detect any different in columns
    diff = set()
    if action in {'I', 'U'}:
        diff = {column['name'] for column in message_payload['columns']}.\
            difference(target_stream['schema']['properties'].keys())
    if conn_info.get('decimal_target'):
        # A DELETE can be the first row event after a numeric typmod change.
        diff.update(changed_decimal_columns(message_payload, target_stream))

    # if there is new columns in the payload that are not in the schema properties then refresh the stream schema
    if diff:
        LOGGER.info('Detected changed columns "%s", refreshing schema of stream %s', diff, target_stream['stream'])
        refresh_message_schema(target_stream, message_payload, conn_info)

    stream_version = get_stream_version(target_stream['tap_stream_id'], state)
    stream_md_map = metadata.to_map(target_stream['metadata'])

    desired_columns = {c for c in target_stream['schema']['properties'].keys() if sync_common.should_sync_column(
        stream_md_map, c)}

    col_names = []
    col_vals = []

    if action in {'I', 'U'}:
        for col in message_payload['columns']:
            if col['name'] in desired_columns:
                col_names.append(col['name'])
                col_vals.append(col['value'])

        col_names.append('_sdc_deleted_at')
        col_vals.append(None)

    elif action == 'D':
        for column in message_payload['identity']:
            if column['name'] in set(desired_columns):
                col_names.append(column['name'])
                col_vals.append(column['value'])

        col_names.append('_sdc_deleted_at')
        col_vals.append(singer.utils.strftime(time_extracted))

    if conn_info.get('debug_lsn'):
        col_names.append('_sdc_lsn')
        col_vals.append(str(lsn))

    record_message = row_to_singer_message(target_stream,
                                           col_vals,
                                           stream_version,
                                           col_names,
                                           time_extracted,
                                           stream_md_map,
                                           conn_info)

    singer.write_message(record_message)
    state = singer.write_bookmark(state, target_stream['tap_stream_id'], 'lsn', lsn)

    return state


def generate_replication_slot_name(dbname, tap_id=None, prefix='pipelinewise', limit_len_63=True):
    """Generate replication slot name with

    :param str dbname: Database name that will be part of the replication slot name
    :param str tap_id: Optional. If provided then it will be appended to the end of the slot name
    :param str prefix: Optional. Defaults to 'pipelinewise'
    :return: well formatted lowercased replication slot name
    :rtype: str
    """
    # Add tap_id to the end of the slot name if provided
    if tap_id:
        tap_id = f'_{tap_id}'
    # Convert None to empty string
    else:
        tap_id = ''

    slot_name = f'{prefix}_{dbname}{tap_id}'.lower()

    # Replace invalid characters to ensure replication slot name is in accordance with Postgres spec
    slot_name = re.sub('[^a-z0-9_]', '_', slot_name)

    if limit_len_63 and len(slot_name) > 63:
        suffix = hashlib.sha256(slot_name.encode('utf-8')).hexdigest()[:8]
        slot_name = f'{slot_name[:54]}_{suffix}'

    return slot_name


def locate_replication_slot_by_cur(cursor, dbname, tap_id=None):
    slot_name_v15 = generate_replication_slot_name(dbname)
    # Backward compatibility: try to locate existing v15 slot first. PPW <= 0.15.0
    cursor.execute(f"SELECT * FROM pg_replication_slots WHERE slot_name = '{slot_name_v15}'")
    if len(cursor.fetchall()) == 1:
        LOGGER.info('Using pg_replication_slot %s', slot_name_v15)
        return slot_name_v15

    slot_name_v16 = generate_replication_slot_name(dbname, tap_id)
    # v15 style replication slot not found, try to locate v16
    cursor.execute(f"SELECT * FROM pg_replication_slots WHERE slot_name = '{slot_name_v16}'")
    if len(cursor.fetchall()) == 1:
        LOGGER.info('Using pg_replication_slot %s', slot_name_v16)
        return slot_name_v16

    slot_name_v16_no_limit = generate_replication_slot_name(dbname, tap_id, limit_len_63=False)
    cursor.execute(f"SELECT * FROM pg_replication_slots WHERE slot_name = '{slot_name_v16_no_limit}'")
    if len(cursor.fetchall()) == 1:
        LOGGER.info('Using pg_replication_slot %s', slot_name_v16_no_limit)
        return slot_name_v16_no_limit

    raise ReplicationSlotNotFoundError(
        f'Unable to find replication slots matching any of {slot_name_v15}, {slot_name_v16}, {slot_name_v16_no_limit}')


def locate_replication_slot(conn_info):
    with post_db.open_connection(conn_info, False, True) as conn:
        with conn.cursor() as cur:
            return locate_replication_slot_by_cur(cur, conn_info['dbname'], conn_info['tap_id'])


def streams_to_wal2json_tables(streams):
    r"""Converts a list of singer stream dictionaries to wal2json plugin compatible string list.
    The output is compatible with the 'filter-tables' and 'add-tables' option of wal2json plugin.

    Special characters (space, single quote, comma, period, asterisk) must be escaped with backslash.
    Schema and table are case-sensitive. Table "public"."Foo bar" should be specified as "public.Foo\ bar".
    Documentation in wal2json plugin: https://github.com/eulerto/wal2json/blob/master/README.md#parameters

    :param streams: List of singer stream dictionaries
    :return: tables(str): comma separated and escaped list of tables, compatible for wal2json plugin
    :rtype: str
    """
    def escape_spec_chars(string):
        escaped = string
        wal2json_special_chars = " ',.*"
        for ch in wal2json_special_chars:
            escaped = escaped.replace(ch, f'\\{ch}')
        return escaped

    tables = []
    for s in streams:
        schema_name = escape_spec_chars(s['metadata'][0]['metadata']['schema-name'])
        table_name = escape_spec_chars(s['table_name'])

        tables.append(f'{schema_name}.{table_name}')

    return ','.join(tables)


def _write_lsn_state(state, logical_streams, lsn):
    for stream in logical_streams:
        state = singer.write_bookmark(state, stream['tap_stream_id'], 'lsn', lsn)
    singer.write_message(singer.StateMessage(value=copy.deepcopy(state)))
    return state


def _start_replication(cur, logical_streams, slot, start_lsn, decimal_target=None,
                       status_interval=FEEDBACK_POLL_INTERVAL, wal_sender_timeout=10800000):  # 3 hours
    LOGGER.info('Set session wal_sender_timeout = %i milliseconds', wal_sender_timeout)
    cur.execute(f"SET SESSION wal_sender_timeout = {wal_sender_timeout}")

    parameters = {'slot_name': slot, 'decode': True, 'start_lsn': start_lsn,
                  'status_interval': status_interval}
    options = {
        'format-version': 2, 'include-transaction': True, 'include-timestamp': True,
        'include-types': bool(decimal_target), 'actions': 'insert,update,delete',
        'add-tables': streams_to_wal2json_tables(logical_streams),
    }
    if decimal_target:
        options.update({'include-typmod': True, 'numeric-data-types-as-string': True})
    try:
        try:
            cur.start_replication(**parameters, options=options)
        except psycopg2.errors.InvalidParameterValue:
            if 'numeric-data-types-as-string' not in options:
                raise
            LOGGER.warning('wal2json rejected replication options; retrying once without numeric string output. '
                           'If the retry succeeds, upgrade wal2json to 2.6 or later to preserve nonfinite values '
                           'in numeric and floating-point columns.')
            cur.start_replication(**parameters, options={
                key: value for key, value in options.items() if key != 'numeric-data-types-as-string'
            })
    except psycopg2.ProgrammingError as ex:
        raise Exception(f"Unable to start replication with logical replication (slot {ex})") from ex


def sync_tables(conn_info, logical_streams, state, end_lsn, state_file,  # noqa: C901
                final_feedback: FinalFeedbackCoordinator | None = None):
    target_acknowledged_lsn = _minimum_acknowledged_lsn(state, logical_streams)
    start_lsn = target_acknowledged_lsn
    lsn_to_flush = None
    time_extracted = utils.now()
    slot = locate_replication_slot(conn_info)
    lsn_last_processed = None
    lsn_currently_processing = None
    lsn_processed_count = 0
    start_run_timestamp = datetime.datetime.utcnow()
    max_run_seconds = conn_info['max_run_seconds']
    break_at_end_lsn = conn_info['break_at_end_lsn']
    logical_poll_total_seconds = conn_info['logical_poll_total_seconds'] or 10800  # 3 hours
    poll_interval = FEEDBACK_POLL_INTERVAL

    for s in logical_streams:
        sync_common.send_schema_message(
            s,
            ['lsn'],
            record_update_mode=sync_common.PATCH_RECORD_UPDATE_MODE)

    # Create replication connection and cursor
    conn = post_db.open_connection(conn_info, True, True)
    cur = None
    finalize_state = False
    completed_marker_stop = False
    retained = False

    try:
        cur = conn.cursor()
        decimal_options = {'decimal_target': conn_info['decimal_target']} if conn_info.get('decimal_target') else {}
        _start_replication(cur, logical_streams, slot, start_lsn, **decimal_options)

        marker_lsn = emit_wal_progress_message(conn_info)
        if marker_lsn is not None:
            end_lsn = marker_lsn

        LOGGER.info('Request wal streaming from %s to %s (slot %s)',
                    int_to_lsn(start_lsn),
                    int_to_lsn(end_lsn),
                    slot)

        lsn_received_timestamp = datetime.datetime.utcnow()
        poll_timestamp = datetime.datetime.utcnow()

        completed_wal_progress_lsn = None
        finalize_state = True
        while True:
            # Disconnect when no data received for logical_poll_total_seconds
            # needs to be long enough to wait for the largest single wal payload to avoid unplanned timeouts
            poll_duration = (datetime.datetime.utcnow() - lsn_received_timestamp).total_seconds()
            if poll_duration > logical_poll_total_seconds:
                LOGGER.info('Breaking - %i seconds of polling with no data', poll_duration)
                break

            if datetime.datetime.utcnow() >= (start_run_timestamp + datetime.timedelta(seconds=max_run_seconds)):
                LOGGER.info('Breaking - reached max_run_seconds of %i', max_run_seconds)
                break

            try:
                msg = cur.read_message()
            except Exception as e:
                LOGGER.error(e)
                raise

            if msg:
                if marker_lsn is None and break_at_end_lsn and msg.data_start > end_lsn:
                    LOGGER.info('Breaking - latest wal message %s is past end_lsn %s',
                                int_to_lsn(msg.data_start),
                                int_to_lsn(end_lsn))
                    break

                try:
                    message_payload = parse_wal_payload(msg.payload, conn_info)
                except (TypeError, ValueError):
                    message_payload = {}

                state = consume_message(
                    logical_streams,
                    state,
                    msg,
                    time_extracted,
                    conn_info,
                    message_payload=message_payload,
                )

                # When using wal2json with write-in-chunks, multiple messages can have the same lsn
                # This is to ensure we only flush to lsn that has completed entirely
                if lsn_currently_processing is None:
                    lsn_currently_processing = msg.data_start
                    LOGGER.info('First wal message received is %s', int_to_lsn(lsn_currently_processing))

                    # Flush Postgres wal up to the previous target acknowledgement, or the first LSN received.
                    lsn_to_flush = target_acknowledged_lsn
                    if lsn_currently_processing < lsn_to_flush:
                        lsn_to_flush = lsn_currently_processing
                    LOGGER.info('Confirming write up to %s, flush to %s',
                                int_to_lsn(lsn_to_flush),
                                int_to_lsn(lsn_to_flush))
                    cur.send_feedback(write_lsn=lsn_to_flush, flush_lsn=lsn_to_flush, reply=True, force=True)

                elif int(msg.data_start) > lsn_currently_processing:
                    lsn_last_processed = lsn_currently_processing
                    lsn_currently_processing = msg.data_start
                    lsn_received_timestamp = datetime.datetime.utcnow()
                    lsn_processed_count = lsn_processed_count + 1
                    if lsn_processed_count >= UPDATE_BOOKMARK_PERIOD:
                        LOGGER.debug('Updating bookmarks for all streams to lsn = %s (%s)',
                                    lsn_last_processed,
                                    int_to_lsn(lsn_last_processed))
                        state = _write_lsn_state(state, logical_streams, lsn_last_processed)
                        lsn_processed_count = 0

                # The returned marker LSN is inside its transaction. Only a decoded
                # commit at or beyond it proves a complete, restart-safe boundary.
                if (marker_lsn is not None
                        and completed_wal_progress_lsn is None
                        and message_payload.get('action') == 'C'
                        and msg.data_start >= marker_lsn):
                    lsn_last_processed = msg.data_start
                    completed_wal_progress_lsn = lsn_last_processed
                    if break_at_end_lsn:
                        completed_marker_stop = True
                        LOGGER.info('Breaking - reached PipelineWise WAL progress message at %s',
                                    int_to_lsn(lsn_last_processed))
                        break
                    LOGGER.info('Updating bookmarks at PipelineWise WAL progress message %s',
                                int_to_lsn(lsn_last_processed))
                    state = _write_lsn_state(state, logical_streams, lsn_last_processed)
            else:
                try:
                    # Wait for a second unless a message arrives
                    select([cur], [], [], 1)
                except InterruptedError:
                    pass

            # Every poll_interval, update latest comitted lsn position from the state_file
            if datetime.datetime.utcnow() >= (poll_timestamp + datetime.timedelta(seconds=poll_interval)):
                if lsn_currently_processing is None:
                    LOGGER.info('Waiting for first wal message')
                else:
                    LOGGER.info('Lastest wal message received was %s', int_to_lsn(lsn_last_processed))
                    target_acknowledged_lsn = _read_target_acknowledged_lsn(
                        state_file, logical_streams, target_acknowledged_lsn)
                    target_lsn_is_complete = (
                        lsn_currently_processing > target_acknowledged_lsn
                        or (completed_wal_progress_lsn is not None
                            and completed_wal_progress_lsn >= target_acknowledged_lsn)
                    )
                    if target_lsn_is_complete and target_acknowledged_lsn > lsn_to_flush:
                        lsn_to_flush = target_acknowledged_lsn
                        LOGGER.info('Confirming write up to %s, flush to %s',
                                    int_to_lsn(lsn_to_flush),
                                    int_to_lsn(lsn_to_flush))
                        cur.send_feedback(write_lsn=lsn_to_flush, flush_lsn=lsn_to_flush, reply=True, force=True)

                poll_timestamp = datetime.datetime.utcnow()
    finally:
        try:
            if finalize_state:
                if lsn_last_processed is not None:
                    if target_acknowledged_lsn > lsn_last_processed:
                        LOGGER.info('Current lsn_last_processed %s is older than target-acknowledged lsn %s',
                                    int_to_lsn(lsn_last_processed),
                                    int_to_lsn(target_acknowledged_lsn))
                        lsn_last_processed = target_acknowledged_lsn

                    LOGGER.info('Updating bookmarks for all streams to lsn = %s (%s)',
                                lsn_last_processed,
                                int_to_lsn(lsn_last_processed))

                    state = _write_lsn_state(state, logical_streams, lsn_last_processed)
                else:
                    singer.write_message(singer.StateMessage(value=copy.deepcopy(state)))
            if final_feedback is not None and completed_marker_stop:
                final_feedback.retain(conn, cur, conn_info, logical_streams, completed_wal_progress_lsn, slot)
                retained = True
        finally:
            if not retained:
                try:
                    if cur is not None:
                        cur.close()
                finally:
                    conn.close()

    return state


def standby_slot_name(conn_info):
    """Return the tap-specific slot name, the only slot the standby route uses."""
    return generate_replication_slot_name(conn_info['dbname'], conn_info['tap_id'])


def verify_standby_slot(conn_info, slot_name, earliest_lsn):
    """Check the standby and its tap slot against saved state, then sample the standby replay position.

    Returns the replay LSN and the slot's confirmed flush LSN.

    The standby route acknowledges only positions the target has saved. A slot that confirms a later position was
    advanced or recreated elsewhere and may have skipped changes, so it is refused like a foreign or invalid slot.
    """
    conn = post_db.open_connection(conn_info, False, True)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_is_in_recovery(), current_setting('server_version_num')::int")
            in_recovery, server_version = cur.fetchone()
            if server_version < STANDBY_MIN_SERVER_VERSION:
                raise StandbyReplicationError(
                    'logical_replication_on_standby requires PostgreSQL 16 or later; '
                    f'the configured host reports server_version_num {server_version}')
            if not in_recovery:
                raise StandbyReplicationError(
                    'logical_replication_on_standby is enabled, but the configured host is not in recovery and '
                    'may have been promoted. Keep scheduled runs stopped and resync the tap from a standby.')
            cur.execute(
                'SELECT database, plugin, slot_type, temporary, active, wal_status, conflicting, '
                "restart_lsn IS NULL, confirmed_flush_lsn::text, COALESCE((to_jsonb(slot) ->> 'synced')::boolean, "
                'FALSE) FROM pg_replication_slots AS slot WHERE slot_name = %s',
                (slot_name,))
            slot = cur.fetchone()
            _validate_standby_slot(conn_info['dbname'], slot_name, slot, earliest_lsn)
            cur.execute('SELECT pg_last_wal_replay_lsn()::text')
            replay_lsn = lsn_to_int(cur.fetchone()[0])
    finally:
        conn.close()
    if replay_lsn is None:
        raise StandbyReplicationError('The standby did not report a WAL replay position')
    return replay_lsn, lsn_to_int(slot[8])


def _validate_standby_slot(dbname, slot_name, slot, earliest_lsn):
    resync = 'Keep scheduled runs stopped and resync the tap with an unfiltered fast_sync.'
    if slot is None:
        raise StandbyReplicationError(
            f'Replication slot "{slot_name}" is missing on the standby, but the tap has saved LOG_BASED state. '
            f'{resync}')
    database, plugin, slot_type, temporary, active, wal_status, conflicting, restart_missing, confirmed, synced = slot
    if database != dbname or plugin != 'wal2json' or slot_type != 'logical' or temporary or synced:
        raise StandbyReplicationError(
            f'Replication slot "{slot_name}" does not belong to this tap: it must be a persistent wal2json logical '
            'slot in the configured database, created on the standby.')
    if active:
        raise StandbyReplicationError(f'Replication slot "{slot_name}" is in use by another session.')
    if conflicting or wal_status == 'lost' or restart_missing or confirmed is None:
        raise StandbyReplicationError(f'Replication slot "{slot_name}" was invalidated on the standby. {resync}')
    if wal_status == 'unreserved':
        LOGGER.warning('Replication slot %s retains WAL beyond max_slot_wal_keep_size and may be invalidated',
                       slot_name)
    if lsn_to_int(confirmed) > earliest_lsn:
        raise StandbyReplicationError(
            f'Replication slot "{slot_name}" confirms {confirmed}, after the earliest saved LOG_BASED bookmark '
            f'{int_to_lsn(earliest_lsn)}. It was advanced or recreated outside this tap and changes in between may '
            f'be missing. {resync}')


@dataclass
class _StandbyProgress:
    """Positions one standby session has proven; only these reach state or slot feedback."""

    fence_lsn: int
    acknowledged_lsn: int
    boundary_lsn: int | None = None
    first_commit_lsn: int | None = None
    latest_lsn: int | None = None
    in_transaction: bool = False
    commits_since_state: int = 0
    stopped: bool = False

    def receive(self, msg, action):
        self.latest_lsn = msg.data_start if self.latest_lsn is None else max(self.latest_lsn, msg.data_start)
        if action == 'B':
            self.in_transaction = True
        elif action == 'C':
            # wal2json reports a commit at the end of its record, as pg_last_wal_replay_lsn() reports replay.
            self.in_transaction = False
            self.boundary_lsn = msg.data_start
            if self.first_commit_lsn is None:
                self.first_commit_lsn = msg.data_start
            self.commits_since_state += 1
            self.stopped = msg.data_start >= self.fence_lsn

    def idle(self, wal_end):
        # A keepalive follows all output for the WAL before its wal_end. Past the fence, with no transaction in
        # flight, no commit remains to deliver before it.
        if not self.in_transaction and wal_end >= self.fence_lsn:
            self.boundary_lsn = wal_end
            self.stopped = True

    def feedback_lsn(self, target_lsn):
        """Return a target-saved position that is safe to acknowledge now, or None."""
        # psycopg2 adopts a keepalive's wal_end as its flush position once feedback reaches the last message
        # received, and sends the larger of that and any requested position. Acknowledging below the last message
        # between transactions avoids adoption; requiring a saved commit from this session puts the requested
        # position beyond any keepalive adopted before the first message.
        if (self.in_transaction or self.first_commit_lsn is None or target_lsn < self.first_commit_lsn
                or not self.acknowledged_lsn < target_lsn < self.latest_lsn):
            return None
        self.acknowledged_lsn = target_lsn
        return target_lsn


def _read_standby_message(cur, progress, logical_streams, state, time_extracted, conn_info):
    """Consume one decoded message, or record an idle position and wait briefly. Return the state and whether
    a message arrived."""
    msg = cur.read_message()
    if not msg:
        progress.idle(cur.wal_end)
        if not progress.stopped:
            try:
                select([cur], [], [], 1)
            except InterruptedError:
                pass
        return state, False

    try:
        message_payload = parse_wal_payload(msg.payload, conn_info)
    except (TypeError, ValueError):
        message_payload = {}
    state = consume_message(logical_streams, state, msg, time_extracted, conn_info, message_payload=message_payload)
    progress.receive(msg, message_payload.get('action'))
    if not progress.stopped and progress.commits_since_state >= UPDATE_BOOKMARK_PERIOD:
        state = _write_lsn_state(state, logical_streams, progress.boundary_lsn)
        progress.commits_since_state = 0
    return state, True


def _write_standby_final_state(state, logical_streams, boundary_lsn, saved_lsns):
    """Publish the session's last proven boundary, or restore the saved bookmarks if it proved none."""
    if boundary_lsn is not None:
        return _write_lsn_state(state, logical_streams, boundary_lsn)
    for stream_id, lsn in saved_lsns.items():
        state = singer.write_bookmark(state, stream_id, 'lsn', lsn)
    singer.write_message(singer.StateMessage(value=copy.deepcopy(state)))
    return state


def sync_tables_on_standby(conn_info, logical_streams, state, state_file,
                           final_feedback: FinalFeedbackCoordinator | None = None):
    """Stream the tap slot on a physical standby up to the first proven boundary at or after its replay position.

    A standby cannot write the progress marker, so the replay position sampled at startup is the stop fence. State
    and feedback move only to boundaries with nothing in flight, and feedback follows saved target state.
    """
    start_lsn = _minimum_acknowledged_lsn(state, logical_streams)
    saved_lsns = {stream['tap_stream_id']: singer.get_bookmark(state, stream['tap_stream_id'], 'lsn')
                  for stream in logical_streams}
    slot = standby_slot_name(conn_info)
    fence_lsn, confirmed_lsn = verify_standby_slot(conn_info, slot, start_lsn)
    # Starting from the slot's own position lets this session acknowledge state an earlier run saved but did not.
    progress = _StandbyProgress(fence_lsn=fence_lsn, acknowledged_lsn=confirmed_lsn)
    time_extracted = utils.now()
    start_run_timestamp = datetime.datetime.utcnow()
    max_run_seconds = conn_info['max_run_seconds']
    logical_poll_total_seconds = conn_info['logical_poll_total_seconds'] or 10800  # 3 hours

    for stream in logical_streams:
        sync_common.send_schema_message(stream, ['lsn'], record_update_mode=sync_common.PATCH_RECORD_UPDATE_MODE)

    conn = post_db.open_connection(conn_info, True, True)
    cur = None
    streaming = False
    finished = False
    retained = False
    try:
        cur = conn.cursor()
        decimal_options = {'decimal_target': conn_info['decimal_target']} if conn_info.get('decimal_target') else {}
        _start_replication(cur, logical_streams, slot, start_lsn, status_interval=STANDBY_STATUS_INTERVAL_SECONDS,
                           wal_sender_timeout=STANDBY_WAL_SENDER_TIMEOUT_MS, **decimal_options)
        streaming = True
        LOGGER.info('Request wal streaming on standby from %s to the first boundary at or after replay position %s '
                    '(slot %s)', int_to_lsn(start_lsn), int_to_lsn(progress.fence_lsn), slot)

        received_timestamp = poll_timestamp = datetime.datetime.utcnow()
        while not progress.stopped:
            poll_duration = (datetime.datetime.utcnow() - received_timestamp).total_seconds()
            if poll_duration > logical_poll_total_seconds:
                LOGGER.info('Breaking - %i seconds of polling with no data', poll_duration)
                break
            if datetime.datetime.utcnow() >= start_run_timestamp + datetime.timedelta(seconds=max_run_seconds):
                LOGGER.info('Breaking - reached max_run_seconds of %i', max_run_seconds)
                break

            state, received = _read_standby_message(cur, progress, logical_streams, state, time_extracted, conn_info)
            if received:
                received_timestamp = datetime.datetime.utcnow()

            if not progress.stopped and datetime.datetime.utcnow() >= (
                    poll_timestamp + datetime.timedelta(seconds=FEEDBACK_POLL_INTERVAL)):
                feedback_lsn = progress.feedback_lsn(_read_target_acknowledged_lsn(
                    state_file, logical_streams, progress.acknowledged_lsn))
                if feedback_lsn is not None:
                    LOGGER.info('Confirming write up to %s, flush to %s',
                                int_to_lsn(feedback_lsn), int_to_lsn(feedback_lsn))
                    cur.send_feedback(write_lsn=feedback_lsn, flush_lsn=feedback_lsn, force=True)
                poll_timestamp = datetime.datetime.utcnow()

        if progress.stopped:
            LOGGER.info('Breaking - reached boundary %s at or after standby replay position %s',
                        int_to_lsn(progress.boundary_lsn), int_to_lsn(progress.fence_lsn))
        finished = True
    finally:
        try:
            if streaming:
                state = _write_standby_final_state(state, logical_streams, progress.boundary_lsn, saved_lsns)
            # A run capped before the fence still acknowledges its last commit once the target saves it.
            if final_feedback is not None and finished and progress.boundary_lsn is not None:
                final_feedback.retain(conn, cur, conn_info, logical_streams, progress.boundary_lsn, slot,
                                      send_status=False)
                retained = True
        finally:
            if not retained:
                try:
                    if cur is not None:
                        cur.close()
                finally:
                    conn.close()

    return state
