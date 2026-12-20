"""CSV file format functions"""
import gzip
import json
import os

from typing import Callable, Dict, Iterable, List, Optional
from tempfile import mkstemp

from singer.decimal_support import decimal_canonical_string, snowflake_float_expression

from target_snowflake import flattening
from target_snowflake.managed_iceberg import sql_string_literal


REQUIRED_FILE_FORMAT_OPTIONS = {
    'TYPE': 'CSV',
    'RECORD_DELIMITER': '\n',
    'FIELD_DELIMITER': ',',
    'SKIP_HEADER': 0,
    'PARSE_HEADER': False,
    'ESCAPE': '\\',
    'TRIM_SPACE': False,
    'FIELD_OPTIONALLY_ENCLOSED_BY': '"',
    'NULL_IF': [],
    'SKIP_BLANK_LINES': False,
    'EMPTY_FIELD_AS_NULL': True,
    'ENCODING': 'UTF8',
    'MULTI_LINE': True,
}


def create_copy_sql(table_name: str,
                    stage_name: str,
                    s3_key: str,
                    file_format_name: str,
                    columns: List):
    """Generate a CSV compatible snowflake COPY INTO command"""
    p_columns = ', '.join([c['name'] for c in columns])

    if any(
        column.get('parse_json_in_copy') or column.get('decimal_type') or column.get('retained_type')
        for column in columns
    ):
        expressions = ', '.join(
            _stage_column_expression(column, position) for position, column in enumerate(columns, start=1)
        )
        return (
            f"COPY INTO {table_name} ({p_columns}) FROM (SELECT {expressions} "
            f"FROM '@{stage_name}/{s3_key}') "
            f"FILE_FORMAT = (format_name={sql_string_literal(file_format_name)})"
        )

    return f"COPY INTO {table_name} ({p_columns}) " \
           f"FROM '@{stage_name}/{s3_key}' " \
           f"FILE_FORMAT = (format_name={sql_string_literal(file_format_name)})"


def _stage_column_expression(column, position):
    """Give decimal join keys their exact type before MERGE comparisons."""
    expression = f"{column['trans']}(${position})"
    if column.get('decimal_type') == 'FLOAT':
        return snowflake_float_expression(expression)
    if column.get('decimal_type'):
        if column['decimal_type'].startswith('NUMERIC') and not column.get('decimal_key'):
            expression = f"NULLIF({expression}, 'NaN')"
        return f"CAST({expression} AS {column['decimal_type']})"
    if column.get('retained_type'):
        return f"CAST({expression} AS {column['retained_type']})"
    return expression


def create_merge_sql(table_name: str,
                     stage_name: str,
                     s3_key: str,
                     file_format_name: str,
                     columns: List,
                     pk_merge_condition: str,
                     *,
                     update_columns: Optional[Iterable[str]] = None,
                     delete_in_merge: bool = False) -> str:
    """Generate a CSV compatible snowflake MERGE INTO command"""
    update_column_names = None if update_columns is None else set(update_columns)
    p_source_columns = ', '.join([
        f"{_stage_column_expression(column, position)} {column['name']}"
        for position, column in enumerate(columns, start=1)
    ])
    p_update = ', '.join([
        f"{c['name']}=s.{c['name']}" for c in columns
        if update_column_names is None or c['name'] in update_column_names
    ])
    p_delete_clause = 'WHEN MATCHED AND s."_SDC_DELETED_AT" IS NOT NULL THEN DELETE ' if delete_in_merge else ''
    p_live_condition = ' AND s."_SDC_DELETED_AT" IS NULL' if delete_in_merge else ''
    p_update_clause = f'WHEN MATCHED{p_live_condition} THEN UPDATE SET {p_update} ' if p_update else ''
    p_insert_cols = ', '.join([c['name'] for c in columns])
    p_insert_values = ', '.join([f"s.{c['name']}" for c in columns])

    return f"MERGE INTO {table_name} t USING (" \
           f"SELECT {p_source_columns} " \
           f"FROM '@{stage_name}/{s3_key}' " \
           f"(FILE_FORMAT => {sql_string_literal(file_format_name)})) s " \
           f"ON {pk_merge_condition} " \
           f"{p_delete_clause}" \
           f"{p_update_clause}" \
           f"WHEN NOT MATCHED{p_live_condition} THEN " \
           f"INSERT ({p_insert_cols}) " \
           f"VALUES ({p_insert_values})"


def record_to_csv_line(record: dict,
                       schema: dict,
                       data_flattening_max_level: int = 0,
                       key_properties=(),
                       value_transformer=None) -> str:
    """
    Transforms a record message to a CSV line

    Args:
        record: Dictionary that represents a csv line. Dict key is column name, value is the column value
        schema: JSONSchema of the record
        data_flattening_max_level: Max level of auto flattening if a record message has nested objects. (Default: 0)

    Returns:
        string of csv line
    """
    flatten_record = flattening.flatten_record(record, schema, max_level=data_flattening_max_level)
    values = []
    for column in schema:
        value = flatten_record.get(column)
        if value_transformer is not None:
            value = value_transformer(column, value)
        if column in key_properties:
            value = decimal_canonical_string(value)
        if value is None:
            values.append('')
        elif isinstance(value, str):
            escaped_value = value.replace('\\', '\\\\').replace('"', '\\"')
            values.append(f'"{escaped_value}"')
        else:
            values.append(json.dumps(value, ensure_ascii=False))

    return ','.join(values)


def write_records_to_file(outfile,
                          records: Dict,
                          schema: Dict,
                          record_to_csv_line_transformer: Callable,
                          data_flattening_max_level: int = 0,
                          key_properties=(),
                          value_transformer=None) -> None:
    """
    Writes a record message to a given file

    Args:
        outfile: An open file object
        records: List of dictionaries that represents a batch of singer record messages
        schema: JSONSchema of the records
        record_to_csv_line_transformer: Function that transforms dictionary to a CSV string line
        data_flattening_max_level: Max level of auto flattening if a record message has nested objects. (Default: 0)

    Returns:
        None
    """
    for record in records.values():
        options = {'key_properties': key_properties} if key_properties else {}
        if value_transformer is not None:
            options['value_transformer'] = value_transformer
        csv_line = record_to_csv_line_transformer(record, schema, data_flattening_max_level, **options)
        outfile.write(bytes(csv_line + '\n', 'UTF-8'))


def records_to_file(records: Dict,
                    schema: Dict,
                    suffix: str = 'csv',
                    prefix: str = 'batch_',
                    compression: bool = False,
                    dest_dir: str = None,
                    data_flattening_max_level: int = 0,
                    key_properties=(),
                    value_transformer=None):
    """
    Transforms a list of dictionaries with records messages to a CSV file

    Args:
        records: List of dictionaries that represents a batch of singer record messages
        schema: JSONSchema of the records
        suffix: Generated filename suffix
        prefix: Generated filename prefix
        compression: Gzip compression enabled or not (Default: False)
        dest_dir: Directory where the CSV file will be generated. (Default: OS specificy temp directory)
        data_flattening_max_level: Max level of auto flattening if a record message has nested objects. (Default: 0)

    Returns:
        Absolute path of the generated CSV file
    """
    if dest_dir:
        os.makedirs(dest_dir, exist_ok=True)

    if compression:
        file_suffix = f'.{suffix}.gz'
    else:
        file_suffix = f'.{suffix}'

    filedesc, filename = mkstemp(suffix=file_suffix, prefix=prefix, dir=dest_dir)

    # Using gzip or plain file object
    if compression:
        with open(filedesc, 'wb') as outfile:
            with gzip.GzipFile(filename=filename, mode='wb',fileobj=outfile) as gzipfile:
                write_records_to_file(
                    gzipfile, records, schema, record_to_csv_line, data_flattening_max_level, key_properties,
                    value_transformer,
                )
    else:
        with open(filedesc, 'wb') as outfile:
            write_records_to_file(
                outfile, records, schema, record_to_csv_line, data_flattening_max_level, key_properties,
                value_transformer,
            )

    return filename
