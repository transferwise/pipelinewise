import unittest
from . import assertions

from pipelinewise.fastsync.mysql_to_postgres import (
    tap_type_to_target_type,
    sync_table,
    main_impl,
)
from pipelinewise.fastsync.commons.tap_mysql import install_mysql_worker_signal_handlers

PACKAGE_IN_SCOPE = 'pipelinewise.fastsync.mysql_to_postgres'
TAP = 'FastSyncTapMySql'
TARGET = 'FastSyncTargetPostgres'


class S3CsvToPostgres(unittest.TestCase):
    """
    Unit tests for fastsync mysql to postgres
    """

    def test_tap_type_to_target_type_with_defined_tap_type_returns_equivalent_target_type(
        self,
    ):
        self.assertEqual('CHARACTER VARYING', tap_type_to_target_type('binary', None))
        self.assertEqual('JSONB', tap_type_to_target_type('geometry', None))
        self.assertEqual('JSONB', tap_type_to_target_type('point', None))
        self.assertEqual('JSONB', tap_type_to_target_type('linestring', None))
        self.assertEqual('JSONB', tap_type_to_target_type('polygon', None))
        self.assertEqual('JSONB', tap_type_to_target_type('multipoint', None))
        self.assertEqual('JSONB', tap_type_to_target_type('multilinestring', None))
        self.assertEqual('JSONB', tap_type_to_target_type('multipolygon', None))
        self.assertEqual('JSONB', tap_type_to_target_type('geometrycollection', None))
        self.assertEqual('JSONB', tap_type_to_target_type('geomcollection', None))
        self.assertEqual('SMALLINT NULL', tap_type_to_target_type('year', 'year(4)'))

    def test_tap_type_to_target_type_with_undefined_tap_type_returns_CHARACTER_VARYING(
        self,
    ):
        self.assertEqual(
            'CHARACTER VARYING', tap_type_to_target_type('random-type', 'random-type')
        )

    def test_tap_type_to_target_type_signed_and_default_integers(self):
        for column_type in ('smallint(6)', 'smallint', None, ''):
            self.assertEqual('SMALLINT NULL', tap_type_to_target_type('smallint', column_type))
        for column_type in ('int(11)', 'int', None, ''):
            self.assertEqual('INTEGER NULL', tap_type_to_target_type('int', column_type))
        for column_type in ('bigint(20)', 'bigint', None, ''):
            self.assertEqual('BIGINT NULL', tap_type_to_target_type('bigint', column_type))
        for column_type in ('tinyint(4)', 'tinyint(3) unsigned', 'tinyint unsigned', None, ''):
            self.assertEqual('SMALLINT NULL', tap_type_to_target_type('tinyint', column_type))
        self.assertEqual('BOOLEAN', tap_type_to_target_type('tinyint', 'tinyint(1)'))
        for column_type in ('mediumint(9)', 'mediumint(8) unsigned', 'mediumint unsigned', None, ''):
            self.assertEqual('INTEGER NULL', tap_type_to_target_type('mediumint', column_type))

    def test_tap_type_to_target_type_unsigned_integers_match_target_postgres(self):
        for column_type in (
            'smallint(5) unsigned',
            'smallint unsigned',
            'SMALLINT(5) UNSIGNED',
            'smallint(5) unsigned zerofill',
        ):
            self.assertEqual('INTEGER NULL', tap_type_to_target_type('smallint', column_type))
        for column_type in (
            'int(10) unsigned',
            'int unsigned',
            'INT(10) UNSIGNED',
            'int(10) unsigned zerofill',
        ):
            self.assertEqual('BIGINT NULL', tap_type_to_target_type('int', column_type))
        for column_type in (
            'bigint(20) unsigned',
            'bigint unsigned',
            'BIGINT(20) UNSIGNED',
            'bigint(20) unsigned zerofill',
        ):
            self.assertEqual('CHARACTER VARYING', tap_type_to_target_type('bigint', column_type))

    @staticmethod
    def test_sync_table_runs_successfully_returns_true():
        assertions.assert_sync_table_returns_true_on_success(
            sync_table, PACKAGE_IN_SCOPE, TAP, TARGET
        )

    @staticmethod
    def test_sync_table_exception_on_copy_table_returns_failed_table_name_and_exception():
        assertions.assert_sync_table_exception_on_failed_copy(
            sync_table, PACKAGE_IN_SCOPE, TAP, TARGET
        )

    @staticmethod
    def test_main_impl_with_all_tables_synced_successfully_should_exit_normally():
        assertions.assert_main_impl_exit_normally_on_success(
            main_impl, PACKAGE_IN_SCOPE, TAP, TARGET,
            pool_initializer=install_mysql_worker_signal_handlers,
        )

    @staticmethod
    def test_main_impl_with_one_table_fails_to_sync_should_exit_with_error():
        assertions.assert_main_impl_should_exit_with_error_on_failure(
            main_impl, PACKAGE_IN_SCOPE, TAP, TARGET,
            pool_initializer=install_mysql_worker_signal_handlers,
        )


if __name__ == '__main__':
    unittest.main()
