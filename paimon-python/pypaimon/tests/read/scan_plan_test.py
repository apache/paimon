# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import json
import sys
import unittest
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock, patch

import pyarrow
import pytest
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.execution.python.read.table_scan import PythonTableScan
from pypaimon.catalog.catalog_context import CatalogContext
from pypaimon.execution.native.catalog.rust_catalog import RustCatalogLoader, _options_to_native
from pypaimon.execution.python.catalog.jdbc_catalog_loader import JdbcCatalogLoader
from pypaimon.common.options.core_options import CoreOptions, StartupMode
from pypaimon.common.options.options import Options
from pypaimon.common.predicate import Predicate
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.globalindex.global_index_result import GlobalIndexResult
from pypaimon.globalindex.vector_search_result import ScoredGlobalIndexResult
from pypaimon.execution.native.runtime import native_runtime_available
from pypaimon.execution.native.table import _native_table, _resolved_schema_json, new_read_builder
from pypaimon.execution.native.read.plan import NativeTableScan, create_scan
from pypaimon.schema.variant_read_type import with_variant_extractions
from pypaimon.schema.data_types import AtomicType, DataField, MapType, MultisetType, RowType
from pypaimon.schema.table_schema import TableSchema
from pypaimon.table.bucket_mode import BucketMode
from pypaimon.utils.range import Range


def _variant_read_type_json(read_type, options):
    return json.dumps(RowType(True, with_variant_extractions(
        read_type, options)).to_dict())


def _mock_plan(splits, snapshot_id=None):
    return SimpleNamespace(splits=lambda: splits, snapshot_id=lambda: snapshot_id)


def _mock_scan(splits, snapshot_id=None):
    return Mock(plan=Mock(return_value=_mock_plan(splits, snapshot_id)))


def _rust_loader(options=None):
    return RustCatalogLoader(Mock(options=lambda: dict(options or {})))


def _rust_plan_table():
    from pypaimon.execution.native.rust_table import RustTable
    loader = _rust_loader()
    table = RustTable(Mock(), Mock(), '/native/table', TableSchema(0, []), catalog_loader=loader)
    table.current_branch = Mock(return_value='main')
    return table


def _scan(scan_type=NativeTableScan, predicate=None, limit=None, **kwargs):
    scan = scan_type(Mock(), read_predicate=predicate, read_limit=limit, **kwargs)
    scan.table.is_snapshot_pinned.return_value = False
    scan.table.catalog_environment.table_query_auth.return_value = None
    scan.table.options.contains_key.return_value = False   # no time-travel
    scan.table.options.contains.return_value = False       # no incremental
    scan.table.options.merge_engine.return_value = None            # not first-row
    scan.table.options.query_auth_enabled = False
    scan.table.current_branch.return_value = 'main'
    scan.table.is_primary_key_table = False        # not a pk table
    scan.table.trimmed_primary_keys = ['k']        # non-empty trimmed pk
    scan.table.bucket_mode.return_value = BucketMode.HASH_FIXED
    scan.table._applied_dynamic_options = {}       # no copy() overrides
    scan.table.partition_keys = []                 # not partitioned
    scan.table.table_schema.id = 1
    scan.table.schema_manager.latest.return_value.id = 1   # loaded schema is latest
    scan.table.identifier.get_database_name.return_value = 'default'
    scan.table.catalog_loader = _rust_loader()
    return scan


class PlanTest(unittest.TestCase):

    def test_native_planning_returns_sdk_plan_without_converting_stats(self):
        scan = _scan()
        with patch('pypaimon.execution.native.read.plan.create_scan') as plan:
            self.assertIs(scan.plan(), plan.return_value.plan.return_value)
            plan.return_value.plan.assert_called_once_with(all_files=False)
            self.assertIs(scan.plan(all_files=True), plan.return_value.plan.return_value)
            plan.return_value.plan.assert_called_with(all_files=True)
            with self.assertRaises(TypeError):
                scan.plan(True)
            plan.return_value.plan.return_value.stats.assert_not_called()
            plan.return_value.plan.return_value.splits.assert_not_called()

    def test_variant_read_type_matches_java_interop_fixture(self):
        actual = _variant_read_type_json(
            [DataField(7, 'payload', AtomicType('VARIANT'))],
            {'payload': {
                'paths': ['$.x'],
                'target_type': pyarrow.float32(),
                'fail_on_error': False,
            }})
        # Parsed by Java VariantMetadataUtilsTest.testReadTypeJsonInteropWithRustAndPython.
        java_fixture = (
            '{"type":"ROW","fields":[{"id":7,"name":"payload",'
            '"type":{"type":"ROW","fields":[{"id":0,"name":"0",'
            '"type":"FLOAT","description":'
            '"__VARIANT_METADATA$.x;false;UTC"}],"nullable":true}}],'
            '"nullable":true}'
        )
        self.assertEqual(json.loads(actual), json.loads(java_fixture))

        strict = _variant_read_type_json(
            [DataField(7, 'payload', AtomicType('VARIANT'))],
            {'payload': {
                'paths': ['$.x'],
                'target_type': pyarrow.float32(),
                'fail_on_error': True,
            }})
        self.assertEqual(
            json.loads(strict)['fields'][0]['type']['fields'][0]['description'],
            '__VARIANT_METADATA$.x;true;UTC')

        mixed = _variant_read_type_json(
            [DataField(7, 'payload', AtomicType('VARIANT'))],
            {'payload': {
                'paths': ['$.x', '$.y'],
                'target_type': pyarrow.float32(),
                'fail_on_error': [False, True],
            }})
        children = json.loads(mixed)['fields'][0]['type']['fields']
        self.assertEqual(
            [child['description'] for child in children],
            ['__VARIANT_METADATA$.x;false;UTC',
             '__VARIANT_METADATA$.y;true;UTC'])

    def test_variant_read_type_rejects_semicolon_path(self):
        with self.assertRaisesRegex(ValueError, "must not contain ';'"):
            _variant_read_type_json(
                [DataField(7, 'payload', AtomicType('VARIANT'))],
                {'payload': {
                    'paths': ["$['a;b']"],
                    'target_type': pyarrow.float32(),
                    'fail_on_error': False,
                }})

    def test_builder_receives_variant_read_type(self):
        builder = Mock()
        builder.with_read_type.return_value = builder
        variant_fields = {
            'payload': {
                'paths': ['$.ratio'],
                'target_type': pyarrow.float32(),
                'fail_on_error': False,
            }
        }
        read_type = [
            DataField(1, 'id', AtomicType('INT')),
            DataField(2, 'payload', AtomicType('VARIANT')),
        ]

        scan = _scan()
        scan.table._native_table.return_value.new_read_builder.return_value = builder
        projection = with_variant_extractions(read_type, variant_fields)
        from pypaimon.execution.native.read.table_read import NativeReader
        read = NativeReader(scan.table, None, projection)
        builder.with_include_row_kind.return_value = builder
        self.assertIs(read._execution, builder.new_read.return_value)
        builder.with_read_type.assert_called_once_with(projection)
        fields = [field.to_dict() for field in projection]
        self.assertEqual([field['name'] for field in fields], ['id', 'payload'])
        self.assertEqual(fields[1]['id'], 2)
        self.assertEqual(fields[1]['type']['fields'][0]['type'], 'FLOAT')
        self.assertEqual(fields[1]['type']['fields'][0]['description'],
                         '__VARIANT_METADATA$.ratio;false;UTC')
        builder.with_projection.assert_not_called()

    def setUp(self):
        # Model an installed companion extension. Individual tests supply the
        # API objects they call through this module.
        fake_df = ModuleType('pypaimon_rust.datafusion')
        fake_df.PaimonCatalog = type(
            'PaimonCatalog', (), {'get_table': lambda self, name: None})
        fake_df.Split = type('Split', (), {'serialize': lambda self: b''})
        fake_df.TableScan = type('TableScan', (), {'with_global_index_result': lambda self, result: self})
        fake_mod = ModuleType('pypaimon_rust')
        from pypaimon_rust import TableSchema as NativeTableSchema, TableType
        fake_mod.TableSchema = NativeTableSchema
        fake_mod.TableType = TableType
        fake_mod.GlobalIndexResult = type("GlobalIndexResult", (), {})
        fake_mod.datafusion = fake_df
        fake_mod.ForkSafetyError = type('ForkSafetyError', (RuntimeError,), {})
        # Keep modules lazily imported by the scan available to later tests.
        self._modules = pytest.MonkeyPatch()
        self.addCleanup(self._modules.undo)
        self._modules.setitem(sys.modules, 'pypaimon_rust', fake_mod)
        self._modules.setitem(sys.modules, 'pypaimon_rust.datafusion', fake_df)

    def test_resolved_schema_json_uses_canonical_nested_collection_types(self):
        schema = TableSchema(id=7, highest_field_id=3, time_millis=0, fields=[
            DataField(0, 'attributes', MapType(False, AtomicType('STRING', False), RowType(True, [
                DataField(1, 'counts', MapType(True, AtomicType('STRING', False), AtomicType('INT', False))),
                DataField(2, 'tags', MultisetType(False, AtomicType('STRING', False))),
                DataField(3, 'groups', MultisetType(True, MapType(
                    False, AtomicType('STRING', False), AtomicType('INT'))))
            ])))
        ])
        table = SimpleNamespace(table_schema=schema)
        self.assertEqual(json.loads(_resolved_schema_json(table)), {
            'version': 3, 'id': 7, 'highestFieldId': 3, 'timeMillis': 0,
            'partitionKeys': [], 'primaryKeys': [], 'comment': None,
            'options': {},
            'fields': [{'id': 0, 'name': 'attributes', 'type': {
                'type': 'MAP NOT NULL', 'nullable': False, 'key': 'STRING NOT NULL',
                'value': {'type': 'ROW', 'nullable': True, 'fields': [
                    {'id': 1, 'name': 'counts', 'type': {
                        'type': 'MAP', 'nullable': True,
                        'key': 'STRING NOT NULL', 'value': 'INT NOT NULL'}},
                    {'id': 2, 'name': 'tags', 'type': {
                        'type': 'MULTISET NOT NULL', 'nullable': False, 'element': 'STRING NOT NULL'}},
                    {'id': 3, 'name': 'groups', 'type': {
                        'type': 'MULTISET', 'nullable': True, 'element': {
                            'type': 'MAP NOT NULL', 'nullable': False,
                            'key': 'STRING NOT NULL', 'value': 'INT'}}}]}}}],
        })

    @pytest.mark.execution_defaults
    def test_switch_defaults_on_and_can_be_disabled(self):
        from pypaimon.common.options.config import CatalogOptions
        self.assertEqual(Options({}).get(CatalogOptions.NATIVE_ENABLED), sys.version_info >= (3, 10))
        self.assertFalse(Options({"native.enabled": "false"}).get(CatalogOptions.NATIVE_ENABLED))

    def test_catalogless_standard_file_io_options_are_preserved(self):
        from pypaimon.execution.python.filesystem.pyarrow_file_io import PyArrowFileIO
        from pypaimon.execution.python.filesystem.resolving_file_io import ResolvingFileIO

        properties = Options({'s3.path-style-access': True, 's3.endpoint': 'http://localhost:9000'})
        # No storage connection is needed to check the resolved context transfer.
        arrow = PyArrowFileIO.__new__(PyArrowFileIO)
        arrow.properties = properties
        for file_io in (arrow, ResolvingFileIO(properties)):
            table = _rust_plan_table()
            table.catalog_loader = None
            table.file_io = file_io
            with patch('pypaimon_rust.datafusion.Table', create=True) as sdk:
                _native_table(table)
            self.assertEqual(sdk.from_resolved_schema.call_args[1]['options'], {
                's3.path-style-access': 'true', 's3.endpoint': 'http://localhost:9000'})

    def test_plan_uses_file_scanner_when_switch_off(self):
        fs = Mock()
        sentinel = object()
        fs.scan.return_value = sentinel
        scan = _scan(PythonTableScan)
        scan._file_scanner = Mock(return_value=fs)
        self.assertIs(scan.plan(), sentinel)
        fs.scan.assert_called_once_with()

    def test_plan_forwards_partition_filter_without_rechecking_splits(self):
        keep = Mock(partition=Mock(values=[2026, 7]))
        pred = Predicate('alwaysFalse', None, None)
        scan = _scan(partition_filter=pred)

        with patch('pypaimon.execution.native.read.plan.create_scan', return_value=_mock_scan([keep], 1)) as np:
            plan = scan.plan()

        np.assert_called_once_with(scan)
        self.assertEqual(plan.splits(), [keep])

    def test_plan_native_no_partition_predicate_keeps_all(self):
        splits = [Mock(partition=Mock(values=[1])), Mock(partition=Mock(values=[2]))]
        scan = _scan()
        with patch('pypaimon.execution.native.read.plan.create_scan', return_value=_mock_scan(splits, 1)):
            self.assertEqual(scan.plan().splits(), splits)

    def test_plan_forwards_filter_limit_partition_and_time_travel(self):
        predicate = PredicateBuilder.and_predicates([
            Predicate('equal', 0, 'k', [7]),
            Predicate('equal', 1, 'dt', ['2026-08-02']),
        ])
        fields = [DataField(0, 'k', AtomicType('INT')), DataField(1, 'dt', AtomicType('STRING'))]
        scan = _scan(limit=5, read_type=fields, predicate=predicate)
        scan.table.partition_keys = ['dt']
        scan.table._applied_dynamic_options = {'scan.snapshot-id': '3'}
        scan.table.options.contains_key.side_effect = (
            lambda key: key == 'scan.snapshot-id')
        scan.table.table_schema.id = 2
        scan.table.schema_manager.latest.return_value.id = 3
        split = Mock(partition=Mock(values=['2026-08-02']), snapshot_id=3)

        with patch('pypaimon.execution.native.read.plan.create_scan', return_value=_mock_scan([split], 3)) as np:
            plan = scan.plan()

        self.assertEqual(plan.snapshot_id(), 3)
        np.assert_called_once_with(scan)

    def test_plan_forwards_global_index_result(self):
        scan = _scan()
        scan.with_global_index_result(GlobalIndexResult.from_ranges([Range(1, 2), Range(5, 5)]))
        split = Mock(partition=Mock(values=[]), snapshot_id=3)

        with patch('pypaimon.execution.native.read.plan.create_scan', return_value=_mock_scan([split], 3)) as np:
            plan = scan.plan()

        np.assert_called_once_with(scan)
        self.assertEqual(plan.splits(), [split])

    def test_empty_global_index_result_does_not_fall_back(self):
        scan = _scan()
        scan.with_global_index_result(GlobalIndexResult.create_empty())

        with patch('pypaimon.execution.native.read.plan.create_scan', return_value=_mock_scan([], 1)) as np:
            plan = scan.plan()

        np.assert_called_once_with(scan)
        self.assertEqual(plan.splits(), [])

    def test_scored_global_index_result_retains_core_scores(self):
        from pypaimon.table.source.indexed_split import IndexedSplit
        from pypaimon.table.source.split import DataSplit

        scan = _scan()
        bitmap = GlobalIndexResult.from_range(Range(1, 1)).results()
        result = ScoredGlobalIndexResult.create(bitmap, lambda _: 0.75)
        scan.with_global_index_result(result)
        split = IndexedSplit(DataSplit([], None, 0), [Range(1, 1)], [0.75])
        with patch('pypaimon.execution.native.read.plan.create_scan', return_value=_mock_scan([split], 9)) as np:
            plan = scan.plan()
        self.assertIs(np.call_args[0][0].global_index_result, result)
        self.assertIsNone(np.call_args[0][0].row_ranges)
        self.assertEqual(plan.splits()[0].scores(), [0.75])
        self.assertEqual(plan.snapshot_id(), 9)

    def test_plan_rejects_unknown_index_result_at_conversion(self):
        from pypaimon.execution.native.read.search_result import to_native_index_result
        with self.assertRaisesRegex(TypeError, "global-index result"):
            to_native_index_result(Mock(), object())

    def _assert_native_scan(self, scan):
        builder = scan.table._native_table.return_value.new_read_builder.return_value
        self.assertIs(scan._execution, builder.new_scan.return_value)

    def test_native_scan_does_not_load_catalog_context(self):
        scan = _scan()
        with patch.object(scan.table.catalog_loader, 'context', side_effect=AssertionError('loaded context')):
            self._assert_native_scan(scan)

    def test_planning_supports_creation_time_scans(self):
        for key in (py_options.SCAN_FILE_CREATION_TIME_MILLIS.key(),
                    py_options.SCAN_CREATION_TIME_MILLIS.key()):
            with self.subTest(key=key):
                scan = _scan()
                scan.table.options.contains_key.side_effect = (
                    lambda candidate, key=key: candidate == key)

                self._assert_native_scan(scan)

    def test_latest_delta_supports_native_planning(self):
        scan = _scan()
        scan.table.options.startup_mode.return_value = StartupMode.LATEST_DELTA

        self._assert_native_scan(scan)

    def test_plan_native_empty_preserves_snapshot_without_fallback(self):
        for snapshot_id in (None, 7):
            with self.subTest(snapshot_id=snapshot_id):
                scan = _scan()
                with patch('pypaimon.execution.native.read.plan.create_scan',
                           return_value=_mock_scan([], snapshot_id)):
                    result = scan.plan()
                self.assertEqual(result.splits(), [])
                self.assertEqual(result.snapshot_id(), snapshot_id)

    def test_family_search_modes_use_native_plan(self):
        scan = _scan()
        scan.table.options.contains_key.side_effect = (
            lambda key: key == 'scalar-index.search-mode')
        scan.table._applied_dynamic_options = {
            'scalar-index.search-mode': 'full',
        }
        split = Mock(partition=Mock(values=[]), snapshot_id=1)

        with patch('pypaimon.execution.native.read.plan.create_scan',
                   return_value=_mock_scan([split], 1)) as native:
            self.assertEqual(scan.plan().splits(), [split])

        native.assert_called_once()

    def test_removing_search_mode_uses_native_plan(self):
        scan = _scan()
        scan.table._applied_dynamic_options = {
            'scalar-index.search-mode': None,
        }

        with patch('pypaimon.execution.native.read.plan.create_scan',
                   return_value=_mock_scan([], 1)) as native:
            self.assertEqual(scan.plan().snapshot_id(), 1)

        native.assert_called_once()

    def test_dynamic_read_option_uses_native_plan(self):
        scan = _scan()
        scan.table._applied_dynamic_options = {
            'blob-as-descriptor': 'true',
            'read.batch-size': '2048',
            'read.parallelism': '2',
        }
        split = Mock(partition=Mock(values=[]), snapshot_id=1)

        with patch(
                'pypaimon.execution.native.read.plan.create_scan',
                return_value=_mock_scan([split], 1)) as native:
            self.assertEqual(scan.plan().splits(), [split])

        native.assert_called_once()

    def test_unknown_dynamic_option_uses_native_plan(self):
        scan = _scan()
        scan.table._applied_dynamic_options = {
            'future.scan-option': 'value',
        }

        with patch('pypaimon.execution.native.read.plan.create_scan',
                   return_value=_mock_scan([], 1)) as native:
            self.assertEqual(scan.plan().snapshot_id(), 1)

        native.assert_called_once()

    def test_plan_error_does_not_restart_python_scan(self):
        scan = _scan()
        with patch('pypaimon.execution.native.read.plan.create_scan',
                   side_effect=RuntimeError('unsupported scheme viewfs://')):
            with self.assertRaisesRegex(RuntimeError, 'unsupported scheme'):
                scan.plan()

    def test_plan_propagates_native_fork_safety_error(self):
        class ForkSafetyError(RuntimeError):
            pass

        module = ModuleType('pypaimon_rust')
        module.ForkSafetyError = ForkSafetyError
        scan = _scan()
        self._modules.setitem(sys.modules, 'pypaimon_rust', module)
        with patch(
                'pypaimon.execution.native.read.plan.create_scan',
                side_effect=ForkSafetyError('cannot reuse Jindo after fork')):
            with self.assertRaises(ForkSafetyError):
                scan.plan()

    def test_python_jdbc_catalog_keeps_python_planning(self):
        fs = Mock()
        scan = _scan(PythonTableScan)
        scan._file_scanner = Mock(return_value=fs)
        scan.table.catalog_loader = JdbcCatalogLoader(
            CatalogContext.create_from_options(Options({})))
        with patch('pypaimon.execution.native.read.plan.create_scan') as native:
            self.assertIs(scan.plan(), fs.scan.return_value)
        native.assert_not_called()

    def test_scan_with_stats_preserves_native_empty_snapshot(self):
        from pypaimon.diagnostics.scan_stats import ScanStats
        scan = _scan()
        native = Mock()
        native.snapshot_id.return_value = 7
        native.stats.return_value.to_dict.return_value = dict(
            manifest_files_before_partition_pruning=0, manifest_files_after_partition_pruning=0,
            manifest_entries_read=0, final_splits=0)
        with patch('pypaimon.execution.native.read.plan.create_scan',
                   return_value=Mock(plan=Mock(return_value=native))) as np:
            plan, stats = scan.scan_with_stats()
        self.assertIs(plan, native)
        self.assertEqual(plan.snapshot_id(), 7)
        self.assertIsInstance(stats, ScanStats)
        self.assertEqual(stats.planning_counters['final_splits'], 0)
        np.assert_called_once_with(scan)

    def test_catalog_options_are_normalized_for_rust(self):
        self.assertEqual(_options_to_native({
            'warehouse': '/tmp/warehouse', 'data-token.enabled': True, 'retry-count': 3, 'unset': None,
        }), {'warehouse': '/tmp/warehouse', 'data-token.enabled': 'true', 'retry-count': '3'})

    def test_native_oss_uses_only_explicit_sdk_options(self):
        from pypaimon import CatalogFactory

        for impl in (None, 'legacy', 'jindo', 'cpp'):
            options = {'warehouse': 'oss://bucket/warehouse', 'native.enabled': 'true'}
            if impl is not None:
                options['fs.oss.impl'] = impl
            with patch('pypaimon.execution.python.common.jindo.JINDO_AVAILABLE', True), \
                    patch('pypaimon_rust.datafusion.PaimonCatalog') as create:
                create.return_value.options.return_value = options
                CatalogFactory.create(options)
            create.assert_called_once_with(options)

    def test_cpp_options_survive_python_backend_selection(self):
        from pypaimon.execution.python.filesystem.oss_file_io import OssFileIO

        options = Options({'fs.oss.impl': 'cpp', 'fs.oss.python.impl': 'legacy',
                           'fs.oss.cpp.library.path': '/test/libbridge.so',
                           'fs.oss.cpp.max.concurrent.requests': '4'})
        for metastore in ('filesystem', 'rest'):
            options.data['metastore'] = metastore
            with patch.object(OssFileIO, '_initialize_oss_fs'), patch(
                    'pypaimon.execution.python.common.jindo.JINDO_AVAILABLE', True):
                OssFileIO('oss://bucket/table', options)
                native_options = _options_to_native(options.to_map())
            for key, value in options.to_map().items():
                self.assertEqual(native_options[key], value)

    def test_blob_as_descriptor_is_forwarded_to_rust(self):
        for value in ('true', 'false', True, False):
            with self.subTest(value=value):
                options = {'blob-as-descriptor': value}
                table = SimpleNamespace(
                    table_schema=TableSchema(0, [], options=options))
                self.assertEqual(
                    json.loads(_resolved_schema_json(table))['options']['blob-as-descriptor'],
                    str(value).lower())

    def test_predicate_is_passed_directly_to_rust(self):
        predicate = PredicateBuilder.and_predicates([
            Predicate('greaterOrEqual', 0, 'k', [10]),
            Predicate('in', 1, 'v', ['a', 'b']),
        ])
        scan = _scan(predicate=predicate)
        scan.plan()
        builder = scan.table._native_table.return_value.new_read_builder.return_value
        builder.with_filter.assert_called_once_with(predicate)

    def test_resolved_schema_preserves_options_and_stringifies_values(self):
        options = {
            'source.split.target-size': '1 kb',
            'source.split.open-file-cost': '128 b',
            'deletion-vectors.merge-on-read': 'true',
            'scan.snapshot-id': '9',
            'scan.watermark': 200,
            'global-index.search-mode': 'detail',
            'scalar-index.search-mode': 'full',
            'vector-index.search-mode': 'fast',
            'full-text-index.search-mode': 'fast',
            'read.batch-size': 32,
            'custom.read-option': True,
            'removed.option': None,
        }
        table = SimpleNamespace(
            table_schema=TableSchema(0, [], options=options))
        self.assertEqual(json.loads(_resolved_schema_json(table))['options'], {
            'source.split.target-size': '1 kb',
            'source.split.open-file-cost': '128 b',
            'deletion-vectors.merge-on-read': 'true',
            'scan.snapshot-id': '9',
            'scan.watermark': '200',
            'global-index.search-mode': 'detail',
            'scalar-index.search-mode': 'full',
            'vector-index.search-mode': 'fast',
            'full-text-index.search-mode': 'fast',
            'read.batch-size': '32',
            'custom.read-option': 'true',
        })
        self.assertEqual(table.table_schema.options, options)

    def test_resolved_schema_preserves_effective_query_auth_flag(self):
        for value, expected in [
                ('true', 'true'), ('TRUE', 'true'), ('on', 'true'), ('yes', 'true'),
                ('1', 'true'), (' true ', 'true'), (True, 'true'), (2, 'true'),
                ('false', 'false'), ('off', 'false'), ('0', 'false'), (False, 'false')]:
            with self.subTest(value=value):
                options = {'query-auth.enabled': value}
                table = SimpleNamespace(table_schema=TableSchema(0, [], options=options))
                resolved = json.loads(_resolved_schema_json(table))['options']
                self.assertEqual(resolved, {'query-auth.enabled': expected})
                self.assertEqual(table.table_schema.options, options)

    def test_resolved_schema_preserves_timestamp_selectors(self):
        for key, value in (('scan.timestamp', '2026-09-22T00:00:00'),
                           ('scan.timestamp-millis', 1790035200000)):
            with self.subTest(key=key):
                options = {key: value}
                table = SimpleNamespace(
                    table_schema=TableSchema(0, [], options=options))
                resolved = json.loads(_resolved_schema_json(table))['options']
                self.assertEqual(resolved, {key: str(value)})
                self.assertEqual(table.table_schema.options, options)

    def test_rest_catalog_retains_response_for_native_reads(self):
        from pypaimon.execution.python.rest.api_response import GetTableResponse
        from pypaimon.execution.python.catalog.rest_catalog import RESTCatalog
        from pypaimon.common.identifier import Identifier
        from pypaimon.schema.schema import Schema

        catalog = RESTCatalog.__new__(RESTCatalog)
        catalog.context = CatalogContext.create_from_options(Options({'warehouse': 'test'}))
        catalog.create = Mock()
        identifier = Identifier.create('db', 't')
        response = GetTableResponse(
            'uuid', 't', '/warehouse/t', True, 3,
            Schema(fields=[DataField(4, 'id', AtomicType('INT'))]))
        metadata = catalog.to_table_metadata('db', response)
        catalog.load_table(identifier, Mock(), Mock(), lambda _: metadata)
        environment = catalog.create.call_args[0][3]
        saved = json.loads(environment.rest_table_response)
        self.assertEqual(saved['id'], 'uuid')
        self.assertTrue(saved['isExternal'])
        self.assertEqual(saved['schemaId'], 3)
        self.assertEqual(saved['schema']['fields'][0]['id'], 4)

    def test_rest_native_builder_reuses_loaded_metadata(self):
        from pypaimon.common.identifier import Identifier

        loader = _rust_loader({
            'metastore': 'rest', 'uri': 'http://localhost:1', 'warehouse': 'test', 'data-token.enabled': 'true',
            'fs.oss.impl': 'cpp', 'fs.oss.python.impl': 'legacy',
            'fs.oss.cpp.library.path': '/test/libbridge.so'})
        from pypaimon.execution.native.rust_table import RustTable

        identifier = Identifier('db', 't', branch='dev')
        from pypaimon.execution.native.file_io import RustFileIO
        native = Mock()
        native.branch.return_value = 'dev'
        table = RustTable(RustFileIO(native, Options({})), identifier, 'oss://bucket/t',
                          TableSchema(), catalog_loader=loader, native=native)
        builder = native.new_read_builder.return_value
        with patch.object(loader, 'native_catalog', side_effect=AssertionError('reopened catalog')), \
                patch('pypaimon.execution.native.table._resolved_schema_json',
                      side_effect=AssertionError('rebuilt schema')):
            for _ in range(3):
                self.assertIs(new_read_builder(table), builder)
            pinned = table.copy_with_snapshot(None)
            self.assertIs(pinned._native_table(), native)
            self.assertIs(table._native_table(), native)
            builder.reset_mock()
            self.assertIs(new_read_builder(pinned), builder)
            builder.with_snapshot.assert_called_once_with(None)
            builder.with_full_scan.assert_not_called()
            builder.reset_mock()
            self.assertIs(new_read_builder(table), builder)
            builder.with_snapshot.assert_not_called()
        native._with_catalog.assert_not_called()

    def test_plan_keeps_split_and_delays_file_conversion(self):
        table = Mock()
        table.current_branch.return_value = 'main'
        split = Mock()
        split.partition_bytes.return_value = b''
        split.deletion_files.return_value = split.row_ranges.return_value = split.auth_result.return_value = None
        split.data_files.return_value = [object()]
        builder = Mock()
        builder.with_row_ranges.return_value = builder
        builder.new_scan.return_value.plan.return_value.splits.return_value = [split]
        builder.new_scan.return_value.plan.return_value.snapshot_id.return_value = 3

        table._native_table.return_value.new_read_builder.return_value = builder
        result = create_scan(NativeTableScan(table, row_ranges=((1, 2),))).plan()

        decoded, = result.splits()
        self.assertIs(decoded, split)
        self.assertEqual(result.snapshot_id(), 3)
        builder.with_row_ranges.assert_called_once_with(((1, 2),))
        split.serialize.assert_not_called()
        split.data_files.assert_not_called()
        split.partition_fields.assert_not_called()
        split.auth_result.assert_not_called()
        split.row_ranges.assert_not_called()

    def test_plan_empty_snapshot_reports_snapshot_id(self):
        for snapshot_id in (None, 7):
            with self.subTest(snapshot_id=snapshot_id):
                table = _scan().table
                table.table_schema = Mock(fields=[], partition_keys=[])
                rust_plan = SimpleNamespace(
                    splits=lambda: [], stats=lambda: None, snapshot_id=lambda: snapshot_id)
                scan = SimpleNamespace(plan=lambda: rust_plan)
                builder = Mock()
                builder.new_scan.return_value = scan
                table._native_table.return_value.new_read_builder.return_value = builder
                plan = create_scan(NativeTableScan(table)).plan()
                self.assertIs(plan, rust_plan)
                self.assertEqual(plan.snapshot_id(), snapshot_id)
                self.assertEqual(plan.splits(), [])

    def test_plan_branch_resolution(self):
        table = _rust_plan_table()
        table.table_path = '/native/branch-table'
        table.table_schema = TableSchema(0, [])
        table.options = CoreOptions(Options({}))
        table.current_branch.return_value = 'b1'
        rust_plan = SimpleNamespace(splits=lambda: [], stats=lambda: None, snapshot_id=lambda: 7)
        scan = Mock()
        scan.plan.return_value = rust_plan
        rt = Mock()
        rt.branch.return_value = 'b1'
        rt.new_read_builder.return_value.new_scan.return_value = scan
        from_schema = table.catalog_loader.native_catalog().table_from_resolved_schema
        from_schema.return_value = rt
        plan = new_read_builder(table).new_scan().plan()
        self.assertEqual(plan.snapshot_id(), 7)
        scan.plan.assert_called_once_with()
        rt.new_read_builder.return_value.with_snapshot.assert_not_called()
        self.assertEqual(from_schema.call_args.kwargs['branch'], 'b1')

    def test_read_builder_requires_resolved_schema(self):
        for metastore in ('filesystem', 'rest'):
            with self.subTest(metastore=metastore):
                table = _rust_plan_table()
                table.table_path = '/native/resolved-table'
                table.table_schema = TableSchema(0, [], options={'read.batch-size': 32})
                table.options = CoreOptions(Options(table.table_schema.options))
                incomplete_table = SimpleNamespace(
                    location=lambda: table.table_path, new_read_builder=Mock())
                catalog = SimpleNamespace(options=lambda: {'metastore': metastore},
                                          get_table=lambda _: incomplete_table)
                table.catalog_loader = RustCatalogLoader(catalog)
                with self.assertRaises(AttributeError):
                    new_read_builder(table)
                incomplete_table.new_read_builder.assert_not_called()

    def test_explicit_row_ranges_are_forwarded(self):
        for ranges in ([], [Range(1, 2), Range(5, 8)]):
            with self.subTest(ranges=ranges):
                scan = _scan()
                scan.table.options = CoreOptions.from_dict({'data-evolution.enabled': 'true'})
                scan.with_row_ranges(ranges)
                with patch('pypaimon.execution.native.read.plan.create_scan',
                           return_value=_mock_scan([], 3)) as native:
                    result = scan.plan()
                self.assertEqual(result.snapshot_id(), 3)
                self.assertEqual(native.call_args[0][0].row_ranges,
                                 tuple((r.from_, r.to) for r in ranges))

    def test_append_distribution_uses_native_order(self):
        for selection in ('with_shard', 'with_slice'):
            with self.subTest(selection=selection):
                scan = _scan()
                getattr(scan, selection)(0, 2)
                with patch('pypaimon.execution.native.read.plan.create_scan',
                           return_value=_mock_scan([], 3)) as native:
                    self.assertEqual(scan.plan().snapshot_id(), 3)
                native.assert_called_once()

    def test_watermark_forwarding_uses_native_plan(self):
        scan = _scan()
        scan.table.options = Options({'scan.watermark': '200'})
        scan.table._applied_dynamic_options = {'scan.watermark': '200'}
        scan.table.schema_manager.latest.return_value.id = 2
        with patch('pypaimon.execution.native.read.plan.create_scan',
                   return_value=_mock_scan([], 1)) as native:
            self.assertEqual(scan.plan().snapshot_id(), 1)
        native.assert_called_once()

    def test_deletion_vectors_use_native_plan_for_bucket_layouts(self):
        for bucket_local in (False, True):
            for merge_on_read in (False, True):
                with self.subTest(bucket_local=bucket_local,
                                  merge_on_read=merge_on_read):
                    scan = _scan()
                    scan.table.options = Options({
                        'index-file-in-data-file-dir': str(bucket_local).lower(),
                        'deletion-vectors.merge-on-read': str(merge_on_read).lower(),
                    })
                    with patch('pypaimon.execution.native.read.plan.create_scan',
                               return_value=_mock_scan([], 1)) as native:
                        self.assertEqual(scan.plan().snapshot_id(), 1)
                    native.assert_called_once()

    def test_incremental_timestamp_options_are_resolved_in_core(self):
        scan = _scan()
        scan.table.options = Options({'incremental-between-timestamp': '100,200'})
        scan.table._applied_dynamic_options = {'incremental-between-timestamp': '100,200'}
        with patch('pypaimon.execution.native.read.plan.create_scan',
                   return_value=_mock_scan([], 4)) as native:
            self.assertEqual(scan.plan().snapshot_id(), 4)
        self.assertNotIn('incremental_range', native.call_args[1])

    def test_incremental_event_windows_use_native_planning(self):
        for options in ({'incremental-between': '1,2'},
                        {'incremental-between': 'a,b', 'incremental-between-tag-to-snapshot': 'true'},
                        {'incremental-between-timestamp': '100,200', 'incremental-between-scan-mode': 'changelog'}):
            with self.subTest(options=options):
                scan = _scan()
                scan.table.options = Options(options)
                with patch('pypaimon.execution.native.read.plan.create_scan',
                           return_value=_mock_scan([], 2)) as native:
                    self.assertEqual(scan.plan().snapshot_id(), 2)
                native.assert_called_once()

    def test_native_calls_capture_each_configuration(self):
        scan = _scan()
        with patch('pypaimon.execution.native.read.plan.new_read_builder') as builder:
            sdk = builder.return_value.new_scan
            second = _mock_scan([], 5)
            second.with_row_position_slice.return_value = second
            sdk.side_effect = [_mock_scan([], 4), second]
            self.assertEqual(scan.plan().snapshot_id(), 4)
            first = scan._execution
            self.assertEqual(scan.with_slice(1, 2).plan().snapshot_id(), 5)
            first.with_row_position_slice.assert_not_called()
            second.with_row_position_slice.assert_called_once_with(1, 2)
            self.assertEqual(sdk.call_count, 2)

    def test_empty_incremental_window_still_runs_core_planning(self):
        scan = _scan()
        scan.table.options = Options({'incremental-between-timestamp': '100,200'})
        with patch('pypaimon.execution.native.read.plan.create_scan', return_value=_mock_scan([])) as native:
            plan = scan.plan()
        self.assertEqual(plan.splits(), [])
        self.assertIsNone(plan.snapshot_id())
        native.assert_called_once()

    def test_primary_key_shard_and_limit_are_planned_in_rust(self):
        scan = _scan(limit=1)
        scan.table.is_primary_key_table = True
        scan.table.options = CoreOptions.from_dict({'global-index.enabled': 'false'})
        scan.with_shard(1, 2)
        # A file-name shard may own files from any bucket; never filter the
        # already-selected Rust splits again using a Python bucket rule.
        splits = [Mock(bucket=0)]
        with patch('pypaimon.execution.native.read.plan.create_scan', return_value=_mock_scan(splits, 3)) as native:
            self.assertEqual(scan.plan().splits(), splits)
        request = native.call_args[0][0]
        self.assertEqual(request.shard, (1, 2))
        self.assertEqual(native.call_args[0][0].read_limit, 1)

    def test_primary_key_shard_uses_native_index_refinement(self):
        predicate = Mock()
        scan = _scan(limit=1, predicate=predicate)
        scan.table.is_primary_key_table = True
        scan.table.options = CoreOptions.from_dict({'global-index.enabled': 'true'})
        scan.with_shard(1, 2)
        splits = [Mock(bucket=0), Mock(bucket=0)]
        # Rust receives the predicate and owns refinement before LIMIT.
        with patch('pypaimon.execution.native.read.plan.create_scan', return_value=_mock_scan(splits[1:], 3)) as native:
            self.assertEqual(scan.plan().splits(), splits[1:])
        request = native.call_args[0][0]
        self.assertEqual(request.shard, (1, 2))
        self.assertEqual(native.call_args[0][0].read_limit, 1)
        self.assertIs(native.call_args[0][0].read_predicate, predicate)

    def test_runtime_availability_handles_uninstalled_extension(self):
        with patch('pypaimon.execution.native.runtime.import_module', side_effect=ImportError('not installed')):
            self.assertFalse(native_runtime_available())

    def test_runtime_availability_does_not_probe_versioned_apis(self):
        fake_df = ModuleType('pypaimon_rust.datafusion')
        fake_mod = ModuleType('pypaimon_rust')
        fake_mod.datafusion = fake_df
        self._modules.setitem(sys.modules, 'pypaimon_rust', fake_mod)
        self._modules.setitem(sys.modules, 'pypaimon_rust.datafusion', fake_df)
        self.assertTrue(native_runtime_available())


if __name__ == '__main__':
    unittest.main()
