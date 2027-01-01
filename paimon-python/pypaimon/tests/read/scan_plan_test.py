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
from pypaimon.tests.split_utils import scan_with_stats
from pypaimon.execution.python.read.table_scan import PythonTableScan
from pypaimon.catalog.catalog_context import CatalogContext
from pypaimon.execution.native.catalog.rust_catalog import RustCatalogLoader, _options_to_native
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options import Options
from pypaimon.common.predicate import Predicate
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.globalindex.global_index_result import GlobalIndexResult
from pypaimon.globalindex.vector_search_result import ScoredGlobalIndexResult
from pypaimon.execution.native.runtime import native_runtime_available
from pypaimon.execution.native.table import _native_table, _resolved_schema_json, new_read_builder
from pypaimon.execution.native.read import NativeReadBuilder
from pypaimon.schema.variant_read_type import with_variant_extractions
from pypaimon.schema.data_types import AtomicType, DataField, MapType, MultisetType, RowType
from pypaimon.schema.table_schema import TableSchema
from pypaimon.table.bucket_mode import BucketMode
from pypaimon.utils.range import Range


def _variant_read_type_json(read_type, options):
    return json.dumps(RowType(True, with_variant_extractions(
        read_type, options)).to_dict())


def _rust_loader(options=None):
    return RustCatalogLoader(Mock(options=lambda: dict(options or {})))


def _rust_plan_table():
    from pypaimon.execution.native.rust_table import RustTable
    loader = _rust_loader()
    table = RustTable(Mock(), Mock(), '/native/table', TableSchema(0, []), catalog_loader=loader)
    table.current_branch = Mock(return_value='main')
    return table


def _scan(scan_type=PythonTableScan, predicate=None, limit=None, **kwargs):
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

    def test_native_planning_returns_sdk_scan_without_converting_splits_or_stats(self):
        table = _scan().table
        sdk = table._native_table.return_value.new_read_builder.return_value
        scan = NativeReadBuilder(table).with_limit(5).new_scan()
        self.assertIs(scan, sdk.new_scan.return_value)
        sdk.with_limit.assert_called_once_with(5)
        scan.plan.assert_not_called()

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
        from pypaimon.execution.native.read.table_read import new_reader
        read = new_reader(scan.table, None, projection)
        builder.with_include_row_kind.return_value = builder
        self.assertIs(read, builder.new_read.return_value)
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
        from pypaimon_rust import TableRead, TableScan, TableSchema as NativeTableSchema, TableType
        fake_mod.TableRead = TableRead
        fake_mod.TableScan = TableScan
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

    def test_plan_forwards_filter_limit_partition_and_time_travel(self):
        table = _scan().table
        sdk = table._native_table.return_value.new_read_builder.return_value
        table.is_snapshot_pinned.return_value = True
        table.resolve_snapshot.return_value = snapshot = Mock()
        fields = table.fields = [DataField(0, 'k', AtomicType('INT'))]
        spec = {'dt': '2026-08-02'}
        builder = NativeReadBuilder(table).with_limit(5).with_read_type(fields)
        builder.with_partition_filter(spec).new_scan()
        sdk.with_snapshot.assert_called_once_with(snapshot)
        sdk.with_limit.assert_called_once_with(5)
        sdk.with_read_type.assert_called_once_with(tuple(fields))
        sdk.with_partition_filter.assert_called_once_with(spec=spec)

    def test_plan_rejects_unknown_index_result_at_conversion(self):
        from pypaimon.execution.native.read.search_result import to_native_index_result
        with self.assertRaisesRegex(TypeError, "global-index result"):
            to_native_index_result(Mock(), object())

    def test_sdk_setup_failure_never_restarts_python_planning(self):
        table = _scan().table
        sdk = table._native_table.return_value.new_read_builder.return_value
        sdk.new_scan.side_effect = OSError("plan failed")
        with patch.object(PythonTableScan, 'plan', side_effect=AssertionError):
            with self.assertRaisesRegex(OSError, 'plan failed'):
                NativeReadBuilder(table).new_scan()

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
        table = _scan().table
        NativeReadBuilder(table).with_filter(predicate).new_scan()
        builder = table._native_table.return_value.new_read_builder.return_value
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


@pytest.mark.parametrize('ranges, expected', [([], []), ([(0, 0), (2, 2)], [1, 3])])
def test_sdk_selection_preserves_snapshot_stats_and_split_identity(tmp_path, ranges, expected):
    from pypaimon.tests.read_execution_protocol_test import _table
    from pypaimon_rust import Plan, Split, TableScan
    table = _table(tmp_path, True, options={'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'})
    builder = table.new_read_builder()
    scan = builder.new_scan().with_row_ranges(ranges)
    assert type(scan) is TableScan
    plan, stats = scan_with_stats(scan)
    assert type(plan) is Plan
    assert plan.snapshot_id() == 1
    assert stats is not None
    assert all(type(split) is Split for split in plan.splits())
    assert builder.new_read().to_arrow(plan)['id'].to_pylist() == expected
    with pytest.raises(TypeError):
        scan.plan(True)


@pytest.mark.parametrize('indexed', [False, True])
def test_native_primary_key_shards_apply_filter_and_limit_in_core(tmp_path, indexed):
    from pypaimon.tests.read_execution_protocol_test import _table
    table = _table(tmp_path, True, primary_keys=['id'], options={
        'bucket': '1', 'global-index.enabled': str(indexed).lower()})
    builder = table.new_read_builder().with_filter('id > 1').with_limit(1)
    reader = builder.new_read()
    rows = [v for i in range(2) for v in reader.to_arrow(
        builder.new_scan().with_shard(i, 2).plan())['id'].to_pylist()]
    assert rows == [2]


def test_global_index_selection_is_applied_in_rust(tmp_path):
    from pypaimon.tests.read_execution_protocol_test import _table
    table = _table(tmp_path, True, options={'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'})
    builder = table.new_read_builder()
    scan = builder.new_scan().with_global_index_result(GlobalIndexResult.create_empty())
    assert scan.plan().splits() == []
    bitmap = GlobalIndexResult.from_range(Range(1, 1)).results()
    scan.with_global_index_result(ScoredGlobalIndexResult.create(bitmap, lambda _: 0.75))
    plan = scan.plan()
    assert builder.new_read().to_arrow(plan).to_pydict() == {'id': [2]}
    assert plan.splits()[0].scores() == [0.75]
