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


"""Catalog lifetime, metadata freshness and Table bindings on real files."""

import json
import pickle
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.common.options.config import CatalogOptions
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.tests.native_plan_resolved_schema_test import _write
from pypaimon.tests.native_plan_rest_test import rest_catalog  # noqa: F401
from pypaimon.tests.rest.rest_branch_transport_test import transport_catalog, transport_server  # noqa: F401


pytestmark = pytest.mark.native_plan


@pytest.fixture(params=['filesystem', 'rest'])
def catalog(request, tmp_path):
    pytest.importorskip('pypaimon_rust.datafusion')
    if request.param == 'rest':
        return request.getfixturevalue('rest_catalog')[0]
    cat = CatalogFactory.create({'warehouse': str(tmp_path)})
    cat.create_database('default', True)
    return cat


def _create(cat):
    cat.create_table('default.t', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int64())]), options={
            'bucket': '-1', 'file.format': 'parquet',
            'scan.native-plan.enabled': 'true', 'read.native.enabled': 'true'}), False)


def _read(table):
    builder = table.new_read_builder()
    plan = builder.new_scan().plan()
    splits = plan.splits()
    assert splits and all(getattr(s, '_native_split', None) is not None for s in splits)
    with patch('pypaimon.execution.python.read.table_read.PythonTableRead._create_split_read',
               side_effect=AssertionError('unexpected Python read')):
        return sorted(builder.new_read().to_arrow(splits)['id'].to_pylist())


def test_alter_nested_fields_and_nullable_metadata_stays_native(catalog):
    from pypaimon.catalog.filesystem_catalog import FileSystemCatalog
    from pypaimon.schema.data_types import AtomicType

    schema = pa.schema([('id', pa.int64()), ('r', pa.struct([('n', pa.int32())]))])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(schema), False)
    original = catalog.get_table('default.t').table_schema
    # The REST fixture runs a Python SchemaManager on the server.
    path = ('pypaimon.schema.schema_manager.SchemaManager.commit_changes'
            if isinstance(catalog, FileSystemCatalog) else 'pypaimon.api.rest_api.RESTApi.alter_table')
    with patch(path, side_effect=AssertionError('unexpected Python ALTER')):
        catalog.alter_table('default.t', [
            SchemaChange.update_column_default_value(['id'], '42'),
            SchemaChange.update_column_comment('id', 'identifier'),
            SchemaChange.rename_column(['r', 'n'], 'value'),
            SchemaChange.update_column_type(['r', 'value'], AtomicType('BIGINT')),
            SchemaChange.update_column_comment(['r', 'value'], 'nested'),
        ])
        changed = catalog.get_table('default.t').table_schema
        assert changed.id == original.id + 1
        assert changed.fields[0].default_value == '42'
        assert changed.fields[0].description == 'identifier'
        nested = changed.fields[1].type.fields[0]
        assert nested.id == original.fields[1].type.fields[0].id
        assert (nested.name, nested.type.type, nested.description) == ('value', 'BIGINT', 'nested')
        catalog.alter_table('default.t', [
            SchemaChange.update_column_default_value(['id'], None),
            SchemaChange.update_column_comment('id', None),
            SchemaChange.update_column_comment(['r', 'value'], None),
        ])
        cleared = catalog.get_table('default.t').table_schema
        assert cleared.id == changed.id + 1
        assert cleared.fields[0].default_value is None
        assert cleared.fields[0].description is None
        assert cleared.fields[1].type.fields[0].description is None


def test_rest_commit_without_table_uuid_stays_native(request):
    from dataclasses import replace

    pytest.importorskip('pypaimon_rust.datafusion')
    cat, _ = request.getfixturevalue('rest_catalog')
    _create(cat)
    table = cat.get_table('default.t')
    _write(table, [{'id': 1}])
    latest = table.snapshot_manager().get_latest_snapshot()
    following = replace(latest, id=latest.id + 1, uuid='next-snapshot')
    with patch('pypaimon.api.rest_api.RESTApi.commit_snapshot',
               side_effect=AssertionError('unexpected Python commit')):
        assert not cat.commit_snapshot(table.identifier, None, 'wrong-base', following, [])
        assert cat.commit_snapshot(table.identifier, None, latest.uuid, following, [])
    assert table.snapshot_manager().get_latest_snapshot().id == following.id


def test_table_and_loader_reuse_catalog_without_pinning_latest(catalog):
    _create(catalog)
    table = catalog.get_table('default.t')
    loader = table.catalog_environment.catalog_loader
    context = loader.context()
    kind = context.options.get(CatalogOptions.METASTORE) or 'filesystem'
    native = context.native_catalog(kind)
    assert native is not None
    assert loader.load().catalog_loader().context().native_catalog(kind) is native
    with ThreadPoolExecutor(max_workers=4) as pool:
        handles = list(pool.map(lambda _: table._native_table(), range(8)))
    assert all(t is handles[0] for t in handles)
    _write(table, [{'id': 1}])
    assert _read(table) == [1]
    frozen = table._copy_with_snapshot(table.snapshot_manager().get_latest_snapshot())
    _write(catalog.get_table('default.t'), [{'id': 2}])
    assert _read(table) == [1, 2]
    assert _read(frozen) == [1]
    assert _read(table.copy({'read.batch-size': '2'})) == [1, 2]
    assert table._native_table() is handles[0]


@pytest.mark.parametrize('warehouse', ['./local warehouse', 'missing/../local warehouse', 'file:local%20warehouse'])
def test_relative_warehouse_retains_native_location(tmp_path, monkeypatch, warehouse):
    pytest.importorskip('pypaimon_rust.datafusion')
    monkeypatch.chdir(tmp_path)
    cat = CatalogFactory.create({'warehouse': warehouse})
    assert cat._native_catalog() is not None
    cat.create_database('default', True)
    _create(cat)
    table = cat.get_table('default.t')
    assert table._native_table().location() == str(tmp_path / 'local warehouse' / 'default.db' / 't')
    _write(table, [{'id': 1}])
    serialized = pickle.dumps(table)
    monkeypatch.chdir(tmp_path.parent)
    assert _read(pickle.loads(serialized)) == [1]


def test_serialized_table_keeps_its_schema_and_rebuilds_local_resources(catalog):
    _create(catalog)
    table = catalog.get_table('default.t')
    original = table._native_table()
    serialized = pickle.dumps(table)
    catalog.alter_table('default.t', [SchemaChange.rename_column('id', 'renamed')])
    restored = pickle.loads(serialized)
    assert restored._native_table() is not original
    assert restored._native_table() is restored._native_table()
    assert restored.field_names == ['id']
    assert catalog.get_table('default.t').field_names == ['renamed']


@pytest.mark.parametrize('enabled', [True, False])
def test_format_metadata_cache_spans_get_table_only_within_catalog(catalog, tmp_path, enabled):
    context = catalog.catalog_loader().context()
    options = dict(context.options.to_map())
    options['cache.file-format-metadata.max-size'] = '67108864' if enabled else '0'
    options['local-cache.enabled'] = 'false'
    cat = CatalogFactory.create(options)
    _create(cat)
    table = cat.get_table('default.t')
    _write(table, [{'id': 1}])
    assert _read(table) == [1]

    # A stale footer on a disposable file distinguishes a metadata cache hit
    # from a fresh object-store read. Restore it even on assertion failure.
    [parquet] = tmp_path.rglob('*.parquet')
    with parquet.open('r+b') as stream:
        stream.seek(-4, 2)
        magic = stream.read(4)
        assert magic == b'PAR1'
        try:
            stream.seek(-4, 2)
            stream.write(b'test')
            stream.flush()
            if enabled:
                assert _read(cat.get_table('default.t')) == [1]
            else:
                with pytest.raises((ValueError, RuntimeError), match='(?i)parquet'):
                    _read(cat.get_table('default.t'))
            with pytest.raises((ValueError, RuntimeError), match='(?i)parquet'):
                _read(CatalogFactory.create(options).get_table('default.t'))
        finally:
            stream.seek(-4, 2)
            stream.write(magic)


def test_rest_catalog_metadata_reuses_native_transport(transport_server):  # noqa: F811
    from pypaimon.api.api_response import SemanticViewDefinition
    from pypaimon.catalog.model import ModelField, ProviderModelDefinition
    from pypaimon.common.identifier import Identifier
    from pypaimon.function.function_change import FunctionChange

    pytest.importorskip('pypaimon_rust.datafusion')
    server = transport_server
    server.require_v4 = True
    cat = transport_catalog(server, **{
        'catalog.native.enabled': 'true', 'token.provider': 'dlf', 'dlf.region': 'cn-hangzhou',
        'dlf.signing-algorithm': 'openapi-v4', 'dlf.access-key-id': 'test-key',
        'dlf.access-key-secret': 'test-secret', 'dlf.security-token': 'test-sts',
    })
    native = cat.context.native_catalog('rest')
    assert native is not None
    server.requests.clear()
    model = ProviderModelDefinition('vendor', 'v1', [ModelField('photo', 'BLOB')])
    stored = {'name': 'classifier', 'definition': model.to_wire()}
    view = {'name': 'saved', 'definition': {'format': 'yaml', 'content': 'stored'}}
    responses = iter([
        {'functions': [{'database': 'db', 'object': 'fn'}]},
        {'functionDetails': [{'name': 'fn', 'deterministic': True, 'definitions': {}}]}, None,
        stored, stored, {'models': [], 'nextPageToken': 'a+b /'}, {'models': [stored]}, None,
        view, view, {'semanticViews': ['..']}, None,
    ])
    server.respond = lambda *_: (200, json.dumps(next(responses)))

    assert cat.list_functions_paged_globally('db%', 'fn%').elements == [Identifier.create('db', 'fn')]
    assert cat.list_function_details_paged('db').elements[0].full_name() == 'db.fn'
    cat.alter_function('db.fn', [FunctionChange.update_comment(None)])
    assert cat.create_model('db.classifier', model).definition == model
    assert cat.get_model('db.classifier').definition == model
    assert [item.name for item in cat.list_models('db')] == ['classifier']
    cat.drop_model('db.classifier')
    identifier = Identifier.create('.', '..')
    assert cat.upsert_semantic_view(identifier, SemanticViewDefinition('yaml', 'input')).definition.content == 'stored'
    assert cat.get_semantic_view(identifier).name == 'saved'
    assert cat.list_semantic_views_paged('.', 1).elements == ['..']
    cat.delete_semantic_view(identifier)

    assert cat._rest_api is None
    assert cat.context.native_catalog('rest') is native
    assert [headers['x-acs-action'] for _, _, headers in server.requests] == [
        'ListFunctionsGlobally', 'ListFunctionDetails', 'AlterFunction', 'CreateModel', 'GetModel',
        'ListModels', 'ListModels', 'DropModel', 'UpsertSemanticView', 'GetSemanticView',
        'ListSemanticViews', 'DeleteSemanticView',
    ]
    assert server.requests[-1][1] == '/v1/test/databases/%2E/semantic-views/%2E%2E'


def test_rest_table_uses_one_metadata_response(rest_catalog):  # noqa: F811
    cat, server = rest_catalog
    assert cat.context.native_catalog('rest') is not None
    _create(cat)
    assert cat._rest_api is None
    with patch.object(server, '_table_handle', wraps=server._table_handle) as calls:
        table = cat.get_table('default.t')
        assert table._native_table().uuid() == table.catalog_environment.uuid
        assert table.copy({'read.batch-size': '2'})._native_table().location() == table.table_path
        assert calls.call_count == 1
        assert cat._rest_api is None


@pytest.mark.parametrize('managed', [True, False])
def test_rest_drop_format_partitions(rest_catalog, managed):  # noqa: F811
    cat, _ = rest_catalog
    cat.create_table('default.t', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int64()), ('dt', pa.string())]), partition_keys=['dt'],
        options={'type': 'format-table', 'file.format': 'parquet',
                 'metastore.partitioned-table': str(managed).lower()}), False)
    first, second = {'dt': 'a'}, {'dt': 'b'}
    if managed:
        cat.create_partitions('default.t', [first, second])
        cat.drop_partitions('default.t', [first, {'dt': 'missing'}])
        assert [p.spec for p in cat.list_partitions_paged('default.t').elements] == [second]
    else:
        with pytest.raises(ValueError, match='FormatTable'):
            cat.drop_partitions('default.t', [first])
    assert cat._rest_api is None


def test_filesystem_rejects_partition_only_primary_key(tmp_path):
    cat = CatalogFactory.create({'warehouse': str(tmp_path)})
    assert cat.catalog_context.native_catalog('filesystem') is not None
    cat.create_database('default', True)
    schema = Schema.from_pyarrow_schema(pa.schema([('id', pa.int64()), ('v', pa.string())]),
                                        partition_keys=['id'], primary_keys=['id'], options={'bucket': '1'})
    with pytest.raises(ValueError, match='Primary key constraint'):
        cat.create_table('default.t', schema, False)
    assert cat.list_tables('default') == []


@pytest.mark.parametrize('options,message', [
    ({'sequence.field': 'v,,id'}, "Sequence field '' can not be found"),
    ({'sequence.field': 'v,v'}, 'defined repeatedly'),
    ({'merge-engine': 'first-row', 'sequence.field': 'v'}, 'FIRST_ROW'),
    ({'fields.id.map.storage-layout': 'default'}, 'its type is not MAP'),
])
def test_filesystem_validates_before_publishing_schema(tmp_path, options, message):
    cat = CatalogFactory.create({'warehouse': str(tmp_path)})
    cat.create_database('default', True)
    schema = Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int64()), ('v', pa.int64())]),
        primary_keys=['id'], options={'bucket': '1', **options})
    with pytest.raises(ValueError, match=message):
        cat.create_table('default.t', schema, False)
    assert cat.list_tables('default') == []


def test_filesystem_creates_siblings_from_the_selected_native_branch(tmp_path):
    from pypaimon.branch.filesystem_branch_manager import FileSystemBranchManager
    from pypaimon.catalog.catalog_exception import BranchAlreadyExistException, TagNotExistException

    cat = CatalogFactory.create({'warehouse': str(tmp_path)})
    cat.create_database('default', True)
    _create(cat)
    main = cat.get_table('default.t')
    _write(main, [{'id': 1}])
    main.create_tag('release')
    cat.create_branch('default.t', 'dev')
    dev = 'default.t$branch_dev'
    cat.alter_table(dev, [SchemaChange.set_option('source', 'dev')])
    table = cat.get_table(dev)
    _write(table, [{'id': 2}])
    table.create_tag('release')
    with patch.object(FileSystemBranchManager, 'create_branch', side_effect=AssertionError('Python branch copy')):
        cat.create_branch(dev, 'copy', tag_name='release')
        cat.create_branch(dev, 'empty')
        with pytest.raises(BranchAlreadyExistException):
            cat.create_branch(dev, 'copy')
        with pytest.raises(TagNotExistException):
            cat.create_branch(dev, 'missing', tag_name='unknown')
    assert _read(cat.get_table('default.t$branch_copy')) == [2]
    assert _read(main) == [1]
    empty = cat.get_table('default.t$branch_empty')
    assert empty.table_schema.options['source'] == 'dev'
    assert empty.snapshot_manager().get_latest_snapshot() is None


def test_filesystem_fast_forward_replaces_cached_snapshot_on_a_retained_table(tmp_path):
    from pypaimon.branch.filesystem_branch_manager import FileSystemBranchManager

    cat = CatalogFactory.create({'warehouse': str(tmp_path), 'local-cache.enabled': 'true',
                                 'local-cache.dir': str(tmp_path / 'cache')})
    cat.create_database('default', True)
    _create(cat)
    main = cat.get_table('default.t')
    _write(main, [{'id': 1}])
    main.create_tag('base')
    cat.create_branch('default.t', 'dev', tag_name='base')
    _write(cat.get_table('default.t$branch_dev'), [{'id': 2}])
    _write(main, [{'id': 3}])
    assert _read(main) == [1, 3]
    handle = main._native_table()
    with patch.object(FileSystemBranchManager, 'fast_forward', side_effect=AssertionError('unexpected Python copy')):
        cat.fast_forward('default.t', 'dev')
    assert main._native_table() is handle
    assert _read(main) == [1, 2]
    with patch('pypaimon.catalog.catalog_utils.list_partitions_from_file_system',
               side_effect=AssertionError('unexpected Python manifest scan')):
        assert sum(p.record_count for p in cat.list_partitions_paged('default.t').elements) == 2


@pytest.mark.parametrize('target', ['snapshot', 'tag', 'time'])
def test_rollback_reuses_resolved_table(catalog, target):
    _create(catalog)
    table = catalog.get_table('default.t')
    _write(table, [{'id': 1}])
    table.create_tag('base', 1)
    manager = table.snapshot_manager()
    first = manager.get_latest_snapshot()
    _write(table, [{'id': 2}])
    table.create_tag('newer', 2)
    handle = table._native_table()
    with patch.object(table, 'rollback_helper', side_effect=AssertionError('Python rollback')), \
            patch.object(table.catalog_environment, 'catalog_table_rollback', side_effect=AssertionError('reload')), \
            patch.object(type(manager), 'earlier_or_equal_time_mills', side_effect=AssertionError('Python lookup')):
        if target == 'time':
            table.rollback_to_timestamp(first.time_millis)
        else:
            table.rollback_to(1 if target == 'snapshot' else 'base')
    assert table._native_table() is handle
    assert manager.list_snapshot_ids() == [1]
    assert table.tag_manager().list_tags() == ['base']


@contextmanager
def _no_python_metadata_io(file_io):
    # The REST test server uses the same FileIO class. Patching the client
    # instance directly would opt it into the custom FileIO path.
    with pytest.MonkeyPatch.context() as patcher:
        for name in ('exists', 'list_status', 'read_file_utf8', 'overwrite_file_utf8',
                     'delete', 'delete_quietly', 'rename'):
            method = getattr(type(file_io), name)

            def guarded(self, *args, _method=method, **kwargs):
                if self is file_io:
                    raise AssertionError(f"Python FileIO.{_method.__name__}")
                return _method(self, *args, **kwargs)

            patcher.setattr(type(file_io), name, guarded)
        yield


def test_snapshot_lookups_share_the_read_handle(catalog):
    from pypaimon.catalog.filesystem_catalog import FileSystemCatalog

    _create(catalog)
    table = catalog.get_table('default.t')
    handle = table._native_table()
    manager = table.snapshot_manager()
    assert manager.get_latest_snapshot() is None
    _write(table, [{'id': 1}])
    first = manager.get_latest_snapshot()
    assert first.id == 1
    if isinstance(catalog, FileSystemCatalog):
        table.create_tag('base')
        catalog.create_branch('default.t', 'dev', tag_name='base')
    _write(table, [{'id': 2}])
    with patch.object(manager.snapshot_loader, 'load', side_effect=AssertionError('Python loader')), \
            patch.object(manager, 'get_snapshot_by_id', side_effect=AssertionError('Python search')), \
            _no_python_metadata_io(table.file_io):
        latest = manager.get_latest_snapshot()
        assert latest.id == 2
        assert manager.try_get_earliest_snapshot(2) == first
        assert manager.earlier_than_time_mills(first.time_millis) == 0
        assert manager.earlier_than_time_mills(first.time_millis - 1) is None
        assert manager.earlier_or_equal_time_mills(latest.time_millis) == latest
        assert manager.later_or_equal_watermark(0) is None
    with patch.object(manager, '_get_latest_snapshot_from_filesystem', side_effect=AssertionError('Python lookup')), \
            patch.object(manager, 'get_snapshot_path', side_effect=AssertionError('Python file lookup')), \
            patch.object(type(table.file_io), 'list_status', side_effect=AssertionError('Python listing')):
        assert manager.get_latest_snapshot().id == 2
        assert manager.get_snapshot_by_id(1) == first
        assert manager.get_snapshot_by_id(3) is None
        assert manager.list_snapshot_ids() == [1, 2]
        assert [snapshot.id for snapshot in manager.list_snapshots()] == [1, 2]
        snapshots = manager.get_snapshots_batch([2, 3, 1, 2], max_workers=2)
        assert snapshots == {1: first, 2: manager.get_latest_snapshot(), 3: None}
        if isinstance(catalog, FileSystemCatalog):
            dev = manager.copy_with_branch('dev')
            assert dev.get_latest_snapshot() == first
            assert dev.try_get_earliest_snapshot() == first
            assert dev.earlier_or_equal_time_mills(latest.time_millis) == first
            assert dev.get_snapshot_by_id(2) is None
            assert dev.list_snapshot_ids() == [1]
            assert dev.list_snapshots() == [first]
    if isinstance(catalog, FileSystemCatalog):
        assert pickle.loads(pickle.dumps(dev)).get_latest_snapshot() == first
    assert table._native_table() is handle


def test_table_tag_operations_share_the_read_handle(catalog):
    _create(catalog)
    table = catalog.get_table('default.t')
    _write(table, [{'id': 1}])
    handle = table._native_table()
    with patch.object(table, 'tag_manager', side_effect=AssertionError('unexpected Python tag manager')):
        table.create_tag('first')
        table.rename_tag('first', 'saved')
        assert table.list_tags() == ['saved']
        assert catalog.get_tag('default.t', 'saved').snapshot.id == 1
        table.replace_tag('saved', 1, '1d')
        assert table.delete_tag('saved')
        assert not table.delete_tag('saved')
        assert table.list_tags() == []
    assert table._native_table() is handle


def test_consumer_manager_uses_the_table_file_io(catalog):
    from datetime import datetime, timedelta
    from pypaimon.consumer.consumer import Consumer

    _create(catalog)
    table = catalog.get_table('default.t')
    handle = table._native_table()
    manager = table.consumer_manager()
    branch = manager.with_branch('dev')
    with _no_python_metadata_io(table.file_io):
        assert manager.consumer('job') is None
        assert manager.min_next_snapshot() is None
        manager.reset_consumer('job', Consumer(5))
        manager.reset_consumer('job-prod', Consumer(2))
        branch.reset_consumer('job', Consumer(3))
        assert manager.consumer('job').next_snapshot == 5
        assert branch.consumers() == {'job': 3}
        assert manager.min_next_snapshot() == 2
        manager.clear_consumers('')
        assert set(manager.list_all_ids()) == {'job', 'job-prod'}
        manager.clear_consumers('job.*', 'job-p')
        assert manager.consumers() == {'job-prod': 2}
        manager.expire(datetime.now() + timedelta(days=1))
        assert manager.list_all_ids() == []
        assert branch.consumer('job').next_snapshot == 3
        branch.delete_consumer('job')
        assert branch.consumer('job') is None
    assert pickle.loads(pickle.dumps(manager)).consumers() == {}
    assert table._native_table() is handle


def test_tag_manager_uses_resolved_snapshots_on_the_same_table(catalog):
    from datetime import timedelta

    _create(catalog)
    table = catalog.get_table('default.t')
    _write(table, [{'id': 1}])
    first = table.snapshot_manager().get_latest_snapshot()
    _write(table, [{'id': 2}])
    latest = table.snapshot_manager().get_latest_snapshot()
    manager = table.tag_manager()
    handle = table._native_table()
    with _no_python_metadata_io(table.file_io):
        assert manager.get('base') is None
        manager.create_tag(first, 'base', time_retained='1500 microseconds')
        assert manager.tag_exists('base')
        manager.create_tag(latest, 'base', ignore_if_exists=True)
        with pytest.raises(ValueError, match='already exists'):
            manager.create_tag(latest, 'base')
        manager.rename_tag('base', 'saved')
        assert manager.list_tags() == ['saved']
        saved = manager.get_or_throw('saved')
        assert saved.id == first.id
        assert saved.tag_time_retained == timedelta(microseconds=1500)
        assert saved.tag_create_time is not None
        manager.replace_tag(latest, 'saved')
        assert manager.get('saved').id == latest.id
        assert manager.get('saved').tag_time_retained is None
        assert manager.delete_tag('saved')
        assert not manager.delete_tag('saved')
        with pytest.raises(ValueError, match="doesn't exist"):
            manager.replace_tag(first, 'saved')
    assert table._native_table() is handle


@pytest.mark.parametrize('direct', [False, True])
def test_filesystem_branch_manager_delegates_without_python_file_operations(tmp_path, direct):
    from pypaimon.table.file_store_table import FileStoreTable

    cat = CatalogFactory.create({'warehouse': str(tmp_path)})
    cat.create_database('default', True)
    _create(cat)
    table = cat.get_table('default.t')
    if direct:
        table = FileStoreTable.from_path(table.table_path)
    _write(table, [{'id': 1}])
    table.create_tag('base')
    handle = table._native_table()
    manager = table.branch_manager()
    with _no_python_metadata_io(table.file_io):
        assert manager.branch_exists('main')
        with pytest.raises(ValueError, match='blank'):
            manager.create_branch('', ignore_if_exists=True)
        manager.create_branch('dev', 'base')
        manager.create_branch('dev', ignore_if_exists=True)
        with pytest.raises(ValueError, match='already exists'):
            manager.create_branch('dev')
        assert manager.branch_exists('dev')
        assert manager.branches() == ['dev']
        manager.rename_branch('dev', 'next')
        assert not manager.branch_exists('dev')
    branch = table.copy({'branch': 'next'}) if direct else cat.get_table('default.t$branch_next')
    with patch('pypaimon.execution.python.write.file_store_commit.FileStoreCommit.commit',
               side_effect=AssertionError('Python branch commit')):
        _write(branch, [{'id': 2}])
    with _no_python_metadata_io(table.file_io):
        assert _read(branch) == [1, 2]
        assert _read(table) == [1]
        manager.fast_forward('next')
        manager.drop_branch('next')
        assert manager.branches() == []
        with pytest.raises(ValueError, match="doesn't exist"):
            manager.drop_branch('next')
    assert _read(table) == [1, 2]
    assert table._native_table() is handle


def test_schema_history_and_time_travel_share_the_table_cache(catalog):
    from pypaimon.schema.data_types import AtomicType

    _create(catalog)
    first = catalog.get_table('default.t')
    _write(first, [{'id': 1}])
    first.create_tag('initial')
    catalog.alter_table('default.t', [SchemaChange.add_column('extra', AtomicType('INT'))])
    table = catalog.get_table('default.t')
    handle = table._native_table()
    manager = table.schema_manager
    with _no_python_metadata_io(table.file_io):
        assert manager.get_schema(0).id == 0
        assert manager.get_schema(9) is None
        assert manager.latest().id == 1
        assert [schema.id for schema in manager.list_all()] == [0, 1]
        assert manager._list_versioned_files() == [0, 1]
        assert table.copy({'scan.tag-name': 'initial'}).schema().id == 0
        assert table.copy({'scan.snapshot-id': '1'}).schema().id == 0
    assert pickle.loads(pickle.dumps(manager)).get_schema(0).id == 0
    assert table._native_table() is handle


def test_time_travel_reports_a_missing_historical_schema(tmp_path):
    from pypaimon.schema.data_types import AtomicType

    cat = CatalogFactory.create({'warehouse': str(tmp_path)})
    cat.create_database('default', True)
    _create(cat)
    first = cat.get_table('default.t')
    _write(first, [{'id': 1}])
    cat.alter_table('default.t', [SchemaChange.add_column('extra', AtomicType('INT'))])
    table = cat.get_table('default.t')
    table.file_io.delete(table.schema_manager._to_schema_path(0))
    with pytest.raises(RuntimeError, match='Missing schema 0 for snapshot 1'):
        table.copy({'scan.snapshot-id': '1'})


def test_scan_selectors_resolve_on_the_loaded_table(catalog):
    from pypaimon.common.options.options import Options
    from pypaimon.snapshot.time_travel_util import TimeTravelUtil

    _create(catalog)
    table = catalog.get_table('default.t')
    _write(table, [{'id': 1}])
    table.create_tag('2')
    _write(table, [{'id': 2}])
    tags = table.tag_manager()
    snapshots = table.snapshot_manager()
    first = snapshots.get_snapshot_by_id(1)
    latest = snapshots.get_latest_snapshot()

    def select(**options):
        return TimeTravelUtil.try_travel_to_snapshot(Options(options), tags, snapshots)

    with patch.object(tags, 'get', side_effect=AssertionError('Python tag lookup')), \
            patch.object(snapshots, 'get_snapshot_by_id', side_effect=AssertionError('Python snapshot lookup')), \
            patch.object(snapshots, 'get_latest_snapshot', side_effect=AssertionError('Python head lookup')), \
            patch.object(snapshots, 'earlier_or_equal_time_mills', side_effect=AssertionError('Python time lookup')):
        assert select() is None
        assert select(**{'scan.version': '2'}) == first
        assert select(**{'scan.snapshot-id': 2}) == latest
        assert select(**{'scan.timestamp-millis': latest.time_millis}) == latest
        assert select(**{'scan.creation-time-millis': first.time_millis}) == first
        assert select(**{'scan.file-creation-time-millis': first.time_millis}) == latest
        with pytest.raises(ValueError):
            select(**{'scan.version': '2', 'scan.snapshot-id': '1'})
    assert TimeTravelUtil.resolve_snapshot(table._copy_with_snapshot(None)) is None


@pytest.mark.parametrize('uri', [False, True])
def test_path_table_reuses_native_metadata_and_serializes_without_reloading(tmp_path, uri):
    from pathlib import Path
    from pypaimon.schema.data_types import AtomicType
    from pypaimon.schema.schema_manager import SchemaManager
    from pypaimon.table.file_store_table import FileStoreTable

    cat = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse with spaces')})
    cat.create_database('default', True)
    _create(cat)
    table = cat.get_table('default.t')
    _write(table, [{'id': 1}])
    table.create_tag('first')
    location = Path(table.table_path).as_uri() if uri else table.table_path
    with patch.object(SchemaManager, 'latest', side_effect=AssertionError('Python schema listing')):
        direct = FileStoreTable.from_path(location)
    assert direct.catalog_environment.catalog_loader is None
    handle = direct._native_table()
    with _no_python_metadata_io(direct.file_io):
        assert direct.snapshot_manager().get_latest_snapshot().id == 1
        assert direct.tag_manager().get('first').id == 1
        assert direct.schema_manager.get_schema(0).id == 0
        assert direct.consumer_manager().list_all_ids() == []
        assert _read(direct.copy({'scan.tag-name': 'first'})) == [1]
    assert direct._native_table() is handle
    cat.alter_table('default.t', [SchemaChange.add_column('extra', AtomicType('INT'))])
    restored = pickle.loads(pickle.dumps(direct))
    assert restored.schema().id == 0
    assert restored.schema_manager.latest().id == 1
    assert _read(restored) == [1]


def test_path_table_respects_file_io_hooks_and_native_opt_out(tmp_path):
    from pypaimon.common.file_io import FileIO
    from pypaimon.table.file_store_table import FileStoreTable

    cat = CatalogFactory.create({'warehouse': str(tmp_path)})
    cat.create_database('default', True)
    _create(cat)
    location = cat.get_table('default.t').table_path
    disabled = FileStoreTable.from_path(location, {'catalog.native.enabled': 'false'})
    assert disabled._native_metadata_table() is None
    file_io = FileIO.get(location)
    with patch.object(FileIO, 'get', return_value=file_io), \
            patch.object(file_io, 'list_status', wraps=file_io.list_status) as listing:
        table = FileStoreTable.from_path(location)
        assert listing.called
        assert table._native_metadata_table() is None
    # Removing a hook must not convert a Python-opened table into a native catalog.
    assert table._native_metadata_table() is None
