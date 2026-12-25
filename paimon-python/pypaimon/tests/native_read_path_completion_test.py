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

"""Native plans and reads preserve Python's existing resolved read views."""

import json
import shutil
from pathlib import Path
from contextlib import ExitStack
from types import ModuleType
from unittest.mock import Mock, patch
from urllib.parse import urlparse

import pytest

from pypaimon.api.api_response import AuthTableQueryResponse
from pypaimon.catalog.catalog_environment import CatalogEnvironment
from pypaimon.table.rust_table import RustTable
from pypaimon.catalog.table_query_auth import TableQueryAuthResult
from pypaimon.catalog.catalog_exception import TableNoPermissionException
from pypaimon.execution.native.runtime import native_runtime_available
from pypaimon.execution.native.table import (
    _NativeRestTableCache,
    _catalog_context_options,
)
from pypaimon.read.split_serializer import deserialize_split_v1, serialize_split_v1
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.tests import native_query_auth_test

guarded_table = native_query_auth_test.guarded_table
rest_catalog = native_query_auth_test.rest_catalog
_filter = native_query_auth_test._filter
_read = native_query_auth_test._read

pytestmark = pytest.mark.native_plan
completion_api = pytest.mark.skipif(
    not native_runtime_available(), reason='pypaimon-rust not installed')


def _rest_loader(context):
    from pypaimon.catalog.rust_catalog import RustCatalogLoader

    context.options.data['metastore'] = 'rest'
    return RustCatalogLoader(context, config_required=False)


def test_copied_branch_does_not_rebind_an_existing_fuse_mount(tmp_path):
    from pypaimon.catalog.catalog_context import CatalogContext
    from pypaimon.common.identifier import Identifier
    from pypaimon.filesystem.local_file_io import FuseLocalFileIO
    from pypaimon.execution.native.table import _native_table
    from pypaimon.schema.table_schema import TableSchema

    identifier = Identifier.create('default', 't')
    options = {'fuse.enabled': 'true', 'fuse.root': str(tmp_path), 'fuse.validation-mode': 'none'}
    loader = _rest_loader(CatalogContext.create_from_options(options))
    environment = CatalogEnvironment(identifier=identifier, catalog_loader=loader)
    location = 'oss://bucket/warehouse/default/t'
    file_io = FuseLocalFileIO(location, str(tmp_path / 'default/t'))
    table = RustTable(file_io, identifier, location, TableSchema(), environment)
    branch = table.copy_without_time_travel({'branch': 'dev'})
    assert branch.file_io is table.file_io
    assert branch.identifier.get_object_name() == 't$branch_dev'
    module = ModuleType('pypaimon_rust.datafusion')
    module.PaimonCatalog = Mock()
    native_table = Mock(spec=['location', 'branch', 'copy', 'copy_with_resolved_schema'])
    module.PaimonCatalog.return_value.get_table.return_value = native_table
    native_table.location.return_value = location
    native_table.branch.return_value = 'dev'
    native_table.copy.return_value = native_table
    native_table.copy_with_resolved_schema.return_value = native_table
    with patch.dict('sys.modules', {'pypaimon_rust.datafusion': module}):
        assert _native_table(branch) is native_table
    native_table.copy.assert_called_once_with({'branch': 'dev'})
    module.PaimonCatalog.return_value.get_table.assert_called_once_with(('default', 't'))


@pytest.mark.parametrize('target_branch', ['main', 'audit'])
@pytest.mark.parametrize('mode', ['pvfs', 'raw'])
def test_copied_fuse_view_reconstructs_original_non_main_binding(tmp_path, target_branch, mode):
    from pypaimon.catalog.catalog_context import CatalogContext
    from pypaimon.catalog.rest.fuse_support import FusePathResolver
    from pypaimon.common.identifier import Identifier
    from pypaimon.common.options.options import Options
    from pypaimon.filesystem.local_file_io import FuseLocalFileIO
    from pypaimon.execution.native.table import _native_table
    from pypaimon.schema.table_schema import TableSchema

    identifier = Identifier.create('default', 't', branch='dev')
    options = Options({'fuse.enabled': 'true', 'fuse.root': tmp_path.as_uri(),
                       'fuse.mode': mode, 'fuse.validation-mode': 'none'})
    loader = _rest_loader(CatalogContext.create_from_options(options))
    location = 'oss://bucket/warehouse/default/t'
    response = json.dumps({'database': 'default', 'name': 't$branch_dev',
                           'path': location, 'id': 'original-uuid'})
    environment = CatalogEnvironment(identifier=identifier, catalog_loader=loader,
                                     uuid='original-uuid', rest_table_response=response)
    mount = FusePathResolver(options, None).resolve_local_path(location, identifier)
    table = RustTable(FuseLocalFileIO(location, mount), identifier, location, TableSchema(), environment)
    table = table.copy_without_time_travel({'branch': target_branch})
    module = ModuleType('pypaimon_rust.datafusion')
    module.Table = Mock()
    native_table = Mock(spec=['copy', 'branch', 'copy_with_resolved_schema'])
    native_table.copy.return_value = native_table
    native_table.branch.return_value = target_branch
    module.PaimonCatalog = Mock()
    module.PaimonCatalog.return_value.table_from_rest_response.return_value = native_table
    native_table.copy_with_resolved_schema.return_value = native_table
    with patch.dict('sys.modules', {'pypaimon_rust.datafusion': module}):
        assert _native_table(table) is native_table
    restore = module.PaimonCatalog.return_value.table_from_rest_response
    assert restore.call_args[0][0] == ('default', 't$branch_dev')
    native_table.copy.assert_called_once_with({'branch': target_branch})


def test_native_fuse_binding_rejects_unreconstructible_mount_before_catalog_io(tmp_path):
    from pypaimon.catalog.catalog_context import CatalogContext
    from pypaimon.common.identifier import Identifier
    from pypaimon.filesystem.local_file_io import FuseLocalFileIO
    from pypaimon.execution.native.table import _native_table
    from pypaimon.schema.table_schema import TableSchema

    identifier = Identifier.create('default', 't')
    loader = _rest_loader(CatalogContext.create_from_options({
        'fuse.enabled': 'true', 'fuse.root': str(tmp_path / 'configured')}))
    location = 'oss://bucket/warehouse/default/t'
    environment = CatalogEnvironment(identifier=identifier, catalog_loader=loader)
    table = RustTable(FuseLocalFileIO(location, str(tmp_path / 'custom')), identifier,
                      location, TableSchema(), environment)
    with patch.object(loader, 'native_catalog') as load:
        with pytest.raises(RuntimeError, match='cannot reconstruct'):
            _native_table(table)
    load.assert_not_called()


@pytest.mark.parametrize('mode,branch', [('pvfs', 'main'), ('pvfs', 'dev'), ('raw', 'dev')])
@pytest.mark.parametrize('cached', [False, True])
def test_native_catalog_preserves_a_reconstructible_fuse_binding(tmp_path, mode, branch, cached):
    from pypaimon.catalog.catalog_context import CatalogContext
    from pypaimon.catalog.rest.fuse_support import FusePathResolver
    from pypaimon.common.identifier import Identifier
    from pypaimon.common.options.options import Options
    from pypaimon.filesystem.caching_file_io import CachingFileIO
    from pypaimon.filesystem.local_file_io import FuseLocalFileIO
    from pypaimon.execution.native.table import _native_table
    from pypaimon.schema.table_schema import TableSchema

    identifier = Identifier.create('default', 't', branch='main' if mode == 'raw' else branch)
    options = Options({'fuse.enabled': 'on', 'fuse.root': tmp_path.as_uri(),
                       'fuse.mode': mode, 'fuse.validation-mode': 'none'})
    loader = _rest_loader(CatalogContext.create_from_options(options))
    environment = CatalogEnvironment(identifier=identifier, catalog_loader=loader)
    location = 'oss://bucket/warehouse/default/t'
    mount = FusePathResolver(options, None).resolve_local_path(location, identifier)
    file_io = FuseLocalFileIO(location, mount)
    if cached:
        file_io = CachingFileIO(file_io, Mock())
    table = RustTable(file_io, identifier, location, TableSchema(), environment)
    if mode == 'raw':
        table = table.copy_without_time_travel({'branch': branch})
    module = ModuleType('pypaimon_rust.datafusion')
    module.PaimonCatalog = Mock()
    native_table = module.PaimonCatalog.return_value.get_table.return_value
    native_table.location.return_value = location
    native_table.branch.return_value = branch
    native_table.copy_with_resolved_schema.return_value = native_table
    with patch.dict('sys.modules', {'pypaimon_rust.datafusion': module}):
        assert _native_table(table) is native_table
    module.PaimonCatalog.return_value.get_table.assert_called_once_with(
        ('default', table.identifier.get_object_name()))
    # Python's loader context already contains the server's resolved config.
    # Re-fetching /config could overwrite normalized booleans with e.g. "on".
    assert module.PaimonCatalog.call_args[1] == {'config_required': False}
    assert module.PaimonCatalog.call_args[0][0]['fuse.enabled'] == 'true'


def test_rest_snapshot_is_shared_by_reads_and_recreated_on_workers(guarded_table):
    import pickle
    from pypaimon.execution.native.read.builder import _with_snapshot

    table, _ = guarded_table
    snapshot = table.snapshot_manager().get_snapshot_by_id(1)
    fixed = table.copy_with_snapshot(snapshot)

    def head(view):
        builder = Mock()
        _with_snapshot(view, builder)
        return builder.with_snapshot.call_args.args[0]

    captured = head(fixed)
    assert captured.id() == snapshot.id
    assert head(fixed.copy({'read.batch-size': '64'})) is captured
    restored = head(pickle.loads(pickle.dumps(fixed)))
    assert restored is not captured
    assert restored.id() == captured.id()
    assert head(fixed._copy_with_snapshot(None)) is None


def test_mount_cache_is_keyed_by_catalog_fuse_options():
    from pypaimon.catalog.catalog_context import CatalogContext

    loader = _rest_loader(CatalogContext.create_from_options({'fuse.enabled': 'true'}))
    cache = _NativeRestTableCache()
    first, second = Mock(), Mock()
    with patch('pypaimon_rust.datafusion.PaimonCatalog', side_effect=[first, second]) as create:
        for mount in ['/mnt/one', '/mnt/one', '/mnt/two']:
            loader.context().options.data['fuse.root'] = mount
            cache.get('response', 'db', 't', loader.native_catalog())
    assert create.call_count == 2
    for catalog in (first, second):
        catalog.table_from_rest_response.assert_called_once_with(('db', 't'), 'response', initial_data_token=None)


@pytest.mark.parametrize('enabled,expected', [
    (True, 'true'), ('on', 'true'), (' true ', 'true'), (2, 'true'),
    (False, 'false'), ('off', 'false'), (0, 'false'),
])
def test_fuse_enabled_preserves_python_typed_boolean_options(enabled, expected):
    from pypaimon.common.options.options import Options
    table = Mock(table_path='file:///warehouse/db/t')
    table.catalog_environment.catalog_loader.context().options = Options({'fuse.enabled': enabled})
    assert _catalog_context_options(table)['fuse.enabled'] == expected


@completion_api
@pytest.mark.parametrize('transport', ['python-plan', 'wire'])
def test_authorized_python_and_serialized_splits_use_native_reader(guarded_table, transport):
    table, server = guarded_table
    server.table_query_auth_store[table.identifier.get_full_name()] = AuthTableQueryResponse(
        filter=[_filter('id', 'GREATER_THAN', [1])],
        column_masking={'value': json.dumps({
            'name': 'UPPER', 'inputs': [{'name': 'source', 'type': 'STRING', 'index': 2}]})})
    source = table.copy({'scan.native-plan.enabled': str(transport == 'wire').lower(), 'read.native.enabled': 'false'})
    splits = source.new_read_builder().new_scan().plan().splits()
    if transport == 'wire':
        splits = [deserialize_split_v1(serialize_split_v1(split), [], table.trimmed_primary_keys_fields)
                  for split in splits]
    assert all(getattr(split, '_native_split', None) is None for split in splits)
    builder = table.copy({'read.native.enabled': 'true'}).new_read_builder().with_projection(['id', 'value'])
    with patch(
        'pypaimon.execution.python.read.table_read.PythonTableRead._create_split_read',
        side_effect=AssertionError('Native read fell back')
    ):
        rows = builder.new_read().to_arrow(splits).sort_by([('id', 'ascending')]).to_pylist()
    assert rows == [{'id': 2, 'value': 'ABCABC'}, {'id': 3, 'value': ''}, {'id': 4, 'value': None}]


@completion_api
def test_authorized_full_read_preserves_scan_mode_across_transport(guarded_table):
    import pickle

    table, server = guarded_table
    server.table_query_auth_store[table.identifier.get_full_name()] = AuthTableQueryResponse(
        filter=[_filter('id', 'EQUAL', [2])])
    table = table.copy({'scan.file-creation-time-millis': '4102444800000'})
    _, full = table.metadata_reader().snapshot_view(None)
    splits = full.new_read_builder().new_scan().plan().splits()
    wire = [deserialize_split_v1(serialize_split_v1(split), [], table.trimmed_primary_keys_fields)
            for split in splits]
    worker = pickle.loads(pickle.dumps(full))
    read = worker.new_read_builder().with_projection(['id']).new_read()
    assert read.to_arrow(wire).to_pylist() == [{'id': 2}]
    assert not table.new_read_builder().new_scan().plan().splits()


@completion_api
@pytest.mark.parametrize('pinned', [False, True])
def test_authorized_historical_schema_reads_natively(guarded_table, pinned):
    table, server = guarded_table
    server.table_query_auth_store[table.identifier.get_full_name()] = AuthTableQueryResponse(
        filter=[_filter('id', 'EQUAL', [2])])
    view = table.copy({'scan.snapshot-id': '1'})
    if pinned:
        view = view.pin_read_view()
    assert view.table_schema.id < table.table_schema.id
    assert _read(view, True, ['id']).to_pylist() == [{'id': 2}]


@completion_api
def test_authorized_worker_restores_historical_schema_without_scan_options(guarded_table):
    import pickle

    table, server = guarded_table
    server.table_query_auth_store[table.identifier.get_full_name()] = AuthTableQueryResponse(
        filter=[_filter('id', 'EQUAL', [2])])
    snapshot = table.snapshot(1)
    historical = table.copy({'scan.snapshot-id': '1'})
    view = historical.copy_without_time_travel({'scan.snapshot-id': None}).copy_with_snapshot(snapshot)
    worker = pickle.loads(pickle.dumps(view))
    assert worker.table_schema.id == snapshot.schema_id < table.table_schema.id
    assert 'scan.snapshot-id' not in worker.table_schema.options
    assert _read(worker, True, ['id']).to_pylist() == [{'id': 2}]


@completion_api
@pytest.mark.parametrize('retained', ['tag', 'verified-view'])
def test_authorized_captured_current_schema_survives_snapshot_expiration(guarded_table, retained):
    table, server = guarded_table
    batch = _read(table, False)
    snapshot = table.snapshot_manager().get_snapshot_by_id(1)
    fixed = table.copy_with_snapshot(snapshot)
    assert fixed.table_schema.id != snapshot.schema_id
    server.table_query_auth_store[table.identifier.get_full_name()] = AuthTableQueryResponse(
        filter=[_filter('id', 'EQUAL', [2])])
    if retained == 'tag':
        table.tag_manager().create_tag(snapshot, 'before')
    else:
        assert _read(fixed, True, ['id']).to_pylist() == [{'id': 2}]
    server.table_query_auth_store[table.identifier.get_full_name()] = AuthTableQueryResponse()
    writer = table.new_batch_write_builder().new_write()
    commit = table.new_batch_write_builder().new_commit()
    try:
        writer.write_arrow(batch)
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    server.table_query_auth_store[table.identifier.get_full_name()] = AuthTableQueryResponse(
        filter=[_filter('id', 'EQUAL', [2])])
    table.file_io.delete(table.snapshot_manager().get_snapshot_path(snapshot.id))
    assert _read(fixed, True, ['id']).to_pylist() == [{'id': 2}]


@completion_api
def test_dropped_unrelated_stats_do_not_disable_native_read(guarded_table):
    table, server = guarded_table
    catalog = table.catalog_environment.catalog_loader.load()
    catalog.alter_table(table.identifier, [SchemaChange.drop_column('source')])
    current = catalog.get_table(table.identifier)
    server.table_query_auth_store[table.identifier.get_full_name()] = AuthTableQueryResponse(
        filter=[_filter('id', 'EQUAL', [2])])
    assert _read(current, True, ['id']).to_pylist() == [{'id': 2}]


def test_native_write_plan_preserves_custom_authorization(guarded_table):
    table, _ = guarded_table
    table = table.copy({'scan.native-plan.enabled': 'true', 'read.native.enabled': 'true'})
    environment = table.catalog_environment

    class RestrictedEnvironment(CatalogEnvironment):
        def table_query_auth(self, options, identifier):
            return lambda select: TableQueryAuthResult([_filter('id', 'EQUAL', [2])], None)

    custom = RestrictedEnvironment(identifier=environment.identifier, uuid=environment.uuid,
                                   catalog_loader=environment.catalog_loader,
                                   rest_table_response=environment.rest_table_response)
    table.catalog_environment = custom
    scan = table.new_read_builder().new_scan()
    with patch.object(custom, 'table_query_auth', wraps=custom.table_query_auth) as authorize:
        with pytest.raises(NotImplementedError, match='native.enabled=false'):
            scan.plan_all()
        authorize.assert_not_called()
        python = table.copy({'scan.native-plan.enabled': 'false', 'read.native.enabled': 'false'})
        python.catalog_environment = custom
        with pytest.raises(TableNoPermissionException):
            python.new_read_builder().new_scan().plan_all()


@pytest.mark.parametrize('mode', ['pvfs', 'raw'])
@pytest.mark.parametrize('enabled', ['true', 'on'])
@pytest.mark.parametrize('native', [False, pytest.param(True, marks=completion_api)])
def test_fuse_reader_uses_mount_without_cloud_credentials(guarded_table, tmp_path, mode, enabled, native):
    table, server = guarded_table
    source = Path(urlparse(table.table_path).path)
    mounted = tmp_path / 'mount'
    remote = 'oss://bucket/warehouse/default/t'
    destination = mounted / ('default/t' if mode == 'pvfs' else 'warehouse/default/t')
    shutil.copytree(source, destination)
    # The original data path is unreadable; REST can still serve its snapshot.
    for file in source.rglob('*.parquet'):
        file.unlink()
    from pypaimon import CatalogFactory
    options = table.catalog_environment.catalog_loader.context().options.to_map()
    options.update({'fuse.enabled': enabled, 'fuse.root': str(mounted),
                    'fuse.mode': mode, 'fuse.validation-mode': 'none', 'data-token.enabled': 'true'})
    server.table_query_auth_store[table.identifier.get_full_name()] = AuthTableQueryResponse(
        filter=[_filter('id', 'EQUAL', [2])])
    original_response = server.mock_table

    def mounted_response(*args, **kwargs):
        response = original_response(*args, **kwargs)
        response.path = remote
        return response

    with patch.object(server, 'mock_table', side_effect=mounted_response), \
            patch.object(server, '_table_token_handle', side_effect=AssertionError('FUSE must not request tokens')):
        table = CatalogFactory.create(options).get_table(table.identifier)
        assert _read(table, native, ['id']).to_pylist() == [{'id': 2}]


@pytest.mark.parametrize('native', [False, pytest.param(True, marks=completion_api)])
def test_native_write_plan_restores_all_de_column_files_for_callable_updates(rest_catalog, native):
    import pyarrow as pa
    import pyarrow.compute as pc
    from pypaimon import Schema

    catalog, _ = rest_catalog
    schema = pa.schema([('id', pa.int32()), ('a', pa.int32()), ('b', pa.int32())])
    catalog.create_table('default.callable_restore', Schema.from_pyarrow_schema(schema, options={
        'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true',
        'scan.native-plan.enabled': str(native).lower(), 'read.native.enabled': str(native).lower(),
        'write.native.enabled': 'false',
    }), False)
    table = catalog.get_table('default.callable_restore')
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.table({'id': [1, 2], 'a': [1, 2], 'b': [10, 20]}, schema=schema))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    builder = table.new_batch_write_builder()
    update, commit = builder.new_update(), builder.new_commit()
    try:
        commit.commit(update.update_by_predicate(None, {'b': 100}))
    finally:
        commit.close()
    predicate = table.new_read_builder().new_predicate_builder().equal('id', 1)
    builder = table.new_batch_write_builder()
    update, commit = builder.new_update(), builder.new_commit()
    try:
        with ExitStack() as guards:
            if native:
                guards.enter_context(patch(
                    'pypaimon.execution.python.read.scanner.file_scanner.FileScanner.scan',
                    side_effect=AssertionError('Native write plan fell back')))
            messages = update.update_by_predicate(
                predicate, {'b': lambda data: pc.multiply(data['a'], 10)}, read_columns=['a'])
        commit.commit(messages)
    finally:
        commit.close()
    result = _read(table, native).sort_by([('id', 'ascending')]).to_pylist()
    assert result == [{'id': 1, 'a': 1, 'b': 10}, {'id': 2, 'a': 2, 'b': 100}]
