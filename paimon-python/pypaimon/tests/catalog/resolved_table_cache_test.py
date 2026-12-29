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

"""Resolved native tables retain FileIO across ordinary Python read copies."""

from types import SimpleNamespace
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.common.identifier import Identifier
from pypaimon.common.options import Options
from pypaimon.execution.native.runtime import native_runtime_available
from pypaimon.execution.native.table import _native_table
from pypaimon.filesystem.local_file_io import LocalFileIO
from pypaimon.schema.data_types import AtomicType, DataField, PyarrowFieldParser
from pypaimon.schema.table_schema import TableSchema
from pypaimon.table.rust_table import RustTable


pytestmark = pytest.mark.execution_defaults
native_required = pytest.mark.skipif(not native_runtime_available(), reason='pypaimon-rust required')


@native_required
@pytest.mark.parametrize('shared', ['true', 'false'])
def test_filesystem_uses_configured_disk_cache(tmp_path, shared):
    directory = tmp_path / 'cache'
    catalog = CatalogFactory.create({
        'warehouse': str(tmp_path / 'warehouse'), 'local-cache.enabled': 'true',
        'local-cache.dir': str(directory), 'local-cache.shared': shared,
        'local-cache.max-size': '16 mb', 'local-cache.whitelist': '*'})
    catalog.create_database('default', True)
    catalog.create_table('default.t', Schema.from_pyarrow_schema(pa.schema([('id', pa.int64())])), False)
    table = catalog.get_table('default.t')
    native = _native_table(table)
    assert native is not None
    prefix = 'paimon-shared-local-cache-' if shared == 'true' else 'paimon-local-cache-'
    native_directory, = directory.glob(prefix + '*')
    marker = native_directory / 'native-block'
    marker.write_bytes(b'native')
    from pypaimon.filesystem.caching_file_io import LocalDiskCacheManager
    cache = LocalDiskCacheManager(str(directory), 1)
    cache._evict()
    assert marker.read_bytes() == b'native'


def _append(table, sample_id):
    writer_table = table.copy({})
    builder = writer_table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.Table.from_pylist(
            [{'id': sample_id, 'payload': ('image-%s' % sample_id).encode()}],
            schema=PyarrowFieldParser.from_paimon_schema(table.fields)))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()


@pytest.fixture
def source(tmp_path, request):
    catalog = CatalogFactory.create({
        'warehouse': str(tmp_path), 'native.enabled': getattr(request, 'param', True)})
    catalog.create_database('d', True)
    catalog.create_table('d.t', Schema(fields=[
        DataField(0, 'id', AtomicType('INT')), DataField(1, 'payload', AtomicType('BLOB'))
    ], options={'bucket': '-1', 'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true',
                'file.format': 'parquet'}), False)
    table = catalog.get_table('d.t')
    _append(table, 1)
    return table


def _read(table, descriptors=False, predicate=None):
    copied = table.copy({'blob-as-descriptor': str(descriptors).lower()})
    builder = copied.new_read_builder()
    if predicate is not None:
        builder.with_filter(predicate)
    with patch('pypaimon.execution.python.read.scanner.file_scanner.FileScanner.scan',
               side_effect=AssertionError('native planning fell back')), \
            patch('pypaimon.execution.python.read.table_read.PythonTableRead._create_split_read',
                  side_effect=AssertionError('native reading fell back')):
        plan = builder.new_scan().plan()
        rows = builder.new_read().to_arrow(plan.splits()).sort_by('id').to_pylist()
    return plan.snapshot_id, rows


@native_required
def test_reads_use_the_owned_table_and_keep_split_files_lazy(source):
    from pypaimon.execution.native.metadata import _native_snapshot
    from pypaimon.execution.native.read.split_adapter import plan_split

    loader = source.catalog_environment.catalog_loader
    with patch.object(loader, 'native_catalog', side_effect=AssertionError('Rebound the Rust table')):
        assert source._native_table() is source._native
        assert source.copy({})._native_table() is source._native
        snapshot = source.resolve_snapshot()
        split = source.new_read_builder().new_scan().plan().splits()[0]
    with patch('pypaimon.execution.native.metadata.JSON.to_json',
               side_effect=AssertionError('Re-encoded a captured snapshot')):
        assert _native_snapshot(snapshot).id() == snapshot.id
    # The value file and BLOB file cover the same logical row.
    assert split.row_count == 2
    assert split.file_size > 0
    assert split.merged_row_count() == 1
    assert '_files' not in vars(split)
    assert plan_split(split) is split._native_split
    snapshot.id += 1
    assert _native_snapshot(snapshot).id() == snapshot.id


@native_required
@pytest.mark.parametrize('predicate', [None, 'id = 1'])
@pytest.mark.parametrize('source', [True, False], indirect=True)
def test_ordinary_read_copies_reuse_one_resolved_native_table(source, predicate):
    from pypaimon_rust.datafusion import Table
    create = Mock(wraps=Table.from_resolved_schema)
    with patch('pypaimon_rust.datafusion.Table', SimpleNamespace(from_resolved_schema=create)):
        for _ in range(2):
            if isinstance(source, RustTable):
                assert _read(source, predicate=predicate) == (1, [{'id': 1, 'payload': b'image-1'}])
            else:
                builder = source.copy({}).new_read_builder()
                if predicate is not None:
                    builder.with_filter(predicate)
                plan = builder.new_scan().plan()
                assert builder.new_read().to_arrow(plan.splits()).to_pylist() == [
                    {'id': 1, 'payload': b'image-1'}]
    create.assert_not_called()


@pytest.mark.parametrize('path', ['file:///tmp/native-cache-table', 'oss://bucket/native-cache-table'])
@pytest.mark.parametrize('impl', ['legacy', 'cpp', 'jindo'])
def test_explicit_storage_binding_reuses_and_rotates_credentials(path, impl):
    options = Options({'fs.oss.endpoint': 'https://oss.example.invalid',
                       'fs.oss.accessKeyId': 'test-ak', 'fs.oss.accessKeySecret': 'test-sk',
                       'fs.oss.securityToken': 'test-token', 'fs.oss.impl': impl})
    table = RustTable(LocalFileIO(catalog_options=options), Identifier('d', 't'), path, TableSchema())
    create = Mock(side_effect=lambda *args, **kwargs: object())
    with patch('pypaimon_rust.datafusion.Table', SimpleNamespace(from_resolved_schema=create)):
        first = _native_table(table)
        assert _native_table(table.copy_without_time_travel({})) is first
        for key in ('fs.oss.accessKeyId', 'fs.oss.accessKeySecret', 'fs.oss.securityToken'):
            options.to_map()[key] = 'rotated-' + key
            changed = _native_table(table)
            assert changed is not first
            assert _native_table(table) is changed
            first = changed
    assert create.call_count == 4


@native_required
def test_filtered_scan_preserves_captured_views(source):
    fixed = source._copy_with_snapshot(source.snapshot_manager().get_latest_snapshot())
    empty = source._copy_with_snapshot(None)
    _append(source, 2)
    assert _read(source, predicate='id = 2') == (2, [{'id': 2, 'payload': b'image-2'}])
    assert _read(fixed, predicate='id = 1') == (1, [{'id': 1, 'payload': b'image-1'}])
    assert _read(empty, predicate='id = 1') == (None, [])


@native_required
def test_reused_table_discovers_commits_without_contaminating_fixed_views(source):
    assert _read(source)[0] == 1
    fixed = source._copy_with_snapshot(source.snapshot_manager().get_latest_snapshot())
    empty = source._copy_with_snapshot(None)
    _append(source, 2)
    expected = [{'id': 1, 'payload': b'image-1'}, {'id': 2, 'payload': b'image-2'}]
    assert _read(source) == (2, expected)
    assert _read(fixed) == (1, expected[:1])
    assert _read(empty) == (None, [])
    assert _read(source) == (2, expected)


@native_required
def test_branch_and_read_options_do_not_reuse_another_view(source):
    catalog = source.catalog_environment.catalog_loader.load()
    source.tag_manager().create_tag(source.snapshot_manager().get_latest_snapshot(), 'base')
    catalog.create_branch(source.identifier, 'dev', tag_name='base')
    branch = source.copy({'branch': 'dev'})
    _append(branch, 2)
    assert _read(source) == (1, [{'id': 1, 'payload': b'image-1'}])
    assert _read(branch) == (2, [{'id': 1, 'payload': b'image-1'}, {'id': 2, 'payload': b'image-2'}])
    _, described = _read(source, descriptors=True)
    from pypaimon.table.row.blob import BlobDescriptor
    descriptor = BlobDescriptor.deserialize(described[0]['payload'])
    assert descriptor.length == len(b'image-1')
    assert _read(source) == (1, [{'id': 1, 'payload': b'image-1'}])


@native_required
def test_warm_table_does_not_authorize_caller_supplied_query_auth(source):
    from pypaimon.execution.native.read.builder import _native_read_builder

    assert _read(source)[0] == 1
    # Enter Core directly so Python's catalog rejection cannot hide reuse of
    # a native table constructed without query authorization.
    with pytest.raises(Exception, match='(?i)authoriz|query.auth'):
        _native_read_builder(source.copy({'query-auth.enabled': 'true'})).new_scan().plan()


@pytest.mark.parametrize('changed', ['path', 'identifier', 'schema', 'options', 'file_io'])
def test_manual_table_tracks_changes_to_explicit_inputs(changed):
    table = RustTable(LocalFileIO(), Identifier('d', 't'), '/tmp/native-cache-table', TableSchema())
    create = Mock(side_effect=lambda *args, **kwargs: object())
    with patch('pypaimon_rust.datafusion.Table', SimpleNamespace(from_resolved_schema=create)):
        first = _native_table(table)
        assert _native_table(table) is first
        if changed == 'path':
            table.table_path += '-other'
        elif changed == 'identifier':
            table.identifier = Identifier('other', 't')
        elif changed == 'schema':
            table.table_schema = TableSchema(1, [DataField(0, 'new', AtomicType('INT'))])
        elif changed == 'options':
            table.table_schema.options['read.batch-size'] = '2'
        else:
            table.file_io = LocalFileIO()
        assert _native_table(table) is not first
    assert create.call_count == 2


@pytest.mark.parametrize('path, options', [
    ('relative/table', {}), ('file://remote/share', {}), ('s3://bucket/table', {}),
    ('oss://bucket/table', {}),
    ('oss://bucket/table', {'fs.oss.endpoint': 'endpoint', 'fs.oss.accessKeyId': 'ak'}),
])
def test_implicit_or_unbound_storage_is_not_cached(path, options):
    table = RustTable(LocalFileIO(catalog_options=Options(options)), Identifier('d', 't'),
                      path, TableSchema())
    create = Mock(side_effect=lambda *args, **kwargs: object())
    with patch('pypaimon_rust.datafusion.Table', SimpleNamespace(from_resolved_schema=create)):
        assert _native_table(table) is not _native_table(table)
    assert create.call_count == 2


@pytest.mark.parametrize('path', [r'C:\warehouse\table', 'C:/warehouse/table'])
def test_windows_absolute_paths_are_cacheable(path):
    import ntpath
    from pypaimon.execution.python.filesystem.binding import PythonFileIOBinding

    with patch('pypaimon.execution.python.filesystem.binding.os.path.isabs', side_effect=ntpath.isabs):
        assert PythonFileIOBinding.storage_identity(path, {}) == ()


def test_jindo_environment_binding_is_not_reused_after_change(monkeypatch):
    options = Options({'fs.oss.endpoint': 'endpoint', 'fs.oss.accessKeyId': 'ak',
                       'fs.oss.accessKeySecret': 'sk', 'fs.oss.impl': 'jindo'})
    table = RustTable(LocalFileIO(catalog_options=options), Identifier('d', 't'),
                      'oss://bucket/table', TableSchema())
    create = Mock(side_effect=lambda *args, **kwargs: object())
    with patch('pypaimon_rust.datafusion.Table', SimpleNamespace(from_resolved_schema=create)):
        first = _native_table(table)
        for name in ('JINDOSDK_LIBRARY_PATH', 'JINDOSDK_HOME'):
            monkeypatch.setenv(name, '/tmp/changed-' + name)
            changed = _native_table(table)
            assert changed is not first
            assert _native_table(table) is changed
            first = changed
    assert create.call_count == 3
