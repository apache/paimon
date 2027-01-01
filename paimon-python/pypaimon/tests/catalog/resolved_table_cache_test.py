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

from pypaimon.table.source.plan import plan_snapshot_id
from pypaimon import CatalogFactory, Schema
from pypaimon.table.source.split import is_native_split
from pypaimon.common.identifier import Identifier
from pypaimon.common.options import Options
from pypaimon.execution.native.runtime import native_runtime_available
from pypaimon.execution.native.table import _native_table
from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO
from pypaimon.schema.data_types import AtomicType, DataField, PyarrowFieldParser
from pypaimon.schema.table_schema import TableSchema
from pypaimon.execution.native.rust_table import RustTable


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
    from pypaimon.execution.python.filesystem.caching_file_io import LocalDiskCacheManager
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
    return plan_snapshot_id(plan), rows


@native_required
def test_reads_use_the_owned_table_and_keep_split_files_lazy(source):
    from pypaimon_rust import Snapshot
    from pypaimon.execution.native.read.split_adapter import plan_split

    loader = source.catalog_loader
    with patch.object(loader, 'native_catalog', side_effect=AssertionError('Rebound the Rust table')):
        assert source._native_table() is source._native
        copied = source.copy({})
        assert copied.file_io is source.file_io
        assert copied._native_table() is copied._native
        snapshot = source.resolve_snapshot()
        split = source.new_read_builder().new_scan().plan().splits()[0]
    assert isinstance(snapshot, Snapshot)
    pinned = source.copy_with_snapshot(snapshot)
    assert pinned.resolve_snapshot().to_dict() == snapshot.to_dict()
    # The value file and BLOB file cover the same logical row.
    assert split.row_count() == 2
    assert split.total_size() > 0
    assert split.merged_row_count() == 1
    assert is_native_split(split)
    assert plan_split(split) is split
    assert Snapshot.from_dict(dict(snapshot.to_dict(), id=snapshot.id + 1)).id == snapshot.id + 1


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


@native_required
def test_manual_table_binds_once_for_chained_copies(source):
    from pypaimon_rust.datafusion import Table
    from pypaimon.tests.table_utils import python_schema

    table = RustTable(source.file_io, source.identifier, source.location(), python_schema(source))
    create = Mock(wraps=Table.from_resolved_schema)
    with patch('pypaimon_rust.datafusion.Table', SimpleNamespace(from_resolved_schema=create)):
        view = table.copy({'read.batch-size': 7}).copy({'scan.snapshot-id': '1'})
        assert view.options()['read.batch-size'] == '7'
        assert view.resolve_snapshot().id == 1
        assert view._native_table() is view._native
    create.assert_called_once()


@pytest.mark.parametrize('path', ['file:///tmp/native-cache-table', 'oss://bucket/native-cache-table'])
@pytest.mark.parametrize('impl', ['legacy', 'cpp', 'jindo'])
def test_manual_schema_uses_current_file_io_credentials(path, impl):
    options = Options({'fs.oss.endpoint': 'https://oss.example.invalid',
                       'fs.oss.accessKeyId': 'test-ak', 'fs.oss.accessKeySecret': 'test-sk',
                       'fs.oss.securityToken': 'test-token', 'fs.oss.impl': impl})
    table = RustTable(LocalFileIO(catalog_options=options), Identifier('d', 't'), path, TableSchema())
    create = Mock(side_effect=lambda *args, **kwargs: object())
    with patch('pypaimon_rust.datafusion.Table', SimpleNamespace(from_resolved_schema=create)):
        first = _native_table(table)
        assert create.call_args.kwargs['options']['fs.oss.securityToken'] == 'test-token'
        for key in ('fs.oss.accessKeyId', 'fs.oss.accessKeySecret', 'fs.oss.securityToken'):
            options.to_map()[key] = 'rotated-' + key
            changed = _native_table(table)
            assert changed is not first
            assert create.call_args.kwargs['options'][key] == 'rotated-' + key
            first = changed
    assert create.call_count == 4


@native_required
def test_filtered_scan_preserves_captured_views(source):
    fixed = source.pin_read_view()
    empty = source.copy_with_snapshot(None, full_scan=True)
    _append(source, 2)
    assert _read(source, predicate='id = 2') == (2, [{'id': 2, 'payload': b'image-2'}])
    assert _read(fixed, predicate='id = 1') == (1, [{'id': 1, 'payload': b'image-1'}])
    assert _read(empty, predicate='id = 1') == (None, [])


@native_required
def test_reused_table_discovers_commits_without_contaminating_fixed_views(source):
    assert _read(source)[0] == 1
    fixed = source.pin_read_view()
    empty = source.copy_with_snapshot(None, full_scan=True)
    _append(source, 2)
    expected = [{'id': 1, 'payload': b'image-1'}, {'id': 2, 'payload': b'image-2'}]
    assert _read(source) == (2, expected)
    assert _read(fixed) == (1, expected[:1])
    assert _read(empty) == (None, [])
    assert _read(source) == (2, expected)


@native_required
def test_branch_and_read_options_do_not_reuse_another_view(source):
    catalog = source.catalog_loader.load()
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

    assert _read(source)[0] == 1
    # Enter Core directly so Python's catalog rejection cannot hide reuse of
    # a native table constructed without query authorization.
    with pytest.raises(Exception, match='(?i)authoriz|query.auth'):
        source.copy({'query-auth.enabled': 'true'}).new_read_builder().new_scan().plan()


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
