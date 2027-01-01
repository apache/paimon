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
from datetime import timedelta
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.cli.cli_table import table_at_snapshot
from pypaimon.table.source.split import is_native_split
from pypaimon.execution.native.catalog.rust_catalog import RustCatalog, RustCatalogLoader
from pypaimon.execution.native.table import _native_table
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.execution.native.rust_table import RustTable
from pypaimon.tests.read.plan_resolved_schema_test import _write
from pypaimon.tests.rest.rest_branch_transport_test import transport_catalog, transport_server  # noqa: F401


pytestmark = pytest.mark.execution_defaults


@pytest.fixture(params=['filesystem', 'rest', 'jdbc'])
def catalog(request, tmp_path):
    pytest.importorskip('pypaimon_rust.datafusion')
    if request.param == 'rest':
        return request.getfixturevalue('rest_catalog')[0]
    options = {'warehouse': str(tmp_path)}
    if request.param == 'jdbc':
        options.update({'metastore': 'jdbc', 'uri': 'jdbc:sqlite:' + str(tmp_path / 'catalog.db')})
    cat = CatalogFactory.create(options)
    assert type(cat) is RustCatalog
    cat.create_database('default', True)
    return cat


def _create(cat):
    cat.create_table('default.t', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int64())]), options={
            'bucket': '-1', 'file.format': 'parquet'}), False)


def _read(table):
    builder = table.new_read_builder()
    plan = builder.new_scan().plan()
    splits = plan.splits()
    assert splits and all(is_native_split(s) for s in splits)
    with patch('pypaimon.execution.python.read.table_read.PythonTableRead._create_split_read',
               side_effect=AssertionError('unexpected Python read')):
        return sorted(builder.new_read().to_arrow(splits)['id'].to_pylist())


def test_native_jdbc_catalog_round_trip(tmp_path):
    pytest.importorskip('pypaimon_rust.datafusion')
    options = {'metastore': 'jdbc', 'native.enabled': True, 'warehouse': str(tmp_path / 'warehouse'),
               'uri': 'jdbc:sqlite:' + str(tmp_path / 'catalog.db')}
    catalog = CatalogFactory.create(options)
    assert isinstance(catalog, RustCatalog)
    catalog.create_database('default', True)
    _create(catalog)
    table = catalog.get_table('default.t')
    assert isinstance(table, RustTable)
    _write(table, [{'id': 1}, {'id': 2}])
    reopened = CatalogFactory.create(options).get_table('default.t')
    assert _read(reopened) == [1, 2]


@pytest.mark.parametrize('native_writer', [False, True])
def test_jdbc_catalog_shares_table_metadata_between_backends(tmp_path, native_writer):
    pytest.importorskip('pypaimon_rust.datafusion')
    options = {'metastore': 'jdbc', 'warehouse': str(tmp_path / 'warehouse'),
               'uri': 'jdbc:sqlite:' + str(tmp_path / 'catalog.db')}
    python = CatalogFactory.create(dict(options, **{'native.enabled': False}))
    native = CatalogFactory.create(dict(options, **{'native.enabled': True}))
    writer, reader = (native, python) if native_writer else (python, native)
    try:
        writer.create_database('default', True)
        _create(writer)
        _write(writer.get_table('default.t'), [{'id': 7}])
        table = reader.get_table('default.t')
        assert isinstance(table, RustTable) != native_writer
        builder = table.new_read_builder()
        assert builder.new_read().to_arrow(builder.new_scan().plan()).to_pydict() == {'id': [7]}
    finally:
        python.close()


def test_native_catalog_delegates_unknown_metastores_to_rust(tmp_path):
    pytest.importorskip('pypaimon_rust.datafusion')
    with pytest.raises(ValueError, match="Unknown metastore type: 'unknown'"):
        CatalogFactory.create({'metastore': 'unknown', 'native.enabled': True, 'warehouse': str(tmp_path)})


def test_hive_requires_native_unless_overridden():
    options = {'metastore': 'hive', 'native.enabled': 'false'}
    with patch.dict(CatalogFactory.CATALOG_REGISTRY, {'hive': lambda opts: opts}):
        assert CatalogFactory.create(options).to_map() == options
    with pytest.raises(NotImplementedError, match='native.enabled'):
        CatalogFactory.create(options)


def test_hive_uses_native_table_location_and_loader(tmp_path):
    pytest.importorskip('pypaimon_rust.datafusion')
    fs = CatalogFactory.create({'warehouse': str(tmp_path)})
    fs.create_database('default', True)
    _create(fs)
    _write(fs.get_table('default.t'), [{'id': 7}, {'id': 7}])

    # Use a captured table outside the warehouse without contacting HMS.
    options = {'metastore': 'hive', 'uri': 'thrift://127.0.0.1:1', 'warehouse': str(tmp_path / 'other')}
    hive = CatalogFactory.create(options)
    source = fs.get_table('default.t')
    table = hive._wrap_table(source._native._with_catalog(hive._native))
    assert table.table_path == source.table_path
    assert table.catalog_loader is hive.catalog_loader()
    assert _read(table.copy({'scan.snapshot-id': '1'})) == [7, 7]
    for key in ('scan.primary-branch', 'scan.fallback-branch'):
        with pytest.raises(ValueError, match=key):
            table.copy({key: 'other'})
        with pytest.raises(ValueError, match=key):
            CatalogFactory.create({**options, key: 'other'}).get_table('default.t')


def test_loader_and_worker_reuse_server_configuration(transport_server):  # noqa: F811
    catalog = transport_catalog(transport_server, **{'native.enabled': 'true'})
    assert catalog.context.options.to_map()['prefix'] == 'test'
    assert catalog.supports_version_management()
    loaded = catalog.catalog_loader().load()
    assert loaded._native is catalog._native
    restored = pickle.loads(pickle.dumps(catalog))
    for view in (catalog, loaded, restored):
        assert view.list_branches('db.t') == ['dev']
    paths = [path for _, path, _ in transport_server.requests]
    assert paths[0].startswith('/v1/config')
    assert paths[1:] == ['/v1/test/databases/db/tables/t/branches'] * 3


def test_native_context_uses_the_regular_catalog_constructor(tmp_path):
    from pypaimon.catalog.catalog_context import CatalogContext
    from pypaimon_rust.datafusion import PaimonCatalog

    options = {'warehouse': str(tmp_path), 'native.enabled': 'true'}
    context = CatalogContext.create_from_options(options)
    with patch('pypaimon_rust.datafusion.PaimonCatalog', wraps=PaimonCatalog) as create:
        CatalogFactory.create_from_context(context)
        create.assert_called_once_with(options)


def test_native_loader_only_retains_the_bound_catalog(tmp_path):
    from pypaimon.catalog.catalog_context import CatalogContext

    options = {'warehouse': str(tmp_path), 'native.enabled': True,
               'cache.blob-index.max-size': 'unused by Rust'}
    context = CatalogContext.create_from_options(options)
    assert vars(context) == {'options': context.options}
    catalog = CatalogFactory.create_from_context(context)
    loader = catalog.catalog_loader()
    assert vars(loader) == {'_catalog': catalog._native}
    catalog.create_database('db', False)
    for view in (loader.load(), pickle.loads(pickle.dumps(catalog))):
        assert 'db' in view.list_databases()
        assert view.context.options.to_map() == view._native.options()


def test_rest_alter_nested_fields_and_nullable_metadata_stays_native(rest_catalog):  # noqa: F811
    from pypaimon.schema.data_types import AtomicType

    catalog, _ = rest_catalog
    schema = pa.schema([('id', pa.int64()), ('r', pa.struct([('n', pa.int32())]))])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(schema), False)
    original = catalog.get_table('default.t')
    with patch('pypaimon.execution.python.rest.rest_api.RESTApi.alter_table',
               side_effect=AssertionError('unexpected Python ALTER')):
        catalog.alter_table('default.t', [
            SchemaChange.update_column_default_value(['id'], '42'),
            SchemaChange.update_column_comment('id', 'identifier'),
            SchemaChange.rename_column(['r', 'n'], 'value'),
            SchemaChange.update_column_type(['r', 'value'], AtomicType('BIGINT')),
            SchemaChange.update_column_comment(['r', 'value'], 'nested'),
        ])
        changed = catalog.get_table('default.t')
        assert changed.schema().id == original.schema().id + 1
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
        cleared = catalog.get_table('default.t')
        assert cleared.schema().id == changed.schema().id + 1
        assert cleared.fields[0].default_value is None
        assert cleared.fields[0].description is None
        assert cleared.fields[1].type.fields[0].description is None


def test_rest_commit_without_table_uuid_stays_native(request):
    from pypaimon.catalog.metadata import PartitionStatistics

    pytest.importorskip('pypaimon_rust.datafusion')
    cat, _ = request.getfixturevalue('rest_catalog')
    _create(cat)
    table = cat.get_table('default.t')
    _write(table, [{'id': 1}])
    latest = table.snapshot_manager().get_latest_snapshot()
    following = latest.from_dict(dict(latest.to_dict(), id=latest.id + 1, uuid='next-snapshot'))
    statistics = [PartitionStatistics(record_count=1, file_count=1)]
    with patch('pypaimon.execution.python.rest.rest_api.RESTApi.commit_snapshot',
               side_effect=AssertionError('unexpected Python commit')):
        assert not cat.commit_snapshot(table.identifier, None, 'wrong-base', following, [])
        assert cat.commit_snapshot(table.identifier, None, latest.uuid, following, statistics)
    assert table.snapshot_manager().get_latest_snapshot().id == following.id


def test_table_and_loader_reuse_catalog_without_pinning_latest(catalog):
    _create(catalog)
    table = catalog.get_table('default.t')
    loader = table.catalog_loader
    assert isinstance(catalog, RustCatalog)
    assert isinstance(table, RustTable)
    assert isinstance(loader, RustCatalogLoader)
    assert loader.load()._native is catalog._native
    assert loader.load().catalog_loader() is loader
    with ThreadPoolExecutor(max_workers=4) as pool:
        handles = list(pool.map(lambda _: _native_table(table), range(8)))
    assert all(t is table._native for t in handles)
    with patch('pypaimon_rust.datafusion.PaimonCatalog', side_effect=AssertionError('rebuilt catalog')) as create:
        _write(table, [{'id': 1}])
        assert _read(table) == [1]
        frozen = table.pin_read_view()
        assert isinstance(frozen, RustTable)
        assert isinstance(frozen.copy({'read.batch-size': '2'}), RustTable)
        _write(catalog.get_table('default.t'), [{'id': 2}])
        assert _read(table) == [1, 2]
        assert _read(frozen) == [1]
        assert _read(table.copy({'read.batch-size': '2'})) == [1, 2]
        assert _native_table(table) is handles[0]
        create.assert_not_called()


def test_rust_table_metadata_and_copies_use_native_handles(catalog):
    _create(catalog)
    table = catalog.get_table('default.t')
    _write(table, [{'id': 1}])
    _write(table, [{'id': 2}])
    from pypaimon_rust import SnapshotManager, TagManager
    assert type(table.snapshot_manager()) is SnapshotManager
    assert type(table.tag_manager()) is TagManager
    with patch('pypaimon.execution.python.schema_manager.SchemaManager.latest',
               side_effect=AssertionError('Python schema')):
        assert table.latest_snapshot().id == 2
        assert table.snapshot(1).id == 1
        assert table.copy({'scan.snapshot-id': '1'}).resolve_snapshot().id == 1
        assert table.copy_with_snapshot(None).resolve_snapshot() is None
        assert table.copy_with_latest_schema() is table
        assert table.schema_manager.get_schema(0).id == 0
        assert table.schema_manager.get_schema(99) is None
        assert [s.id for s in table.schema_manager.list_all()] == [0]
        assert table.schema_manager.list_all(0) == []
        assert table.schema_manager.latest().id == 0
        assert table.schema_manager.earliest_creation_time() > 0
        assert [s.id for s in table.snapshot_manager().list_snapshots()] == [1, 2]
        assert [s.id for s in table.snapshot_manager().list_snapshots(1)] == [1]
        assert table.snapshot_manager().get_snapshot_by_id(99) is None
        table.create_tag('first', 1)
        assert table.get_tag('first').id == 1
        assert table.delete_tag('first')


def test_copy_keeps_resolved_table_across_serialization(catalog):
    from pypaimon.execution.native import table as native

    _create(catalog)
    table = catalog.get_table('default.t')
    _write(table, [{'id': 1}])
    _write(table, [{'id': 2}])
    view = table.copy({'scan.snapshot-id': '1'})
    with patch.object(native, '_resolved_schema_json', side_effect=AssertionError('rebuilt schema')):
        assert view._native is _native_table(view)
        assert _read(view) == [1]
        assert _read(view.copy({})) == [1]
        with patch.object(RustCatalogLoader, 'native_catalog', side_effect=AssertionError('rebound catalog')):
            worker = pickle.loads(pickle.dumps(view))
            assert _native_table(worker) is worker._native
            assert _read(worker.copy({})) == [1]
        assert _read(worker) == [1]
    assert _read(table) == [1, 2]


def test_empty_copy_resolves_snapshot_even_when_schema_is_unchanged(catalog):
    _create(catalog)
    table = catalog.get_table('default.t')
    _write(table, [{'id': 1}])
    _write(table, [{'id': 2}])
    deferred = table.copy_without_time_travel({'scan.snapshot-id': '1'})
    selected = deferred.copy({})
    assert selected.schema() == deferred.schema()
    table.file_io.delete(table.snapshot_manager().get_snapshot_path(1))
    assert _read(selected) == [1]
    assert _read(pickle.loads(pickle.dumps(selected))) == [1]
    assert _read(table) == [1, 2]


def test_schema_copies_keep_native_handles_and_read_state(catalog):
    from pypaimon.execution.native import table as native
    from pypaimon.schema.data_types import AtomicType

    _create(catalog)
    original = catalog.get_table('default.t')
    _write(original, [{'id': 1}])
    removed = original.copy({'read.parallelism': None})
    catalog.alter_table('default.t', [
        SchemaChange.add_column('extra', AtomicType('STRING')),
        SchemaChange.set_option('read.parallelism', '4'),
    ])
    current = catalog.get_table('default.t')
    _write(current, [{'id': 2, 'extra': 'new'}])
    _native_table(current)
    with patch.object(native, '_resolved_schema_json', side_effect=AssertionError('rebuilt from Python schema')):
        previous = table_at_snapshot(current, 1)
        selected = current.copy({'scan.snapshot-id': '1'})
        for historical in (previous, selected):
            assert historical.field_names == ['id']
            assert _read(historical) == [1]
            refreshed = historical.copy_with_latest_schema()
            assert refreshed.field_names == ['id', 'extra']
            assert _read(refreshed) == [1]
            assert historical.field_names == ['id']
        assert _read(current) == [1, 2]
    captured = removed.copy_with_snapshot(original.snapshot(1))
    worker = pickle.loads(pickle.dumps(captured))
    for source in (removed, pickle.loads(pickle.dumps(removed)), worker):
        refreshed = source.copy_with_latest_schema()
        assert refreshed.field_names == ['id', 'extra']
        assert 'read.parallelism' not in source.table_schema.options
        assert refreshed.table_schema.options['read.parallelism'] == '4'
        selected = refreshed.copy({'scan.snapshot-id': '1'})
        assert selected.table_schema.options['read.parallelism'] == '4'


@pytest.mark.parametrize('options', [
    {'incremental-between': '1,2'},
    {'scan.file-creation-time-millis': '4102444800000'},
])
def test_captured_schema_keeps_scan_options_after_snapshot_expiration(catalog, options):
    _create(catalog)
    initial = catalog.get_table('default.t')
    _write(initial, [{'id': 1}])
    captured = initial.snapshot(1)
    catalog.alter_table('default.t', [SchemaChange.update_column_comment('id', 'new')])
    current = catalog.get_table('default.t')
    _write(current, [{'id': 2}])
    source = current.copy(options)
    assert source.table_schema.id != captured.schema_id

    # A reader already has this snapshot when the numbered file expires.
    source.file_io.delete(source.snapshot_manager().get_snapshot_path(captured.id))
    view = source.copy_with_snapshot(captured, full_scan=True)
    assert view.table_schema.id == current.table_schema.id
    assert view.fields[0].description == 'new'
    assert view.table_schema.options == source.table_schema.options
    assert 'scan.snapshot-id' not in view.table_schema.options
    assert _read(view) == [1]
    assert _read(pickle.loads(pickle.dumps(view))) == [1]
    assert _read(current) == [1, 2]


def test_writer_and_reader_share_filesystem_table(tmp_path):
    from pypaimon.table.table import Table

    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    _create(catalog)
    source = catalog.get_table('default.t')
    for table in (source, Table.from_path(source.location()), source.copy({'read.batch-size': '2'})):
        handle = _native_table(table)
        assert table._native is handle
        copied = table.copy({})
        copied.table_schema.options.clear()
        copied.table_schema.options.update(reversed(list(table.table_schema.options.items())))
        with patch('pypaimon.execution.native.table._resolved_schema_json',
                   side_effect=AssertionError('re-encoded schema')):
            assert _native_table(copied) is copied._native
        copied.table_schema.options['read.batch-size'] = '23'
        assert _native_table(copied).schema().options['read.batch-size'] == '23'
        assert handle.schema().options == table.table_schema.options
    assert _native_table(source).schema().options == source.table_schema.options


def test_path_table_branch_restores_literal_name(tmp_path):
    from shutil import copytree
    from pypaimon.table.table import Table

    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    catalog.create_database('default', True)
    _create(catalog)
    source = catalog.get_table('default.t')
    source.create_branch('dev')
    root = copytree(source.location(), tmp_path / 'events.v2$branch_archive')
    table = Table.from_path(str(root))
    dev = table.copy({'branch': 'dev'})
    for view in (dev, dev.copy({'branch': None})):
        worker = pickle.loads(pickle.dumps(view))
        assert _native_table(worker).identifier() == root.name
        assert _native_table(worker).branch() == view.current_branch()
        assert worker.uuid() == view.uuid()
    assert dev.copy({'branch': None}).uuid() == table.uuid()


def test_table_file_io_survives_transfer_without_python_storage(catalog):
    _create(catalog)
    with patch('pypaimon.common.file_io.FileIO.get', side_effect=AssertionError('opened Python storage')):
        table = catalog.get_table('default.t')
        path = table.location() + '/scratch/data'
        table.file_io.mkdirs(table.location() + '/scratch')
        with table.file_io.new_output_stream(path) as stream:
            stream.write(b'payload')
        worker = pickle.loads(pickle.dumps(table))
        with worker.file_io.new_input_stream(path) as stream:
            assert stream.read() == b'payload'
        assert worker.file_io.get_file_status(path).size == 7
        assert worker.file_io.delete(path)
        assert not table.file_io.exists(path)
        assert worker.file_io.try_to_write_atomic(path, 'first')
        assert not table.file_io.try_to_write_atomic(path, 'second')
        with table.file_io.new_input_stream(path) as stream:
            assert stream.read() == b'first'


def test_table_file_io_presigning_checks_the_blob_location(catalog):
    from pypaimon.table.row.blob import BlobDescriptor

    _create(catalog)
    file_io = catalog.get_table('default.t').file_io
    descriptor = BlobDescriptor('oss://bucket/other/source', 10, 20)
    with pytest.raises(ValueError, match='under table root'):
        file_io.create_blob_presigned_url(
            'oss://bucket/table', descriptor, timedelta(minutes=5), endpoint='download.example.com')
    with pytest.raises(ValueError, match='under table root'):
        file_io.create_temporary_presigned_blob(
            'oss://bucket/table', descriptor, timedelta(minutes=5),
            header=b'prefix', content_type='application/example', endpoint='download.example.com')


def test_open_by_path_retains_native_file_io_and_table_identity(tmp_path):
    pytest.importorskip('pypaimon_rust.datafusion')
    from pypaimon.table.table import Table
    cat = CatalogFactory.create({'warehouse': str(tmp_path)})
    cat.create_database('default', True)
    _create(cat)
    source = cat.get_table('default.t')
    table = Table.from_path(source.location())
    assert isinstance(table, RustTable)
    with patch('pypaimon.execution.python.schema_manager.SchemaManager.earliest_creation_time',
               side_effect=AssertionError('Python UUID lookup')):
        for view in (table, pickle.loads(pickle.dumps(table))):
            assert view.uuid() == source.uuid()
            assert _native_table(view).identifier() == view.full_name()
    with patch('pypaimon_rust.datafusion.Table', side_effect=AssertionError('reopened path')) as binding:
        _write(table, [{'id': 1}])
        assert _read(table.copy({'read.batch-size': '2'})) == [1]
        binding.from_resolved_schema.assert_not_called()
        binding.from_path.assert_not_called()
    assert not isinstance(Table.from_path(source.location(), {'native.enabled': False}), RustTable)


@pytest.mark.parametrize('warehouse', ['./local warehouse', 'missing/../local warehouse', 'file:local%20warehouse'])
def test_relative_warehouse_retains_native_location(tmp_path, monkeypatch, warehouse):
    pytest.importorskip('pypaimon_rust.datafusion')
    monkeypatch.chdir(tmp_path)
    cat = CatalogFactory.create({'warehouse': warehouse})
    assert cat._native is not None
    cat.create_database('default', True)
    _create(cat)
    table = cat.get_table('default.t')
    assert _native_table(table).location() == str(tmp_path / 'local warehouse' / 'default.db' / 't')
    _write(table, [{'id': 1}])
    serialized = pickle.dumps(table)
    monkeypatch.chdir(tmp_path.parent)
    assert _read(pickle.loads(serialized)) == [1]


def test_system_table_path_uses_physical_table(catalog):
    _create(catalog)
    source = catalog.get_table('default.t')
    if catalog.context.options.to_map().get('metastore') == 'jdbc':
        with pytest.raises(NotImplementedError, match='only supports the main branch'):
            catalog.get_table('default.t$branch_dev$snapshots')
        names = ['default.t$snapshots']
    else:
        source.branch_manager().create_branch('dev')
        names = ['default.t$snapshots', 'default.t$branch_dev$snapshots']
    for name in names:
        system = catalog.get_table(name)
        assert catalog.get_table_path(system.identifier) == catalog.get_table_path(source.identifier)


def test_file_warehouse_decodes_root_once_and_keeps_partition_escapes(tmp_path):
    root = tmp_path / 'warehouse %20'
    catalog = CatalogFactory.create({'warehouse': root.as_uri()})
    catalog.create_database('db', False)
    schema = pa.schema([('id', pa.int64()), ('pt', pa.string())])
    catalog.create_table('db.t', Schema.from_pyarrow_schema(schema, partition_keys=['pt']), False)
    table = catalog.get_table('db.t')
    assert table.location() == catalog.get_table_path(table.identifier) == (root / 'db.db' / 't').as_uri()
    _write(table, [{'id': 1, 'pt': 'a/b'}])
    assert (root / 'db.db' / 't' / 'pt=a%2Fb').is_dir()
    assert _read(pickle.loads(pickle.dumps(table))) == [1]


def test_serialized_table_keeps_its_schema_and_rebuilds_local_resources(catalog):
    _create(catalog)
    table = catalog.get_table('default.t')
    original = _native_table(table)
    serialized = pickle.dumps(table)
    catalog.alter_table('default.t', [SchemaChange.rename_column('id', 'renamed')])
    restored = pickle.loads(serialized)
    assert isinstance(restored, RustTable)
    assert _native_table(restored) is not original
    assert _native_table(restored) is _native_table(restored)
    assert restored.field_names == ['id']
    assert catalog.get_table('default.t').field_names == ['renamed']


def test_rest_catalog_metadata_reuses_native_transport(transport_server):  # noqa: F811
    from pypaimon.catalog.metadata import SemanticViewDefinition
    from pypaimon.catalog.model import ModelField, ProviderModelDefinition
    from pypaimon.common.identifier import Identifier
    from pypaimon.function.function_change import FunctionChange

    pytest.importorskip('pypaimon_rust.datafusion')
    server = transport_server
    server.require_v4 = True
    cat = transport_catalog(server, **{
        'native.enabled': 'true', 'token.provider': 'dlf', 'dlf.region': 'cn-hangzhou',
        'dlf.signing-algorithm': 'openapi-v4', 'dlf.access-key-id': 'test-key',
        'dlf.access-key-secret': 'test-secret', 'dlf.security-token': 'test-sts',
    })
    native = cat._native
    assert native is not None
    server.requests.clear()
    model = ProviderModelDefinition('vendor', 'v1', [ModelField('photo', 'BLOB')])
    stored = {'name': 'classifier', 'definition': {
        'type': 'provider', 'provider': 'vendor', 'providerModel': 'v1',
        'inputs': [{'name': 'photo', 'dataType': 'BLOB'}], 'options': {}}}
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

    assert cat._native is native
    assert [headers['x-acs-action'] for _, _, headers in server.requests] == [
        'ListFunctionsGlobally', 'ListFunctionDetails', 'AlterFunction', 'CreateModel', 'GetModel',
        'ListModels', 'ListModels', 'DropModel', 'UpsertSemanticView', 'GetSemanticView',
        'ListSemanticViews', 'DeleteSemanticView',
    ]
    assert server.requests[-1][1] == '/v1/test/databases/%2E/semantic-views/%2E%2E'


@pytest.mark.parametrize('by_id', [True, False])
def test_rest_table_uses_one_metadata_response(rest_catalog, by_id):  # noqa: F811
    cat, server = rest_catalog
    assert type(cat) is RustCatalog
    _create(cat)
    uuid = str(server.table_metadata_store['default.t'].uuid)
    with patch.object(server, '_table_handle', wraps=server._table_handle) as calls:
        table = cat.get_table_by_id(uuid) if by_id else cat.get_table('default.t')
        assert table.identifier.get_full_name() == 'default.t'
        assert table.uuid() == uuid
        assert not hasattr(table, 'catalog_environment')
        assert table.options()['owner'] == 'owner'
        assert table.options()['updatedAt'] == '1'
        assert table.options()['path'] == table.table_path
        with patch('pypaimon.execution.native.table._resolved_schema_json',
                   side_effect=AssertionError('rebuilt schema')):
            handle = _native_table(table)
            assert handle.uuid() == table.uuid()
            assert table._native is handle
            assert _native_table(table) is handle
        worker = pickle.loads(pickle.dumps(table))
        restored = _native_table(worker)
        assert restored is not handle and restored.uuid() == handle.uuid()
        assert _native_table(worker) is restored
        assert _native_table(table.copy({'read.batch-size': '2'})).location() == table.table_path
        assert calls.call_count == 1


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
        with pytest.raises(NotImplementedError, match='FormatTable'):
            cat.drop_partitions('default.t', [first])


@pytest.mark.parametrize('status, resource', [(403, 'TABLE'), (404, 'TAG')])
def test_optional_table_lookup_propagates_other_catalog_errors(status, resource):
    from pypaimon_rust import CatalogError
    from pypaimon.catalog.catalog_utils import get_table_if_exists

    error = CatalogError('lookup failed')
    error.code, error.resource_type = status, resource
    catalog = Mock()
    catalog.get_table.side_effect = error
    with pytest.raises(CatalogError) as caught:
        get_table_if_exists(catalog, 'default.t')
    assert caught.value is error


def test_schema_manager_commits_to_the_current_catalog(catalog):
    _create(catalog)
    table = catalog.get_table('default.t')
    changes = [SchemaChange.set_option('test.key', 'value')]
    assert table.schema_manager.commit_changes(changes).options['test.key'] == 'value'
    assert catalog.get_table('default.t').table_schema.options['test.key'] == 'value'


def test_path_table_schema_changes_reject_historical_reads(tmp_path):
    from pypaimon.table.table import Table
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': True})
    catalog.create_database('default', True)
    _create(catalog)
    table = Table.from_path(catalog.get_table('default.t').table_path, {'native.enabled': 'true'})
    changes = [SchemaChange.set_option('test.key', 'value')]
    assert table.schema_manager.commit_changes(changes).id == 1
    with pytest.raises(ValueError, match='historical'):
        table.copy_with_snapshot(None).schema_manager.commit_changes(changes)
    assert table.schema_manager.latest().id == 1


def test_filesystem_ddl_uses_rust_schema_manager(tmp_path):
    from pypaimon_rust import CatalogError
    from pypaimon.execution.python.schema_manager import SchemaManager

    cat = CatalogFactory.create({'warehouse': str(tmp_path)})
    cat.create_database('default', True)
    schema = Schema.from_pyarrow_schema(pa.schema([('id', pa.int64())]))
    changes = [SchemaChange.rename_column('id', 'renamed')]
    with patch.object(SchemaManager, 'create_table', side_effect=AssertionError('Python CREATE')), \
            patch.object(SchemaManager, 'commit_changes', side_effect=AssertionError('Python ALTER')), \
            patch.object(SchemaManager, 'latest', side_effect=AssertionError('Python schema lookup')):
        cat.alter_table('default.t', changes, ignore_if_not_exists=True)
        with pytest.raises(CatalogError) as caught:
            cat.alter_table('default.t', changes)
        assert (caught.value.code, caught.value.resource_type) == (404, 'TABLE')
        cat.create_table('default.t', schema, False)
        with pytest.raises(CatalogError) as caught:
            cat.create_table('default.t', schema, False)
        assert (caught.value.code, caught.value.resource_type) == (409, 'TABLE')
        cat.alter_table('default.t', changes)
        cat.create_table('default.t', schema, ignore_if_exists=True)
        table = cat.get_table('default.t')
        assert table.table_schema.id == 1
        assert table.field_names == ['renamed']


@pytest.mark.parametrize('native', [True, False])
def test_filesystem_partition_listing_uses_selected_snapshot(tmp_path, native):
    from pypaimon.tests.table_utils import partition_rows

    cat = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': native})
    cat.create_database('default', True)
    cat.create_table('default.t', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int64()), ('pt', pa.string())]), partition_keys=['pt'],
        options={'bucket': '8', 'bucket-key': 'id'}), False)
    table = cat.get_table('default.t')
    empty = table.copy_with_snapshot(None)
    _write(table, [{'id': 1, 'pt': 'first'}])
    pinned = table.copy_with_snapshot(table.latest_snapshot())
    _write(table, [{'id': 2, 'pt': 'second'}])

    assert partition_rows(empty) == []
    assert len(partition_rows(table)) == 2
    row, = partition_rows(pinned)
    assert row['partition'] == 'pt=first'
    assert row['last_update_time'] is not None
    parts = cat.list_partitions_paged('default.t').elements
    assert len(parts) == 2
    part, = [part for part in parts if part.spec == {'pt': 'first'}]
    assert part.total_buckets == row['total_buckets'] == 8
    assert part.file_size_in_bytes == row['file_size_in_bytes'] > 0
    assert part.record_count == part.file_count == row['record_count'] == row['file_count'] == 1
    assert part.last_file_creation_time > 0


def test_filesystem_create_validates_sequence_field(tmp_path):
    cat = CatalogFactory.create({'warehouse': str(tmp_path)})
    cat.create_database('default', True)
    schema = Schema.from_pyarrow_schema(pa.schema([('id', pa.int64())]), primary_keys=['id'],
                                        options={'sequence.field': 'missing'})
    with pytest.raises(ValueError, match="Sequence field 'missing'"):
        cat.create_table('default.t', schema, False)
    assert cat.list_tables('default') == []


def test_filesystem_creates_siblings_from_the_selected_native_branch(tmp_path):
    from pypaimon.execution.python.filesystem_branch_manager import FileSystemBranchManager
    from pypaimon_rust import CatalogError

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
        with pytest.raises(CatalogError) as caught:
            cat.create_branch(dev, 'copy')
        assert (caught.value.code, caught.value.resource_type) == (409, 'BRANCH')
        with pytest.raises(CatalogError) as caught:
            cat.create_branch(dev, 'missing', tag_name='unknown')
        assert (caught.value.code, caught.value.resource_type) == (404, 'TAG')
    assert _read(cat.get_table('default.t$branch_copy')) == [2]
    assert _read(main) == [1]
    empty = cat.get_table('default.t$branch_empty')
    assert empty.table_schema.options['source'] == 'dev'
    assert empty.snapshot_manager().get_latest_snapshot() is None


def test_filesystem_fast_forward_reuses_native_table(tmp_path):
    from pypaimon.execution.python.filesystem_branch_manager import FileSystemBranchManager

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
    handle = _native_table(main)
    with patch.object(FileSystemBranchManager, 'fast_forward', side_effect=AssertionError('unexpected Python copy')):
        cat.fast_forward('default.t', 'dev')
    assert _native_table(main) is handle
    assert _read(main) == [1, 2]
    with patch('pypaimon.execution.python.catalog.catalog.list_partitions_from_file_system',
               side_effect=AssertionError('unexpected Python manifest scan')):
        assert sum(p.record_count for p in cat.list_partitions_paged('default.t').elements) == 2
