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

import pickle
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.execution.native.table import _native_table
from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO
from pypaimon.table.source.split import is_native_split, split_partition
from pypaimon.execution.python.table.format.format_table import FormatTable
from pypaimon.execution.python.table.object.object_table_read import OBJECT_TABLE_ARROW_SCHEMA
from pypaimon.execution.native.rust_table import RustTable
from pypaimon.table.table import Table

pytestmark = pytest.mark.execution_defaults


def test_python_simple_table_import_and_serialized_options():
    from pypaimon.table.simple_table import SimpleTable, _SimpleTableOptions
    assert issubclass(FormatTable, SimpleTable)
    assert _SimpleTableOptions.__module__ == 'pypaimon.table.simple_table'
    options = _SimpleTableOptions({'file.format': 'parquet'})
    assert pickle.loads(pickle.dumps(options))() == options()


def _format_table(tmp_path, schema, partition_keys=None, **options):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        schema, partition_keys=partition_keys,
        options={'type': 'format-table', 'file.format': 'parquet', **options}), False)
    return catalog.get_table('default.t')


def _prepare(builder, data):
    writer = builder.new_write()
    try:
        writer.write_arrow(data)
        return pickle.loads(pickle.dumps(writer.prepare_commit()))
    finally:
        writer.close()


@pytest.mark.parametrize('managed', [False, True])
def test_rest_format_table_shares_metadata_and_stages_files(rest_catalog, managed):  # noqa: F811
    from pypaimon_rust import TableType
    cat, server = rest_catalog
    schema = pa.schema([('id', pa.int64()), ('dt', pa.string())])
    cat.create_table('default.t', Schema.from_pyarrow_schema(
        schema, partition_keys=['dt'],
        options={'type': 'format-table', 'file.format': 'parquet',
                 'metastore.partitioned-table': str(managed).lower()}), False)
    with patch.object(server, '_table_handle', wraps=server._table_handle) as requests, \
            patch('pypaimon.execution.python.write.format_table_write.PythonFormatTableWrite',
                  side_effect=AssertionError('Python writer')), \
            patch('pypaimon.execution.python.write.format_table_commit.PythonFormatTableCommit',
                  side_effect=AssertionError('Python committer')), \
            patch('pypaimon.execution.python.read.format_table_scan.plan',
                  side_effect=AssertionError('Python scan')), \
            patch('pypaimon.execution.python.read.format_table_read.to_arrow',
                  side_effect=AssertionError('Python reader')):
        table = cat.get_table('default.t')
        assert type(table) is RustTable
        base = _native_table(table)
        assert table.table_type is base.table_type() is TableType.FORMAT_TABLE
        assert base is table._native
        with pytest.raises(ValueError, match='metastore.partitioned-table'):
            table.copy({'metastore.partitioned-table': None if managed else 'true'})
        assert _native_table(table) is base
        batch = table.new_batch_write_builder()
        messages = _prepare(batch, pa.table({'id': [1, 2], 'dt': ['a/b', 'b']}, schema=schema))
        from pypaimon_rust import TwoPhaseCommitMessage
        from pypaimon.utils.path import to_file_io_path
        assert all(isinstance(m, TwoPhaseCommitMessage) for m in messages)
        messages = pickle.loads(pickle.dumps(messages))
        paths = [to_file_io_path(m.target_path()) for m in messages]
        assert len(paths) == 2
        files = [f for m in messages for f in m.written_files()]
        assert [f.row_count for f in files] == [1, 1]
        assert all(f.file_size > 0 for f in files)
        assert all(not table.file_io.exists(p) for p in paths)
        batch.new_commit().commit(messages)
        assert all(table.file_io.exists(p) for p in paths)

        overwrite = table.new_batch_write_builder().overwrite({'dt': 'b'})
        replacement = pa.table({'id': [3], 'dt': ['b']}, schema=schema)
        discarded = _prepare(overwrite, replacement)
        overwrite.new_commit().abort(discarded)
        assert all(table.file_io.exists(p) for p in paths)
        overwrite.new_commit().commit(_prepare(overwrite, replacement))

        builder = table.new_read_builder().with_partition_filter({'dt': 'b'})
        splits = pickle.loads(pickle.dumps(builder.new_scan().plan().splits()))
        split, = splits
        assert is_native_split(split)
        assert split.partition() == {'dt': 'b'}
        file, = split.files()
        assert file.file_size == split.total_size() > 0
        assert builder.new_read().to_arrow(splits).to_pydict() == {'id': [3], 'dt': ['b']}
        assert requests.call_count == 1


def test_table_types_share_builders(tmp_path):
    from pypaimon_rust import TableType
    from pypaimon.read.read_builder import ReadBuilder
    from pypaimon.execution.common.write import BatchWriteBuilder

    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    fields = pa.schema([('id', pa.int64())])
    assert issubclass(RustTable, Table)
    for name, kind, schema in [
            ('plain', TableType.TABLE, Schema.from_pyarrow_schema(fields)),
            ('materialized', TableType.MATERIALIZED_TABLE, Schema.from_pyarrow_schema(
                fields, options={'type': 'materialized-table'})),
            ('fmt', TableType.FORMAT_TABLE, Schema.from_pyarrow_schema(
                fields, options={'type': 'format-table', 'file.format': 'parquet'})),
            ('obj', TableType.OBJECT_TABLE, Schema(options={'type': 'object-table'}))]:
        identifier = 'default.' + name
        catalog.create_table(identifier, schema, False)
        table = catalog.get_table(identifier)
        assert type(table) is RustTable
        view = table.copy({})
        assert type(view) is RustTable
        assert table.table_type is view.table_type is kind
        assert pickle.loads(pickle.dumps(view)).table_type is kind
        with pytest.raises(ValueError, match="table type"):
            table.copy_without_time_travel({'type': 'iceberg-table'})
        assert isinstance(table.new_read_builder(), ReadBuilder)
        if kind in (TableType.TABLE, TableType.MATERIALIZED_TABLE):
            assert view.latest_snapshot() is None
            assert view.list_tags() == []
        else:
            assert table.uuid() == table.copy({}).uuid() == identifier
            with pytest.raises(NotImplementedError, match='snapshots'):
                view.latest_snapshot()
            with pytest.raises(NotImplementedError, match='snapshots'):
                view.resolve_snapshot()
            with pytest.raises(NotImplementedError, match='tags'):
                view.list_tags()
            with pytest.raises(NotImplementedError, match='branches'):
                view.copy({'branch': 'other'})
            with pytest.raises(NotImplementedError, match='stream write'):
                view.new_stream_write_builder()
            with pytest.raises(NotImplementedError):
                table.create_tag('unsupported')
            with pytest.raises(NotImplementedError):
                table.copy({'scan.snapshot-id': '1'})
        if kind is TableType.OBJECT_TABLE:
            with pytest.raises(NotImplementedError):
                table.new_batch_write_builder()
        else:
            assert isinstance(table.new_batch_write_builder(), BatchWriteBuilder)


def test_filesystem_format_table_uses_native_splits(tmp_path):
    from pypaimon_rust import Plan

    schema = pa.schema([('id', pa.int64())])
    table = _format_table(tmp_path, schema)
    batch = table.new_batch_write_builder()
    batch.new_commit().commit(_prepare(batch, pa.table({'id': [4]}, schema=schema)))
    builder = table.new_read_builder()
    plan = builder.new_scan().plan()
    with patch.object(RustTable, '__reduce_ex__', side_effect=AssertionError('plan retained its table')):
        plan = pickle.loads(pickle.dumps(plan))
    assert isinstance(plan, Plan)
    assert builder.new_read().to_arrow(plan).to_pydict() == {'id': [4]}
    split, = plan.splits()
    assert is_native_split(split)
    assert split.partition() == {}
    assert builder.new_read().to_arrow([split]).to_pydict() == {'id': [4]}


def test_native_format_split_keeps_escaped_partition_uri(tmp_path):
    data = pa.table({'id': [1], 'pt': ['a/b']})
    table = _format_table(tmp_path.as_uri(), data.schema, ['pt'])
    batch = table.new_batch_write_builder()
    batch.new_commit().commit(_prepare(batch, data))
    builder = table.new_read_builder()
    split, = pickle.loads(pickle.dumps(builder.new_scan().plan().splits()))
    assert split.partition() == {'pt': 'a/b'}
    file, = split.files()
    assert '/pt=a%2Fb/' in file.path
    assert builder.new_read().to_arrow([split]).equals(data)


def test_rest_objects_reuse_metadata_and_limit_across_splits(rest_catalog):  # noqa: F811
    catalog, server = rest_catalog
    catalog.create_table('default.t', Schema(options={'type': 'object-table'}), False)
    with patch.object(server, '_table_handle', wraps=server._table_handle) as requests, \
            patch('pypaimon.execution.python.read.object_table_read.to_arrow',
                  side_effect=AssertionError('Python listing')):
        table = catalog.get_table('default.t')
        builder = table.new_read_builder()
        splits = builder.new_scan().plan().splits()
        split, = splits
        assert is_native_split(split)
        assert split.files() == []
        root = LocalFileIO._to_file(table.location())
        root.mkdir(parents=True, exist_ok=True)
        (root / 'b').write_bytes(b'data')
        rows = builder.new_read().to_arrow(splits)
        assert rows.schema == OBJECT_TABLE_ARROW_SCHEMA
        assert 'b' in rows.column('path').to_pylist()
        worker, restored = pickle.loads(pickle.dumps((table.copy({}), splits)))
        reader = worker.new_read_builder().with_projection(['name']).with_limit(1).new_read()
        result = reader.to_arrow(restored * 2)
        assert result.num_rows == 1 and result.column_names == ['name']
        assert requests.call_count == 1


def test_filesystem_object_workers_use_the_planned_directory(tmp_path):
    from pypaimon_rust import Plan, ReadBuilder

    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    catalog.create_database('default', True)
    root = tmp_path / 'objects'
    root.mkdir()
    catalog.create_table('default.t', Schema(options={'type': 'object-table', 'path': str(root)}), False)
    table = catalog.get_table('default.t')
    assert type(table) is RustTable
    assert table.location() == str(root)
    native = _native_table(table)
    assert _native_table(table.copy({})).location() == native.location()
    view = table.copy({'test.option': 'value'}).copy({'test.option': None})
    assert 'test.option' not in view.options()
    assert _native_table(table) is native
    builder = table.new_read_builder().with_filter('length = 3').with_projection(['name']).with_limit(1)
    plan = builder.new_scan().plan()
    with patch.object(type(table.file_io), '__reduce_ex__', side_effect=AssertionError('plan retained FileIO')):
        plan = pickle.loads(pickle.dumps(plan))
    assert isinstance(plan, Plan)
    worker, splits = pickle.loads(pickle.dumps((builder, plan.splits())))
    assert len(splits) == 1 and is_native_split(splits[0])
    assert _native_table(worker.table) is not native
    # Enumeration is deferred to the worker, even when the catalog entry is gone.
    catalog.drop_table('default.t')
    (root / 'a').write_bytes(b'text')
    (root / 'b').write_bytes(b'abc')
    with patch.object(ReadBuilder, 'new_scan', side_effect=AssertionError('worker replanned splits')):
        assert worker.new_read().to_arrow(plan).to_pydict() == {'name': ['b']}
        assert worker.new_read().to_arrow(splits).to_pydict() == {'name': ['b']}
        assert worker.with_limit(0).new_read().to_arrow(splits).column_names == ['name']


def test_format_filter_projection_and_empty_overwrite(tmp_path):
    schema = pa.schema([('id', pa.int32()), ('pt', pa.int32()), ('value', pa.string())])
    table = _format_table(tmp_path, schema, ['pt'])
    batch = table.new_batch_write_builder()
    data = pa.table({'value': ['a', 'b', 'c'], 'id': [1, 2, 3], 'pt': [10, 10, None]})
    batch.new_commit().commit(_prepare(batch, data))
    worker = pickle.loads(pickle.dumps(table))
    read = (worker.new_read_builder().with_partition_filter({'pt': '10'}).with_filter('id > 1')
            .with_projection({'result': 'value'}).with_limit(1))
    splits = read.new_scan().plan().splits()
    assert len(splits) == 1
    assert read.new_read().to_arrow(splits).to_pydict() == {'result': ['b']}
    overwrite = worker.new_batch_write_builder().overwrite({'pt': '10'})
    overwrite.new_commit().commit(_prepare(overwrite, data.slice(0, 0)))
    read = table.new_read_builder()
    split, = read.new_scan().plan().splits()
    assert split_partition(split).to_dict() == {'pt': None}
    assert read.new_read().to_arrow([split]).to_pydict() == {'id': [3], 'pt': [None], 'value': ['c']}
    assert read.new_read().to_arrow([]).schema == read.arrow_schema()


def test_catalog_backend_owns_splits_and_commit_messages(rest_catalog):  # noqa: F811
    catalog, _ = rest_catalog
    python = CatalogFactory.create(dict(catalog.context.options.to_map(), **{'native.enabled': False}))
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int64())]), options={'type': 'format-table', 'file.format': 'parquet'}), False)
    native = catalog.get_table('default.t')
    other = python.get_table('default.t')
    assert type(other) is FormatTable
    data = pa.table({'id': [1]})
    batch = native.new_batch_write_builder()
    messages = _prepare(batch, data)
    python_batch = other.new_batch_write_builder()
    with pytest.raises(ValueError, match='native committer'):
        python_batch.new_commit().commit(messages)
    with pytest.raises(ValueError, match='native committer'):
        python_batch.new_commit().abort(messages)
    batch.new_commit().abort(messages)
    visible = _prepare(python_batch, data)
    python_batch.new_commit().commit(visible)
    with pytest.raises(ValueError, match='native messages'):
        batch.new_commit().commit(visible)
    empty = _prepare(python_batch, data.slice(0, 0))
    with pytest.raises(ValueError, match='native messages'):
        native.new_batch_write_builder().overwrite().new_commit().commit(empty)
    splits = other.new_read_builder().new_scan().plan().splits()
    assert len(splits) == 1
    with pytest.raises(TypeError, match='SplitSerializer.*FormatDataSplit'):
        native.new_read_builder().new_read().to_arrow(splits)


def test_format_timestamp_filter_keeps_nanoseconds_before_projection(tmp_path):
    from pypaimon.common.where_parser import parse_where_clause

    schema = pa.schema([('ts', pa.timestamp('ns')), ('id', pa.int64())])
    table = _format_table(tmp_path, schema)
    batch = table.new_batch_write_builder()
    ticks = 1735689600123456789
    data = pa.table({'ts': [ticks - 1, ticks], 'id': [1, 2]}, schema=schema)
    batch.new_commit().commit(_prepare(batch, data))
    literal = '2025-01-01 00:00:00.123456789'
    predicate = parse_where_clause(f"ts = '{literal}' AND id > 0", table.fields)
    read = table.new_read_builder().with_filter(predicate).with_projection(['id']).with_limit(1)
    splits = read.new_scan().plan().splits()
    assert read.new_read().to_arrow(splits).to_pydict() == {'id': [2]}
    assert predicate.literals[0].literals == [literal]


def test_partitioned_format_scan_ignores_files_outside_partitions(tmp_path):
    import pyarrow.parquet as pq

    schema = pa.schema([('id', pa.int64()), ('pt', pa.string())])
    table = _format_table(tmp_path, schema, ['pt'])
    pq.write_table(pa.table({'id': [1], 'pt': ['a']}), LocalFileIO._to_file(table.location()) / 'stray.parquet')
    writer = table.new_batch_write_builder().new_write()
    try:
        writer.write_arrow(pa.table({'id': [2], 'pt': ['a']}))
        writer.abort()
    finally:
        writer.close()
    assert not table.new_read_builder().new_scan().plan().splits()
    assert not list(tmp_path.rglob('_temporary/**/*.parquet'))


def test_format_copy_keeps_directory_format_and_message_type(tmp_path):
    data = pa.table({'id': [1]})
    root = tmp_path / 'external'
    root.mkdir()
    table = _format_table(tmp_path / 'warehouse', data.schema, type='FORMAT-TABLE', path=str(root))
    from pypaimon_rust import TableType
    assert table.table_type is TableType.FORMAT_TABLE
    copy = table.copy({'path': str(tmp_path / 'other'), 'file.format': 'orc'})
    assert copy.location() == table.location() == str(root)
    assert copy.format() == table.format()
    batch = copy.new_batch_write_builder()
    batch.new_commit().commit(_prepare(batch, data))
    reader = table.new_read_builder()
    assert reader.new_read().to_arrow(reader.new_scan().plan().splits()).equals(data)


@pytest.mark.parametrize("value", [False, 7, "x"])
def test_format_default_partition_filter(tmp_path, value):
    data = pa.table({'id': [1, 2], 'pt': [value, None]})
    table = _format_table(tmp_path, data.schema, ['pt'], **{'partition.default-name': 'NA'})
    batch = table.new_batch_write_builder()
    batch.new_commit().commit(_prepare(batch, data))
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    parts = catalog.list_partitions_paged('default.t').elements
    assert any(part.spec == {'pt': 'NA'} for part in parts)
    assert all(part.file_count == part.record_count == -1 for part in parts)
    for marker in ['NA', None]:
        reader = table.new_read_builder().with_partition_filter({'pt': marker})
        split, = reader.new_scan().plan().splits()
        assert split.partition() == {'pt': 'NA'}
        assert split_partition(split).to_dict() == {'pt': None}
        assert reader.new_read().to_arrow([split]).to_pydict() == {'id': [2], 'pt': [None]}
    if value == 'x':
        assert not table.new_read_builder().with_filter("pt = 'NA'").new_scan().plan().splits()


def test_format_ray_tasks_share_commit_identity(tmp_path):
    pytest.importorskip("ray")
    from pypaimon.execution.python.write.format_commit_message import FormatTableCommitMessage
    from pypaimon.ray.datasink import PaimonDatasink

    table = _format_table(tmp_path, pa.schema([('id', pa.int64())]))
    sink = PaimonDatasink(table)
    sink.on_write_start()
    tasks = [pickle.loads(pickle.dumps(sink)).write([pa.table({'id': [i]})], None) for i in [1, 2]]
    sink.on_write_complete(tasks)
    assert sink.commit_result is None

    with pytest.raises(ValueError, match='native messages'):
        PaimonDatasink(table, overwrite=True).on_write_complete([[FormatTableCommitMessage([])]])
    read = table.new_read_builder()
    assert sorted(read.new_read().to_arrow(read.new_scan().plan().splits())['id'].to_pylist()) == [1, 2]


def test_dynamic_options_must_also_match_target_branch(tmp_path):
    from pypaimon.schema.schema_change import SchemaChange
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    catalog.create_table('default.pk', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int64())]), primary_keys=['id'], options={'bucket': '2'}), False)
    main = catalog.get_table('default.pk')
    with pytest.raises(ValueError, match="Branch 'dev' does not exist"):
        main.copy({'branch': 'dev'})
    main.create_branch('dev')
    catalog.alter_table('default.pk$branch_dev', [SchemaChange.set_option('bucket', '4')])
    assert main.copy({'type': 'TABLE'}).copy({'branch': 'dev'}).total_buckets == 4
    with pytest.raises(ValueError, match='bucket'):
        main.copy({'bucket': '2'}).copy({'branch': 'dev'})
    with pytest.raises(ValueError, match='bucket'):
        main.copy({'branch': 'dev', 'bucket': '2'})
