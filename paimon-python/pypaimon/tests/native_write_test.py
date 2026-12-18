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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""End-to-end coverage of the optional native data writer bridge."""

from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options import Options
from pypaimon.write.write_dispatch import NativeTableWrite


requires_native = pytest.mark.native_plan


def _table(tmp_path, primary_key=False, commit_native=True, table_options=None, id_type=None):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    options = {'file.format': 'parquet', 'write.native.enabled': 'true',
               'commit.native.enabled': str(commit_native).lower()}
    if primary_key:
        options['bucket'] = '1'
    options.update(table_options or {})
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        pa.schema([('id', id_type if id_type is not None else pa.int64()), ('pt', pa.string())]),
        options=options, primary_keys=['id'] if primary_key else [],
        partition_keys=[] if primary_key else ['pt']), False)
    return catalog.get_table('default.t')


def _batch(ids, partitions):
    return pa.record_batch(
        [pa.array(ids, pa.int64()), pa.array(partitions, pa.string())],
        names=['id', 'pt'])


def _rows(table):
    builder = table.new_read_builder()
    return sorted(builder.new_read().to_arrow(
        builder.new_scan().plan().splits()).to_pylist(), key=lambda row: row['id'])


@pytest.mark.execution_defaults
def test_native_write_is_default_and_can_be_disabled():
    assert CoreOptions(Options({})).native_write_enabled()
    assert not CoreOptions(Options({'write.native.enabled': 'false'})).native_write_enabled()


@pytest.mark.parametrize('streaming', [False, True])
@pytest.mark.parametrize('sequence', ['missing', 'id,id', 'id,,pt'])
def test_sequence_validation_precedes_native_selection(tmp_path, streaming, sequence):
    # Invalid sequence fields are rejected at CREATE by the native catalog.
    # A dynamic override still needs to be checked before selecting a writer.
    table = _table(tmp_path, primary_key=True).copy({'sequence.field': sequence})
    builder = (table.new_stream_write_builder() if streaming
               else table.new_batch_write_builder())
    # A usable native backend must not bypass validation. This also runs when
    # the optional Rust extension is absent.
    with patch('pypaimon.execution.native.write.native_write.create_native_write', return_value=object()) as native:
        with pytest.raises(ValueError):
            builder.new_write()
        native.assert_not_called()


@pytest.mark.parametrize('type_,order,supported', [
    (pa.int64(), 'ascending', True),
    (pa.int64(), 'descending', True),
    (pa.float32(), 'ascending', True),
    (pa.float64(), 'ascending', True),
])
def test_native_sequence_write_capabilities(tmp_path, type_, order, supported):
    from pypaimon.execution.native.write.native_write import NativeTableWrite as RawNativeWrite, create_native_write

    table = _table(tmp_path, primary_key=True, id_type=type_, table_options={
        'sequence.field': 'id', 'sequence.field.sort-order': order,
    })
    with patch('pypaimon.execution.native.write.native_write.native_runtime_available', return_value=True), \
            patch('pypaimon.execution.native.write.native_write.create_native_write_table') as native:
        writer = create_native_write(table, 'test')
        if supported:
            assert isinstance(writer, RawNativeWrite)
            native.assert_called_once()
            writer.close()
        else:
            assert writer is None
            native.assert_not_called()


@requires_native
@pytest.mark.parametrize('primary_key', [False, True])
@pytest.mark.parametrize('commit_native', [False, True])
def test_batch_native_write_commits_through_both_committers(
        tmp_path, primary_key, commit_native):
    table = _table(tmp_path, primary_key, commit_native)
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    assert isinstance(writer, NativeTableWrite)
    try:
        writer.write_arrow_batch(_batch([1], ['a']))
        writer.write_arrow(pa.Table.from_batches([_batch([2], ['b'])]))
        messages = writer.prepare_commit()
        assert messages and sum(file.row_count for msg in messages
                                for file in msg.new_files) == 2
        assert all(file.file_path and table.file_io.exists(file.file_path)
                   for msg in messages for file in msg.new_files)
        commit = builder.new_commit()
        try:
            commit.commit(messages)
        finally:
            commit.close()
    finally:
        writer.close()
    assert _rows(table) == [{'id': 1, 'pt': 'a'}, {'id': 2, 'pt': 'b'}]
    assert table.snapshot_manager().get_latest_snapshot().commit_user == builder.commit_user


@requires_native
@pytest.mark.parametrize('evolution,file_format', [(False, 'parquet'), (True, 'parquet'), (True, 'orc')])
@pytest.mark.parametrize('streaming', [False, True])
@pytest.mark.parametrize('element_type', [pa.float32(), pa.float64()])
@pytest.mark.parametrize('child_name', ['item', 'element', ''])
def test_native_vector_write_preserves_slices_and_nulls(
        native_rest_catalog, evolution, file_format, streaming, element_type, child_name):
    schema = pa.schema([
        ('id', pa.int32()), ('embedding', pa.list_(pa.field(child_name, element_type), 2)),
    ])
    options = {
        'file.format': file_format,
        'write.native.enabled': 'true', 'commit.native.enabled': 'true',
        'row-tracking.enabled': str(evolution).lower(),
        'data-evolution.enabled': str(evolution).lower(),
    }
    if evolution:
        options['vector.file.format'] = 'parquet'
    native_rest_catalog.create_table('default.vectors', Schema.from_pyarrow_schema(schema, options=options), False)
    table = native_rest_catalog.get_table('default.vectors')
    builder = table.new_stream_write_builder() if streaming else table.new_batch_write_builder()
    writer = builder.new_write()
    commit = builder.new_commit()
    data = pa.Table.from_pylist([
        {'id': 0, 'embedding': [0.0, 1.0]}, {'id': 1, 'embedding': [2.0, 3.0]},
        {'id': 2, 'embedding': None}, {'id': 3, 'embedding': [4.0, None]},
    ], schema=schema).slice(1)
    try:
        assert isinstance(writer, NativeTableWrite)
        assert writer._python_writer is None
        with patch.object(NativeTableWrite, '_switch_to_python', side_effect=AssertionError('Vector fallback')):
            writer.write_arrow(data)
        messages = writer.prepare_commit(7) if streaming else writer.prepare_commit()
        commit.commit(messages, 7) if streaming else commit.commit(messages)
    finally:
        writer.close()
        commit.close()
    assert _rows(table) == data.to_pylist()


@requires_native
@pytest.mark.parametrize('streaming', [False, True])
def test_native_vortex_vector_write(native_rest_catalog, streaming):
    schema = pa.schema([('id', pa.int32()), ('embedding', pa.list_(pa.float32(), 2))])
    native_rest_catalog.create_table('default.vectors', Schema.from_pyarrow_schema(schema, options={
        'write.native.enabled': 'true', 'row-tracking.enabled': 'true',
        'data-evolution.enabled': 'true', 'vector.file.format': 'vortex',
    }), False)
    table = native_rest_catalog.get_table('default.vectors')
    builder = table.new_stream_write_builder() if streaming else table.new_batch_write_builder()
    writer = builder.new_write()
    try:
        assert isinstance(writer, NativeTableWrite)
        data = pa.Table.from_pylist([{'id': 1, 'embedding': [1., 2.]}], schema=schema)
        with patch.object(NativeTableWrite, '_switch_to_python', side_effect=AssertionError('Vortex fallback')):
            writer.write_arrow(data)
        messages = writer.prepare_commit(7) if streaming else writer.prepare_commit()
        assert any(f.file_name.endswith('.vector.vortex') for msg in messages for f in msg.new_files)
        commit = builder.new_commit()
        try:
            commit.commit(messages, 7) if streaming else commit.commit(messages)
        finally:
            commit.close()
        assert _rows(table) == data.to_pylist()
    finally:
        writer.close()


@requires_native
@pytest.mark.parametrize('directory', [None, 'relative', 'absolute', 'uri'])
def test_escaped_partition_file_path_and_abort(tmp_path, native_rest_catalog, directory):
    catalog = native_rest_catalog
    options = {'file.format': 'parquet', 'write.native.enabled': 'true',
               'commit.native.enabled': 'true'}
    if directory is not None:
        options['data-file.path-directory'] = {
            'relative': 'data/nested', 'absolute': str(tmp_path / 'relocated'),
            'uri': (tmp_path / 'relocated').as_uri(),
        }[directory]
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int64()), ('pt', pa.string())]),
        options=options, partition_keys=['pt']), False)
    table = catalog.get_table('default.t')
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    assert isinstance(writer, NativeTableWrite)
    try:
        writer.write_arrow_batch(_batch([1], ['a/b']))
        messages = writer.prepare_commit()
        file = messages[0].new_files[0]
        assert 'pt=a%2Fb/bucket-0' in file.file_path
        assert table.file_io.exists(file.file_path)

        commit = builder.new_commit()
        try:
            with patch('pypaimon.execution.python.write.file_store_commit.'
                       'FileStoreCommit.abort',
                       side_effect=AssertionError('Python fallback')):
                commit.abort(messages)
            assert not table.file_io.exists(file.file_path)
        finally:
            commit.close()
    finally:
        writer.close()


@requires_native
@pytest.mark.python_plan
@pytest.mark.python_read
def test_escaped_partition_native_write_is_readable_by_python(tmp_path):
    table = _table(tmp_path)
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    try:
        writer.write_arrow_batch(_batch([1], ['a/b']))
        messages = writer.prepare_commit()
        builder.new_commit().commit(messages)
    finally:
        writer.close()
    assert _rows(table) == [{'id': 1, 'pt': 'a/b'}]


@requires_native
def test_rest_native_write_and_commit(tmp_path, native_rest_catalog):
    catalog = native_rest_catalog
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int64()), ('pt', pa.string())]),
        options={'file.format': 'parquet', 'write.native.enabled': 'true',
                 'commit.native.enabled': 'true'}, partition_keys=['pt']), False)
    table = catalog.get_table('default.t')
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    assert isinstance(writer, NativeTableWrite)
    commit = builder.new_commit()
    try:
        writer.write_arrow_batch(_batch([1, 2], ['a', 'b']))
        with patch('pypaimon.execution.python.write.file_store_commit.'
                   'FileStoreCommit.commit',
                   side_effect=AssertionError('Python commit fallback')):
            commit.commit(writer.prepare_commit())
        assert _rows(table) == [{'id': 1, 'pt': 'a'}, {'id': 2, 'pt': 'b'}]
        shard_rows = []
        for shard in range(3):
            read_builder = table.new_read_builder()
            splits = read_builder.new_scan().with_shard(shard, 3).plan().splits()
            shard_rows.extend(read_builder.new_read().to_arrow(splits).to_pylist())
        assert sorted(shard_rows, key=lambda row: row['id']) == _rows(table)
        assert table.snapshot_manager().get_latest_snapshot().commit_user == builder.commit_user
    finally:
        writer.close()
        commit.close()


@requires_native
def test_stream_native_write_reuses_writer_across_checkpoints(tmp_path):
    table = _table(tmp_path)
    builder = table.new_stream_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    assert isinstance(writer, NativeTableWrite)
    try:
        for identifier in (7, 8):
            writer.write_arrow_batch(_batch([identifier], ['a']))
            commit.commit(writer.prepare_commit(identifier), identifier)
        assert _rows(table) == [{'id': 7, 'pt': 'a'}, {'id': 8, 'pt': 'a'}]
        snapshot = table.snapshot_manager().get_latest_snapshot()
        assert snapshot.commit_user == builder.commit_user
        assert snapshot.commit_identifier == 8
    finally:
        writer.close()
        commit.close()


@requires_native
def test_native_overwrite_and_empty_overwrite(tmp_path):
    table = _table(tmp_path)
    seed = table.new_batch_write_builder()
    seed_writer = seed.new_write()
    seed_writer.write_arrow_batch(_batch([1, 2], ['a', 'b']))
    seed.new_commit().commit(seed_writer.prepare_commit())
    seed_writer.close()

    overwrite = table.new_batch_write_builder().overwrite({'pt': 'a'})
    writer = overwrite.new_write()
    assert isinstance(writer, NativeTableWrite)
    writer.write_arrow_batch(_batch([3], ['a']))
    overwrite.new_commit().commit(writer.prepare_commit())
    writer.close()
    assert _rows(table) == [{'id': 2, 'pt': 'b'}, {'id': 3, 'pt': 'a'}]

    static_table = table.copy({'dynamic-partition-overwrite': 'false'})
    empty = static_table.new_batch_write_builder().overwrite({'pt': 'a'})
    empty_writer = empty.new_write()
    assert isinstance(empty_writer, NativeTableWrite)
    empty.new_commit().commit(empty_writer.prepare_commit())
    empty_writer.close()
    assert _rows(table) == [{'id': 2, 'pt': 'b'}]


@requires_native
@pytest.mark.parametrize('failure', [None, 'before-publication', 'after-publication'])
def test_writer_abort_preserves_native_commit_files(native_rest_catalog, failure):
    native_rest_catalog.create_table('default.abort_handoff', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int64()), ('pt', pa.string())]), options={
            'write.native.enabled': 'true', 'commit.native.enabled': 'true',
        }), False)
    table = native_rest_catalog.get_table('default.abort_handoff')
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        assert isinstance(writer, NativeTableWrite)
        writer.write_arrow_batch(_batch([1, 2], ['a', 'b']))
        messages = writer.prepare_commit()
        prepared = commit._prepare_native_commit(messages)
        assert prepared is not None
        native, native_messages = prepared
        proxy = Mock(wraps=native)

        def publish(*args, **kwargs):
            if failure != 'before-publication':
                native.commit(*args, **kwargs)
            if failure:
                raise RuntimeError('Native commit outcome is unknown')

        proxy.commit.side_effect = publish
        with patch.object(commit, '_prepare_native_commit', return_value=(proxy, native_messages)), \
                patch('pypaimon.execution.python.write.file_store_commit.'
                      'FileStoreCommit.commit',
                      side_effect=AssertionError('Python commit fallback')):
            if failure:
                with pytest.raises(RuntimeError, match='Native commit outcome is unknown'):
                    commit.commit(messages)
            else:
                commit.commit(messages)
        proxy.commit.assert_called_once()
        writer.abort()
        assert all(table.file_io.exists(file.file_path)
                   for message in messages for file in message.new_files)
        if failure != 'before-publication':
            assert _rows(table) == [{'id': 1, 'pt': 'a'}, {'id': 2, 'pt': 'b'}]
        else:
            assert table.snapshot_manager().get_latest_snapshot() is None
    finally:
        writer.close()
        commit.close()


@requires_native
@pytest.mark.parametrize('evolution,omitted_type', [
    (False, pa.string()), (True, pa.string()), (True, pa.large_binary()),
])
@pytest.mark.parametrize('streaming', [False, True])
@pytest.mark.parametrize('input_kind', ['arrow', 'full-arrow', 'pandas', 'row'])
def test_partial_native_write_preserves_write_columns(tmp_path, evolution, streaming, input_kind, omitted_type):
    from pypaimon.schema.data_types import PyarrowFieldParser
    from pypaimon.table.row.generic_row import GenericRow
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    schema = pa.schema([('id', pa.int32()), ('omitted', omitted_type), ('pt', pa.string())])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(schema, partition_keys=['pt'], options={
        'write.native.enabled': 'true', 'row-tracking.enabled': str(evolution).lower(),
        'data-evolution.enabled': str(evolution).lower(),
    }), False)
    table = catalog.get_table('default.t')
    builder = table.new_stream_write_builder() if streaming else table.new_batch_write_builder()
    writer = builder.new_write()
    try:
        assert writer.with_write_type(['pt', 'id']) is writer
        assert writer._python_writer is None
        partial = pa.schema([PyarrowFieldParser.from_paimon_schema(table.fields).field(name)
                             for name in ['pt', 'id']])
        data = pa.table({'pt': ['b', 'a', None], 'id': [1, 2, 3]}, schema=partial)
        with patch.object(NativeTableWrite, '_switch_to_python',
                          side_effect=AssertionError('Partial write fallback')):
            if input_kind == 'arrow':
                writer.write_arrow(data)
            elif input_kind == 'full-arrow':
                full_schema = PyarrowFieldParser.from_paimon_schema(table.fields)
                # Invalid Blob descriptor bytes in an omitted field must never
                # be parsed or copied by the core writer.
                omitted = b'not a descriptor' if pa.types.is_large_binary(omitted_type) else 'ignored'
                writer.write_arrow(pa.table({'id': [1, 2, 3], 'omitted': [omitted] * 3,
                                             'pt': ['b', 'a', None]}, schema=full_schema))
            elif input_kind == 'pandas':
                writer.write_pandas(data.to_pandas())
            else:
                fields = [field for name in ['pt', 'id'] for field in table.fields if field.name == name]
                for row in data.to_pylist():
                    writer.write_row(GenericRow([row[field.name] for field in fields], fields))
        messages = writer.prepare_commit(7) if streaming else writer.prepare_commit()
        assert all(file.write_cols == ['pt', 'id'] for message in messages for file in message.new_files)
        commit = builder.new_commit()
        try:
            commit.commit(messages, 7) if streaming else commit.commit(messages)
        finally:
            commit.close()
    finally:
        writer.close()
    for native_read in (False, True):
        copy = table.copy({'read.native.enabled': str(native_read).lower(),
                           'scan.native-plan.enabled': str(native_read).lower()})
        assert _rows(copy) == [
            {'id': 1, 'omitted': None, 'pt': 'b'},
            {'id': 2, 'omitted': None, 'pt': 'a'},
            {'id': 3, 'omitted': None, 'pt': None},
        ]


@requires_native
@pytest.mark.parametrize('arrow_groups', [False, True])
@pytest.mark.parametrize('native', [False, True])
@pytest.mark.parametrize('fixed_bucket', [False, True])
def test_partial_write_routes_input_partition_and_bucket_columns(tmp_path, arrow_groups, native, fixed_bucket):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    schema = pa.schema([('id', pa.int32()), ('keep', pa.string()), ('pt', pa.string())])
    options = {'write.native.enabled': str(native).lower()}
    if fixed_bucket:
        options.update({'bucket': '4', 'bucket-key': 'id'})
    catalog.create_table('default.t', Schema.from_pyarrow_schema(schema, partition_keys=['pt'], options=options), False)
    table = catalog.get_table('default.t')
    builder = table.new_batch_write_builder()
    writer = builder.new_write().with_write_type(['pt', 'id'])
    try:
        data = pa.table({'pt': ['b', 'a', None], 'id': [1, 2, 3]},
                        schema=pa.schema([schema.field('pt'), schema.field('id')]))
        with patch('pypaimon.execution.python.write.row_key_extractor._ARROW_GROUP_BY_SUPPORTED', arrow_groups):
            writer.write_arrow(data)
        builder.new_commit().commit(writer.prepare_commit())
    finally:
        writer.close()
    assert _rows(table) == [
        {'id': 1, 'keep': None, 'pt': 'b'},
        {'id': 2, 'keep': None, 'pt': 'a'},
        {'id': 3, 'keep': None, 'pt': None},
    ]


@requires_native
def test_blob_only_partial_write_uses_native_and_updates_existing_range(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    schema = pa.schema([('id', pa.int32()), ('payload', pa.large_binary())])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(schema, options={
        'write.native.enabled': 'true', 'row-tracking.enabled': 'true',
        'data-evolution.enabled': 'true',
    }), False)
    table = catalog.get_table('default.t')
    builder = table.new_batch_write_builder()
    writer = builder.new_write().with_write_type(['id'])
    try:
        writer.write_arrow(pa.table({'id': [1, 2, 3]}, schema=pa.schema([schema.field('id')])))
        builder.new_commit().commit(writer.prepare_commit())
    finally:
        writer.close()
    writer = builder.new_write().with_write_type(['payload'])
    try:
        with patch.object(NativeTableWrite, '_switch_to_python',
                          side_effect=AssertionError('Blob-only write fallback')):
            writer.write_arrow(pa.table(
                {'payload': [b'first', None, b'third']},
                schema=pa.schema([schema.field('payload')]),
            ))
        messages = writer.prepare_commit()
        files = [file for message in messages for file in message.new_files]
        assert len(files) == 1 and files[0].file_name.endswith('.blob')
        assert files[0].row_count == 3 and files[0].write_cols == ['payload']
        files[0].first_row_id = 0
        builder.new_commit().commit(messages)
    finally:
        writer.close()
    assert _rows(table) == [{'id': 1, 'payload': b'first'},
                            {'id': 2, 'payload': None}, {'id': 3, 'payload': b'third'}]


@requires_native
@pytest.mark.parametrize('streaming', [False, True])
def test_primary_key_full_write_type_keeps_native_writer(tmp_path, streaming):
    table = _table(tmp_path, primary_key=True)
    builder = table.new_stream_write_builder() if streaming else table.new_batch_write_builder()
    writer = builder.new_write()
    try:
        assert writer.with_write_type(table.field_names) is writer
        assert writer._python_writer is None
        writer.write_arrow_batch(_batch([1], ['a']))
        messages = writer.prepare_commit(7) if streaming else writer.prepare_commit()
        commit = builder.new_commit()
        try:
            commit.commit(messages, 7) if streaming else commit.commit(messages)
        finally:
            commit.close()
    finally:
        writer.close()
    assert _rows(table) == [{'id': 1, 'pt': 'a'}]


@requires_native
def test_uri_reader_factory_none_keeps_native_and_rejects_late_change(tmp_path):
    table = _table(tmp_path)
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    assert isinstance(writer, NativeTableWrite)
    assert writer.with_blob_uri_reader_factory(None) is writer
    assert writer._python_writer is None
    writer.write_arrow_batch(_batch([1], ['a']))
    builder.new_commit().commit(writer.prepare_commit())
    writer.close()
    assert _rows(table) == [{'id': 1, 'pt': 'a'}]

    native = table.new_batch_write_builder().new_write()
    native.write_arrow_batch(_batch([2], ['a']))
    with pytest.raises(RuntimeError, match='before any write'):
        native.with_blob_uri_reader_factory(None)
    with pytest.raises(RuntimeError, match='before any write'):
        native.with_write_type(['id'])
    native.abort()


@requires_native
def test_unavailable_native_writer_falls_back_before_table_reconstruction(tmp_path):
    table = _table(tmp_path)
    with patch('pypaimon.execution.native.write.native_write.native_runtime_available', return_value=False), \
            patch('pypaimon.execution.native.write.native_write.create_native_write_table') as reconstruct:
        writer = table.new_batch_write_builder().new_write()
    reconstruct.assert_not_called()
    assert not isinstance(writer, NativeTableWrite)
    writer.close()


@requires_native
@pytest.mark.parametrize('primary_key', [False, True])
def test_custom_prefix_uses_native_writer(tmp_path, primary_key):
    table = _table(tmp_path, primary_key=primary_key).copy({
        'data-file.prefix': 'custom-'})
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    assert isinstance(writer, NativeTableWrite)
    try:
        writer.write_arrow_batch(_batch([1], ['a']))
        messages = writer.prepare_commit()
        assert messages
        assert all(file.file_name.startswith('custom-')
                   for message in messages for file in message.new_files)
        builder.new_commit().commit(messages)
    finally:
        writer.close()
    assert _rows(table) == [{'id': 1, 'pt': 'a'}]


@requires_native
@pytest.mark.parametrize('format_', ['avro', 'row', 'orc', 'mosaic', 'vortex'])
@pytest.mark.parametrize('mode', ['append', 'pk', 'data-evolution', 'changelog'])
def test_native_write_uses_configured_formats(tmp_path, format_, mode):
    options = {'file.format': format_}
    if mode == 'data-evolution':
        options.update({'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true', 'bucket': '-1'})
    if mode == 'changelog':
        options = {'changelog-producer': 'input', 'changelog-file.format': format_}
    table = _table(tmp_path, primary_key=mode in ('pk', 'changelog'), table_options=options)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    assert isinstance(writer, NativeTableWrite)
    try:
        with patch.object(NativeTableWrite, '_switch_to_python', side_effect=AssertionError('Python writer')), \
                patch('pypaimon.write.backend_dispatch.python_commit', side_effect=AssertionError('Python commit')):
            writer.write_arrow_batch(_batch([2, 1], ['b', 'a']))
            messages = writer.prepare_commit()
            files = [f for message in messages for f in (
                message.changelog_files if mode == 'changelog' else message.new_files)]
            assert files and all(f.file_name.endswith('.' + format_) for f in files)
            commit.commit(messages)
    finally:
        writer.close()
        commit.close()
    assert _rows(table) == [{'id': 1, 'pt': 'a'}, {'id': 2, 'pt': 'b'}]


@requires_native
@pytest.mark.parametrize('options,layout', [
    ({}, b'vortex.stats'),
    ({'vortex.write.edition': 'core2026.08.3', 'vortex.compact-encodings': 'true'}, b'vortex.zoned'),
])
def test_native_vortex_write_edition(tmp_path, options, layout):
    table = _table(tmp_path, table_options={'file.format': 'vortex', **options})
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        assert isinstance(writer, NativeTableWrite)
        batch = _batch(range(10000), ['a'] * 10000)
        writer.write_arrow_batch(batch)
        messages = writer.prepare_commit()
        # Inspect the physical layout identifier, as in the Rust writer test.
        with table.file_io.new_input_stream(messages[0].new_files[0].file_path) as stream:
            assert layout in stream.read()
        commit.commit(messages)
    finally:
        writer.close()
        commit.close()
    assert _rows(table) == batch.to_pylist()


@requires_native
@pytest.mark.parametrize("codec", ["none", "zlib", "snappy", "lz4", "zstd", "lzo"])
def test_native_orc_nested_columns(tmp_path, codec):
    schema = pa.schema([
        ('id', pa.int64()),
        ('items', pa.list_(pa.int32())),
        ('attributes', pa.map_(pa.string(), pa.int32())),
        ('nested', pa.struct([('name', pa.string()), ('numbers', pa.list_(pa.int32()))])),
    ])
    batch = pa.record_batch([
        [0, 1, 2, 3], [[0], [7, None, 8], [], None],
        [[('zero', 0)], [('x', 1), ('y', None)], [], None],
        [None, {'name': 'foo', 'numbers': [2, 3]}, None, {'name': None, 'numbers': []}],
    ], schema=schema).slice(1)
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    catalog.create_table('default.t', Schema.from_pyarrow_schema(schema, options={
        'file.format': 'orc', 'orc.compress': codec,
        'write.native.enabled': 'true', 'read.native.enabled': 'true',
    }), False)
    table = catalog.get_table('default.t')
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    commit = builder.new_commit()
    try:
        assert isinstance(writer, NativeTableWrite)
        with patch.object(writer, '_switch_to_python', side_effect=AssertionError('Python ORC writer')):
            writer.write_arrow_batch(batch)
            commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    with patch('pypaimon.execution.native.read.table_read.NativeTableRead._fallback',
               side_effect=AssertionError('Python ORC reader')):
        assert _rows(table) == batch.to_pylist()
    if codec != 'lzo':
        import pyarrow.orc as orc
        path, = tmp_path.rglob('*.orc')
        assert orc.ORCFile(str(path)).read().to_pylist() == batch.to_pylist()


@requires_native
def test_native_orc_lzo_input_changelog(tmp_path):
    table = _table(tmp_path, primary_key=True, table_options={
        'changelog-producer': 'input', 'changelog-file.format': 'orc', 'changelog-file.compression': 'lzo'})
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    commit = builder.new_commit()
    try:
        assert isinstance(writer, NativeTableWrite)
        with patch.object(writer, '_switch_to_python', side_effect=AssertionError('Python ORC changelog')):
            writer.write_arrow_batch(_batch(range(1000), ['a'] * 1000))
            messages = writer.prepare_commit()
        assert messages[0].changelog_files[0].file_name.endswith('.orc')
        commit.commit(messages)
    finally:
        writer.close()
        commit.close()
    assert len(_rows(table)) == 1000


@requires_native
@pytest.mark.parametrize('options', [
    {'changelog-file.format': 'orc', 'changelog-file.compression': 'invalid-codec'},
    {'changelog-file.format': 'lance'},
])
def test_unsupported_input_changelog_chooses_python_before_writing(tmp_path, options):
    table = _table(tmp_path, primary_key=True, table_options={'changelog-producer': 'input', **options})
    writer = table.new_batch_write_builder().new_write()
    assert not isinstance(writer, NativeTableWrite)
    writer.close()
    # An overwrite never writes INPUT changelogs.
    builder = table.new_batch_write_builder()
    builder.overwrite({})
    writer = builder.new_write()
    assert isinstance(writer, NativeTableWrite)
    writer.close()


@requires_native
def test_native_write_validates_input_schema_before_writing(tmp_path):
    table = _table(tmp_path)
    writer = table.new_batch_write_builder().new_write()
    assert isinstance(writer, NativeTableWrite)
    wrong = pa.record_batch([pa.array([1], pa.int32()), pa.array(['a'])],
                            names=['id', 'pt'])
    with pytest.raises(ValueError, match="Input schema isn't consistent"):
        writer.write_arrow_batch(wrong)
    assert not writer._written
    writer.abort()


@requires_native
@pytest.mark.parametrize('feature', ['external', 'row-sidecar', 'partial-update', 'aggregation'])
def test_copy_overrides_keep_native_writer(tmp_path, feature):
    primary_key = feature in ('partial-update', 'aggregation')
    if primary_key:
        options = {'deletion-vectors.enabled': 'true', 'deletion-vectors.merge-on-read': 'true',
                   'merge-engine': feature}
    elif feature == 'row-sidecar':
        options = {'bucket': '-1', 'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
                   'data-evolution.row-sidecar.enabled': 'true'}
    else:
        options = {'data-file.external-paths': (tmp_path / 'external').as_uri(),
                   'data-file.external-paths.strategy': 'round-robin'}
    table = _table(tmp_path, primary_key=primary_key).copy(options)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        assert isinstance(writer, NativeTableWrite)
        writer.write_arrow_batch(_batch([1], ['a']))
        messages = writer.prepare_commit()
        data_file = messages[0].new_files[0]
        if feature == 'external':
            assert '/external/' in data_file.external_path
        if feature == 'row-sidecar':
            assert data_file.extra_files == [data_file.file_name + '.row']
        commit.commit(messages)
    finally:
        writer.close()
        commit.close()
    assert _rows(table) == [{'id': 1, 'pt': 'a'}]
