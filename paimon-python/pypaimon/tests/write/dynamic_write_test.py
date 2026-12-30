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

"""Dynamic bucket writer and HASH index interoperability with Rust core."""

from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon.tests.table_utils import python_table
from pypaimon import CatalogFactory, Schema
from pypaimon.execution.native.rust_table import RustTable
from pypaimon.index.index_file_handler import IndexFileHandler
from pypaimon.execution.native.write.native_commit import from_native_commit_messages
from pypaimon.execution.native.write.native_write import NativeTableWrite

SCHEMA = pa.schema([('id', pa.int64()), ('p', pa.string()), ('v', pa.string())])


def _table(tmp_path, options=None, catalog=None):
    catalog = catalog or CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    opts = {'bucket': '-1', 'file.format': 'parquet',
            'dynamic-bucket.target-row-num': '2'}
    opts.update(options or {})
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        SCHEMA, primary_keys=['id', 'p'], partition_keys=['p'], options=opts), False)
    return catalog.get_table('default.t')


def _batch(ids, p='a', value='v'):
    return pa.RecordBatch.from_pylist(
        [{'id': i, 'p': p, 'v': value} for i in ids], schema=SCHEMA)


def _indexes(table):
    return IndexFileHandler(table).scan(table.snapshot_manager().get_latest_snapshot())


def _write(table, batch):
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    assert isinstance(writer, NativeTableWrite) == isinstance(table, RustTable)
    try:
        writer.write_arrow_batch(batch)
        if isinstance(table, RustTable):
            assert writer._native_writer is not None
        messages = writer.prepare_commit()
        commit.commit(messages)
        return messages
    finally:
        writer.close()
        commit.close()


def _rows(table):
    builder = table.new_read_builder()
    splits = builder.new_scan().plan().splits()
    reader = builder.new_read()
    if isinstance(table, RustTable):
        with patch(
            'pypaimon.execution.python.read.table_read.PythonTableRead._create_split_read',
            side_effect=AssertionError('fallback')
        ):
            rows = reader.to_arrow(splits).to_pylist()
    else:
        rows = reader.to_arrow(splits).to_pylist()
    return sorted(rows, key=lambda row: (row['p'], row['id']))


@pytest.mark.execution_defaults
def test_python_commit_accepts_java_hash_replacement(tmp_path):
    from pypaimon_rust.datafusion import PaimonCatalog

    table = _table(tmp_path, {'dynamic-bucket.target-row-num': '100'})
    for ids in ([1], [2]):
        native = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('default.t')
        builder = native.new_batch_write_builder()
        writer = builder.new_write()
        writer.write_arrow(_batch(ids))
        messages = from_native_commit_messages(table, writer.prepare_commit())
        assert len(messages) == 1
        assert len(messages[0].index_adds) == 1
        assert messages[0].index_deletes == []
        table.new_batch_write_builder().new_commit().commit(messages)
        writer.close()
    assert len(_indexes(table)) == 1
    assert _indexes(table)[0].index_file.row_count == 2
    assert _rows(table) == _batch([1, 2]).to_pylist()


@pytest.mark.parametrize('bucket_local', [False, True])
@pytest.mark.execution_defaults
@pytest.mark.parametrize('python_first', [False, True])
def test_dynamic_cross_backend_restart(tmp_path, bucket_local, python_first):
    table = _table(tmp_path, {
        'index-file-in-data-file-dir': str(bucket_local).lower(),
        'data-file.path-directory': 'data',
        'dynamic-bucket.max-buckets': '1',
    })
    first, second = (python_table(table), table) if python_first else (table, python_table(table))
    for target, ids, value in [(first, [1, 2, 3], 'old'), (second, [2, 4], 'new'), (first, [1, 5], 'last')]:
        messages = _write(target, _batch(ids, 'a/b', value))
        assert {m.bucket for m in messages} == {0}
        indexes = _indexes(table)
        assert len(indexes) == 1
        assert indexes[0].index_file.external_path is None
        path = table.path_factory().bucket_index_path(
            tuple(indexes[0].partition.values), 0, indexes[0].index_file)
        assert table.file_io.exists(path)
    assert _indexes(table)[0].index_file.row_count == 5
    expected = [{'id': i, 'p': 'a/b', 'v': v} for i, v in
                [(1, 'last'), (2, 'new'), (3, 'old'), (4, 'new'), (5, 'last')]]
    assert _rows(table) == expected


@pytest.mark.execution_defaults
def test_stream_dynamic_index_checkpoints(tmp_path, rest_client):
    table = _table(tmp_path, {'dynamic-bucket.max-buckets': '1'}, rest_client)
    builder = table.new_stream_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    assert isinstance(writer, NativeTableWrite)
    try:
        for checkpoint, ids in enumerate(([1, 2], [2], [3]), 1):
            writer.write_arrow_batch(_batch(ids, value=str(checkpoint)))
            messages = writer.prepare_commit(checkpoint)
            adds = [entry for m in messages for entry in m.index_adds]
            assert len(adds) == (0 if checkpoint == 2 else 1)
            if isinstance(table, RustTable):
                with patch('pypaimon.execution.python.write.file_store_commit.'
                           'FileStoreCommit.commit',
                           side_effect=AssertionError('Python commit fallback')):
                    commit.commit(messages, checkpoint)
            else:
                commit.commit(messages, checkpoint)
        assert writer.prepare_commit(4) == []
        assert _indexes(table)[0].index_file.row_count == 3
    finally:
        writer.close()
        commit.close()
    assert _rows(table) == [
        {'id': 1, 'p': 'a', 'v': '1'}, {'id': 2, 'p': 'a', 'v': '2'},
        {'id': 3, 'p': 'a', 'v': '3'}]


@pytest.mark.parametrize('bucket_local', [False, True])
@pytest.mark.parametrize('commit_first', [False, True])
@pytest.mark.execution_defaults
def test_dynamic_abort_index_ownership(tmp_path, bucket_local, commit_first):
    table = _table(tmp_path, {'index-file-in-data-file-dir': str(bucket_local).lower()})
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    assert isinstance(writer, NativeTableWrite)
    writer.write_arrow_batch(_batch([1]))
    messages = writer.prepare_commit()
    entry = messages[0].index_adds[0]
    path = table.path_factory().bucket_index_path(('a',), entry.bucket, entry.index_file)
    assert table.file_io.exists(path)
    if commit_first:
        builder.new_commit().commit(messages)
    writer.abort()
    assert table.file_io.exists(path)
    assert all(table.file_io.exists(f.file_path)
               for m in messages for f in m.new_files)


def test_hash_index_requires_configured_directory(tmp_path):
    # A file in table/index cannot replace a missing bucket-local index.
    table = _table(tmp_path, {'index-file-in-data-file-dir': 'true'})
    _write(table, _batch([1]))
    old = _indexes(table)[0]
    assert old.index_file.external_path is None
    paths = table.path_factory()
    src = paths.bucket_index_path(tuple(old.partition.values), old.bucket, old.index_file)
    table.file_io.mkdirs(paths.index_path())
    assert table.file_io.rename(src, f'{paths.index_path()}/{old.index_file.file_name}')
    with pytest.raises((FileNotFoundError, ValueError)) as error:
        _write(table, _batch([2]))
    assert old.index_file.file_name in str(error.value)
    assert table.snapshot_manager().get_latest_snapshot().id == 1
    assert _indexes(table) == [old]


@pytest.mark.parametrize('missing_all', [False, True])
@pytest.mark.execution_defaults
def test_rejects_incomplete_hash_index(tmp_path, missing_all):
    table = _table(tmp_path, {'dynamic-bucket.target-row-num': '1'})
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    writer.write_arrow_batch(_batch([1, 2]))
    messages = writer.prepare_commit()
    for message in messages:
        if missing_all or message.bucket == 1:
            message.index_adds.clear()
    builder.new_commit().commit(messages)
    writer.close()
    writer = table.new_batch_write_builder().new_write()
    assert isinstance(writer, NativeTableWrite)
    try:
        with pytest.raises(Exception, match='complete HASH index'):
            writer.write_arrow_batch(_batch([2], value='update'))
        with pytest.raises(Exception, match='cannot be reused'):
            writer.prepare_commit()
    finally:
        writer.close()
    assert table.snapshot_manager().get_latest_snapshot().id == 1


@pytest.mark.parametrize('dynamic', [False, True])
@pytest.mark.execution_defaults
def test_dynamic_overwrite_resets_only_replaced_indexes(
        tmp_path, rest_client, dynamic):
    table = _table(
        tmp_path, {'dynamic-partition-overwrite': str(dynamic).lower()}, rest_client)
    _write(table, _batch([1, 2], 'a'))
    _write(table, _batch([3], 'b'))
    previous_b = next(e.index_file.file_name for e in _indexes(table) if e.partition.values == ['b'])
    builder = table.new_batch_write_builder().overwrite({'p': 'a'})
    writer = builder.new_write()
    assert isinstance(writer, NativeTableWrite)
    writer.write_arrow_batch(_batch([4], 'a'))
    builder.new_commit().commit(writer.prepare_commit())
    writer.close()
    counts = sorted((tuple(e.partition.values), e.index_file.row_count) for e in _indexes(table))
    assert counts == [(('a',), 1), (('b',), 1)]
    assert next(e.index_file.file_name for e in _indexes(table) if e.partition.values == ['b']) == previous_b
    _write(table, _batch([4, 5], 'a', 'next'))
    assert _rows(table) == _batch([4, 5], 'a', 'next').to_pylist() + _batch([3], 'b').to_pylist()
    # Static empty overwrite removes the old partition's HASH as well as data.
    builder = table.copy({'dynamic-partition-overwrite': 'false'}).new_batch_write_builder().overwrite({'p': 'a'})
    writer = builder.new_write()
    builder.new_commit().commit(writer.prepare_commit())
    writer.close()
    assert [e.partition.values for e in _indexes(table)] == [['b']]


@pytest.mark.parametrize('bucket_key', ['id', ''])
def test_dynamic_writer_rejects_custom_bucket_key(tmp_path, bucket_key):
    table = _table(tmp_path).copy({'bucket-key': bucket_key})
    with pytest.raises(Exception, match="Cannot define 'bucket-key'"):
        table.new_batch_write_builder().new_write()


@pytest.mark.parametrize('bucket_local', [False, True])
def test_dynamic_external_indexes_cross_backends(tmp_path, bucket_local):
    external = tmp_path / 'external-index'
    options = {'index-file-in-data-file-dir': str(bucket_local).lower(),
               'data-file.path-directory': 'data',
               'dynamic-bucket.max-buckets': '1'}
    if bucket_local:
        options.update({'data-file.external-paths': external.as_uri(),
                        'data-file.external-paths.strategy': 'round-robin'})
    else:
        options['global-index.external-path'] = external.as_uri()
    table = _table(tmp_path, options)
    for target, ids in [(table, [1]), (python_table(table), [2]), (table, [3])]:
        _write(target, _batch(ids))
        indexes = _indexes(table)
        assert len(indexes) == 1
        path = indexes[0].index_file.external_path
        assert path is not None
        assert '/external-index/' in path
        assert ('/data/p=a/bucket-0/' in path) == bucket_local
        assert table.file_io.exists(path)
    assert _rows(table) == _batch([1, 2, 3]).to_pylist()
