# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


import pickle
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import Mock, patch

import fastavro
import pyarrow as pa
import pyarrow.orc as orc
import pyarrow.parquet as pq
import pytest

from pypaimon.common.file_io import FileIO
from pypaimon.common.options import Options
from pypaimon.filesystem.caching_file_io import CachingFileIO
from pypaimon.filesystem.local_file_io import LocalFileIO
from pypaimon.execution.python.read.reader.format_avro_reader import FormatAvroReader
from pypaimon.execution.python.read.reader.format_mosaic_reader import FormatMosaicReader
from pypaimon.execution.python.read.reader.format_pyarrow_reader import (
    FormatPyArrowReader, _reset_file_format_dataset_cache,
)
from pypaimon.execution.python.read.reader.format_row_reader import FormatRowReader
from pypaimon.execution.python.write.format_file_writer import write_row_file
from pypaimon.schema.data_types import AtomicType, DataField


def _read(file_io, path, file_format, rows, file_size=None):
    reader = FormatPyArrowReader(
        file_io, file_format, path, [DataField(0, 'v', AtomicType('INT'))],
        None, row_indices=rows, batch_size=2, file_size=file_size)
    values = []
    try:
        while True:
            batch = reader.read_arrow_batch()
            if batch is None:
                break
            values.extend(batch.column(0).to_pylist())
    finally:
        reader.close()
    return values


def _read_custom(reader):
    values = []
    try:
        while True:
            batch = reader.read_arrow_batch()
            if batch is None:
                return values
            values.extend(batch.column(0).to_pylist())
    finally:
        reader.close()


@pytest.mark.parametrize('disk', [False, True])
@pytest.mark.parametrize('metadata_cache', ['0 b', '1 mb'])
@pytest.mark.parametrize('file_format,rows', [('parquet', None), ('parquet', [1]), ('orc', None)])
def test_format_reader_uses_block_cache(tmp_path, disk, metadata_cache, file_format, rows):
    path = tmp_path / ('data.' + file_format)
    table = pa.table({'v': pa.array([1, 2, 3], type=pa.int32())})
    if file_format == 'parquet':
        pq.write_table(table, path, row_group_size=1)
    else:
        orc.write_table(table, path)
    opts = Options({'local-cache.enabled': 'true', 'local-cache.block-size': '64 b',
                    'local-cache.whitelist': 'structured-data',
                    'file-format.metadata-cache.max-size': metadata_cache})
    if disk:
        opts.data['local-cache.dir'] = str(tmp_path / 'cache')
    delegate = LocalFileIO(catalog_options=opts)
    cache = CachingFileIO.create_cache_manager(opts)
    file_io = CachingFileIO.wrap_with_caching_if_needed(delegate, opts, cache)
    expected = [2] if rows is not None else [1, 2, 3]
    _reset_file_format_dataset_cache()
    try:
        opened = []
        original_open = delegate.new_input_stream

        def open_source(location):
            stream = original_open(location)
            opened.append(stream)
            return stream

        with patch.object(delegate, 'new_input_stream', side_effect=open_source) as opens:
            assert _read(file_io, path.as_uri(), file_format, rows) == expected
            assert opens.call_count > 0
        assert all(stream.closed for stream in opened)
        if file_format == 'parquet':
            path.unlink()
        # Drop the parsed-footer cache, proving that raw cached blocks are sufficient.
        _reset_file_format_dataset_cache()
        with patch.object(delegate, 'new_input_stream', side_effect=AssertionError('source read')):
            with patch.object(delegate, 'get_file_size', side_effect=AssertionError('source stat')):
                assert _read(file_io, path.as_uri(), file_format, rows) == expected
    finally:
        _reset_file_format_dataset_cache()


@pytest.mark.parametrize('whitelist', ['meta', 'structured-data'])
@pytest.mark.parametrize('file_format', ['parquet', 'orc'])
def test_cached_resolving_file_io(tmp_path, file_format, whitelist):
    path = tmp_path / ('data.' + file_format)
    table = pa.table({'v': pa.array([1, 2, 3], type=pa.int32())})
    (pq if file_format == 'parquet' else orc).write_table(table, path)
    opts = Options({'resolving-file-io.enabled': 'true', 'local-cache.enabled': 'true',
                    'local-cache.whitelist': whitelist, 'file-format.metadata-cache.max-size': '0 b'})
    resolver = FileIO.get(path.as_uri(), opts)
    file_io = CachingFileIO.wrap_with_caching_if_needed(
        resolver, opts, CachingFileIO.create_cache_manager(opts))
    delegate = resolver._get_fileio(path.as_uri())
    with patch.object(delegate, 'new_input_stream', wraps=delegate.new_input_stream) as opens:
        assert _read(file_io, path.as_uri(), file_format, None) == [1, 2, 3]
        assert opens.called == (whitelist == 'structured-data')
    if whitelist == 'structured-data':
        with patch.object(delegate, 'new_input_stream',
                          side_effect=AssertionError('source read')):
            assert _read(file_io, path.as_uri(), file_format, None) == [1, 2, 3]


def test_resolved_cache_views_are_local_to_the_worker(tmp_path):
    path = str(tmp_path / 'data.parquet')
    opts = Options({'resolving-file-io.enabled': 'true', 'local-cache.enabled': 'true',
                    'local-cache.whitelist': 'structured-data'})
    file_io = CachingFileIO.wrap_with_caching_if_needed(
        FileIO.get(path, opts), opts, CachingFileIO.create_cache_manager(opts))
    file_io._resolve_for_path(path)
    assert '_resolved' not in file_io.__getstate__()
    restored = pickle.loads(pickle.dumps(file_io))
    assert not restored._resolved
    assert restored._resolve_for_path(path) is restored._resolve_for_path(path)
    restored.close()


def test_concurrent_cached_resolution_closes_all_delegates():
    opts = Options({'resolving-file-io.enabled': 'true', 'local-cache.enabled': 'true',
                    'local-cache.whitelist': 'structured-data'})
    path = 's3://bucket/data.parquet'
    resolver = FileIO.get(path, opts)
    file_io = CachingFileIO.wrap_with_caching_if_needed(
        resolver, opts, CachingFileIO.create_cache_manager(opts))
    barrier = Barrier(2)
    delegates = []

    def create_backend(*args):
        backend = Mock(spec=FileIO)
        delegates.append(backend)
        barrier.wait(timeout=10)
        return backend

    with patch.object(FileIO, 'get', side_effect=create_backend), ThreadPoolExecutor(2) as pool:
        first, second = pool.map(file_io._resolve_for_path, [path, path])
    assert first is second
    file_io.close()
    assert not file_io._resolved
    for delegate in delegates:
        delegate.close.assert_called_once_with()


def test_known_parquet_size_avoids_source_stat(tmp_path):
    path = tmp_path / 'data.parquet'
    pq.write_table(pa.table({'v': pa.array([1, 2, 3], type=pa.int32())}), path)
    opts = Options({'local-cache.enabled': 'true',
                    'local-cache.whitelist': 'structured-data',
                    'file-format.metadata-cache.max-size': '0 b'})
    delegate = LocalFileIO(catalog_options=opts)
    file_io = CachingFileIO.wrap_with_caching_if_needed(
        delegate, opts, CachingFileIO.create_cache_manager(opts))
    with patch.object(delegate, 'get_file_size', side_effect=AssertionError('source stat')):
        assert _read(file_io, str(path), 'parquet', None, path.stat().st_size) == [1, 2, 3]


@pytest.mark.parametrize('disk', [False, True])
def test_known_parquet_size_selected_rows_use_warm_blocks(tmp_path, disk):
    path = tmp_path / 'data.parquet'
    pq.write_table(pa.table({'v': pa.array([1, 2, 3], type=pa.int32())}),
                   path, row_group_size=1)
    file_size = path.stat().st_size
    opts = Options({'local-cache.enabled': 'true', 'local-cache.block-size': '64 b',
                    'local-cache.whitelist': 'structured-data'})
    if disk:
        opts.data['local-cache.dir'] = str(tmp_path / 'cache')
    delegate = LocalFileIO(catalog_options=opts)
    file_io = CachingFileIO.wrap_with_caching_if_needed(
        delegate, opts, CachingFileIO.create_cache_manager(opts))
    _reset_file_format_dataset_cache()
    try:
        assert _read(file_io, path.as_uri(), 'parquet', None, file_size) == [1, 2, 3]
        path.unlink()
        _reset_file_format_dataset_cache()
        with patch.object(delegate, 'new_input_stream',
                          side_effect=AssertionError('source read')):
            with patch.object(delegate, 'get_file_size',
                              side_effect=AssertionError('source stat')):
                assert _read(file_io, path.as_uri(), 'parquet', [1], file_size) == [2]
    finally:
        _reset_file_format_dataset_cache()


@pytest.mark.parametrize('disk', [False, True])
def test_avro_reader_uses_block_cache(tmp_path, disk):
    path = tmp_path / 'data.avro'
    schema = {'type': 'record', 'name': 'row',
              'fields': [{'name': 'v', 'type': 'int'}]}
    with path.open('wb') as output:
        fastavro.writer(output, schema, [{'v': 1}, {'v': 2}, {'v': 3}])

    opts = Options({'local-cache.enabled': 'true', 'local-cache.block-size': '64 b',
                    'local-cache.whitelist': 'structured-data'})
    if disk:
        opts.data['local-cache.dir'] = str(tmp_path / 'cache')
    delegate = LocalFileIO(catalog_options=opts)
    file_io = CachingFileIO.wrap_with_caching_if_needed(
        delegate, opts, CachingFileIO.create_cache_manager(opts))

    def read():
        reader = FormatAvroReader(file_io, path.as_uri(), ['v'],
                                  [DataField(0, 'v', AtomicType('INT'))], None, batch_size=2)
        values = []
        try:
            while True:
                batch = reader.read_arrow_batch()
                if batch is None:
                    return values
                values.extend(batch.column(0).to_pylist())
        finally:
            reader.close()

    assert read() == [1, 2, 3]
    path.unlink()
    with patch.object(delegate, 'new_input_stream', side_effect=AssertionError('source read')):
        with patch.object(delegate, 'get_file_size', side_effect=AssertionError('source stat')):
            assert read() == [1, 2, 3]


def test_avro_reader_accepts_structural_file_io(tmp_path):
    path = tmp_path / 'data.avro'
    schema = {'type': 'record', 'name': 'row',
              'fields': [{'name': 'v', 'type': 'int'}]}
    with path.open('wb') as output:
        fastavro.writer(output, schema, [{'v': 1}])
    delegate = LocalFileIO()
    file_io = SimpleNamespace(
        filesystem=delegate.filesystem, to_filesystem_path=delegate.to_filesystem_path)
    reader = FormatAvroReader(file_io, path.as_uri(), ['v'],
                              [DataField(0, 'v', AtomicType('INT'))], None)
    try:
        assert reader.read_arrow_batch().column(0).to_pylist() == [1]
    finally:
        reader.close()


@pytest.mark.parametrize('file_format', ['row', 'mosaic'])
def test_other_structured_readers_use_block_cache(tmp_path, file_format):
    if file_format == 'mosaic':
        pytest.importorskip('mosaic')

    path = tmp_path / ('data.' + file_format)
    fields = [DataField(0, 'v', AtomicType('INT'))]
    table = pa.table({'v': pa.array([1, 2, 3], type=pa.int32())})
    opts = Options({'local-cache.enabled': 'true', 'local-cache.block-size': '64 b',
                    'local-cache.whitelist': 'structured-data'})
    delegate = LocalFileIO(catalog_options=opts)
    if file_format == 'row':
        write_row_file(delegate, str(path), table, fields=fields)
    else:
        delegate.write_mosaic(str(path), table)
    file_io = CachingFileIO.wrap_with_caching_if_needed(
        delegate, opts, CachingFileIO.create_cache_manager(opts))

    def read():
        if file_format == 'row':
            reader = FormatRowReader(file_io, str(path), ['v'], fields, None)
        else:
            reader = FormatMosaicReader(file_io, str(path), fields, None)
        return _read_custom(reader)

    with patch.object(delegate, 'new_input_stream', wraps=delegate.new_input_stream) as opens:
        assert read() == [1, 2, 3]
        cold_opens = opens.call_count
        assert cold_opens > 0
        assert read() == [1, 2, 3]
        assert opens.call_count == cold_opens


@pytest.mark.parametrize('first,second', [('64 b', '256 b'), ('256 b', '64 b')])
def test_block_size_change_reuses_disk_cache_dir_safely(tmp_path, first, second):
    # A disk cache directory survives the process, so a catalog that reopens it
    # with a retuned local-cache.block-size must still read the table correctly.
    path = tmp_path / 'data.parquet'
    expected = list(range(1, 501))
    pq.write_table(pa.table({'v': pa.array(expected, type=pa.int32())}),
                   path, row_group_size=100)
    cache_dir = str(tmp_path / 'cache')

    def read_with(block_size):
        opts = Options({'local-cache.enabled': 'true',
                        'local-cache.dir': cache_dir,
                        'local-cache.block-size': block_size,
                        'local-cache.whitelist': 'structured-data'})
        delegate = LocalFileIO(catalog_options=opts)
        file_io = CachingFileIO.wrap_with_caching_if_needed(
            delegate, opts, CachingFileIO.create_cache_manager(opts))
        _reset_file_format_dataset_cache()
        return _read(file_io, path.as_uri(), 'parquet', None)

    try:
        assert read_with(first) == expected
        assert read_with(second) == expected
    finally:
        _reset_file_format_dataset_cache()
