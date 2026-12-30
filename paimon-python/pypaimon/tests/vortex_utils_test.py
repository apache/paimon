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


import importlib.util
import io
import os
import shutil
import sys
import tempfile
import unittest
from unittest import mock

import pyarrow as pa

from pypaimon.common.file_io import FileIO
from pypaimon.execution.python.write.format_file_writer import write_vortex_file
from pypaimon.execution.python.filesystem import vortex_utils


class _FailingVortexOutput(io.BytesIO):
    def write(self, data):
        super().write(data[:1])
        raise OSError('write failed')


@unittest.skipIf(sys.version_info < (3, 11) or importlib.util.find_spec('vortex') is None,
                 "vortex-data requires Python >= 3.11")
class VortexUtilsTest(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.file_io = FileIO.get(self.temp_dir, {})

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_local_file_round_trip_reuses_footer(self):
        path = os.path.join(self.temp_dir, 'data', 'a.vortex')
        table = pa.table({'id': [1, 2, 3], 'name': ['a', 'b', 'c']})
        vortex_utils.write_vortex_file(self.file_io, path, table)

        with vortex_utils.open_vortex_file(self.file_io, path) as first:
            row_count = len(first)
        self.assertIn(path, vortex_utils._footer_cache)

        # The second open takes the cached footer and reads the same rows.
        with vortex_utils.open_vortex_file(self.file_io, path) as second:
            self.assertEqual(row_count, len(second))
            result = second.to_arrow(schema=table.schema).read_all()
        self.assertEqual(result.to_pydict(), table.to_pydict())

    def test_streams_arrow_batches(self):
        path = os.path.join(self.temp_dir, 'batches.vortex')
        table = pa.table({'id': [1, 2, 3], 'name': ['one', None, 'three']})
        with table.to_reader(max_chunksize=1) as batches:
            vortex_utils.write_vortex_file(self.file_io, path, batches)
        with vortex_utils.open_vortex_file(self.file_io, path) as source:
            self.assertTrue(source.to_arrow(schema=table.schema).read_all().equals(table))

    def test_rejected_edition_preserves_input_and_destination(self):
        path = os.path.join(self.temp_dir, 'existing.vortex')
        with open(path, 'wb') as output:
            output.write(b'original')
        table = pa.table({'duration': pa.array([1, 2], type=pa.duration('us'))})
        with table.to_reader() as batches:
            with self.assertRaisesRegex(RuntimeError, 'vortex.duration'):
                vortex_utils.write_vortex_file(self.file_io, path, batches, edition='core2025.10.0')
            self.assertTrue(batches.read_all().equals(table))
        with open(path, 'rb') as source:
            self.assertEqual(source.read(), b'original')

    def test_viewfs_round_trip_uses_file_io_streams(self):
        path = 'viewfs://cluster/warehouse/vector.vortex'
        local_path = os.path.join(self.temp_dir, 'vector.vortex')
        table = pa.table({'vector': pa.array([[1, 2], [3, 4]], type=pa.list_(pa.float32(), 2))})
        file_io = mock.Mock(spec=FileIO)
        output = self.file_io.new_output_stream(local_path)
        file_io.new_output_stream.return_value = output

        vortex_utils.write_vortex_file(file_io, path, table, compact=True, edition='core2025.10.0')
        file_io.new_output_stream.assert_called_once_with(path)
        self.assertTrue(output.closed)

        stream = self.file_io.new_input_stream(local_path)
        file_io.new_input_stream.return_value = stream
        with vortex_utils.open_vortex_file(file_io, path) as vortex_file:
            self.assertTrue(vortex_file.to_arrow(schema=table.schema).read_all().equals(table))
        file_io.new_input_stream.assert_called_once_with(path)
        self.assertTrue(stream.closed)

    def test_schemeless_hdfs_paths_use_streams_and_isolate_footer_cache(self):
        from pypaimon.common.options import Options
        from pypaimon.execution.python.filesystem.caching_file_io import CachingFileIO
        from pypaimon.execution.python.filesystem.hdfs_native_file_io import HdfsNativeFileIO

        path = os.path.join(self.temp_dir, 'same-path.vortex')
        local_table = pa.table({'local': [99]})
        vortex_utils.write_vortex_file(self.file_io, path, local_table)
        with vortex_utils.open_vortex_file(self.file_io, path) as local_file:
            self.assertTrue(local_file.to_arrow(schema=local_table.schema).read_all().equals(local_table))

        for scheme in ('hdfs', 'viewfs'):
            for wrapped in (False, True):
                with self.subTest(scheme=scheme, wrapped=wrapped):
                    native = HdfsNativeFileIO.__new__(HdfsNativeFileIO)
                    native._scheme = scheme
                    native._netloc = 'cluster-{}'.format(wrapped)
                    native.properties = Options({})
                    backing_path = os.path.join(self.temp_dir, '{}-{}.vortex'.format(scheme, wrapped))
                    output = self.file_io.new_output_stream(backing_path)
                    self.addCleanup(output.close)
                    native.new_output_stream = mock.Mock(return_value=output)
                    native.new_input_stream = mock.Mock(
                        side_effect=lambda _: self.file_io.new_input_stream(backing_path))
                    file_io = CachingFileIO(native, None) if wrapped else native
                    row_count = 2 if wrapped else 1
                    table = pa.table({
                        'id': list(range(row_count)),
                        'vector': pa.array([[1, 2]] * row_count, type=pa.list_(pa.float32(), 2)),
                    })

                    vortex_utils.write_vortex_file(file_io, path, table)
                    native.new_output_stream.assert_called_once_with(path)
                    self.assertTrue(output.closed)
                    with vortex_utils.open_vortex_file(file_io, path) as vortex_file:
                        self.assertTrue(vortex_file.to_arrow(schema=table.schema).read_all().equals(table))
                    native.new_input_stream.assert_called_once_with(path)

        # An identical local path must still read its own cached footer and file.
        with vortex_utils.open_vortex_file(self.file_io, path) as local_file:
            self.assertTrue(local_file.to_arrow(schema=local_table.schema).read_all().equals(local_table))

    def test_reader_closes_stream_even_if_batch_reader_close_fails(self):
        from pypaimon.execution.python.read.reader.format_vortex_reader import FormatVortexReader
        from pypaimon.schema.data_types import AtomicType, DataField

        for fail_close in (False, True):
            with self.subTest(fail_close=fail_close):
                path = 'hdfs://cluster{}/reader-{}.vortex'.format(self.temp_dir, fail_close)
                stream = io.BytesIO()
                file_io = mock.Mock(spec=FileIO)
                file_io.new_input_stream.return_value = stream
                batch_reader = mock.Mock(spec=pa.RecordBatchReader)
                vortex_file = mock.Mock()
                vortex_file.dtype.to_arrow_schema.return_value = pa.schema([('id', pa.int64())])
                vortex_file.to_arrow.return_value = batch_reader

                def close_batch_reader():
                    self.assertFalse(stream.closed)
                    if fail_close:
                        raise OSError('batch reader close failed')

                batch_reader.close.side_effect = close_batch_reader
                with mock.patch('vortex.open_readable', return_value=vortex_file):
                    reader = FormatVortexReader(file_io, path, [DataField(0, 'id', AtomicType('BIGINT'))],
                                                None)
                self.assertFalse(stream.closed)
                if fail_close:
                    with self.assertRaisesRegex(OSError, 'batch reader close failed'):
                        reader.close()
                else:
                    reader.close()
                self.assertTrue(stream.closed)
                self.assertIsNone(reader.record_batch_reader)
                reader.close()
                batch_reader.close.assert_called_once_with()

    def test_hdfs_write_removes_partial_file_after_stream_closes(self):
        path = 'hdfs://cluster/warehouse/partial.vortex'
        stream = _FailingVortexOutput()
        file_io = mock.Mock(spec=FileIO)
        file_io.new_output_stream.return_value = stream

        def delete_partial_file(_):
            self.assertTrue(stream.closed)

        file_io.delete_quietly.side_effect = delete_partial_file
        with self.assertRaisesRegex(RuntimeError, 'write failed') as raised:
            write_vortex_file(file_io, path, pa.table({'id': [1]}))

        self.assertIsInstance(raised.exception.__cause__, OSError)
        file_io.new_output_stream.assert_called_once_with(path)
        file_io.delete_quietly.assert_called_once_with(path)

    def test_table_hdfs_write_removes_partial_file_once(self):
        from pypaimon import CatalogFactory, Schema
        from pypaimon.execution.python.write.writer.data_writer import DataWriter

        catalog = CatalogFactory.create({'warehouse': os.path.join(self.temp_dir, 'wh'), 'native.enabled': False})
        catalog.create_database('db', True)
        data = pa.table({'id': [1], 'embedding': pa.array([[1, 2]], type=pa.list_(pa.float32(), 2))})
        catalog.create_table('db.t', Schema.from_pyarrow_schema(data.schema, options={'file.format': 'vortex'}),
                             False)
        table = catalog.get_table('db.t')
        writer = table.new_batch_write_builder().new_write()
        path = 'hdfs://cluster/warehouse/partial.vortex'
        stream = _FailingVortexOutput()

        def delete_partial_file(_):
            self.assertTrue(stream.closed)

        try:
            writer.write_arrow(data)
            with mock.patch.object(DataWriter, '_generate_file_path', return_value=path), \
                    mock.patch.object(table.file_io, 'new_output_stream', return_value=stream), \
                    mock.patch.object(table.file_io, 'delete_quietly', side_effect=delete_partial_file) as delete:
                with self.assertRaisesRegex(RuntimeError, 'write failed'):
                    writer.prepare_commit()
                delete.assert_called_once_with(path)
        finally:
            writer.abort()

    def test_store_is_shared_and_keys_are_relative_to_the_bucket(self):
        import vortex
        from vortex.io import write

        url = 'file://' + os.path.join(self.temp_dir, 'b.vortex')
        store, key = vortex_utils._store_for(url, {})
        same_store, _ = vortex_utils._store_for('file://' + os.path.join(self.temp_dir, 'c'), {})
        self.assertIs(store, same_store)
        self.assertEqual(key, os.path.join(self.temp_dir, 'b.vortex').lstrip('/'))

        write(vortex.array(pa.table({'x': [1, 2]})), key, store=store)
        self.assertEqual(len(vortex.open(key, store=store)), 2)

    @unittest.skipIf(not hasattr(os, 'fork'), "needs os.fork")
    def test_forked_worker_reads_when_another_thread_held_the_cache_lock(self):
        import threading
        import time

        path = os.path.join(self.temp_dir, 'fork.vortex')
        vortex_utils.write_vortex_file(self.file_io, path, pa.table({'id': [1, 2, 3]}))

        # A different thread holds the cache lock when the fork starts, as a reader thread can
        # when a DataLoader forks its workers.
        locked = threading.Event()

        def hold_lock():
            with vortex_utils._cache_lock:
                locked.set()
                time.sleep(0.2)

        holder = threading.Thread(target=hold_lock)
        holder.start()
        locked.wait()

        pid = os.fork()
        if pid == 0:
            try:
                with vortex_utils.open_vortex_file(self.file_io, path) as vortex_file:
                    rows = vortex_file.to_arrow(schema=pa.schema([('id', pa.int64())])).read_all()
                os._exit(0 if rows.column('id').to_pylist() == [1, 2, 3] else 1)
            except BaseException:
                os._exit(2)

        holder.join()

        deadline = time.monotonic() + 30
        status = None
        while time.monotonic() < deadline:
            done, status = os.waitpid(pid, os.WNOHANG)
            if done:
                break
            time.sleep(0.05)
        else:
            os.kill(pid, 9)
            os.waitpid(pid, 0)
            self.fail("forked worker deadlocked on the inherited cache lock")

        self.assertTrue(os.WIFEXITED(status))
        self.assertEqual(os.WEXITSTATUS(status), 0)

    def test_compact_encodings_make_smaller_files_with_the_same_rows(self):
        table = pa.table({'email': [f'user-{i * 7919 % 100003}@example.com' for i in range(200_000)]})
        default_path = os.path.join(self.temp_dir, 'default.vortex')
        compact_path = os.path.join(self.temp_dir, 'compact.vortex')
        vortex_utils.write_vortex_file(self.file_io, default_path, table)
        vortex_utils.write_vortex_file(self.file_io, compact_path, table, compact=True)

        self.assertLess(os.path.getsize(compact_path), os.path.getsize(default_path))
        with vortex_utils.open_vortex_file(self.file_io, compact_path) as compact:
            rows = compact.to_arrow(schema=table.schema).read_all()
        self.assertEqual(rows.to_pydict(), table.to_pydict())

    def test_table_option_selects_compact_encodings(self):
        from pypaimon import CatalogFactory, Schema

        catalog = CatalogFactory.create({'warehouse': os.path.join(self.temp_dir, 'wh'), 'native.enabled': False})
        catalog.create_database('db', True)
        pa_schema = pa.schema([('id', pa.int64())])
        catalog.create_table('db.t', Schema.from_pyarrow_schema(
            pa_schema, options={'file.format': 'vortex', 'vortex.compact-encodings': 'true'}), False)
        table = catalog.get_table('db.t')

        with mock.patch.object(vortex_utils, 'write_vortex_file',
                               wraps=vortex_utils.write_vortex_file) as write:
            builder = table.new_batch_write_builder()
            table_write = builder.new_write()
            commit = builder.new_commit()
            table_write.write_arrow(pa.table({'id': [1, 2, 3]}, schema=pa_schema))
            commit.commit(table_write.prepare_commit())
            table_write.close()
            commit.close()
        self.assertTrue(write.call_args.kwargs['compact'])

        read_builder = table.new_read_builder()
        result = read_builder.new_read().to_arrow(read_builder.new_scan().plan().splits())
        self.assertEqual(result.column('id').to_pylist(), [1, 2, 3])

    def test_table_writes_use_the_old_reader_edition_by_default(self):
        self.assertEqual(self._written_edition({}), 'core2025.10.0')

    def test_table_option_selects_the_write_edition(self):
        options = {'vortex.write.edition': 'core2026.08.3'}

        self.assertEqual(self._written_edition(options), 'core2026.08.3')

    def test_unknown_write_edition_is_rejected(self):
        path = os.path.join(self.temp_dir, 'e.vortex')

        with self.assertRaises(ValueError):
            vortex_utils.write_vortex_file(self.file_io, path, pa.table({'id': [1]}),
                                           edition='core1999.01.0')

    def _written_edition(self, options):
        """Writes a table with ``options`` and returns the edition that the writer was given."""
        from pypaimon import CatalogFactory, Schema

        catalog = CatalogFactory.create({'warehouse': os.path.join(self.temp_dir, 'wh'), 'native.enabled': False})
        catalog.create_database('db', True)
        pa_schema = pa.schema([('id', pa.int64())])
        catalog.create_table('db.t', Schema.from_pyarrow_schema(
            pa_schema, options=dict(options, **{'file.format': 'vortex'})), False)
        table = catalog.get_table('db.t')

        with mock.patch.object(vortex_utils, 'write_vortex_file',
                               wraps=vortex_utils.write_vortex_file) as write:
            builder = table.new_batch_write_builder()
            table_write = builder.new_write()
            commit = builder.new_commit()
            table_write.write_arrow(pa.table({'id': [1, 2, 3]}, schema=pa_schema))
            commit.commit(table_write.prepare_commit())
            table_write.close()
            commit.close()

        read_builder = table.new_read_builder()
        result = read_builder.new_read().to_arrow(read_builder.new_scan().plan().splits())
        self.assertEqual(result.column('id').to_pylist(), [1, 2, 3])
        return write.call_args.kwargs['edition']

    def test_reader_slices_native_chunks_to_the_batch_size(self):
        from pypaimon.execution.python.read.reader.format_vortex_reader import FormatVortexReader
        from pypaimon.schema.data_types import AtomicType, DataField

        path = os.path.join(self.temp_dir, 'd.vortex')
        vortex_utils.write_vortex_file(self.file_io, path, pa.table({'id': list(range(5))}))

        reader = FormatVortexReader(self.file_io, path, [DataField(0, 'id', AtomicType('BIGINT'))],
                                    None, batch_size=2)
        sizes = []
        values = []
        batch = reader.read_arrow_batch()
        while batch is not None:
            sizes.append(batch.num_rows)
            values.extend(batch.column(0).to_pylist())
            batch = reader.read_arrow_batch()
        reader.close()

        self.assertEqual(sizes, [2, 2, 1])
        self.assertEqual(values, [0, 1, 2, 3, 4])


if __name__ == '__main__':
    unittest.main()
