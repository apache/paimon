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

import os
import shutil
import tempfile
import unittest
from pathlib import Path
from shutil import SameFileError

from pypaimon.common.file_io import FileIO
from pypaimon.common.options import Options
from pypaimon.execution.python.common.options import CatalogOptions
from pypaimon.execution.python.filesystem.caching_file_io import CachingFileIO
from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO
from pypaimon.execution.python.filesystem.resolving_file_io import ResolvingFileIO


class ResolvingFileIOTest(unittest.TestCase):
    """Tests for ResolvingFileIO."""

    def test_fileio_get_returns_resolving_when_enabled(self):
        opts = Options({CatalogOptions.RESOLVING_FILE_IO_ENABLED.key(): 'true'})
        file_io = FileIO.get("/tmp/test", opts)
        self.assertIsInstance(file_io, ResolvingFileIO)

    def test_fileio_get_returns_local_when_disabled(self):
        opts = Options({CatalogOptions.RESOLVING_FILE_IO_ENABLED.key(): 'false'})
        file_io = FileIO.get("/tmp/test", opts)
        self.assertIsInstance(file_io, LocalFileIO)

    def test_fileio_get_returns_local_when_not_set(self):
        file_io = FileIO.get("/tmp/test", Options({}))
        self.assertIsInstance(file_io, LocalFileIO)

    def test_no_recursion(self):
        """ResolvingFileIO should not create another ResolvingFileIO internally."""
        opts = Options({CatalogOptions.RESOLVING_FILE_IO_ENABLED.key(): 'true'})
        resolving = ResolvingFileIO(opts)
        inner = resolving._get_fileio("/tmp/test")
        self.assertNotIsInstance(inner, ResolvingFileIO)
        self.assertIsInstance(inner, LocalFileIO)

    def test_cache_hit_same_scheme_authority(self):
        resolving = ResolvingFileIO(Options({}))
        fio1 = resolving._get_fileio("/tmp/test/a.txt")
        fio2 = resolving._get_fileio("/tmp/test/b.txt")
        self.assertIs(fio1, fio2)

    def test_cache_key_uses_scheme_and_authority(self):
        resolving = ResolvingFileIO(Options({}))
        fio_local = resolving._get_fileio("/tmp/test")
        fio_file = resolving._get_fileio("file:///tmp/test2")
        self.assertIsInstance(fio_local, LocalFileIO)
        self.assertIsInstance(fio_file, LocalFileIO)

    def test_pyarrow_reader_resolves_each_file_path(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        from pypaimon.execution.python.read.reader.format_pyarrow_reader import (FormatPyArrowReader)
        from pypaimon.schema.data_types import AtomicType, DataField

        with tempfile.TemporaryDirectory() as directory:
            resolving = ResolvingFileIO(Options({}))
            for value, uri in ((1, False), (2, True)):
                path = Path(directory) / ('data-%s.parquet' % value)
                pq.write_table(pa.table({'id': [value]}), str(path))
                reader = FormatPyArrowReader(
                    resolving, 'parquet', path.as_uri() if uri else str(path),
                    [DataField(0, 'id', AtomicType('BIGINT'))], None)
                try:
                    self.assertEqual(reader.read_arrow_batch().to_pylist(), [{'id': value}])
                    self.assertIsNone(reader.read_arrow_batch())
                finally:
                    reader.close()

    def test_is_object_store_with_oss_warehouse(self):
        opts = Options({CatalogOptions.WAREHOUSE.key(): 'oss://bucket/warehouse'})
        resolving = ResolvingFileIO(opts)
        self.assertTrue(resolving.is_object_store())

    def test_is_object_store_with_s3_warehouse(self):
        opts = Options({CatalogOptions.WAREHOUSE.key(): 's3://bucket/warehouse'})
        resolving = ResolvingFileIO(opts)
        self.assertTrue(resolving.is_object_store())

    def test_is_object_store_with_hdfs_warehouse(self):
        opts = Options({CatalogOptions.WAREHOUSE.key(): 'hdfs://cluster/warehouse'})
        resolving = ResolvingFileIO(opts)
        self.assertFalse(resolving.is_object_store())

    def test_is_object_store_with_local_warehouse(self):
        opts = Options({CatalogOptions.WAREHOUSE.key(): 'file:///tmp/warehouse'})
        resolving = ResolvingFileIO(opts)
        self.assertFalse(resolving.is_object_store())

    def test_from_file_io_creates_http_reader(self):
        from pypaimon.common.uri_reader import UriReaderFactory

        resolving = ResolvingFileIO(Options({}))
        try:
            factory = UriReaderFactory.from_file_io(resolving)
            reader = factory.create("https://example.com/blob.bin")
            self.assertEqual(type(reader).__name__, "HttpUriReader")
        finally:
            resolving.close()

    def test_from_file_io_reuses_self_for_non_http(self):
        import io

        from pypaimon.common.uri_reader import FileUriReader, UriReaderFactory

        resolving = ResolvingFileIO(Options({}))
        opened = []

        def tracking(path):
            opened.append(path)
            return io.BytesIO(b"ok")

        resolving.new_input_stream = tracking
        try:
            reader = UriReaderFactory.from_file_io(resolving).create(
                "file:///tmp/blob.bin")
            self.assertIsInstance(reader, FileUriReader)
            self.assertEqual(
                reader.new_input_stream("file:///tmp/blob.bin").read(), b"ok")
            self.assertEqual(opened, ["file:///tmp/blob.bin"])
        finally:
            resolving.close()


class ResolvingFileIOReadWriteTest(unittest.TestCase):
    """End-to-end read/write tests using ResolvingFileIO with local filesystem."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.resolving = ResolvingFileIO(Options({}))

    def tearDown(self):
        self.resolving.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_write_and_read(self):
        path = os.path.join(self.temp_dir, "test.txt")
        content = "hello resolving fileio"
        self.resolving.write_file(path, content)
        result = self.resolving.read_file_utf8(path)
        self.assertEqual(result, content)

    def test_exists(self):
        path = os.path.join(self.temp_dir, "test_exists.txt")
        self.assertFalse(self.resolving.exists(path))
        self.resolving.write_file(path, "data")
        self.assertTrue(self.resolving.exists(path))

    def test_delete(self):
        path = os.path.join(self.temp_dir, "test_delete.txt")
        self.resolving.write_file(path, "data")
        self.assertTrue(self.resolving.exists(path))
        self.assertTrue(self.resolving.delete(path))
        self.assertFalse(self.resolving.exists(path))

    def test_mkdirs(self):
        dir_path = os.path.join(self.temp_dir, "a", "b", "c")
        self.assertFalse(os.path.exists(dir_path))
        self.resolving.mkdirs(dir_path)
        self.assertTrue(os.path.isdir(dir_path))

    def test_rename(self):
        src = os.path.join(self.temp_dir, "src.txt")
        dst = os.path.join(self.temp_dir, "dst.txt")
        self.resolving.write_file(src, "move me")
        self.assertTrue(self.resolving.rename(src, dst))
        self.assertFalse(self.resolving.exists(src))
        self.assertEqual(self.resolving.read_file_utf8(dst), "move me")

    def test_list_status(self):
        for name in ["a.txt", "b.txt"]:
            self.resolving.write_file(os.path.join(self.temp_dir, name), name)
        entries = self.resolving.list_status(self.temp_dir)
        names = sorted([os.path.basename(e.path) for e in entries])
        self.assertEqual(names, ["a.txt", "b.txt"])

    def test_copy_files_to_local_uri(self):
        source = Path(self.temp_dir) / "source"
        source.mkdir()
        names = ["a#1", "a#2", "a%23"]
        for name in names:
            (source / name).write_bytes(name.encode())

        for cached in ("false", "true"):
            with self.subTest(cached=cached):
                target = Path(self.temp_dir) / ("target #" + cached)
                target.mkdir()
                (target / "a").write_bytes(b"other")
                opts = Options({"resolving-file-io.enabled": "true", "local-cache.enabled": cached})
                file_io = CachingFileIO.wrap_with_caching_if_needed(
                    FileIO.get(source.as_uri(), opts), opts, CachingFileIO.create_cache_manager(opts))
                self.addCleanup(file_io.close)
                self.assertIsInstance(file_io, CachingFileIO if cached == "true" else ResolvingFileIO)
                file_io.copy_files(source.as_uri(), target.as_uri(), overwrite=True)
                expected = {name: name.encode() for name in names}
                expected["a"] = b"other"
                self.assertEqual({p.name: p.read_bytes() for p in target.iterdir()}, expected)

    def test_copy_files_to_same_local_directory(self):
        source = Path(self.temp_dir)
        child = source / "a#1"
        child.write_bytes(b"keep")
        for overwrite, error in [(False, FileExistsError), (True, SameFileError)]:
            # The second path only refers to the source once its missing parent exists.
            for target in (source, source / str(overwrite) / ".."):
                with self.subTest(target=target, overwrite=overwrite):
                    with self.assertRaises(error):
                        self.resolving.copy_files(str(source), target.as_uri(), overwrite)
                    self.assertEqual(child.read_bytes(), b"keep")

    def test_copy_files_to_local_uri_preserves_directory_conflict(self):
        source = Path(self.temp_dir) / "source"
        target = Path(self.temp_dir) / "target"
        source.mkdir()
        (source / "a#1").write_bytes(b"new")
        (target / "a#1").mkdir(parents=True)
        child = target / "a#1" / "a#1"
        child.write_bytes(b"old")
        with self.assertRaises(OSError):
            self.resolving.copy_files(str(source), target.as_uri(), overwrite=True)
        self.assertEqual(child.read_bytes(), b"old")

    def test_get_file_status(self):
        path = os.path.join(self.temp_dir, "status.txt")
        self.resolving.write_file(path, "12345")
        status = self.resolving.get_file_status(path)
        self.assertEqual(status.size, 5)

    def test_exists_batch(self):
        p1 = os.path.join(self.temp_dir, "batch_a.txt")
        p2 = os.path.join(self.temp_dir, "batch_b.txt")
        p3 = os.path.join(self.temp_dir, "batch_no.txt")
        self.resolving.write_file(p1, "a")
        self.resolving.write_file(p2, "b")
        result = self.resolving.exists_batch([p1, p2, p3])
        self.assertTrue(result[p1])
        self.assertTrue(result[p2])
        self.assertFalse(result[p3])

    def test_close_clears_cache(self):
        self.resolving._get_fileio("/tmp/test")
        self.assertTrue(len(self.resolving._fileio_cache) > 0)
        self.resolving.close()
        self.assertEqual(len(self.resolving._fileio_cache), 0)

    def test_close_releases_descriptor_source_file_io(self):
        from unittest.mock import Mock, patch

        source_io = Mock(spec=FileIO)
        with patch.object(FileIO, 'get', return_value=source_io):
            self.resolving.uri_reader_factory.create('s3://source-bucket/blob.bin')
        self.resolving.close()
        source_io.close.assert_called_once_with()

    def test_close_releases_all_file_ios_and_preserves_first_error(self):
        from unittest.mock import Mock, patch

        source_io, first_delegate, second_delegate = (Mock(spec=FileIO) for _ in range(3))
        first_error = OSError('descriptor source close failed')
        source_io.close.side_effect = first_error
        first_delegate.close.side_effect = OSError('destination close failed')
        with patch.object(FileIO, 'get', side_effect=[source_io, first_delegate, second_delegate]):
            self.resolving.uri_reader_factory.create('s3://source-bucket/blob.bin')
            self.resolving._get_fileio('file:///tmp/data.bin')
            self.resolving._get_fileio('hdfs://cluster/data.bin')
        with self.assertRaises(OSError) as raised:
            self.resolving.close()
        self.assertIs(raised.exception, first_error)
        for file_io in (source_io, first_delegate, second_delegate):
            file_io.close.assert_called_once_with()
        self.assertEqual(self.resolving._fileio_cache, {})

    def test_cross_path_delegation(self):
        """Different local paths should use the same cached FileIO."""
        dir_a = os.path.join(self.temp_dir, "a")
        dir_b = os.path.join(self.temp_dir, "b")
        self.resolving.mkdirs(dir_a)
        self.resolving.mkdirs(dir_b)
        path_a = os.path.join(dir_a, "file.txt")
        path_b = os.path.join(dir_b, "file.txt")
        self.resolving.write_file(path_a, "content_a")
        self.resolving.write_file(path_b, "content_b")
        self.assertEqual(self.resolving.read_file_utf8(path_a), "content_a")
        self.assertEqual(self.resolving.read_file_utf8(path_b), "content_b")
        self.assertEqual(len(self.resolving._fileio_cache), 1)


if __name__ == '__main__':
    unittest.main()
