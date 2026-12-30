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
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch
from urllib.parse import urlparse

import pyarrow.fs as pafs

from pypaimon.common.file_io import FileIO, create_temp_path
from pypaimon.common.options import Options
from pypaimon.execution.python.common.options import CatalogOptions, OssOptions
from pypaimon.execution.python.file_io import _pyarrow_lt_7
from pypaimon.execution.python.filesystem.caching_file_io import CachingFileIO
from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO, _file_uri_path
from pypaimon.execution.python.filesystem.oss_file_io import OssFileIO
from pypaimon.execution.python.filesystem.pyarrow_file_io import PyArrowFileIO


class FileIOFactoryTest(unittest.TestCase):
    def test_windows_drive_paths_use_local_file_io(self):
        options = Options({})
        paths = [r"C:\warehouse", "C:/warehouse", r"d:\warehouse", "D:/warehouse",
                 "C:warehouse", "C:", r"C:\data set\episode%23#copy.txt"]
        with patch.object(os, "name", "nt"), \
                patch('pypaimon.execution.python.filesystem.local_file_io.LocalFileIO') as local_io:
            for location in paths:
                with self.subTest(location=location):
                    self.assertIs(FileIO.get(location, options), local_io.return_value)
                    local_io.assert_called_with(location, options)

    def test_local_paths_keep_their_original_spelling(self):
        options = Options({})
        paths = ["warehouse", "./warehouse", "/tmp/warehouse", "file:///tmp/warehouse",
                 "file:///C:/warehouse", r"\\server\share\warehouse", "//server/share/warehouse"]
        with patch('pypaimon.execution.python.filesystem.local_file_io.LocalFileIO') as local_io:
            for location in paths:
                with self.subTest(location=location):
                    self.assertIs(FileIO.get(location, options), local_io.return_value)
                    local_io.assert_called_with(location, options)

    def test_drive_letters_are_not_local_schemes_on_posix(self):
        options = Options({})
        with patch.object(os, "name", "posix"), \
                patch('pypaimon.execution.python.filesystem.pyarrow_file_io.PyArrowFileIO') as remote_io:
            for location in [r"C:\warehouse", "C:/warehouse", "x:relative"]:
                with self.subTest(location=location):
                    self.assertIs(FileIO.get(location, options), remote_io.return_value)
                    remote_io.assert_called_with(location, options)

    def test_remote_uris_are_not_windows_drive_paths(self):
        options = Options({})
        with patch.object(os, "name", "nt"), \
                patch('pypaimon.execution.python.filesystem.pyarrow_file_io.PyArrowFileIO') as remote_io:
            for location in ["c://server/warehouse", "s3://bucket/warehouse",
                             "gs://bucket/warehouse", "custom://server/warehouse"]:
                with self.subTest(location=location):
                    self.assertIs(FileIO.get(location, options), remote_io.return_value)
                    remote_io.assert_called_with(location, options)

    @unittest.skipUnless(os.name == "nt", "Requires native Windows paths")
    def test_windows_native_paths_read_and_write(self):
        with tempfile.TemporaryDirectory(prefix="file io # ") as directory:
            for resolving in [False, True]:
                with self.subTest(resolving=resolving):
                    options = Options({CatalogOptions.RESOLVING_FILE_IO_ENABLED.key(): resolving})
                    file_io = FileIO.get(directory, options)
                    location = os.path.join(directory, "episode%23-{}.txt".format(resolving))
                    try:
                        file_io.write_file(location, "native Windows path")
                        self.assertEqual(file_io.read_file_utf8(location), "native Windows path")
                        self.assertEqual(file_io.read_file_utf8(location.replace("\\", "/")),
                                         "native Windows path")
                        self.assertEqual(file_io.read_file_utf8(Path(location).as_uri()),
                                         "native Windows path")
                        self.assertTrue(Path(location).is_file())
                    finally:
                        file_io.close()


class FileIOTest(unittest.TestCase):
    """Test cases for FileIO.to_filesystem_path method."""

    @patch('pypaimon.common.file_io.uuid.uuid4', return_value='test-uuid')
    def test_create_temp_path(self, _):
        self.assertEqual(
            create_temp_path("oss://bucket/table/snapshot/snapshot-1"),
            "oss://bucket/table/snapshot/.snapshot-1.test-uuid.tmp")
        self.assertEqual(
            create_temp_path("snapshot-1"),
            ".snapshot-1.test-uuid.tmp")
        self.assertEqual(
            create_temp_path(r"C:\table\snapshot\snapshot-1"),
            r"C:\table\snapshot\.snapshot-1.test-uuid.tmp")

    def test_parse_location_for_arrow_backed_filesystems(self):
        for path, expected in (
                ("data.orc", ("file", "", os.path.abspath("data.orc"))),
                ("s3://bucket/path", ("s3", "bucket", "bucket/path")),
                ("hdfs://host:9000/path", ("hdfs", "host:9000", "/path")),
                ("viewfs://cluster/path", ("viewfs", "cluster", "/path"))):
            with self.subTest(path=path):
                self.assertEqual(PyArrowFileIO.parse_location(path), expected)

    def test_filesystem_path_conversion(self):
        """Test S3FileSystem path conversion with various formats."""
        file_io = PyArrowFileIO("s3://bucket/warehouse", Options({}))
        self.assertIsInstance(file_io.filesystem, pafs.S3FileSystem)

        # Test bucket and path
        self.assertEqual(file_io.to_filesystem_path("s3://my-bucket/path/to/file.txt"),
                         "my-bucket/path/to/file.txt")
        self.assertEqual(
            file_io.to_filesystem_path(
                "s3://my-bucket/path/episode%23copy%3F1.h5"),
            "my-bucket/path/episode%23copy%3F1.h5",
        )
        self.assertEqual(
            file_io.to_filesystem_path(
                "s3://my-bucket/path/episode%2523copy.h5"),
            "my-bucket/path/episode%2523copy.h5",
        )
        self.assertEqual(
            file_io.to_filesystem_path(
                "s3://my-bucket/t/p=a%2Fb/data.parquet"),
            "my-bucket/t/p=a%2Fb/data.parquet",
        )

        self.assertEqual(file_io.to_filesystem_path("oss://my-bucket/path/to/file.txt"),
                         "my-bucket/path/to/file.txt")

        # Test bucket only
        self.assertEqual(file_io.to_filesystem_path("s3://my-bucket"), "my-bucket")
        self.assertEqual(file_io.to_filesystem_path("oss://my-bucket"), "my-bucket")

        # Test scheme but no netloc
        self.assertEqual(file_io.to_filesystem_path("oss:///path/to/file.txt"), "path/to/file.txt")
        self.assertEqual(file_io.to_filesystem_path("s3:///path/to/file.txt"), "path/to/file.txt")

        # Test empty path
        self.assertEqual(file_io.to_filesystem_path("oss:///"), ".")

        # Test path without scheme
        self.assertEqual(file_io.to_filesystem_path("bucket/path/to/file.txt"),
                         "bucket/path/to/file.txt")

        # Test idempotency
        converted_path = "my-bucket/path/to/file.txt"
        self.assertEqual(file_io.to_filesystem_path(converted_path), converted_path)
        parent_str = str(Path(converted_path).parent)
        self.assertEqual(file_io.to_filesystem_path(parent_str), parent_str)

        oss_io = OssFileIO("oss://test-bucket/warehouse", Options({
            OssOptions.OSS_ENDPOINT.key(): 'oss-cn-hangzhou.aliyuncs.com',
            OssOptions.OSS_ACCESS_KEY_ID.key(): 'test-key',
            OssOptions.OSS_ACCESS_KEY_SECRET.key(): 'test-secret',
            OssOptions.OSS_IMPL.key(): 'legacy',
        }))
        # PyArrow <16 bakes the bucket into endpoint_override, so keys omit it.
        bucket_stripped = oss_io._oss_bucket_in_endpoint
        got = oss_io.to_filesystem_path("oss://test-bucket/path/to/file.txt")
        self.assertEqual(got, "path/to/file.txt" if bucket_stripped else "test-bucket/path/to/file.txt")
        if bucket_stripped:
            self.assertEqual(oss_io.to_filesystem_path("db-xxx.db/tbl-xxx/data.parquet"),
                             "db-xxx.db/tbl-xxx/data.parquet")
            self.assertEqual(oss_io.to_filesystem_path("db-xxx.db/tbl-xxx"), "db-xxx.db/tbl-xxx")
            manifest_uri = "oss://test-bucket/warehouse/db.db/table/manifest/manifest-list-abc-0"
            manifest_key = oss_io.to_filesystem_path(manifest_uri)
            self.assertEqual(manifest_key, "warehouse/db.db/table/manifest/manifest-list-abc-0",
                             "OSS+PyArrow<16 must pass key only so manifest lands in the right bucket")
            self.assertFalse(manifest_key.startswith("test-bucket/"),
                             "path must not start with bucket or PyArrow <16 writes to wrong bucket")
        nf = MagicMock(type=pafs.FileType.NotFound)
        get_file_info_calls = []

        def record_get_file_info(paths):
            get_file_info_calls.append(list(paths))
            return [MagicMock(type=pafs.FileType.NotFound) for _ in paths]

        mock_fs = MagicMock()
        mock_fs.get_file_info.side_effect = record_get_file_info if bucket_stripped else [[nf], [nf]]
        mock_fs.create_dir = MagicMock()
        mock_fs.open_output_stream.return_value = MagicMock()
        oss_io.filesystem = mock_fs
        # Bucket-in-endpoint mode (PyArrow < 16) mkdirs probes the real bucket
        # over HTTP; keep the test offline.
        with patch("requests.get", return_value=MagicMock(status_code=403)):
            oss_io.new_output_stream("oss://test-bucket/path/to/file.txt")
        if bucket_stripped:
            # Legacy mkdirs must not create_dir (it would CreateBucket the
            # first key segment and corrupt the parent directory).
            mock_fs.create_dir.assert_not_called()
        else:
            mock_fs.create_dir.assert_called_once()
            path_str = oss_io.to_filesystem_path("oss://test-bucket/path/to/file.txt")
            expected_parent = "/".join(path_str.split("/")[:-1]) if "/" in path_str else str(Path(path_str).parent)
            self.assertEqual(mock_fs.create_dir.call_args[0][0], expected_parent)
        if bucket_stripped:
            for call_paths in get_file_info_calls:
                for p in call_paths:
                    self.assertFalse(
                        p.startswith("test-bucket/"),
                        "OSS+PyArrow<16 must pass key only to get_file_info, not bucket/key. Got: %r" % (p,)
                    )

    def test_exists(self):
        lt7 = _pyarrow_lt_7()
        with tempfile.TemporaryDirectory(prefix="file_io_nonexistent_") as tmpdir:
            file_io = LocalFileIO("file://" + tmpdir, Options({}))
            missing_uri = "file://" + os.path.join(tmpdir, "nonexistent_xyz")
            path_str = file_io.to_filesystem_path(missing_uri)
            raised = None
            infos = None
            try:
                infos = file_io.filesystem.get_file_info([path_str])
            except OSError as e:
                raised = e
            if lt7:
                if raised is not None:
                    err = str(raised).lower()
                    self.assertTrue("133" in err or "does not exist" in err or "not exist" in err, str(raised))
                else:
                    self.assertEqual(len(infos), 1)
                    self.assertEqual(infos[0].type, pafs.FileType.NotFound)
            else:
                self.assertIsNone(raised)
                self.assertEqual(len(infos), 1)
                self.assertEqual(infos[0].type, pafs.FileType.NotFound)
            self.assertFalse(file_io.exists(missing_uri))
            with self.assertRaises(FileNotFoundError):
                file_io.get_file_status(missing_uri)

    def test_local_filesystem_path_conversion(self):
        file_io = LocalFileIO("file:///tmp/warehouse", Options({}))
        self.assertIsInstance(file_io, LocalFileIO)

        # Test file:// scheme
        self.assertEqual(file_io.to_filesystem_path("file:///tmp/path/to/file.txt"),
                         os.path.normpath("/tmp/path/to/file.txt"))
        self.assertEqual(file_io.to_filesystem_path("file:///path/to/file.txt"),
                         os.path.normpath("/path/to/file.txt"))
        self.assertEqual(
            file_io.to_filesystem_path(
                "file:///tmp/episode%20%E4%B8%AD%E6%96%87.h5"),
            os.path.normpath("/tmp/episode 中文.h5"),
        )

        # Test empty paths
        self.assertEqual(file_io.to_filesystem_path("file://"), ".")
        self.assertEqual(file_io.to_filesystem_path("file:///"), os.path.normpath("/"))

        # Test paths without scheme
        self.assertEqual(file_io.to_filesystem_path("/tmp/path/to/file.txt"),
                         os.path.normpath("/tmp/path/to/file.txt"))
        self.assertEqual(file_io.to_filesystem_path("relative/path/to/file.txt"),
                         os.path.normpath("relative/path/to/file.txt"))
        self.assertEqual(file_io.to_filesystem_path("./relative/path/to/file.txt"),
                         "./" + os.path.normpath("relative/path/to/file.txt"))

        # Test idempotency
        converted_path = os.path.normpath("/tmp/path/to/file.txt")
        self.assertEqual(file_io.to_filesystem_path(converted_path), converted_path)
        parent_str = str(Path(converted_path).parent)
        self.assertEqual(file_io.to_filesystem_path(parent_str), parent_str)

    def test_windows_path_handling(self):
        file_io = LocalFileIO("file:///tmp/warehouse", Options({}))
        self.assertIsInstance(file_io, LocalFileIO)

        self.assertEqual(file_io.to_filesystem_path("C:\\path\\to\\file.txt"),
                         "C:\\path\\to\\file.txt")
        self.assertEqual(file_io.to_filesystem_path("C:/path/to/file.txt"),
                         os.path.normpath("C:/path/to/file.txt"))
        self.assertEqual(file_io.to_filesystem_path("C:"), "C:")

        # file:// scheme with Windows drive
        self.assertEqual(file_io.to_filesystem_path("file://C:/path/to/file.txt"),
                         os.path.normpath("C:/path/to/file.txt"))
        self.assertEqual(file_io.to_filesystem_path("file://C:/path"), os.path.normpath("C:/path"))
        self.assertEqual(file_io.to_filesystem_path("file://C:"), "C:")
        self.assertEqual(file_io.to_filesystem_path("file:///C:/path/to/file.txt"),
                         os.path.normpath("C:/path/to/file.txt") if os.name == "nt"
                         else "/C:/path/to/file.txt")

        # Windows path with S3FileSystem (should preserve)
        s3_file_io = PyArrowFileIO("s3://bucket/warehouse", Options({}))
        self.assertEqual(s3_file_io.to_filesystem_path("C:\\path\\to\\file.txt"),
                         "C:\\path\\to\\file.txt")

    def test_standard_windows_and_unc_file_uris_round_trip(self):
        self.assertEqual(
            r"C:\data set\episode.h5",
            _file_uri_path(
                urlparse("file:///C:/data%20set/episode.h5"), windows=True),
        )
        self.assertEqual(
            r"\\server\share\episode.h5",
            _file_uri_path(
                urlparse("file://server/share/episode.h5"), windows=True),
        )

    def test_local_file_status_uses_portable_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            location = Path(directory) / "schema-0"
            location.write_text("{}", encoding="utf-8")
            file_io = LocalFileIO(directory, Options({}))
            expected = location.absolute().as_posix()
            for path in [str(location), location.as_uri()]:
                with self.subTest(path=path):
                    status = file_io.get_file_status(path)
                    self.assertEqual(status.path, expected)
                    self.assertEqual(status.path.split('/')[-1], "schema-0")
                    self.assertEqual(file_io.filesystem.get_file_info([expected])[0].path,
                                     status.path)
            self.assertEqual([entry.path for entry in file_io.list_status(directory)], [expected])
            self.assertEqual(file_io.read_file_utf8(expected), "{}")

    def test_copy_files_from_local_status(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "source"
            target = Path(directory) / "target"
            source.mkdir()
            (source / "data.txt").write_text("content", encoding="utf-8")
            file_io = LocalFileIO(directory, Options({}))
            file_io.copy_files(source.as_uri(), target.as_uri())
            self.assertEqual((target / "data.txt").read_text(encoding="utf-8"), "content")
            self.assertEqual([entry.name for entry in target.iterdir()], ["data.txt"])

    def test_copy_files_to_local_uri_with_cache(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "source"
            target = Path(directory) / "target"
            source.mkdir()
            names = ["tag-t", "tag-t#1", "tag-t#2", "tag-t%20"]
            for name in names:
                (source / name).write_bytes(name.encode())
            file_io = CachingFileIO(LocalFileIO.create(), MagicMock())
            file_io.copy_files(source.as_uri(), target.as_uri(), overwrite=True)
            self.assertEqual({p.name: p.read_bytes() for p in target.iterdir()},
                             {name: name.encode() for name in names})

    def test_cached_copy_files_to_local_uri_preserves_directory_conflict(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "source"
            target = Path(directory) / "target"
            source.mkdir()
            (source / "tag").write_bytes(b"new")
            (target / "tag").mkdir(parents=True)
            child = target / "tag" / "tag"
            child.write_bytes(b"old")
            file_io = CachingFileIO(LocalFileIO.create(), None)
            with self.assertRaises(OSError):
                file_io.copy_files(source.as_uri(), target.as_uri(), overwrite=True)
            self.assertEqual(child.read_bytes(), b"old")

    def test_copy_files_to_local_uri(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "source"
            target = Path(directory) / "target # %20"
            source.mkdir()
            (source / "nested").mkdir()
            names = ["episode#1.jpg", "note%20draft.txt", "plain file.txt"]
            for name in names:
                (source / name).write_bytes(name.encode())
            LocalFileIO.create().copy_files(source.as_uri(), target.as_uri())
            self.assertEqual(sorted(p.name for p in target.iterdir()), sorted(names))
            for name in names:
                self.assertEqual((target / name).read_bytes(), name.encode())

    def test_copy_files_to_local_uri_overwrite(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "source"
            target = Path(directory) / "target"
            source.mkdir()
            target.mkdir()
            (source / "episode#1").write_bytes(b"old")
            (target / "episode").write_bytes(b"other")
            file_io = LocalFileIO.create()
            file_io.copy_files(str(source), target.as_uri())
            self.assertEqual((target / "episode#1").read_bytes(), b"old")
            (source / "episode#1").write_bytes(b"new")
            with self.assertRaises(FileExistsError):
                file_io.copy_files(str(source), target.as_uri())
            self.assertEqual((target / "episode#1").read_bytes(), b"old")
            file_io.copy_files(str(source), target.as_uri(), overwrite=True)
            self.assertEqual((target / "episode#1").read_bytes(), b"new")
            self.assertEqual((target / "episode").read_bytes(), b"other")

    def test_copy_files_to_local_uri_root(self):
        with tempfile.TemporaryDirectory() as directory:
            (Path(directory) / "plain.txt").touch()
            file_io = LocalFileIO.create()
            for root, expected in [
                ("file://C:/", "file://C:/plain.txt"),
                ("file://C:", "file://C:/plain.txt"),
                ("file://localhost", "file://localhost/plain.txt"),
                ("file://", "file:/plain.txt"),
                ("file:", "file:/plain.txt"),
            ]:
                with self.subTest(root=root), patch.object(file_io, "copy_file") as copy_file:
                    file_io.copy_files(directory, root)
                    copy_file.assert_called_once()
                    target = copy_file.call_args[0][1]
                    self.assertEqual(file_io.to_filesystem_path(target), file_io.to_filesystem_path(expected))

    def test_copy_files_to_local_uri_with_query_or_fragment(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "data.txt"
            source.write_bytes(b"content")
            for suffix in ("?query", "#fragment"):
                target = Path(directory) / suffix[1:]
                LocalFileIO.create().copy_files(str(source), target.as_uri() + suffix)
                self.assertEqual((target / source.name).read_bytes(), b"content")

    @unittest.skipUnless(sys.platform == "linux", "Requires non-UTF-8 filenames")
    def test_copy_files_to_local_uri_with_raw_bytes(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "source"
            target = Path(directory) / "target"
            source.mkdir()
            name = os.fsdecode(b"raw\xff\t\r\n?%20")
            (source / name).write_bytes(b"content")
            LocalFileIO.create().copy_files(str(source), target.as_uri())
            self.assertEqual((target / name).read_bytes(), b"content")

    def test_copy_files_to_local_uri_with_empty_source(self):
        with tempfile.TemporaryDirectory() as directory:
            # With no files to copy, even an invalid target URI is never resolved.
            LocalFileIO.create().copy_files(directory, "file://[")

    def test_local_directory_listing_propagates_permission_errors(self):
        with tempfile.TemporaryDirectory() as directory:
            file_io = LocalFileIO(directory, Options({}))
            with patch.object(Path, "iterdir", side_effect=PermissionError):
                with self.assertRaises(PermissionError):
                    file_io.list_status(directory)

    def test_path_normalization(self):
        """Test path normalization (multiple slashes)."""
        file_io = LocalFileIO("file:///tmp/warehouse", Options({}))
        self.assertEqual(file_io.to_filesystem_path("file://///tmp///path///file.txt"),
                         os.path.normpath("/tmp/path/file.txt"))

        s3_file_io = PyArrowFileIO("s3://bucket/warehouse", Options({}))
        self.assertEqual(s3_file_io.to_filesystem_path("s3://my-bucket///path///to///file.txt"),
                         "my-bucket/path/to/file.txt")

    def test_write_file_with_overwrite_flag(self):
        temp_dir = tempfile.mkdtemp(prefix="file_io_write_test_")
        try:
            warehouse_path = f"file://{temp_dir}"
            file_io = LocalFileIO(warehouse_path, Options({}))

            test_file_uri = f"file://{temp_dir}/overwrite_test.txt"
            expected_path = os.path.join(temp_dir, "overwrite_test.txt")

            # 1) Write to a new file with default overwrite=False
            file_io.write_file(test_file_uri, "first content")
            self.assertTrue(os.path.exists(expected_path))
            with open(expected_path, "r", encoding="utf-8") as f:
                self.assertEqual(f.read(), "first content")

            # 2) Attempt to write again with overwrite=False should raise FileExistsError
            with self.assertRaises(FileExistsError):
                file_io.write_file(test_file_uri, "second content", overwrite=False)

            # Ensure content is unchanged
            with open(expected_path, "r", encoding="utf-8") as f:
                self.assertEqual(f.read(), "first content")

            # 3) Write with overwrite=True should replace the content
            file_io.write_file(test_file_uri, "overwritten content", overwrite=True)
            with open(expected_path, "r", encoding="utf-8") as f:
                self.assertEqual(f.read(), "overwritten content")
        finally:
            shutil.rmtree(temp_dir, ignore_errors=True)

    def test_exists_does_not_catch_exception(self):
        temp_dir = tempfile.mkdtemp(prefix="file_io_exists_test_")
        try:
            warehouse_path = f"file://{temp_dir}"
            file_io = LocalFileIO(warehouse_path, Options({}))

            test_file = os.path.join(temp_dir, "test_file.txt")
            with open(test_file, "w") as f:
                f.write("test")
            self.assertTrue(file_io.exists(f"file://{test_file}"))
            self.assertFalse(file_io.exists(f"file://{temp_dir}/nonexistent.txt"))

            mock_path = MagicMock(spec=Path)
            mock_path.exists.side_effect = OSError("Permission denied")
            with patch.object(file_io, '_to_file', return_value=mock_path):
                with self.assertRaises(OSError) as context:
                    file_io.exists("file:///some/path")
                self.assertIn("Permission denied", str(context.exception))

            with patch('builtins.open', side_effect=OSError("Permission denied")):
                with self.assertRaises(OSError):
                    file_io.new_output_stream("file:///some/path/file.txt")

            mock_path = MagicMock(spec=Path)
            mock_path.is_dir.side_effect = OSError("Permission denied")
            with patch.object(file_io, '_to_file', return_value=mock_path):
                with self.assertRaises(OSError):
                    file_io.check_or_mkdirs("file:///some/path")

            with patch('builtins.open', side_effect=OSError("Permission denied")):
                with self.assertRaises(OSError):
                    file_io.write_file("file:///some/path", "content", overwrite=False)

            with patch('builtins.open', side_effect=OSError("Permission denied")):
                with self.assertRaises(OSError):
                    file_io.copy_file("file:///src", "file:///dst", overwrite=False)

            with patch.object(file_io, 'new_input_stream', side_effect=OSError("Read error")):
                with self.assertRaisesRegex(OSError, "Read error"):
                    file_io.read_file_utf8("file:///some/path")

            # rename() catches OSError and returns False (consistent with Java implementation)
            mock_src_path = MagicMock(spec=Path)
            mock_dst_path = MagicMock(spec=Path)
            mock_dst_path.parent = MagicMock()
            mock_dst_path.parent.exists.return_value = True
            mock_dst_path.exists.return_value = False
            mock_src_path.rename.side_effect = OSError("Network error")
            with patch.object(file_io, '_to_file', side_effect=[mock_src_path, mock_dst_path]):
                # rename() catches OSError and returns False, doesn't raise
                result = file_io.rename("file:///src", "file:///dst")
                self.assertFalse(result, "rename() should return False when OSError occurs")

            file_io.delete_quietly("file:///some/path")
            file_io.delete_directory_quietly("file:///some/path")

            oss_io = OssFileIO("oss://test-bucket/warehouse", Options({
                OssOptions.OSS_ENDPOINT.key(): 'oss-cn-hangzhou.aliyuncs.com',
                OssOptions.OSS_ACCESS_KEY_ID.key(): 'test-key',
                OssOptions.OSS_ACCESS_KEY_SECRET.key(): 'test-secret',
                OssOptions.OSS_IMPL.key(): 'legacy',
            }))
            mock_fs = MagicMock()
            mock_fs.get_file_info.return_value = [
                MagicMock(type=pafs.FileType.NotFound)]
            oss_io.filesystem = mock_fs
            self.assertFalse(oss_io.exists("oss://test-bucket/path/to/file.txt"))
        finally:
            shutil.rmtree(temp_dir, ignore_errors=True)

    def test_delete_non_empty_directory_raises_error(self):
        temp_dir = tempfile.mkdtemp(prefix="file_io_delete_test_")
        try:
            warehouse_path = f"file://{temp_dir}"
            file_io = LocalFileIO(warehouse_path, Options({}))

            test_dir = os.path.join(temp_dir, "test_dir")
            os.makedirs(test_dir)
            test_file = os.path.join(test_dir, "test_file.txt")
            with open(test_file, "w") as f:
                f.write("test")

            with self.assertRaises(OSError) as context:
                file_io.delete(f"file://{test_dir}", recursive=False)
            self.assertIn("is not empty", str(context.exception))
        finally:
            shutil.rmtree(temp_dir, ignore_errors=True)

    def test_delete_returns_false_when_file_not_exists(self):
        temp_dir = tempfile.mkdtemp(prefix="file_io_delete_test_")
        try:
            warehouse_path = f"file://{temp_dir}"
            file_io = LocalFileIO(warehouse_path, Options({}))

            result = file_io.delete(f"file://{temp_dir}/nonexistent.txt")
            self.assertFalse(result, "delete() should return False when file does not exist")

            result = file_io.delete(f"file://{temp_dir}/nonexistent_dir", recursive=False)
            self.assertFalse(result, "delete() should return False when directory does not exist")
        finally:
            shutil.rmtree(temp_dir, ignore_errors=True)

    def test_mkdirs_raises_error_when_path_is_file(self):
        temp_dir = tempfile.mkdtemp(prefix="file_io_mkdirs_test_")
        try:
            warehouse_path = f"file://{temp_dir}"
            file_io = LocalFileIO(warehouse_path, Options({}))

            test_file = os.path.join(temp_dir, "test_file.txt")
            with open(test_file, "w") as f:
                f.write("test")

            with self.assertRaises(FileExistsError) as context:
                file_io.mkdirs(f"file://{test_file}")
            self.assertIn("is not a directory", str(context.exception))
        finally:
            shutil.rmtree(temp_dir, ignore_errors=True)

    def test_rename_returns_false_when_dst_exists(self):
        temp_dir = tempfile.mkdtemp(prefix="file_io_rename_test_")
        try:
            warehouse_path = f"file://{temp_dir}"
            file_io = LocalFileIO(warehouse_path, Options({}))

            src_file = os.path.join(temp_dir, "src.txt")
            dst_file = os.path.join(temp_dir, "dst.txt")
            with open(src_file, "w") as f:
                f.write("src")
            with open(dst_file, "w") as f:
                f.write("dst")

            result = file_io.rename(f"file://{src_file}", f"file://{dst_file}")
            self.assertFalse(result)
        finally:
            shutil.rmtree(temp_dir, ignore_errors=True)

    def test_get_file_status_raises_error_when_file_not_exists(self):
        temp_dir = tempfile.mkdtemp(prefix="file_io_get_file_status_test_")
        try:
            warehouse_path = f"file://{temp_dir}"
            file_io = LocalFileIO(warehouse_path, Options({}))

            with self.assertRaises(FileNotFoundError) as context:
                file_io.get_file_status(f"file://{temp_dir}/nonexistent.txt")
            self.assertIn("does not exist", str(context.exception))

            test_file = os.path.join(temp_dir, "test_file.txt")
            with open(test_file, "w") as f:
                f.write("test content")
            
            file_info = file_io.get_file_status(f"file://{test_file}")
            self.assertEqual(file_info.type, pafs.FileType.File)
            self.assertIsNotNone(file_info.size)

            with self.assertRaises(FileNotFoundError) as context:
                file_io.get_file_size(f"file://{temp_dir}/nonexistent.txt")
            self.assertIn("does not exist", str(context.exception))

            with self.assertRaises(FileNotFoundError) as context:
                file_io.is_dir(f"file://{temp_dir}/nonexistent_dir")
            self.assertIn("does not exist", str(context.exception))
        finally:
            shutil.rmtree(temp_dir, ignore_errors=True)

    def test_copy_file(self):
        temp_dir = tempfile.mkdtemp(prefix="file_io_copy_test_")
        try:
            warehouse_path = f"file://{temp_dir}"
            file_io = LocalFileIO(warehouse_path, Options({}))

            source_file = os.path.join(temp_dir, "source.txt")
            target_file = os.path.join(temp_dir, "target.txt")
            
            with open(source_file, "w") as f:
                f.write("source content")
            
            # Test 1: Raises FileExistsError when target exists and overwrite=False
            with open(target_file, "w") as f:
                f.write("target content")
            
            with self.assertRaises(FileExistsError) as context:
                file_io.copy_file(f"file://{source_file}", f"file://{target_file}", overwrite=False)
            self.assertIn("already exists", str(context.exception))
            
            with open(target_file, "r") as f:
                self.assertEqual(f.read(), "target content")
            
            # Test 2: Overwrites when overwrite=True
            file_io.copy_file(f"file://{source_file}", f"file://{target_file}", overwrite=True)
            with open(target_file, "r") as f:
                self.assertEqual(f.read(), "source content")
            
            # Test 3: Creates parent directory if it doesn't exist
            target_file_in_subdir = os.path.join(temp_dir, "subdir", "target.txt")
            file_io.copy_file(f"file://{source_file}", f"file://{target_file_in_subdir}", overwrite=False)
            self.assertTrue(os.path.exists(target_file_in_subdir))
            with open(target_file_in_subdir, "r") as f:
                self.assertEqual(f.read(), "source content")
        finally:
            shutil.rmtree(temp_dir, ignore_errors=True)

    def test_try_to_write_atomic(self):
        temp_dir = tempfile.mkdtemp(prefix="file_io_try_write_atomic_test_")
        try:
            target_dir = os.path.join(temp_dir, "target_dir")
            normal_file = os.path.join(temp_dir, "normal_file.txt")
            
            from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO
            local_file_io = LocalFileIO(f"file://{temp_dir}", Options({}))
            os.makedirs(target_dir)
            self.assertFalse(
                local_file_io.try_to_write_atomic(f"file://{target_dir}", "test content"),
                "LocalFileIO should return False when target is a directory")
            self.assertEqual(len(os.listdir(target_dir)), 0, "No file should be created inside the directory")
            
            self.assertTrue(local_file_io.try_to_write_atomic(f"file://{normal_file}", "test content"))
            with open(normal_file, "r") as f:
                self.assertEqual(f.read(), "test content")
            
            os.remove(normal_file)
            local_file_io = LocalFileIO(f"file://{temp_dir}", Options({}))
            self.assertFalse(
                local_file_io.try_to_write_atomic(f"file://{target_dir}", "test content"),
                "LocalFileIO should return False when target is a directory")
            self.assertEqual(len(os.listdir(target_dir)), 0, "No file should be created inside the directory")
            
            self.assertTrue(local_file_io.try_to_write_atomic(f"file://{normal_file}", "test content"))
            with open(normal_file, "r") as f:
                self.assertEqual(f.read(), "test content")
        finally:
            shutil.rmtree(temp_dir, ignore_errors=True)

    def test_path_on_windows(self):
        oss_io = OssFileIO("oss://test-bucket/warehouse", Options({
            OssOptions.OSS_ENDPOINT.key(): 'oss-cn-hangzhou.aliyuncs.com',
            OssOptions.OSS_ACCESS_KEY_ID.key(): 'test-key',
            OssOptions.OSS_ACCESS_KEY_SECRET.key(): 'test-secret',
            OssOptions.OSS_IMPL.key(): 'legacy',
        }))
        mock_fs = MagicMock()
        mock_fs.get_file_info.return_value = [MagicMock(type=pafs.FileType.NotFound)]
        mock_fs.create_dir = MagicMock()
        mock_fs.open_output_stream.return_value = MagicMock()
        mock_fs.move = MagicMock()
        mock_fs.copy_file = MagicMock()
        oss_io.filesystem = mock_fs

        # PyArrow < 16 mkdirs probes the real bucket over HTTP; keep the test offline.
        with patch("requests.get", return_value=MagicMock(status_code=403)):
            oss_io.new_output_stream("oss://test-bucket/db.db/tbl/bucket-0/data.parquet")
            oss_io.rename("oss://test-bucket/db.db/tbl/old.parquet",
                          "oss://test-bucket/db.db/tbl/new.parquet")
            oss_io.copy_file("oss://test-bucket/db.db/tbl/src.parquet",
                             "oss://test-bucket/db.db/tbl/dst.parquet")

        for call in mock_fs.create_dir.call_args_list:
            self.assertNotIn("\\", call[0][0], f"backslash in path: {call[0][0]}")


class HdfsFileIOTest(unittest.TestCase):
    """Cases for HDFS / ViewFS URI handling in PyArrowFileIO._initialize_hdfs_fs."""

    def _make_hdfs_env(self, env_patch):
        env_patch.setdefault('HADOOP_HOME', '/opt/hadoop')
        env_patch.setdefault('HADOOP_CONF_DIR', '/opt/hadoop/etc/hadoop')
        env_patch.setdefault('CLASSPATH', '')
        env_patch.setdefault('LD_LIBRARY_PATH', '')
        return env_patch

    def _make_file_io(self):
        file_io = PyArrowFileIO.__new__(PyArrowFileIO)
        file_io.properties = Options({})
        return file_io

    @patch('pypaimon.execution.python.filesystem.pyarrow_file_io.subprocess.run')
    @patch('pypaimon.execution.python.filesystem.pyarrow_file_io.pafs.HadoopFileSystem')
    def test_viewfs_uses_default_host(self, mock_hadoop_fs, mock_run):
        mock_run.return_value = MagicMock(stdout='/opt/hadoop/share/hadoop/common/*')
        mock_hadoop_fs.return_value = MagicMock()
        with patch.dict(os.environ, self._make_hdfs_env({}), clear=True):
            self._make_file_io()._initialize_hdfs_fs('viewfs', 'clusterName')
        mock_hadoop_fs.assert_called_once_with(host='default', port=0, user='hadoop')

    @patch('pypaimon.execution.python.filesystem.pyarrow_file_io.subprocess.run')
    @patch('pypaimon.execution.python.filesystem.pyarrow_file_io.pafs.HadoopFileSystem')
    def test_viewfs_without_netloc_uses_default_host(self, mock_hadoop_fs, mock_run):
        mock_run.return_value = MagicMock(stdout='/opt/hadoop/share/hadoop/common/*')
        mock_hadoop_fs.return_value = MagicMock()
        with patch.dict(os.environ, self._make_hdfs_env({}), clear=True):
            self._make_file_io()._initialize_hdfs_fs('viewfs', '')
        mock_hadoop_fs.assert_called_once_with(host='default', port=0, user='hadoop')

    @patch('pypaimon.execution.python.filesystem.pyarrow_file_io.subprocess.run')
    @patch('pypaimon.execution.python.filesystem.pyarrow_file_io.pafs.HadoopFileSystem')
    def test_hdfs_with_port_uses_explicit_host(self, mock_hadoop_fs, mock_run):
        mock_run.return_value = MagicMock(stdout='/opt/hadoop/share/hadoop/common/*')
        mock_hadoop_fs.return_value = MagicMock()
        with patch.dict(os.environ, self._make_hdfs_env({}), clear=True):
            self._make_file_io()._initialize_hdfs_fs('hdfs', 'namenode:8020')
        mock_hadoop_fs.assert_called_once_with(host='namenode', port=8020, user='hadoop')

    @patch('pypaimon.execution.python.filesystem.pyarrow_file_io.subprocess.run')
    @patch('pypaimon.execution.python.filesystem.pyarrow_file_io.pafs.HadoopFileSystem')
    def test_hdfs_ha_nameservice_without_port_uses_default_host(self, mock_hadoop_fs, mock_run):
        mock_run.return_value = MagicMock(stdout='/opt/hadoop/share/hadoop/common/*')
        mock_hadoop_fs.return_value = MagicMock()
        with patch.dict(os.environ, self._make_hdfs_env({}), clear=True):
            self._make_file_io()._initialize_hdfs_fs('hdfs', 'nameservice1')
        mock_hadoop_fs.assert_called_once_with(host='default', port=0, user='hadoop')

    @patch('pypaimon.execution.python.filesystem.pyarrow_file_io.subprocess.run')
    @patch('pypaimon.execution.python.filesystem.pyarrow_file_io.pafs.HadoopFileSystem')
    def test_hdfs_without_netloc_uses_default_host(self, mock_hadoop_fs, mock_run):
        mock_run.return_value = MagicMock(stdout='/opt/hadoop/share/hadoop/common/*')
        mock_hadoop_fs.return_value = MagicMock()
        with patch.dict(os.environ, self._make_hdfs_env({}), clear=True):
            self._make_file_io()._initialize_hdfs_fs('hdfs', '')
        mock_hadoop_fs.assert_called_once_with(host='default', port=0, user='hadoop')

    def test_hdfs_missing_hadoop_home_raises(self):
        with patch.dict(os.environ, {'HADOOP_CONF_DIR': '/opt/hadoop/etc/hadoop'}, clear=True):
            with self.assertRaises(RuntimeError) as ctx:
                self._make_file_io()._initialize_hdfs_fs('hdfs', 'namenode:8020')
            self.assertIn('HADOOP_HOME', str(ctx.exception))

    def test_hdfs_missing_hadoop_conf_dir_raises(self):
        with patch.dict(os.environ, {'HADOOP_HOME': '/opt/hadoop'}, clear=True):
            with self.assertRaises(RuntimeError) as ctx:
                self._make_file_io()._initialize_hdfs_fs('hdfs', 'namenode:8020')
            self.assertIn('HADOOP_CONF_DIR', str(ctx.exception))


@unittest.skipUnless(hasattr(pafs, 'GcsFileSystem'), "PyArrow GCS support not available")
class GCSFileIOPathTest(unittest.TestCase):
    """Unit tests for PyArrowFileIO.to_filesystem_path with GCS (no credentials required)."""

    def setUp(self):
        self.file_io = PyArrowFileIO("gs://my-bucket/warehouse", Options({}))

    def test_gcs_filesystem_type(self):
        """GCS warehouse path should produce a GcsFileSystem."""
        self.assertIsInstance(self.file_io.filesystem, pafs.GcsFileSystem)

    def test_gcs_path_conversion(self):
        """gs://bucket/key should map to bucket/key (no leading slash)."""
        self.assertEqual(
            self.file_io.to_filesystem_path("gs://my-bucket/path/to/file.parquet"),
            "my-bucket/path/to/file.parquet"
        )
        self.assertEqual(
            self.file_io.to_filesystem_path("gs://my-bucket/warehouse/db.db/tbl/data-0.parquet"),
            "my-bucket/warehouse/db.db/tbl/data-0.parquet"
        )

    def test_gcs_path_bucket_only(self):
        """gs://bucket with no path should return just the bucket name."""
        self.assertEqual(
            self.file_io.to_filesystem_path("gs://my-bucket"),
            "my-bucket"
        )

    def test_gcs_path_normalization(self):
        """Multiple consecutive slashes in the path should be collapsed."""
        self.assertEqual(
            self.file_io.to_filesystem_path("gs://my-bucket///path///to///file.parquet"),
            "my-bucket/path/to/file.parquet"
        )

    def test_gcs_path_idempotency(self):
        """Already-converted bucket/key paths should pass through unchanged."""
        converted = "my-bucket/path/to/file.parquet"
        self.assertEqual(self.file_io.to_filesystem_path(converted), converted)
        parent = str(Path(converted).parent)
        self.assertEqual(self.file_io.to_filesystem_path(parent), parent)

    def test_gcs_path_no_leading_slash(self):
        """to_filesystem_path must never return a path starting with '/'."""
        cases = [
            "gs://my-bucket/path/to/file.parquet",
            "gs://my-bucket",
            "gs://my-bucket///path",
        ]
        for uri in cases:
            result = self.file_io.to_filesystem_path(uri)
            self.assertFalse(
                result.startswith("/"),
                f"Path must not start with '/' for GcsFileSystem, got: {result!r} (input: {uri!r})"
            )


@patch.dict(os.environ, PYPAIMON_TORCH_MAX_IDLE_STREAMS='64')
class RangeReadSessionTest(unittest.TestCase):
    def test_automatic_oss_range_budget(self):
        from pypaimon.execution.python.common.range_read_session import RangeReadSession

        def capacity(limit, auto=True):
            session = RangeReadSession(limit, auto_oss=auto)
            self.addCleanup(session.close)
            return session.capacity

        with patch('os.sched_getaffinity', return_value={1, 2}, create=True):
            self.assertEqual(16, capacity(64))
            self.assertEqual(4, capacity(4))
            self.assertEqual(64, capacity(64, auto=False))
        with patch('os.sched_getaffinity', return_value=set(range(24)), create=True):
            self.assertEqual(64, capacity(64))
        with patch('os.sched_getaffinity', side_effect=OSError, create=True), \
                patch('os.cpu_count', side_effect=[3, None]):
            self.assertEqual(24, capacity(64))
            self.assertEqual(8, capacity(64))

    @patch.dict(os.environ, PYPAIMON_TORCH_MAX_IDLE_STREAMS='1')
    def test_lower_idle_limit_is_shared_across_sessions(self):
        from io import BytesIO
        from pypaimon.execution.python.common.range_read_session import RangeReadSession

        first, second = RangeReadSession(2), RangeReadSession(2)
        self.addCleanup(first.close)
        self.addCleanup(second.close)
        a, b = BytesIO(), BytesIO()
        first.release('a', a)
        second.release('b', b)
        self.assertFalse(a.closed)
        self.assertTrue(b.closed)

    @unittest.skipUnless(os.name == 'posix', 'requires RLIMIT_NOFILE')
    def test_low_fd_limit_leaves_room_for_active_reads(self):
        import resource
        from io import BytesIO
        from pypaimon.execution.python.common.range_read_session import RangeReadSession

        for limit, retained in ((64, 0), (128, 0), (130, 2)):
            with self.subTest(limit=limit), patch.object(resource, 'getrlimit', return_value=(limit, limit)):
                session = RangeReadSession(64)
                self.addCleanup(session.close)
                streams = [BytesIO(b'x') for _ in range(3)]
                for stream in streams:
                    session.release('a', stream)
                self.assertEqual(retained, sum(not stream.closed for stream in streams))
                self.assertEqual(1, session.executor.submit(int, '1').result())
                session.close()

    @unittest.skipUnless(hasattr(os, 'fork'), 'requires fork')
    @patch('pypaimon.execution.python.common.range_read_session._idle_limit', lambda capacity: 64)
    def test_fork_drops_idle_files_from_other_sessions(self):
        import multiprocessing
        from pypaimon.execution.python.common import range_read_session

        parent = range_read_session.RangeReadSession(64)
        self.addCleanup(parent.close)
        stream = tempfile.TemporaryFile()
        parent.release('a', stream)
        self.assertFalse(stream.closed)

        def read_in_child():
            # The worker reads another dataset, so the parent session is never replaced.
            self.assertTrue(stream.closed)
            with range_read_session.SESSION_INIT_LOCK:
                child = range_read_session.RangeReadSession(64)
            fresh = tempfile.TemporaryFile()
            child.release('b', fresh)
            self.assertFalse(fresh.closed)
            child.close()

        worker = multiprocessing.get_context('fork').Process(target=read_in_child)
        with range_read_session.SESSION_INIT_LOCK:
            worker.start()
        worker.join(10)
        if worker.is_alive():
            worker.terminate()
            worker.join()
            self.fail('forked range reader did not finish')
        self.assertEqual(0, worker.exitcode)
        fresh = tempfile.TemporaryFile()
        parent.release('b', fresh)
        self.assertFalse(fresh.closed)

    def test_auto_oss_small_batch_spans(self):
        from io import BytesIO
        from pypaimon.execution.python.common.options import FileIOOptions
        from pypaimon.execution.python.common.range_read_session import RangeReadSession

        mib = 1 << 20
        data = b''.join(bytes([i]) * (mib // 4) for i in range(36))
        batch = [('a', i * (mib // 4), mib // 4) for i in reversed(range(16))]
        io = LocalFileIO('file:///tmp', Options({}))

        def reads(ranges, workers=4, auto=True):
            sizes = []

            class Stream(BytesIO):
                def read(self, size=-1):
                    sizes.append(size)
                    return super().read(size)

            session = RangeReadSession(4, auto_oss=auto)
            self.addCleanup(session.close)
            with patch.object(io, 'new_input_stream', side_effect=lambda path: Stream(data)):
                values = io.read_ranges_coalesced(ranges, workers, _session=session)
            self.assertEqual([data[start:start + size] for _, start, size in ranges], values)
            return sorted(sizes)

        self.assertEqual([mib] * 4, reads(batch))
        # An explicit default block size opts out of the small-batch cap only.
        io.properties = Options({FileIOOptions.READ_COALESCE_MAX_BLOCK.key(): '8 mb'})
        self.assertEqual([4 * mib], reads(batch))
        # A 512 KiB gap still exceeds the automatic 256 KiB gap limit.
        self.assertEqual([mib // 4] * 2, reads([batch[0], batch[3]]))

        io.properties = Options({})
        self.assertEqual([4 * mib], reads(batch, workers=1))
        self.assertEqual([4 * mib], reads(batch, auto=False))
        self.assertEqual([mib, 2 * mib], reads([('a', 0, 2 * mib), ('a', 2 * mib, mib)]))
        adjacent = [('a', i * mib, mib) for i in range(9)]
        self.assertEqual([mib] * 8, reads(adjacent[:8]))
        self.assertEqual([mib, 8 * mib], reads(adjacent))
        io.properties = Options({FileIOOptions.READ_COALESCE_MAX_LANES_PER_PATH.key(): '1'})
        self.assertEqual([4 * mib], reads(batch))

    def test_exclusive_checkout_eviction_and_close(self):
        from io import BytesIO
        from pypaimon.execution.python.common.range_read_session import RangeReadSession

        io = MagicMock()
        io.new_input_stream.side_effect = lambda path: BytesIO(b'abc')
        session = RangeReadSession(1)
        a = session.acquire(io, 'a')
        b = session.acquire(io, 'a')
        self.assertIsNot(a, b)
        session.release('a', a)
        self.assertIs(session.acquire(io, 'a'), a)
        session.release('a', a)
        session.release('b', b)
        self.assertTrue(a.closed)
        self.assertFalse(b.closed)
        session.close()
        session.close()
        self.assertTrue(b.closed)

    def test_auto_oss_gap_uses_positive_payload_lengths(self):
        from io import BytesIO
        from pypaimon.execution.python.common.options import FileIOOptions
        from pypaimon.execution.python.common.range_read_session import RangeReadSession

        io = LocalFileIO('file:///tmp', Options({}))
        data = bytes(range(100))
        # Mean length 3. Merge across a gap of 3 but skip a gap of 4.
        ranges = [('a', 13, 3), None, ('a', 0, 2), ('a', 5, 4),
                  ('a', 16, 0), ('a', 99, -1), (None, 0, 100)]
        expected = [data[13:16], None, data[:2], data[5:9], b'', data[-1:], None]

        def reads(auto=True):
            session = RangeReadSession(2, auto_oss=auto)
            self.addCleanup(session.close)
            sizes = []

            class Stream(BytesIO):
                def read(self, size=-1):
                    sizes.append(size)
                    return super().read(size)

            with patch.object(io, 'new_input_stream', side_effect=lambda path: Stream(data)):
                self.assertEqual(expected, io.read_ranges_coalesced(ranges, 2, _session=session))
            return sorted(sizes)

        self.assertEqual([-1, 3, 9], reads())
        self.assertEqual([-1, 16], reads(auto=False))
        io.properties = Options({FileIOOptions.READ_COALESCE_MAX_GAP.key(): '1 mb'})
        self.assertEqual([-1, 16], reads())
        io.properties = Options({FileIOOptions.READ_COALESCE_MAX_GAP.key(): '0 b'})
        self.assertEqual([-1, 2, 3, 4], reads())

    def test_parallel_batches_reuse_streams_and_preserve_order(self):
        from io import BytesIO
        from pypaimon.execution.python.common.range_read_session import RangeReadSession

        io = LocalFileIO('file:///tmp', Options({}))
        session = RangeReadSession(2)
        self.addCleanup(session.close)
        streams = {'a': BytesIO(b'abc'), 'b': BytesIO(b'xyz')}
        with patch.object(io, 'new_input_stream', side_effect=streams.__getitem__) as opened:
            for _ in range(3):
                ranges = [('b', 2, 1), ('a', 0, 1), ('b', 2, 1)]
                self.assertEqual([b'z', b'a', b'z'], io.read_ranges_coalesced(ranges, 2, _session=session))
            self.assertEqual(2, opened.call_count)
        session.close()
        self.assertTrue(all(stream.closed for stream in streams.values()))

    def test_idle_stream_budget_is_shared_across_datasets(self):
        from io import BytesIO
        from pypaimon.execution.python.common.range_read_session import RangeReadSession

        sessions = [RangeReadSession(64) for _ in range(4)]
        for session in sessions:
            self.addCleanup(session.close)
        streams = []
        for i in range(70):
            for session in sessions:
                stream = BytesIO(b'abc')
                streams.append(stream)
                session.release(str(i), stream)
        self.assertLessEqual(sum(not stream.closed for stream in streams), 64)
        for session in sessions:
            session.close()
        self.assertTrue(all(stream.closed for stream in streams))

    def test_incomplete_span_is_not_reused(self):
        from io import BytesIO
        from pypaimon.execution.python.common.range_read_session import RangeReadSession

        io = LocalFileIO('file:///tmp', Options({}))
        session = RangeReadSession(2)
        incomplete = BytesIO(b'a')
        with patch.object(io, 'new_input_stream', side_effect=[incomplete, BytesIO(b'abc')]):
            with self.assertRaisesRegex(IOError, 'Unexpected EOF'):
                io.read_ranges_coalesced([('a', 0, 3)], 2, _session=session)
            self.assertTrue(incomplete.closed)
            self.assertEqual([b'abc'], io.read_ranges_coalesced([('a', 0, 3)], 2, _session=session))
        session.close()

    def test_auto_oss_hot_file_shares_batch_lanes(self):
        from io import BytesIO
        from pypaimon.execution.python.common.options import FileIOOptions
        from pypaimon.execution.python.common.range_read_session import RangeReadSession

        io = LocalFileIO('file:///tmp', Options({FileIOOptions.READ_COALESCE_MAX_GAP.key(): '0 b'}))
        hot = [('hot', 2 * i, 1) for i in range(32)]

        def lanes(ranges, auto=True):
            with patch('os.sched_getaffinity', return_value={0, 1, 2}, create=True):
                session = RangeReadSession(64, auto_oss=auto)
            self.addCleanup(session.close)
            with patch.object(io, 'new_input_stream', side_effect=lambda path: BytesIO(path.encode() * 32)), \
                    patch.object(session.executor, 'map', wraps=session.executor.map) as mapped:
                result = io.read_ranges_coalesced(ranges, 24, _session=session)
            self.assertEqual([(path.encode() * 32)[i:i + 1] for path, i, _ in ranges], result)
            _, scheduled_lanes = mapped.call_args[0]
            return len(scheduled_lanes)

        self.assertEqual(24, lanes(hot))
        self.assertEqual(24, lanes(hot + [('cold', 0, 1)]))
        self.assertEqual(16, lanes(hot, auto=False))
        for limit in (3, 16):
            io.properties = Options({FileIOOptions.READ_COALESCE_MAX_GAP.key(): '0 b',
                                     FileIOOptions.READ_COALESCE_MAX_LANES_PER_PATH.key(): str(limit)})
            self.assertEqual(limit, lanes(hot))

    def test_reuse_and_discard_failed_stream(self):
        from io import BytesIO
        from pypaimon.execution.python.common.range_read_session import RangeReadSession

        io = LocalFileIO('file:///tmp', Options({}))
        session = RangeReadSession(2)
        bad = BytesIO(b'abc')
        bad.close()
        good = BytesIO(b'abc')
        with patch.object(io, 'new_input_stream', side_effect=[bad, good]) as opened, \
                patch.object(io, 'read_file_range', return_value=b'b') as fallback:
            for _ in range(3):
                result = io.read_ranges_coalesced([('a', 1, 1)], 1, _session=session)
                self.assertEqual([b'b'], result)
            fallback.assert_called_once()
            self.assertEqual(2, opened.call_count)
        session.close()
        self.assertTrue(good.closed)


if __name__ == '__main__':
    unittest.main()
