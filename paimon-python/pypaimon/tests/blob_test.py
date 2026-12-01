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

import datetime
import inspect
import io
import os
import shutil
import struct
import tempfile
import threading
import time
import unittest
import zlib
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, call, patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.execution.python.write.format_file_writer import write_blob_file
from pypaimon.execution.python.read.table_read import PythonTableRead
from pypaimon.common.delta_varint_compressor import DeltaVarintCompressor
from pypaimon.common.file_io import FileIO
from pypaimon.common.options import Options
from pypaimon.filesystem.local_file_io import LocalFileIO
from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.execution.python.read.reader.concat_batch_reader import (BlobFallbackBatchReader)
from pypaimon.execution.python.read.reader.format_blob_reader import (BlobRecordIterator, FormatBlobReader)
from pypaimon.schema.data_types import ArrayType, AtomicType, DataField, MapType
from pypaimon.table.row.blob import (
    Blob,
    BlobData,
    BlobRef,
    BlobDescriptor,
    BlobDescriptorSerde,
    BlobViewStruct,
    BlobView,
    VideoFrameDescriptor,
)
from pypaimon.table.row.generic_row import GenericRowDeserializer, GenericRowSerializer, GenericRow
from pypaimon.table.row.row_kind import RowKind
from pypaimon.utils.range import Range


class MockFileIO:
    """Mock FileIO for testing."""

    def __init__(self, file_io: FileIO, fail_on_file_size=False):
        self._file_io = file_io
        self.fail_on_file_size = fail_on_file_size
        self.file_size_calls = 0

    def get_file_size(self, path: str) -> int:
        """Get file size."""
        self.file_size_calls += 1
        if self.fail_on_file_size:
            raise AssertionError("get_file_size should not be called")
        return self._file_io.get_file_size(path)

    def new_input_stream(self, path):
        """Create new input stream for reading."""
        if not isinstance(path, (str, type(None))):
            path = str(path)
        return self._file_io.new_input_stream(path)


def counting_positional_stream(source):
    def read_at(size, offset):
        position = source.tell()
        try:
            source.seek(offset)
            return source.read(size)
        finally:
            source.seek(position)

    stream = MagicMock(wraps=source)
    stream.read_at = MagicMock(side_effect=read_at)
    return stream


class CountingBlobFileIO(LocalFileIO):
    def __init__(self, root):
        super().__init__(root, Options({}))
        self.stat_count = 0
        self.streams = []

    def get_file_size(self, path):
        self.stat_count += 1
        return super().get_file_size(path)

    def new_input_stream(self, path):
        stream = counting_positional_stream(super().new_input_stream(path))
        stream.__enter__.return_value = stream
        stream.__exit__.side_effect = lambda *args: stream.close()
        self.streams.append(stream)
        return stream

    def counts(self):
        return (self.stat_count, len(self.streams),
                sum(stream.read.call_count + stream.read_at.call_count for stream in self.streams),
                sum(stream.close.call_count for stream in self.streams))


def _to_url(path):
    """Convert Path to file:// URI string."""
    if isinstance(path, Path):
        path_str = str(path)
        is_absolute = os.path.isabs(path_str) or (len(path_str) >= 2 and path_str[1] == ':')
        if is_absolute:
            if path_str.startswith('/'):
                return f"file://{path_str}"
            else:
                return f"file:///{path_str}"
        else:
            return f"file://{path_str}"
    return str(path) if path else path


def _fake_blob_values(reader, positions):
    values = []
    for position in positions:
        length = reader.blob_lengths[position]
        if length == -1:
            values.append(None)
        elif length == -2:
            values.append(Blob.PLACE_HOLDER)
        else:
            values.append(Blob.from_file(
                reader._file_io,
                reader.file_path,
                reader.blob_offsets[position] + 4,
                length - 16,
            ))
    return values


class RowUtilsTest(unittest.TestCase):

    def test_blob_validation_only_scans_blob_fields(self):
        from pypaimon.write.row_utils import value_for_arrow

        class TrackingList(list):
            def __init__(self, values):
                super().__init__(values)
                self.iterations = 0

            def __iter__(self):
                self.iterations += 1
                return super().__iter__()

        normal_values = TrackingList([1, 2, 3])
        normal_field = DataField(
            0,
            "values",
            ArrayType(True, AtomicType("INT")),
        )
        self.assertIs(
            value_for_arrow(normal_values, normal_field),
            normal_values,
        )
        self.assertEqual(normal_values.iterations, 0)

        blob_values = TrackingList([BlobData(b"payload")])
        blob_field = DataField(
            1,
            "payloads",
            ArrayType(True, AtomicType("BLOB")),
        )
        with self.assertRaisesRegex(ValueError, "Blob values cannot be converted"):
            value_for_arrow(blob_values, blob_field)
        self.assertEqual(blob_values.iterations, 1)


class BlobTest(unittest.TestCase):
    def setUp(self):
        """Set up test environment with temporary file."""
        # Create a temporary directory and file
        self.temp_dir = tempfile.mkdtemp()
        self.file = os.path.join(self.temp_dir, "test.txt")

        # Write test data to the file
        with open(self.file, 'wb') as f:
            f.write(b"test data")

    def tearDown(self):
        """Clean up temporary files."""
        try:
            if os.path.exists(self.file):
                os.remove(self.file)
            os.rmdir(self.temp_dir)
        except OSError:
            pass  # Ignore cleanup errors

    def test_blob_copy_buffer_size_validation(self):
        """blob.copy-buffer-size must be positive and fit Java's int-sized array."""
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter
        from pypaimon.common.options.core_options import CoreOptions

        # The internal writer already receives an int-sized value and only rejects non-positive
        # buffers.
        for bad in [0, -1]:
            with self.assertRaises(ValueError):
                BlobFormatWriter(io.BytesIO(), copy_buffer_size=bad)
        BlobFormatWriter(io.BytesIO(), copy_buffer_size=8).close()

        self.assertEqual(CoreOptions(Options({})).blob_copy_buffer_size(), 256 * 1024)
        self.assertEqual(BlobFormatWriter.BUFFER_SIZE, 256 * 1024)
        self.assertEqual(
            CoreOptions(Options({'blob.copy-buffer-size': '4 kb'})).blob_copy_buffer_size(),
            4 * 1024)
        self.assertEqual(
            CoreOptions(Options({'blob.copy-buffer-size': '512 mb'})).blob_copy_buffer_size(),
            512 * 1024 * 1024)
        self.assertEqual(
            CoreOptions(Options({
                'blob.copy-buffer-size': f'{(1 << 31) - 1} bytes'
            })).blob_copy_buffer_size(),
            (1 << 31) - 1)
        for bad in ['0 bytes', '2 gb', '3 gb']:
            with self.assertRaises(ValueError):
                CoreOptions(Options({'blob.copy-buffer-size': bad})).blob_copy_buffer_size()

    def test_blob_writer_bounds_short_reads_and_writes_inline_bytes_directly(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        class ShortStream(io.BytesIO):
            def __init__(self):
                super().__init__(b"prefix0123456789suffix")
                self.requests = []
                self.position_checks = 0

            def read(self, size=-1):
                self.requests.append(size)
                return super().read(min(size, 2))

            def tell(self):
                self.position_checks += 1
                return super().tell()

        streams = [ShortStream() for _ in range(4)]
        uri_reader = MagicMock()
        uri_reader.new_input_stream.side_effect = streams
        field = DataField(0, "payload", AtomicType("BLOB"))
        inline = BlobData(b"inline bytes")
        uri = "test://source"
        with open(self.file, 'wb') as output:
            observed_output = MagicMock(wraps=output)
            writer = BlobFormatWriter(observed_output, copy_buffer_size=4)
            for offset, length in [(6, 0), (6, 1), (6, 7), (19, -1)]:
                value = BlobRef(uri_reader, BlobDescriptor(uri, offset, length))
                writer.add_element(GenericRow([value], [field], RowKind.INSERT))
            writer.add_element(GenericRow([inline], [field], RowKind.INSERT))
            writer.close()

        self.assertEqual([[], [1], [4, 4, 3, 1], [4, 4, 4]], [s.requests for s in streams])
        self.assertEqual([1, 1, 1, 0], [s.position_checks for s in streams])
        self.assertTrue(all(s.closed for s in streams))
        self.assertTrue(any(args[0][0] is inline.data for args in observed_output.write.call_args_list))
        file_io = LocalFileIO(self.temp_dir, Options({}))
        reader = FormatBlobReader(file_io, self.file, [field.name], [field], None, False)
        try:
            self.assertEqual(
                [b"", b"0", b"0123456", b"fix", inline.data],
                reader.read_arrow_batch().column(0).to_pylist())
        finally:
            reader.close()

    def test_from_data(self):
        """Test Blob.from_data() method."""
        test_data = b"test data"
        blob = Blob.from_data(test_data)

        # Verify it returns a BlobData instance
        self.assertIsInstance(blob, BlobData)

        # Verify the data matches
        self.assertEqual(blob.to_data(), test_data)

    def test_from_local(self):
        """Test Blob.from_local() method."""
        blob = Blob.from_local(self.file)

        # Verify it returns a BlobRef instance
        self.assertIsInstance(blob, BlobRef)

        # Verify the data matches
        self.assertEqual(blob.to_data(), b"test data")

    def test_from_file_with_offset_and_length(self):
        """Test Blob.from_file() method with offset and length."""
        file_io = LocalFileIO(self.file if self.file.startswith('file://') else f"file://{self.file}", Options({}))
        blob = Blob.from_file(file_io, self.file, 0, 4)

        # Verify it returns a BlobRef instance
        self.assertIsInstance(blob, BlobRef)

        # Verify the data matches (first 4 bytes: "test")
        self.assertEqual(blob.to_data(), b"test")

    def test_from_http(self):
        """Test Blob.from_http() method."""
        uri = "http://example.com/file.txt"
        blob = Blob.from_http(uri)

        # Verify it returns a BlobRef instance
        self.assertIsInstance(blob, BlobRef)

        # Verify the descriptor has the correct URI
        descriptor = blob.to_descriptor()
        self.assertEqual(descriptor.uri, uri)
        self.assertEqual(descriptor.offset, 0)
        self.assertEqual(descriptor.length, -1)

    def test_from_bytes_with_raw_data(self):
        raw = b"hello blob"
        blob = Blob.from_bytes(raw)
        self.assertIsInstance(blob, BlobData)
        self.assertEqual(blob.to_data(), raw)

    def test_from_bytes_with_none(self):
        self.assertIsNone(Blob.from_bytes(None))

    def test_from_bytes_with_descriptor(self):
        from pypaimon.common.file_io import FileIO
        data = b"actual blob content"
        with tempfile.TemporaryDirectory() as tmp_dir:
            blob_path = os.path.join(tmp_dir, "blob.bin")
            with open(blob_path, 'wb') as f:
                f.write(data)
            descriptor = BlobDescriptor(blob_path, 0, len(data))
            file_io = FileIO.get(f"file://{tmp_dir}", {})
            blob = Blob.from_bytes(descriptor.serialize(), file_io)
            self.assertIsInstance(blob, BlobRef)
            self.assertEqual(blob.to_data(), data)

    def test_from_bytes_descriptor_uses_explicit_uri_reader_factory(self):
        data = b"factory blob content"
        descriptor = BlobDescriptor("custom://bucket/blob.bin", 0, len(data))

        class RecordingUriReader:
            def __init__(self):
                self.opened_uris = []

            def new_input_stream(self, uri):
                self.opened_uris.append(uri)
                return io.BytesIO(data)

        class RecordingFactory:
            def __init__(self, reader):
                self.reader = reader
                self.created_uris = []

            def create(self, uri):
                self.created_uris.append(uri)
                return self.reader

        class FactoryFileIO:
            def __init__(self, factory):
                self.uri_reader_factory = factory

            def new_input_stream(self, path):
                raise AssertionError("from_bytes should use the explicit uri_reader_factory")

        reader = RecordingUriReader()
        factory = RecordingFactory(reader)
        blob = Blob.from_bytes(
            descriptor.serialize(), FactoryFileIO(factory), uri_reader_factory=factory)

        self.assertEqual(blob.to_data(), data)
        self.assertEqual(factory.created_uris, [descriptor.uri])
        self.assertEqual(reader.opened_uris, [descriptor.uri])

    def test_from_bytes_descriptor_can_force_file_io_reader(self):
        data = b"file backed blob content"
        descriptor = BlobDescriptor("file-backed/blob.bin", 0, len(data))

        class FailingFactory:
            def create(self, uri):
                raise AssertionError("Explicit uri_reader_factory=None should skip factory")

        class FileBackedIO:
            def __init__(self):
                self.uri_reader_factory = FailingFactory()
                self.opened_paths = []

            def new_input_stream(self, path):
                self.opened_paths.append(path)
                return io.BytesIO(data)

        file_io = FileBackedIO()
        blob = Blob.from_bytes(
            descriptor.serialize(), file_io, uri_reader_factory=None)

        self.assertEqual(blob.to_data(), data)
        self.assertEqual(file_io.opened_paths, [descriptor.uri])

    def test_from_bytes_descriptor_without_file_io_raises(self):
        descriptor = BlobDescriptor("/tmp/fake", 0, 10)
        serialized = descriptor.serialize()
        with self.assertRaises(ValueError):
            Blob.from_bytes(serialized)

    def test_from_bytes_invalid_type_raises(self):
        with self.assertRaises(TypeError):
            Blob.from_bytes(12345)

    def test_blob_view_struct_roundtrip(self):
        """Test BlobViewStruct serialization compatibility."""
        view_struct = BlobViewStruct("test_db.source_table", 7, 42)
        serialized = view_struct.serialize()

        self.assertTrue(BlobViewStruct.is_blob_view_struct(serialized))
        self.assertFalse(BlobDescriptor.is_blob_descriptor(serialized))

        restored = BlobViewStruct.deserialize(serialized)
        self.assertEqual(restored, view_struct)
        self.assertEqual(restored.identifier.get_full_name(), "test_db.source_table")
        self.assertEqual(restored.field_id, 7)
        self.assertEqual(restored.row_id, 42)

        blob = Blob.from_bytes(view_struct.serialize())
        self.assertIsInstance(blob, BlobView)
        self.assertFalse(blob.is_resolved())
        self.assertEqual(blob.view_struct, view_struct)

    def test_blob_view_struct_construct_by_field_name(self):
        from types import SimpleNamespace
        from pypaimon.common.identifier import Identifier
        from pypaimon.schema.data_types import AtomicType, DataField, RowType

        fields = [
            DataField(0, "id", AtomicType("INT")),
            DataField(7, "picture", AtomicType("BLOB")),
        ]
        row_type = RowType(True, fields)
        fake_table = SimpleNamespace(
            identifier=Identifier.from_string("test_db.source_table"),
            fields=fields,
        )

        expected = BlobViewStruct("test_db.source_table", 7, 42)
        self.assertEqual(
            BlobViewStruct.of("test_db.source_table", row_type, "picture", 42),
            expected,
        )
        self.assertEqual(
            BlobViewStruct.of(fake_table, "picture", 42),
            expected,
        )
        self.assertEqual(
            Blob.from_view("test_db.source_table", 7, 42),
            Blob.from_view(expected),
        )
        self.assertEqual(
            Blob.from_view("test_db.source_table", row_type, "picture", 42),
            Blob.from_view(expected),
        )
        self.assertEqual(
            Blob.from_view(fake_table, "picture", 42),
            Blob.from_view(expected),
        )

        with self.assertRaisesRegex(
            ValueError,
            r"Cannot find blob field missing in upstream table test_db\.source_table\.",
        ):
            BlobViewStruct.of(fake_table, "missing", 42)

        with self.assertRaisesRegex(
            ValueError,
            r"Field id in upstream table test_db\.source_table is not a BLOB field\.",
        ):
            BlobViewStruct.of(fake_table, "id", 42)

    def test_blob_fallback_batch_reader_respects_batch_size(self):
        created_readers = []

        class DescriptorBlobFallbackBatchReader(BlobFallbackBatchReader):
            def _resolve_selected_blobs(self, values):
                raise AssertionError(
                    "Descriptor reads should not materialize BLOB data."
                )

        class FakeBlobReader:
            def __init__(self):
                self._file_io = None
                self.file_path = "fake.blob"
                self.blob_lengths = [20, 20, 20, 20, 20]
                self.blob_offsets = [0, 100, 200, 300, 400]
                self._input_stream = None
                self.closed = False

            def read_values_at(self, positions):
                return _fake_blob_values(self, positions)

            def close(self):
                self.closed = True

        def supplier():
            reader = FakeBlobReader()
            created_readers.append(reader)
            return reader

        data_file = DataFileMeta(
            file_name="fake.blob",
            file_size=0,
            row_count=5,
            min_key=None,
            max_key=None,
            key_stats=None,
            value_stats=None,
            min_sequence_number=0,
            max_sequence_number=0,
            schema_id=0,
            level=0,
            extra_files=[],
            first_row_id=10,
            file_path="fake.blob",
        )
        reader = DescriptorBlobFallbackBatchReader(
            [(data_file, supplier)],
            "picture",
            pa.large_binary(),
            blob_as_descriptor=True,
            batch_size=2,
            blob_parallelism=4,
        )

        first = reader.read_arrow_batch()
        second = reader.read_arrow_batch()
        third = reader.read_arrow_batch()
        self.assertIsNone(reader.read_arrow_batch())

        self.assertEqual(first.num_rows, 2)
        self.assertEqual(second.num_rows, 2)
        self.assertEqual(third.num_rows, 1)
        offsets = []
        for batch in (first, second, third):
            offsets.extend(
                BlobDescriptor.deserialize(value.as_py()).offset
                for value in batch.column("picture")
            )
        self.assertEqual(offsets, [4, 104, 204, 304, 404])
        self.assertEqual(1, len(created_readers))
        self.assertFalse(created_readers[0].closed)

        reader.close()
        self.assertTrue(created_readers[0].closed)

    def test_blob_fallback_batch_reader_reuses_version_readers(self):
        created_by_file = {}

        class FakeBlobReader:
            def __init__(self, file_path, blob_lengths, blob_offsets):
                self._file_io = None
                self.file_path = file_path
                self.blob_lengths = blob_lengths
                self.blob_offsets = blob_offsets
                self._input_stream = None
                self.closed = False

            def read_values_at(self, positions):
                return _fake_blob_values(self, positions)

            def close(self):
                self.closed = True

        def data_file(name, max_sequence_number):
            return DataFileMeta(
                file_name=name,
                file_size=0,
                row_count=5,
                min_key=None,
                max_key=None,
                key_stats=None,
                value_stats=None,
                min_sequence_number=max_sequence_number,
                max_sequence_number=max_sequence_number,
                schema_id=0,
                level=0,
                extra_files=[],
                first_row_id=0,
                file_path=name,
            )

        def supplier(file_path, blob_lengths, blob_offsets):
            def create_reader():
                reader = FakeBlobReader(file_path, blob_lengths, blob_offsets)
                created_by_file.setdefault(file_path, []).append(reader)
                return reader
            return create_reader

        old_file = data_file("old.blob", 1)
        new_file = data_file("new.blob", 2)
        reader = BlobFallbackBatchReader(
            [
                (
                    old_file,
                    supplier(
                        "old.blob",
                        [20, 20, 20, 20, 20],
                        [0, 100, 200, 300, 400],
                    ),
                ),
                (
                    new_file,
                    supplier(
                        "new.blob",
                        [-2, 20, -2, 20, -2],
                        [-1, 1000, -1, 3000, -1],
                    ),
                ),
            ],
            "picture",
            pa.large_binary(),
            blob_as_descriptor=True,
            batch_size=2,
        )

        offsets = []
        batch = reader.read_arrow_batch()
        while batch is not None:
            offsets.extend(
                BlobDescriptor.deserialize(value.as_py()).offset
                for value in batch.column("picture")
            )
            batch = reader.read_arrow_batch()

        self.assertEqual([4, 1004, 204, 3004, 404], offsets)
        self.assertEqual(1, len(created_by_file["old.blob"]))
        self.assertEqual(1, len(created_by_file["new.blob"]))
        self.assertFalse(created_by_file["old.blob"][0].closed)
        self.assertFalse(created_by_file["new.blob"][0].closed)

        reader.close()
        self.assertTrue(created_by_file["old.blob"][0].closed)
        self.assertTrue(created_by_file["new.blob"][0].closed)

    def test_blob_fallback_batch_reader_closes_exhausted_readers(self):
        class FakeBlobReader:
            def __init__(self, file_path, offset):
                self._file_io = None
                self.file_path = file_path
                self.blob_lengths = [20]
                self.blob_offsets = [offset]
                self._input_stream = None
                self.closed = False

            def read_values_at(self, positions):
                return _fake_blob_values(self, positions)

            def close(self):
                self.closed = True

        def data_file(name, first_row_id, max_sequence_number):
            return DataFileMeta(
                file_name=name,
                file_size=0,
                row_count=1,
                min_key=None,
                max_key=None,
                key_stats=None,
                value_stats=None,
                min_sequence_number=max_sequence_number,
                max_sequence_number=max_sequence_number,
                schema_id=0,
                level=0,
                extra_files=[],
                first_row_id=first_row_id,
                file_path=name,
            )

        def supplier(file_path, offset):
            def create_reader():
                reader = FakeBlobReader(file_path, offset)
                created_by_file.setdefault(file_path, []).append(reader)
                return reader

            return create_reader

        def descriptor_offsets(batch):
            return [
                BlobDescriptor.deserialize(value.as_py()).offset
                for value in batch.column(0)
            ]

        for batch_size in [1, 1024]:
            with self.subTest(batch_size=batch_size):
                created_by_file = {}
                reader = BlobFallbackBatchReader(
                    [
                        (data_file("first.blob", 0, 1), supplier("first.blob", 0)),
                        (
                            data_file("second.blob", 10, 2),
                            supplier("second.blob", 100),
                        ),
                        (
                            data_file("third.blob", 20, 3),
                            supplier("third.blob", 200),
                        ),
                    ],
                    "picture",
                    pa.large_binary(),
                    blob_as_descriptor=True,
                    batch_size=batch_size,
                )

                if batch_size == 1:
                    first = reader.read_arrow_batch()
                    self.assertEqual([4], descriptor_offsets(first))
                    self.assertFalse(created_by_file["first.blob"][0].closed)

                    second = reader.read_arrow_batch()
                    self.assertEqual([104], descriptor_offsets(second))
                    self.assertTrue(created_by_file["first.blob"][0].closed)
                    self.assertFalse(created_by_file["second.blob"][0].closed)

                    third = reader.read_arrow_batch()
                    self.assertEqual([204], descriptor_offsets(third))
                    self.assertTrue(created_by_file["second.blob"][0].closed)
                    self.assertFalse(created_by_file["third.blob"][0].closed)
                else:
                    batch = reader.read_arrow_batch()
                    self.assertEqual([4, 104, 204], descriptor_offsets(batch))
                    self.assertTrue(created_by_file["first.blob"][0].closed)
                    self.assertTrue(created_by_file["second.blob"][0].closed)
                    self.assertFalse(created_by_file["third.blob"][0].closed)

                self.assertIsNone(reader.read_arrow_batch())
                self.assertEqual(1, len(created_by_file["first.blob"]))
                self.assertEqual(1, len(created_by_file["second.blob"]))
                self.assertEqual(1, len(created_by_file["third.blob"]))
                reader.close()
                self.assertTrue(created_by_file["third.blob"][0].closed)

    def test_blob_fallback_batch_reader_fills_logical_range_gaps_with_null(self):
        class FakeBlobReader:
            def __init__(self):
                self._file_io = None
                self.file_path = "partial.blob"
                self.blob_lengths = [20]
                self.blob_offsets = [0]
                self._input_stream = None

            def read_values_at(self, positions):
                return _fake_blob_values(self, positions)

            def close(self):
                pass

        file = DataFileMeta(
            file_name="partial.blob",
            file_size=0,
            row_count=1,
            min_key=None,
            max_key=None,
            key_stats=None,
            value_stats=None,
            min_sequence_number=1,
            max_sequence_number=1,
            schema_id=0,
            level=0,
            extra_files=[],
            first_row_id=2,
            file_path="partial.blob",
        )
        reader = BlobFallbackBatchReader(
            [(file, FakeBlobReader)],
            "picture",
            pa.large_binary(),
            blob_as_descriptor=True,
            logical_ranges=[Range(0, 4)],
        )

        batch = reader.read_arrow_batch()

        values = batch.column("picture").to_pylist()
        self.assertIsNone(values[0])
        self.assertIsNone(values[1])
        self.assertEqual(4, BlobDescriptor.deserialize(values[2]).offset)
        self.assertIsNone(values[3])
        self.assertIsNone(values[4])
        self.assertIsNone(reader.read_arrow_batch())

    def test_blob_fallback_batch_reader_materializes_selected_values_in_parallel(self):
        class RecordingFileIO:
            def __init__(self):
                self.calls = []

            def read_blobs_concurrent(self, blobs, parallelism):
                descriptors = [blob.to_descriptor() for blob in blobs]
                self.calls.append((descriptors, parallelism))
                return [
                    "{}:{}".format(descriptor.uri, descriptor.offset).encode()
                    for descriptor in descriptors
                ]

        class FakeBlobReader:
            def __init__(self, file_io, file_path, blob_lengths, blob_offsets):
                self._file_io = file_io
                self.file_path = file_path
                self.blob_lengths = blob_lengths
                self.blob_offsets = blob_offsets
                self._input_stream = None

            def read_values_at(self, positions):
                return _fake_blob_values(self, positions)

            def close(self):
                pass

        def data_file(name, max_sequence_number):
            return DataFileMeta(
                file_name=name,
                file_size=0,
                row_count=3,
                min_key=None,
                max_key=None,
                key_stats=None,
                value_stats=None,
                min_sequence_number=max_sequence_number,
                max_sequence_number=max_sequence_number,
                schema_id=0,
                level=0,
                extra_files=[],
                first_row_id=0,
                file_path=name,
            )

        file_io = RecordingFileIO()
        old_file = data_file("old.blob", 1)
        new_file = data_file("new.blob", 2)
        reader = BlobFallbackBatchReader(
            [
                (
                    old_file,
                    lambda: FakeBlobReader(
                        file_io, "old.blob", [20, 20, 20], [0, 100, 200]
                    ),
                ),
                (
                    new_file,
                    lambda: FakeBlobReader(
                        file_io, "new.blob", [-2, 20, -2], [-1, 1000, -1]
                    ),
                ),
            ],
            "picture",
            pa.large_binary(),
            batch_size=3,
            blob_parallelism=4,
        )

        batch = reader.read_arrow_batch()

        self.assertEqual(
            [b"old.blob:4", b"new.blob:1004", b"old.blob:204"],
            batch.column("picture").to_pylist(),
        )
        self.assertEqual(1, len(file_io.calls))
        descriptors, parallelism = file_io.calls[0]
        self.assertEqual(4, parallelism)
        self.assertEqual(
            [("old.blob", 4), ("new.blob", 1004), ("old.blob", 204)],
            [(descriptor.uri, descriptor.offset) for descriptor in descriptors],
        )

    def test_blob_fallback_batch_reader_materializes_selected_array_values_in_parallel(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        class RecordingFileIO(LocalFileIO):
            def __init__(self, path, options):
                super().__init__(path, options)
                self.calls = []

            def read_blobs_concurrent(self, blobs, parallelism):
                self.calls.append((
                    [blob.to_descriptor() for blob in blobs],
                    parallelism,
                ))
                return super().read_blobs_concurrent(blobs, parallelism)

        field = DataField(
            0,
            "pictures",
            ArrayType(True, AtomicType("BLOB")),
        )
        file_io = RecordingFileIO(self.temp_dir, Options({}))

        def write_blob_file(name, values):
            path = os.path.join(self.temp_dir, name)
            with open(path, 'wb') as output:
                writer = BlobFormatWriter(output)
                for value in values:
                    writer.add_element(
                        GenericRow([value], [field], RowKind.INSERT)
                    )
                writer.close()
            return path

        old_path = write_blob_file(
            "old-array.blob",
            [
                [BlobData(b"old-0"), None],
                [BlobData(b"old-1")],
                [BlobData(b"old-2a"), BlobData(b"old-2b")],
            ],
        )
        new_path = write_blob_file(
            "new-array.blob",
            [
                Blob.ARRAY_PLACE_HOLDER,
                [BlobData(b"new-1a"), None, BlobData(b"new-1b")],
                Blob.ARRAY_PLACE_HOLDER,
            ],
        )

        def data_file(path, max_sequence_number):
            return DataFileMeta(
                file_name=os.path.basename(path),
                file_size=os.path.getsize(path),
                row_count=3,
                min_key=None,
                max_key=None,
                key_stats=None,
                value_stats=None,
                min_sequence_number=max_sequence_number,
                max_sequence_number=max_sequence_number,
                schema_id=0,
                level=0,
                extra_files=[],
                first_row_id=0,
                file_path=path,
            )

        def supplier(path):
            return lambda: FormatBlobReader(
                file_io=file_io,
                file_path=path,
                read_fields=[field.name],
                full_fields=[field],
                push_down_predicate=None,
                blob_as_descriptor=False,
                blob_parallelism=4,
            )

        reader = BlobFallbackBatchReader(
            [
                (data_file(old_path, 1), supplier(old_path)),
                (data_file(new_path, 2), supplier(new_path)),
            ],
            field.name,
            pa.list_(pa.large_binary()),
            batch_size=3,
            blob_parallelism=4,
        )
        try:
            batch = reader.read_arrow_batch()
            self.assertEqual(
                [
                    [b"old-0", None],
                    [b"new-1a", None, b"new-1b"],
                    [b"old-2a", b"old-2b"],
                ],
                batch.column(field.name).to_pylist(),
            )
            self.assertIsNone(reader.read_arrow_batch())
        finally:
            reader.close()

        self.assertEqual(1, len(file_io.calls))
        descriptors, parallelism = file_io.calls[0]
        self.assertEqual(4, parallelism)
        self.assertEqual(5, len(descriptors))
        self.assertEqual(
            [old_path, new_path, new_path, old_path, old_path],
            [descriptor.uri for descriptor in descriptors],
        )

    def test_blob_fallback_batch_reader_materializes_selected_map_values_in_parallel(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        class RecordingFileIO(LocalFileIO):
            def __init__(self, path, options):
                super().__init__(path, options)
                self.calls = []

            def read_blobs_concurrent(self, blobs, parallelism):
                self.calls.append((
                    [blob.to_descriptor() for blob in blobs],
                    parallelism,
                ))
                return super().read_blobs_concurrent(blobs, parallelism)

        field = DataField(
            0,
            "pictures",
            MapType(True, AtomicType("STRING", False), AtomicType("BLOB")),
        )
        file_io = RecordingFileIO(self.temp_dir, Options({}))

        def write_blob_file(name, values):
            path = os.path.join(self.temp_dir, name)
            with open(path, 'wb') as output:
                writer = BlobFormatWriter(output)
                for value in values:
                    writer.add_element(
                        GenericRow([value], [field], RowKind.INSERT)
                    )
                writer.close()
            return path

        old_path = write_blob_file(
            "old-map.blob",
            [
                {"a": BlobData(b"old-0"), "null": None},
                {"a": BlobData(b"old-1")},
                {"a": BlobData(b"old-2a"), "b": BlobData(b"old-2b")},
            ],
        )
        new_path = write_blob_file(
            "new-map.blob",
            [
                Blob.MAP_PLACE_HOLDER,
                {"a": BlobData(b"new-1a"), "b": None, "c": BlobData(b"new-1c")},
                Blob.MAP_PLACE_HOLDER,
            ],
        )

        def data_file(path, max_sequence_number):
            return DataFileMeta(
                file_name=os.path.basename(path),
                file_size=os.path.getsize(path),
                row_count=3,
                min_key=None,
                max_key=None,
                key_stats=None,
                value_stats=None,
                min_sequence_number=max_sequence_number,
                max_sequence_number=max_sequence_number,
                schema_id=0,
                level=0,
                extra_files=[],
                first_row_id=0,
                file_path=path,
            )

        def supplier(path):
            return lambda: FormatBlobReader(
                file_io=file_io,
                file_path=path,
                read_fields=[field.name],
                full_fields=[field],
                push_down_predicate=None,
                blob_as_descriptor=False,
                blob_parallelism=4,
            )

        reader = BlobFallbackBatchReader(
            [
                (data_file(old_path, 1), supplier(old_path)),
                (data_file(new_path, 2), supplier(new_path)),
            ],
            field.name,
            pa.map_(pa.string(), pa.large_binary()),
            batch_size=3,
            blob_parallelism=4,
        )
        self.assertEqual(
            [("value", b"body"), ("null", None)],
            reader._map_value_for_arrow({
                "value": BlobData(b"body"),
                "null": None,
            }),
        )
        try:
            batch = reader.read_arrow_batch()
            self.assertEqual(
                [
                    {"a": b"old-0", "null": None},
                    {"a": b"new-1a", "b": None, "c": b"new-1c"},
                    {"a": b"old-2a", "b": b"old-2b"},
                ],
                [dict(value) for value in batch.column(field.name).to_pylist()],
            )
            self.assertIsNone(reader.read_arrow_batch())
        finally:
            reader.close()

        self.assertEqual(1, len(file_io.calls))
        descriptors, parallelism = file_io.calls[0]
        self.assertEqual(4, parallelism)
        self.assertEqual(5, len(descriptors))
        self.assertEqual(
            [old_path, new_path, new_path, old_path, old_path],
            [descriptor.uri for descriptor in descriptors],
        )

    def test_blob_data_interface_compliance(self):
        """Test that BlobData properly implements Blob interface."""
        test_data = b"interface test data"
        blob_data = BlobData(test_data)

        # Test that it's a Blob
        self.assertIsInstance(blob_data, Blob)

        # Test interface methods
        self.assertEqual(blob_data.to_data(), test_data)

        # Test to_descriptor raises RuntimeError
        with self.assertRaises(RuntimeError) as context:
            blob_data.to_descriptor()
        self.assertIn("Blob data can not convert to descriptor", str(context.exception))

        # Test new_input_stream
        stream = blob_data.new_input_stream()
        self.assertEqual(stream.read(), test_data)
        stream.close()

    def test_blob_ref_interface_compliance(self):
        """Test that BlobRef properly implements Blob interface."""
        blob_ref = Blob.from_local(self.file)

        # Test that it's a Blob
        self.assertIsInstance(blob_ref, Blob)

        # Test interface methods
        self.assertEqual(blob_ref.to_data(), b"test data")

        # Test to_descriptor returns valid descriptor
        descriptor = blob_ref.to_descriptor()
        self.assertEqual(descriptor.uri, self.file)
        self.assertEqual(descriptor.offset, 0)
        self.assertEqual(descriptor.length, -1)

        # Test new_input_stream
        stream = blob_ref.new_input_stream()
        self.assertEqual(stream.read(), b"test data")
        stream.close()

    def test_blob_equality_and_hashing(self):
        """Test blob equality and hashing behavior."""
        # Test BlobData equality
        data1 = BlobData(b"same data")
        data2 = BlobData(b"same data")
        data3 = BlobData(b"different data")

        self.assertEqual(data1, data2)
        self.assertNotEqual(data1, data3)
        self.assertEqual(hash(data1), hash(data2))

        # Test BlobRef equality
        ref1 = Blob.from_local(self.file)
        ref2 = Blob.from_local(self.file)

        self.assertEqual(ref1, ref2)
        self.assertEqual(hash(ref1), hash(ref2))

    def test_blob_factory_methods_return_correct_types(self):
        """Test that all factory methods return the expected types."""
        # from_data should return BlobData
        blob_data = Blob.from_data(b"test")
        self.assertIsInstance(blob_data, BlobData)
        self.assertIsInstance(blob_data, Blob)

        # from_local should return BlobRef
        blob_ref = Blob.from_local(self.file)
        self.assertIsInstance(blob_ref, BlobRef)
        self.assertIsInstance(blob_ref, Blob)

        # from_file should return BlobRef
        file_io = LocalFileIO(self.file if self.file.startswith('file://') else f"file://{self.file}", Options({}))
        blob_file = Blob.from_file(file_io, self.file, 0, os.path.getsize(self.file))
        self.assertIsInstance(blob_file, BlobRef)
        self.assertIsInstance(blob_file, Blob)

        # from_http should return BlobRef
        blob_http = Blob.from_http("http://example.com/test.bin")
        self.assertIsInstance(blob_http, BlobRef)
        self.assertIsInstance(blob_http, Blob)

    def test_blob_data_convenience_methods(self):
        # Test from_bytes class method
        blob2 = BlobData.from_bytes(b"from bytes")
        self.assertEqual(blob2.to_data(), b"from bytes")

    def test_generic_row_deserializer_parse_blob(self):
        """Test GenericRowDeserializer._parse_blob method."""
        # Create test data with BLOB field
        test_blob_data = b"Test BLOB data for parsing"
        blob_data = BlobData(test_blob_data)

        # Create fields with BLOB type
        fields = [
            DataField(0, "id", AtomicType("INT")),
            DataField(1, "blob_field", AtomicType("BLOB")),
        ]

        # Create and serialize a row with blob data
        original_row = GenericRow([42, blob_data], fields, RowKind.INSERT)
        serialized_bytes = GenericRowSerializer.to_bytes(original_row)

        # Test the full deserialization process (which uses _parse_blob internally)
        deserialized_row = GenericRowDeserializer.from_bytes(serialized_bytes, fields)

        # Verify the deserialized blob
        deserialized_blob = deserialized_row.values[1]
        self.assertIsInstance(deserialized_blob, BlobData)
        self.assertEqual(deserialized_blob.to_data(), test_blob_data)

        # Test with empty blob data
        empty_blob = BlobData(b"")
        empty_row = GenericRow([1, empty_blob], fields, RowKind.INSERT)
        empty_serialized = GenericRowSerializer.to_bytes(empty_row)
        empty_deserialized = GenericRowDeserializer.from_bytes(empty_serialized, fields)

        empty_deserialized_blob = empty_deserialized.values[1]
        self.assertIsInstance(empty_deserialized_blob, BlobData)
        self.assertEqual(empty_deserialized_blob.to_data(), b"")

        # Test with binary data containing null bytes
        binary_blob_data = b"\x00\x01\x02\x03\xff\xfe\xfd"
        binary_blob = BlobData(binary_blob_data)
        binary_row = GenericRow([99, binary_blob], fields, RowKind.INSERT)
        binary_serialized = GenericRowSerializer.to_bytes(binary_row)
        binary_deserialized = GenericRowDeserializer.from_bytes(binary_serialized, fields)

        binary_deserialized_blob = binary_deserialized.values[1]
        self.assertIsInstance(binary_deserialized_blob, BlobData)
        self.assertEqual(binary_deserialized_blob.to_data(), binary_blob_data)

    def test_generic_row_deserializer_parse_blob_with_multiple_fields(self):
        """Test _parse_blob with multiple BLOB fields in a row."""
        # Create test data with multiple BLOB fields
        blob1_data = b"First BLOB data"
        blob2_data = b"Second BLOB with different content"
        blob3_data = b""  # Empty blob

        blob1 = BlobData(blob1_data)
        blob2 = BlobData(blob2_data)
        blob3 = BlobData(blob3_data)

        # Create fields with multiple BLOB types
        fields = [
            DataField(0, "id", AtomicType("INT")),
            DataField(1, "name", AtomicType("STRING")),
            DataField(2, "blob1", AtomicType("BLOB")),
            DataField(3, "blob2", AtomicType("BLOB")),
            DataField(4, "blob3", AtomicType("BLOB")),
        ]

        # Create and serialize a row with multiple blobs
        original_row = GenericRow([123, "test_row", blob1, blob2, blob3], fields, RowKind.INSERT)
        serialized_bytes = GenericRowSerializer.to_bytes(original_row)

        # Deserialize and verify all blobs
        deserialized_row = GenericRowDeserializer.from_bytes(serialized_bytes, fields)

        # Verify each blob field
        self.assertEqual(deserialized_row.values[0], 123)
        self.assertEqual(deserialized_row.values[1], "test_row")

        deserialized_blob1 = deserialized_row.values[2]
        self.assertIsInstance(deserialized_blob1, BlobData)
        self.assertEqual(deserialized_blob1.to_data(), blob1_data)

        deserialized_blob2 = deserialized_row.values[3]
        self.assertIsInstance(deserialized_blob2, BlobData)
        self.assertEqual(deserialized_blob2.to_data(), blob2_data)

        deserialized_blob3 = deserialized_row.values[4]
        self.assertIsInstance(deserialized_blob3, BlobData)
        self.assertEqual(deserialized_blob3.to_data(), blob3_data)

    def test_generic_row_deserializer_parse_blob_with_null_values(self):
        """Test _parse_blob with null BLOB values."""
        # Create fields with BLOB type
        fields = [
            DataField(0, "id", AtomicType("INT")),
            DataField(1, "blob_field", AtomicType("BLOB")),
            DataField(2, "name", AtomicType("STRING")),
        ]

        # Create row with null blob (None value)
        original_row = GenericRow([456, None, "test_with_null"], fields, RowKind.INSERT)
        serialized_bytes = GenericRowSerializer.to_bytes(original_row)

        # Deserialize and verify null blob is handled correctly
        deserialized_row = GenericRowDeserializer.from_bytes(serialized_bytes, fields)

        self.assertEqual(deserialized_row.values[0], 456)
        self.assertIsNone(deserialized_row.values[1])  # Null blob should remain None
        self.assertEqual(deserialized_row.values[2], "test_with_null")

    def test_generic_row_deserializer_parse_blob_large_data(self):
        """Test _parse_blob with large BLOB data."""
        # Create large blob data (1MB)
        large_blob_data = b"X" * (1024 * 1024)  # 1MB of 'X' characters
        large_blob = BlobData(large_blob_data)

        fields = [
            DataField(0, "id", AtomicType("INT")),
            DataField(1, "large_blob", AtomicType("BLOB")),
        ]

        # Create and serialize row with large blob
        original_row = GenericRow([789, large_blob], fields, RowKind.INSERT)
        serialized_bytes = GenericRowSerializer.to_bytes(original_row)

        # Deserialize and verify large blob
        deserialized_row = GenericRowDeserializer.from_bytes(serialized_bytes, fields)

        deserialized_large_blob = deserialized_row.values[1]
        self.assertIsInstance(deserialized_large_blob, BlobData)
        self.assertEqual(len(deserialized_large_blob.to_data()), 1024 * 1024)
        self.assertEqual(deserialized_large_blob.to_data(), large_blob_data)

    def test_blob_descriptor_creation(self):
        """Test BlobDescriptor creation and properties."""
        # Test basic creation
        descriptor = BlobDescriptor("test://example.uri", 100, 200)

        self.assertEqual(descriptor.uri, "test://example.uri")
        self.assertEqual(descriptor.offset, 100)
        self.assertEqual(descriptor.length, 200)
        self.assertEqual(descriptor.version, BlobDescriptor.CURRENT_VERSION)

    def test_blob_descriptor_creation_without_version_arg(self):
        """Test BlobDescriptor creation without explicit version argument."""
        descriptor = BlobDescriptor("test://example.uri", 50, 150)

        self.assertEqual(descriptor.uri, "test://example.uri")
        self.assertEqual(descriptor.offset, 50)
        self.assertEqual(descriptor.length, 150)
        self.assertEqual(descriptor.version, 2)

    def test_blob_descriptor_serialization_deserialization(self):
        """Test BlobDescriptor serialization and deserialization."""
        # Test with various URIs and parameters
        test_cases = [
            ("file:///path/to/file.bin", 0, -1),
            ("https://example.com/data.blob", 1024, 2048),
            ("s3://bucket/key", 0, 1000000),
            ("test://simple", 42, 84),
        ]

        for uri, offset, length in test_cases:
            with self.subTest(uri=uri, offset=offset, length=length):
                # Create original descriptor
                original = BlobDescriptor(uri, offset, length)

                # Serialize
                serialized = original.serialize()
                self.assertIsInstance(serialized, bytes)
                self.assertGreater(len(serialized), 0)

                # Deserialize
                deserialized = BlobDescriptor.deserialize(serialized)

                # Verify equality
                self.assertEqual(deserialized, original)
                self.assertEqual(deserialized.uri, uri)
                self.assertEqual(deserialized.offset, offset)
                self.assertEqual(deserialized.length, length)
                self.assertEqual(deserialized.version, BlobDescriptor.CURRENT_VERSION)

    def test_blob_descriptor_serialization_with_unicode(self):
        """Test BlobDescriptor serialization with Unicode characters."""
        # Test with Unicode characters in URI
        unicode_uri = "file:///测试/文件.bin"
        descriptor = BlobDescriptor(unicode_uri, 0, 100)

        # Serialize and deserialize
        serialized = descriptor.serialize()
        deserialized = BlobDescriptor.deserialize(serialized)

        # Verify Unicode is preserved
        self.assertEqual(deserialized.uri, unicode_uri)
        self.assertEqual(deserialized, descriptor)

    def test_blob_descriptor_deserialization_invalid_data(self):
        """Test BlobDescriptor deserialization with invalid data."""
        # Test with too short data
        with self.assertRaises(ValueError) as context:
            BlobDescriptor.deserialize(b"sho")
        self.assertIn("too short", str(context.exception))

        # Test with unsupported version (> current version)
        valid_descriptor = BlobDescriptor("test://uri", 0, 100)
        valid_data = bytearray(valid_descriptor.serialize())
        valid_data[0] = 3  # Set unsupported version

        with self.assertRaises(ValueError) as context:
            BlobDescriptor.deserialize(bytes(valid_data))
        self.assertIn("less than or equal to 2, but found 3", str(context.exception))

        # Test with invalid magic for version 2 descriptor
        invalid_magic_data = bytearray(valid_descriptor.serialize())
        invalid_magic_data[1:9] = b"\x00" * 8
        with self.assertRaises(ValueError) as context:
            BlobDescriptor.deserialize(bytes(invalid_magic_data))
        self.assertIn("missing magic header", str(context.exception))

        # Test with incomplete data (missing URI bytes)
        incomplete_data = b'\x01\x00\x00\x00\x10'  # Version 1, URI length 16, but no URI bytes
        with self.assertRaises(ValueError) as context:
            BlobDescriptor.deserialize(incomplete_data)
        self.assertIn("URI length exceeds data size", str(context.exception))

        # Java reads uri length as a signed int and rejects negatives.
        negative_uri = bytearray(valid_descriptor.serialize())
        struct.pack_into('<i', negative_uri, 1 + 8, -1)
        with self.assertRaises(ValueError) as context:
            BlobDescriptor.deserialize(bytes(negative_uri))
        self.assertIn("negative URI length", str(context.exception))
        self.assertIsNone(BlobDescriptor.parse_if_serialized(bytes(negative_uri)))

    def test_blob_descriptor_equality_and_hashing(self):
        """Test BlobDescriptor equality and hashing."""
        # Create identical descriptors
        desc1 = BlobDescriptor("test://uri", 100, 200)
        desc2 = BlobDescriptor("test://uri", 100, 200)
        desc3 = BlobDescriptor("test://uri", 100, 201)  # Different length
        desc4 = BlobDescriptor("test://other", 100, 200)  # Different URI

        # Test equality
        self.assertEqual(desc1, desc2)
        self.assertNotEqual(desc1, desc3)
        self.assertNotEqual(desc1, desc4)
        self.assertNotEqual(desc1, None)
        self.assertNotEqual(desc1, "not a descriptor")

        # Test hashing
        self.assertEqual(hash(desc1), hash(desc2))
        # Hash should be different for different descriptors (though not guaranteed)
        self.assertNotEqual(hash(desc1), hash(desc3))
        self.assertNotEqual(hash(desc1), hash(desc4))

    def test_blob_descriptor_string_representation(self):
        """Test BlobDescriptor string representation."""
        descriptor = BlobDescriptor("test://example.uri", 42, 84)

        str_repr = str(descriptor)
        self.assertIn("test://example.uri", str_repr)
        self.assertIn("42", str_repr)
        self.assertIn("84", str_repr)
        self.assertIn("BlobDescriptor", str_repr)

        # __repr__ should be the same as __str__
        self.assertEqual(str_repr, repr(descriptor))

    def test_blob_descriptor_version_handling(self):
        """Test BlobDescriptor version handling."""
        # Test current version
        descriptor = BlobDescriptor("test://uri", 0, 100)
        self.assertEqual(descriptor.version, BlobDescriptor.CURRENT_VERSION)

        # Serialize and deserialize should preserve version
        serialized = descriptor.serialize()
        deserialized = BlobDescriptor.deserialize(serialized)
        self.assertEqual(deserialized.version, 2)

        # v1 payloads should remain deserializable for compatibility
        uri = b"test://uri"
        serialized_v1 = (
            bytes([1])
            + struct.pack('<I', len(uri))
            + uri
            + struct.pack('<q', 0)
            + struct.pack('<q', 100)
        )
        deserialized_v1 = BlobDescriptor.deserialize(serialized_v1)
        self.assertEqual(deserialized_v1.version, 1)
        self.assertEqual(deserialized_v1.uri, "test://uri")
        self.assertEqual(deserialized_v1.offset, 0)
        self.assertEqual(deserialized_v1.length, 100)

    def test_blob_descriptor_edge_cases(self):
        """Test BlobDescriptor with edge cases."""
        # Test with empty URI
        empty_uri_desc = BlobDescriptor("", 0, 0)
        serialized = empty_uri_desc.serialize()
        deserialized = BlobDescriptor.deserialize(serialized)
        self.assertEqual(deserialized.uri, "")

        # Test with very long URI
        long_uri = "file://" + "a" * 1000 + "/file.bin"
        long_uri_desc = BlobDescriptor(long_uri, 0, 1000000)
        serialized = long_uri_desc.serialize()
        deserialized = BlobDescriptor.deserialize(serialized)
        self.assertEqual(deserialized.uri, long_uri)

        # Test with negative values
        negative_desc = BlobDescriptor("test://uri", -1, -1)
        serialized = negative_desc.serialize()
        deserialized = BlobDescriptor.deserialize(serialized)
        self.assertEqual(deserialized.offset, -1)
        self.assertEqual(deserialized.length, -1)

    def test_blob_descriptor_with_blob_ref(self):
        """Test BlobDescriptor integration with BlobRef."""
        # Create a descriptor
        descriptor = BlobDescriptor(self.file, 0, -1)

        # Create BlobRef from descriptor
        blob_ref = Blob.from_local(self.file)

        # Verify descriptor is preserved
        returned_descriptor = blob_ref.to_descriptor()
        self.assertEqual(returned_descriptor, descriptor)

        # Verify data can be read through BlobRef
        data = blob_ref.to_data()
        self.assertEqual(data, b"test data")

    def test_blob_descriptor_serialization_format(self):
        """Test BlobDescriptor serialization format details."""
        descriptor = BlobDescriptor("test", 12345, 67890)
        serialized = descriptor.serialize()

        # Check that serialized data starts with version byte
        self.assertEqual(serialized[0], BlobDescriptor.CURRENT_VERSION)

        # Check minimum length (version + magic + uri_length + uri + offset + length)
        # 1 + 8 + 4 + len("test") + 8 + 8 = 33 bytes
        self.assertEqual(len(serialized), 33)

        # Verify round-trip consistency
        deserialized = BlobDescriptor.deserialize(serialized)
        re_serialized = deserialized.serialize()
        self.assertEqual(serialized, re_serialized)

    def test_blob_descriptor_detection(self):
        import struct

        descriptor_v2 = BlobDescriptor("test://uri", 1, 2)
        uri = b"test://uri"
        descriptor_v1_bytes = (
            bytes([1])
            + struct.pack('<I', len(uri))
            + uri
            + struct.pack('<q', 1)
            + struct.pack('<q', 2)
        )
        random_bytes = b"not-a-descriptor"
        fake_v1_prefix = b"\x01not-a-descriptor"
        # v1-shaped inline payload: passes len/version/uri-length checks but fails
        # exact total-length match, so it must not be parsed as a descriptor.
        v1_shaped_inline = (
            bytes([1])
            + struct.pack('<I', 5)
            + b"hello"
            + struct.pack('<q', 0)
            + struct.pack('<q', 5)
            + b"\xff"
        )
        v2_magic_only = bytes([2]) + struct.pack('<Q', BlobDescriptor.MAGIC)

        self.assertTrue(BlobDescriptor.is_blob_descriptor(descriptor_v2.serialize()))
        # v1 descriptors are supported for deserialization, but detection only checks v2 magic.
        self.assertFalse(BlobDescriptor.is_blob_descriptor(descriptor_v1_bytes))
        self.assertTrue(BlobDescriptor.is_blob_descriptor(v2_magic_only))
        self.assertFalse(BlobDescriptor.is_blob_descriptor(random_bytes))
        self.assertFalse(BlobDescriptor.is_blob_descriptor(fake_v1_prefix))
        self.assertFalse(BlobDescriptor.is_blob_descriptor(b"tiny"))

        self.assertIsNotNone(BlobDescriptor.parse_if_serialized(descriptor_v1_bytes))
        self.assertIsNotNone(BlobDescriptor.parse_if_serialized(descriptor_v2.serialize()))
        self.assertIsNone(BlobDescriptor.parse_if_serialized(random_bytes))
        self.assertIsNone(BlobDescriptor.parse_if_serialized(fake_v1_prefix))
        self.assertIsNone(BlobDescriptor.parse_if_serialized(v1_shaped_inline))
        self.assertIsNone(BlobDescriptor.parse_if_serialized(b"tiny"))

        video = VideoFrameDescriptor("file:///v.mp4", 0, 10, 2)
        video_bytes = video.serialize()
        self.assertEqual(video_bytes, BlobDescriptor.deserialize(video_bytes).serialize())
        self.assertEqual(video, BlobDescriptor.parse_if_serialized(video_bytes))
        self.assertEqual(video, BlobDescriptorSerde.parse_if_serialized(video_bytes))
        self.assertIsNone(BlobDescriptor.parse_if_serialized(video_bytes + b"x"))

    def test_from_descriptor_bytes_rejects_non_descriptor_bytes(self):
        with self.assertRaises(ValueError) as ctx:
            Blob.from_descriptor_bytes(b"hello blob", file_io=LocalFileIO())
        self.assertIn("Expected BlobDescriptor bytes", str(ctx.exception))

    def test_from_descriptor_bytes_accepts_v1_descriptor_with_trailing_bytes(self):
        uri = b"file:///tmp/blob.bin"
        serialized_v1 = (
            bytes([1])
            + struct.pack('<I', len(uri))
            + uri
            + struct.pack('<q', 0)
            + struct.pack('<q', 10)
        )
        padded = serialized_v1 + b"extra"
        blob = Blob.from_descriptor_bytes(padded, file_io=LocalFileIO())
        self.assertIsInstance(blob, BlobRef)
        self.assertEqual(blob.to_descriptor().uri, "file:///tmp/blob.bin")

    def test_from_descriptor_bytes_accepts_v2_descriptor_with_trailing_bytes(self):
        descriptor = BlobDescriptor("file:///tmp/blob.bin", 0, 10)
        padded = descriptor.serialize() + b"extra"
        blob = Blob.from_descriptor_bytes(padded, file_io=LocalFileIO())
        self.assertIsInstance(blob, BlobRef)
        self.assertEqual(blob.to_descriptor().uri, descriptor.uri)

    def test_from_bytes_allow_blob_data_false_rejects_raw_bytes(self):
        with self.assertRaises(ValueError) as ctx:
            Blob.from_bytes(b"hello blob", allow_blob_data=False)
        self.assertIn("Expected BlobDescriptor bytes", str(ctx.exception))
        self.assertIn("allow_blob_data=False", str(ctx.exception))

    def test_from_bytes_allow_blob_data_false_requires_file_io_for_valid_descriptor(self):
        descriptor = BlobDescriptor("file:///tmp/blob.bin", 0, 10)
        with self.assertRaises(ValueError) as ctx:
            Blob.from_bytes(descriptor.serialize(), allow_blob_data=False)
        self.assertIn("file_io is required", str(ctx.exception))
        self.assertNotIn("allow_blob_data=False", str(ctx.exception))

    def test_from_bytes_allow_blob_data_false_accepts_v1_descriptor(self):
        data = b"actual blob content"
        with tempfile.TemporaryDirectory() as tmp_dir:
            blob_path = os.path.join(tmp_dir, "blob.bin")
            with open(blob_path, 'wb') as f:
                f.write(data)
            uri = blob_path.encode('utf-8')
            serialized_v1 = (
                bytes([1])
                + struct.pack('<I', len(uri))
                + uri
                + struct.pack('<q', 0)
                + struct.pack('<q', len(data))
            )
            file_io = FileIO.get(f"file://{tmp_dir}", {})
            blob = Blob.from_bytes(serialized_v1, file_io=file_io, allow_blob_data=False)
            self.assertIsInstance(blob, BlobRef)
            self.assertEqual(blob.to_data(), data)

    def test_from_descriptor_bytes_with_v1_descriptor_bytes(self):
        data = b"actual blob content"
        with tempfile.TemporaryDirectory() as tmp_dir:
            blob_path = os.path.join(tmp_dir, "blob.bin")
            with open(blob_path, 'wb') as f:
                f.write(data)
            uri = blob_path.encode('utf-8')
            serialized_v1 = (
                bytes([1])
                + struct.pack('<I', len(uri))
                + uri
                + struct.pack('<q', 0)
                + struct.pack('<q', len(data))
            )
            file_io = FileIO.get(f"file://{tmp_dir}", {})
            blob = Blob.from_descriptor_bytes(serialized_v1, file_io)
            self.assertIsInstance(blob, BlobRef)
            self.assertEqual(blob.to_data(), data)

    def test_from_bytes_does_not_misparse_v1_shaped_inline_payload(self):
        # Exact-length inline bytes that match the v1 descriptor wire layout must
        # stay as BlobData when parsed via the heuristic from_bytes entry point.
        v1_shaped_inline = (
            bytes([1])
            + struct.pack('<I', 5)
            + b"hello"
            + struct.pack('<q', 0)
            + struct.pack('<q', 5)
        )
        blob = Blob.from_bytes(v1_shaped_inline)
        self.assertIsInstance(blob, BlobData)
        self.assertEqual(blob.to_data(), v1_shaped_inline)

    def test_blob_descriptor_serialize_uses_current_version(self):
        uri = b"file:///tmp/blob.bin"
        serialized_v1 = (
            bytes([1])
            + struct.pack('<I', len(uri))
            + uri
            + struct.pack('<q', 0)
            + struct.pack('<q', 10)
        )
        descriptor = BlobDescriptor.deserialize(serialized_v1)
        self.assertEqual(descriptor.version, 1)

        serialized = descriptor.serialize()
        self.assertEqual(serialized[0], BlobDescriptor.CURRENT_VERSION)
        self.assertTrue(BlobDescriptor.is_blob_descriptor(serialized))
        self.assertEqual(
            BlobDescriptor.deserialize(serialized),
            BlobDescriptor("file:///tmp/blob.bin", 0, 10),
        )

    def test_blob_descriptor_fields_uses_java_fallback_key(self):
        from pypaimon.common.options.core_options import CoreOptions

        legacy_only = CoreOptions(
            Options({"blob.stored-descriptor-fields": "legacy_col"}))
        self.assertEqual({'legacy_col'}, legacy_only.blob_descriptor_fields())

        canonical_wins = CoreOptions(Options({
            "blob-descriptor-field": "canon",
            "blob.stored-descriptor-fields": "legacy_col",
        }))
        self.assertEqual({"canon"}, canonical_wins.blob_descriptor_fields())

        blank_canonical = CoreOptions(Options({
            "blob-descriptor-field": "",
            "blob.stored-descriptor-fields": "legacy_col",
        }))
        self.assertEqual(set(), blank_canonical.blob_descriptor_fields())

    def test_dedicated_writer_accepts_java_descriptor_prefixes(self):
        from pypaimon.execution.python.write.writer.dedicated_format_writer import (
            DedicatedFormatWriter)

        uri = b"file:///tmp/blob.bin"
        v1 = (
            bytes([1])
            + struct.pack('<I', len(uri))
            + uri
            + struct.pack('<q', 0)
            + struct.pack('<q', 10)
        )
        writer = object.__new__(DedicatedFormatWriter)
        writer.blob_inline_fields = {'payload'}
        writer.blob_descriptor_fields = {'payload'}
        writer.blob_view_fields = set()
        v2 = BlobDescriptor("file:///tmp/blob.bin", 0, 10).serialize()
        writer._validate_inline_stored_fields_input(
            pa.RecordBatch.from_arrays(
                [pa.array([v2], type=pa.large_binary())], names=['payload']))
        writer._validate_inline_stored_fields_input(
            pa.RecordBatch.from_arrays(
                [pa.array([v1], type=pa.large_binary())], names=['payload']))

        # Java's known-descriptor parser accepts padding and the older
        # no-magic layout. Do not apply heuristic exact-length detection here.
        v0 = bytes([0]) + v1[1:]
        for value in (v0, v1 + b"x", v2 + b"padding"):
            writer._validate_inline_stored_fields_input(
                pa.RecordBatch.from_arrays(
                    [pa.array([value], type=pa.large_binary())], names=['payload']))

        v3 = bytes([3]) + v2[1:]
        with self.assertRaisesRegex(ValueError, "serialized BlobDescriptor"):
            writer._validate_inline_stored_fields_input(
                pa.RecordBatch.from_arrays(
                    [pa.array([v3], type=pa.large_binary())], names=['payload']))

        # write_row() keeps raw bytes from _normal_row_value(); the same
        # validator must accept exact v1 and reject padding.
        self.assertEqual(writer._normal_row_value("payload", v1), v1)
        writer._validate_inline_stored_fields_input(
            pa.RecordBatch.from_arrays(
                [pa.array([v1], type=pa.large_binary())], names=["payload"]))

        video_bytes = VideoFrameDescriptor("file:///v.mp4", 0, 10, 2).serialize()
        writer._validate_inline_stored_fields_input(
            pa.RecordBatch.from_arrays(
                [pa.array([video_bytes], type=pa.large_binary())], names=["payload"]))
        with self.assertRaisesRegex(ValueError, "serialized"):
            writer._validate_inline_stored_fields_input(
                pa.RecordBatch.from_arrays(
                    [pa.array([video_bytes + b"x"], type=pa.large_binary())],
                    names=["payload"]))

    def test_offset_row_get_blob_uses_table_file_io(self):
        from pypaimon.table.row.offset_row import OffsetRow

        data = b"row table blob"
        descriptor = BlobDescriptor("file-backed/row.bin", 0, len(data))
        file_io = self._token_aware_file_io(data)
        row = OffsetRow(
            (descriptor.serialize(),), 0, 1,
            file_io=file_io,
            blob_field_indices=[0],
            descriptor_field_indices=[0],
        )
        blob = row.get_blob(0)
        self.assertIsInstance(blob, BlobRef)
        self.assertEqual(blob.to_data(), data)
        self.assertEqual(file_io.opened_paths, [descriptor.uri])

        file_io = self._token_aware_file_io(data)
        row = OffsetRow(
            (descriptor.serialize(),), 0, 1,
            file_io=file_io,
            blob_field_indices=[0],
        )
        blob = row.get_blob(0)
        self.assertIsInstance(blob, BlobRef)
        self.assertEqual(blob.to_data(), data)
        self.assertEqual(file_io.opened_paths, [descriptor.uri])

    def test_blob_inline_convert_reader_uses_table_file_io(self):
        from typing import Optional

        from pyarrow import RecordBatch

        from pypaimon.common.options import Options
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.execution.python.read.reader.blob_descriptor_convert_reader import (BlobInlineConvertReader)
        from pypaimon.read.reader.iface.record_batch_reader import RecordBatchReader

        data = b"convert table blob"
        descriptor = BlobDescriptor("file-backed/convert.bin", 0, len(data))
        file_io = self._token_aware_file_io(data)
        batch = RecordBatch.from_arrays(
            [pa.array([descriptor.serialize()], type=pa.large_binary())],
            names=["payload"],
        )

        class _InnerReader(RecordBatchReader):
            def __init__(self):
                self.file_io = file_io
                self._batch = batch
                self._done = False

            def read_arrow_batch(self) -> Optional[RecordBatch]:
                if self._done:
                    return None
                self._done = True
                return self._batch

            def close(self):
                pass

        class _CatalogEnvironment:
            catalog_loader = None

        class _Table:
            options = CoreOptions(Options({
                "blob-as-descriptor": "false",
                "blob-descriptor-field": "payload",
            }))
            catalog_environment = _CatalogEnvironment()

        table = _Table()
        table.file_io = file_io
        reader = BlobInlineConvertReader(_InnerReader(), table)
        result = reader.read_arrow_batch()
        self.assertEqual(result.column("payload").to_pylist(), [data])
        self.assertEqual(file_io.opened_paths, [descriptor.uri])
        reader.close()

    def test_offset_row_get_blob_video_frame_descriptor_bytes(self):
        from pypaimon.table.row.offset_row import OffsetRow

        data = b"video-frame-payload"
        descriptor = VideoFrameDescriptor(
            "file-backed/video.mp4", 0, len(data), 2)
        file_io = self._token_aware_file_io(data)
        row = OffsetRow(
            (descriptor.serialize(),), 0, 1,
            file_io=file_io,
            blob_field_indices=[0],
            descriptor_field_indices=[0],
        )
        blob = row.get_blob(0)
        self.assertIsInstance(blob, BlobRef)
        self.assertEqual(blob.to_descriptor(), descriptor)
        self.assertEqual(blob.to_data(), data)
        self.assertEqual(file_io.opened_paths, [descriptor.uri])

    def test_blob_inline_convert_reader_resolves_video_frame_descriptor(self):
        from typing import Optional

        from pyarrow import RecordBatch

        from pypaimon.common.options import Options
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.execution.python.read.reader.blob_descriptor_convert_reader import (BlobInlineConvertReader)
        from pypaimon.read.reader.iface.record_batch_reader import (
            RecordBatchReader)

        data = b"convert video blob"
        descriptor = VideoFrameDescriptor(
            "file-backed/convert.mp4", 0, len(data), 2)
        file_io = self._token_aware_file_io(data)
        batch = RecordBatch.from_arrays(
            [pa.array([descriptor.serialize()], type=pa.large_binary())],
            names=["payload"],
        )

        class _InnerReader(RecordBatchReader):
            def __init__(self):
                self.file_io = file_io
                self._batch = batch
                self._done = False

            def read_arrow_batch(self) -> Optional[RecordBatch]:
                if self._done:
                    return None
                self._done = True
                return self._batch

            def close(self):
                pass

        class _CatalogEnvironment:
            catalog_loader = None

        class _Table:
            options = CoreOptions(Options({
                "blob-as-descriptor": "false",
                "blob-descriptor-field": "payload",
            }))
            catalog_environment = _CatalogEnvironment()

        table = _Table()
        table.file_io = file_io
        reader = BlobInlineConvertReader(_InnerReader(), table)
        result = reader.read_arrow_batch()
        self.assertEqual(result.column("payload").to_pylist(), [data])
        self.assertEqual(file_io.opened_paths, [descriptor.uri])
        reader.close()

    def test_read_blobs_concurrent_preserves_blob_ref_readers(self):
        from unittest.mock import MagicMock

        from pypaimon.common.file_io import FileIO
        from pypaimon.common.uri_reader import FileUriReader, UriReader

        shared_uri = "s3://shared/blob"
        descriptor = BlobDescriptor(shared_uri, 0, 4)
        source_a = MagicMock()
        source_b = MagicMock()
        source_a.read_ranges_coalesced.return_value = [b"AAAA"]
        source_b.read_ranges_coalesced.return_value = [b"BBBB"]

        class MemoryUriReader(UriReader):
            def __init__(self):
                self.opened = []

            def new_input_stream(self, uri):
                self.opened.append(uri)
                return io.BytesIO(b"HTTP")

        http_uri = "https://example.com/blob"
        http_reader = MemoryUriReader()

        class _BlobRefSubclass(BlobRef):
            def new_input_stream(self):
                return io.BytesIO(b"SUBC")

        subclass_reader = FileUriReader(MagicMock())
        blobs = [
            BlobRef(FileUriReader(source_a), descriptor),
            BlobRef(FileUriReader(source_b), descriptor),
            BlobRef(http_reader, BlobDescriptor(http_uri, 0, 4)),
            _BlobRefSubclass(subclass_reader, descriptor),
        ]
        target_file_io = MagicMock()

        result = FileIO.read_blobs_concurrent(target_file_io, blobs, 4)

        self.assertEqual(result, [b"AAAA", b"BBBB", b"HTTP", b"SUBC"])
        source_a.read_ranges_coalesced.assert_called_once_with(
            [(shared_uri, 0, 4)], 4)
        source_b.read_ranges_coalesced.assert_called_once_with(
            [(shared_uri, 0, 4)], 4)
        target_file_io.read_ranges_coalesced.assert_not_called()
        subclass_reader.file_io.read_ranges_coalesced.assert_not_called()
        self.assertEqual(http_reader.opened, [http_uri])

    def test_deferred_blob_resolve_reader_uses_table_file_io(self):
        from typing import Optional

        from pypaimon.execution.python.read.reader.deferred_blob_resolve_reader import (DeferredBlobResolveReader)
        from pypaimon.read.reader.iface.record_batch_reader import RecordBatchReader

        data = b"deferred table blob"
        descriptor = BlobDescriptor("file-backed/blob.bin", 0, len(data))

        class FailingFactory:
            def create(self, uri):
                raise AssertionError(
                    "dedicated blob resolve should use table FileIO")

        class FileBackedIO:
            def __init__(self):
                self.uri_reader_factory = FailingFactory()
                self.opened_paths = []

            def read_blobs_concurrent(self, blobs, parallelism):
                return [blob.to_data() if blob is not None else None for blob in blobs]

            def new_input_stream(self, path):
                self.opened_paths.append(path)
                return io.BytesIO(data)

        file_io = FileBackedIO()
        batch = pa.RecordBatch.from_arrays(
            [pa.array([descriptor.serialize()], type=pa.large_binary())],
            names=["payload"],
        )

        class _InnerReader(RecordBatchReader):
            def __init__(self):
                self._done = False

            def read_arrow_batch(self) -> Optional[pa.RecordBatch]:
                if self._done:
                    return None
                self._done = True
                return batch

            def close(self):
                pass

        reader = DeferredBlobResolveReader(_InnerReader(), file_io, ["payload"])
        result = reader.read_arrow_batch()
        self.assertEqual(result.column("payload").to_pylist(), [data])
        self.assertEqual(file_io.opened_paths, [descriptor.uri])
        reader.close()

    def test_offset_row_get_blob_v1_descriptor_bytes(self):
        from pypaimon.table.row.offset_row import OffsetRow

        data = b"row-level blob payload"
        with tempfile.TemporaryDirectory() as tmp_dir:
            blob_path = os.path.join(tmp_dir, "blob.bin")
            with open(blob_path, 'wb') as f:
                f.write(data)
            uri = blob_path.encode('utf-8')
            serialized_v1 = (
                bytes([1])
                + struct.pack('<I', len(uri))
                + uri
                + struct.pack('<q', 0)
                + struct.pack('<q', len(data))
            )
            file_io = FileIO.get(f"file://{tmp_dir}", {})
            row = OffsetRow(
                (serialized_v1,), 0, 1, file_io=file_io,
                blob_field_indices=[0], descriptor_field_indices=[0])
            blob = row.get_blob(0)
            self.assertIsInstance(blob, BlobRef)
            self.assertEqual(blob.to_data(), data)

    def test_descriptor_field_indices_for_table_includes_blob_view_fields(self):
        from pypaimon.common.options import Options
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.read.reader.field_indices import descriptor_field_indices_for_table
        from pypaimon.schema.data_types import AtomicType, DataField

        class _Table:
            options = CoreOptions(Options({
                "blob-as-descriptor": "true",
                "blob-descriptor-field": "desc_col",
                "blob-view-field": "view_col",
            }))

        fields = [
            DataField(0, "desc_col", AtomicType("BYTES")),
            DataField(1, "view_col", AtomicType("BYTES")),
            DataField(2, "payload", AtomicType("BYTES")),
        ]
        self.assertEqual(descriptor_field_indices_for_table(_Table(), fields), {0, 1})

    def test_descriptor_field_indices_include_descriptor_fields_without_blob_as_descriptor(self):
        from pypaimon.common.options import Options
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.read.reader.field_indices import descriptor_field_indices_for_table
        from pypaimon.schema.data_types import AtomicType, DataField

        class _Table:
            options = CoreOptions(Options({
                "blob-as-descriptor": "false",
                "blob-descriptor-field": "desc_col",
                "blob-view-field": "view_col",
            }))

        fields = [
            DataField(0, "desc_col", AtomicType("BYTES")),
            DataField(1, "view_col", AtomicType("BYTES")),
        ]
        self.assertEqual(descriptor_field_indices_for_table(_Table(), fields), {0})

    def test_offset_row_get_blob_v1_descriptor_without_blob_as_descriptor(self):
        from pypaimon.common.options import Options
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.read.reader.field_indices import descriptor_field_indices_for_table
        from pypaimon.schema.data_types import AtomicType, DataField
        from pypaimon.table.row.offset_row import OffsetRow

        data = b"inline descriptor payload"
        with tempfile.TemporaryDirectory() as tmp_dir:
            blob_path = os.path.join(tmp_dir, "blob.bin")
            with open(blob_path, 'wb') as f:
                f.write(data)
            uri = blob_path.encode('utf-8')
            serialized_v1 = (
                bytes([1])
                + struct.pack('<I', len(uri))
                + uri
                + struct.pack('<q', 0)
                + struct.pack('<q', len(data))
            )

            class _Table:
                options = CoreOptions(Options({
                    "blob-as-descriptor": "false",
                    "blob-descriptor-field": "payload",
                }))

            fields = [DataField(0, "payload", AtomicType("BYTES"))]
            descriptor_indices = descriptor_field_indices_for_table(_Table(), fields)
            file_io = FileIO.get(f"file://{tmp_dir}", {})
            row = OffsetRow(
                (serialized_v1,), 0, 1, file_io=file_io,
                blob_field_indices=[0],
                descriptor_field_indices=descriptor_indices)
            blob = row.get_blob(0)
            self.assertIsInstance(blob, BlobRef)
            self.assertEqual(blob.to_data(), data)

    def test_offset_row_get_blob_v1_descriptor_with_trailing_padding(self):
        from pypaimon.table.row.offset_row import OffsetRow

        data = b"row-level blob payload"
        with tempfile.TemporaryDirectory() as tmp_dir:
            blob_path = os.path.join(tmp_dir, "blob.bin")
            with open(blob_path, 'wb') as f:
                f.write(data)
            uri = blob_path.encode('utf-8')
            serialized_v1 = (
                bytes([1])
                + struct.pack('<I', len(uri))
                + uri
                + struct.pack('<q', 0)
                + struct.pack('<q', len(data))
                + b"padding"
            )
            file_io = FileIO.get(f"file://{tmp_dir}", {})
            row = OffsetRow(
                (serialized_v1,), 0, 1, file_io=file_io,
                blob_field_indices=[0], descriptor_field_indices=[0])
            blob = row.get_blob(0)
            self.assertIsInstance(blob, BlobRef)
            self.assertEqual(blob.to_data(), data)

    def test_offset_row_get_blob_materialized_descriptor_payload(self):
        from pypaimon.table.row.blob import BlobData
        from pypaimon.table.row.offset_row import OffsetRow

        payload = b"already materialized payload"
        row = OffsetRow(
            (payload,), 0, 1,
            blob_field_indices=[0],
            descriptor_field_indices=set(),
        )
        blob = row.get_blob(0)
        self.assertIsInstance(blob, BlobData)
        self.assertEqual(blob.to_data(), payload)

    def test_offset_row_get_blob_descriptor_field_rejects_truncated_bytes(self):
        from pypaimon.table.row.offset_row import OffsetRow

        truncated_v1 = bytes([1]) + struct.pack('<I', 5) + b"hel"
        row = OffsetRow(
            (truncated_v1,), 0, 1,
            blob_field_indices=[0],
            descriptor_field_indices=[0],
        )
        with self.assertRaises(ValueError):
            row.get_blob(0)

    def test_blob_inline_convert_reader_clears_descriptor_indices_after_materialize(self):
        from typing import Optional

        from pyarrow import RecordBatch

        from pypaimon.common.options import Options
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.execution.python.read.reader.blob_descriptor_convert_reader import (BlobInlineConvertReader)
        from pypaimon.read.reader.iface.record_batch_reader import RecordBatchReader
        from pypaimon.table.row.blob import BlobData

        v1_shaped_inline = (
            bytes([1])
            + struct.pack('<I', 5)
            + b"hello"
            + struct.pack('<q', 0)
            + struct.pack('<q', 5)
        )

        with tempfile.TemporaryDirectory() as tmp_dir:
            blob_path = os.path.join(tmp_dir, "blob.bin")
            with open(blob_path, 'wb') as f:
                f.write(v1_shaped_inline)
            uri = blob_path.encode('utf-8')
            serialized_v1 = (
                bytes([1])
                + struct.pack('<I', len(uri))
                + uri
                + struct.pack('<q', 0)
                + struct.pack('<q', len(v1_shaped_inline))
            )
            file_io = FileIO.get(f"file://{tmp_dir}", {})
            batch = RecordBatch.from_arrays(
                [pa.array([serialized_v1], type=pa.large_binary())],
                names=["payload"],
            )

            class _InnerReader(RecordBatchReader):
                def __init__(self):
                    self.file_io = file_io
                    self.blob_field_indices = {0}
                    self.descriptor_field_indices = {0}
                    self._batch = batch
                    self._done = False

                def read_arrow_batch(self) -> Optional[RecordBatch]:
                    if self._done:
                        return None
                    self._done = True
                    return self._batch

                def close(self):
                    pass

            class _CatalogEnvironment:
                catalog_loader = None

            class _Table:
                options = CoreOptions(Options({
                    "blob-as-descriptor": "false",
                    "blob-descriptor-field": "payload",
                }))
                catalog_environment = _CatalogEnvironment()

            table = _Table()
            table.file_io = file_io
            inner = _InnerReader()
            reader = BlobInlineConvertReader(inner, table)
            self.assertEqual(reader.descriptor_field_indices, set())

            row_iter = reader.read_batch()
            self.assertIsNotNone(row_iter)
            row = row_iter.next()
            self.assertIsNotNone(row)
            blob = row.get_blob(0)
            self.assertIsInstance(blob, BlobData)
            self.assertEqual(blob.to_data(), v1_shaped_inline)
            reader.close()

    def test_inline_materialized_payloads_preserve_reference_headers(self):
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.execution.python.read.reader.auth_masking_reader import (
            BatchToRecordReaderAdapter, ColumnProjectReader)
        from pypaimon.execution.python.read.reader.blob_descriptor_convert_reader import (
            BlobInlineConvertReader)
        from pypaimon.read.reader.iface.record_batch_reader import RecordBatchReader

        with tempfile.TemporaryDirectory() as directory:
            file_io = LocalFileIO.create()
            target = Path(directory) / 'target'
            target.write_bytes(b'wrong payload')
            payloads = [BlobViewStruct('db.payload', 7, 42).serialize(),
                        BlobDescriptor(str(target), 0, target.stat().st_size).serialize()]
            fields = [DataField(0, 'id', AtomicType('INT')), DataField(1, 'payload', AtomicType('BLOB'))]
            for kind in ('descriptor', 'view'):
                for payload in payloads:
                    with self.subTest(kind=kind, payload=payload):
                        source = Path(directory) / 'source'
                        source.write_bytes(payload)
                        descriptor = BlobDescriptor(str(source), 0, len(payload))
                        value = (descriptor.serialize() if kind == 'descriptor'
                                 else BlobViewStruct('db.source', 1, 2).serialize())
                        batch = pa.RecordBatch.from_arrays(
                            [pa.array(['-D']), pa.array([1]),
                             pa.array([value], type=pa.large_binary())], names=['_row_kind', 'id', 'payload'])

                        class InnerReader(RecordBatchReader):
                            def __init__(self):
                                self.file_io = file_io
                                self.blob_field_indices = {1}
                                self.descriptor_field_indices = {1}
                                self.batch = batch

                            def read_arrow_batch(self):
                                result, self.batch = self.batch, None
                                return result

                            def close(self):
                                pass

                        table = MagicMock()
                        table.file_io = file_io
                        table.options = CoreOptions(Options({
                            'blob-as-descriptor': 'false', 'blob-%s-field' % kind: 'payload'}))
                        reader = BlobInlineConvertReader(
                            InnerReader(), table, field_names=[field.name for field in fields])
                        if kind == 'view':
                            lookup = MagicMock()
                            lookup.resolve_to_null.return_value = False
                            lookup.resolve_blob.return_value = Blob.from_bytes(descriptor.serialize(), file_io)
                            reader._blob_view_lookup = lookup
                            reader._prescan_done = True
                        projected = ColumnProjectReader(reader, ['payload', 'id'], fields)
                        rows = BatchToRecordReaderAdapter(projected)
                        row = rows.read_batch().next()
                        self.assertEqual(row.get_row_kind(), RowKind.DELETE)
                        self.assertIsInstance(row.get_blob(0), BlobData)
                        self.assertEqual(row.get_blob(0).to_data(), payload)
                        rows.close()

    def test_wrap_record_reader_propagates_blob_metadata_for_get_blob(self):
        from pypaimon.common.options import Options
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.execution.python.read.reader.blob_view_read_support import (
            wrap_record_reader_with_blob_inline_convert,
        )
        from pypaimon.read.reader.iface.record_batch_reader import EmptyRecordBatchReader
        from pypaimon.read.reader.iface.record_iterator import RecordIterator
        from pypaimon.read.reader.iface.record_reader import RecordReader
        from pypaimon.schema.data_types import AtomicType, DataField
        from pypaimon.table.row.offset_row import OffsetRow

        data = b"merge-path blob payload"
        with tempfile.TemporaryDirectory() as tmp_dir:
            blob_path = os.path.join(tmp_dir, "blob.bin")
            with open(blob_path, 'wb') as f:
                f.write(data)
            serialized = BlobDescriptor(blob_path, 0, len(data)).serialize()
            file_io = FileIO.get(f"file://{tmp_dir}", {})

            class _OnceIterator(RecordIterator):
                def __init__(self, row):
                    self._row = row
                    self._done = False

                def next(self):
                    if self._done:
                        return None
                    self._done = True
                    return self._row

            class _OnceReader(RecordReader):
                def __init__(self, row):
                    self._row = row
                    self._done = False

                def read_batch(self):
                    if self._done:
                        return None
                    self._done = True
                    return _OnceIterator(self._row)

                def close(self):
                    pass

            class _CatalogEnvironment:
                catalog_loader = None

            class _Table:
                options = CoreOptions(Options({
                    "blob-as-descriptor": "true",
                    "blob-descriptor-field": "picture",
                }))
                catalog_environment = _CatalogEnvironment()

            table = _Table()
            table.file_io = file_io

            class _SplitRead:
                def __init__(self):
                    self.table = table
                    self._blob_parallelism = 1

                def _create_blob_view_prescan_reader(self, names):
                    return EmptyRecordBatchReader()

            fields = [DataField(0, "picture", AtomicType("BLOB"))]
            inner = _OnceReader(OffsetRow((serialized,), 0, 1))
            wrapped = wrap_record_reader_with_blob_inline_convert(
                inner, _SplitRead(), fields)
            row_iter = wrapped.read_batch()
            self.assertIsNotNone(row_iter)
            row = row_iter.next()
            blob = row.get_blob(0)
            self.assertIsInstance(blob, BlobRef)
            self.assertEqual(blob.to_data(), data)
            wrapped.close()

    def test_wrap_record_reader_preserves_all_row_kinds(self):
        from pypaimon.common.options import Options
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.execution.python.read.reader.blob_view_read_support import (
            wrap_record_reader_with_blob_inline_convert,
        )
        from pypaimon.read.reader.iface.record_batch_reader import EmptyRecordBatchReader
        from pypaimon.read.reader.iface.record_iterator import RecordIterator
        from pypaimon.read.reader.iface.record_reader import RecordReader
        from pypaimon.schema.data_types import AtomicType, DataField
        from pypaimon.table.row.offset_row import OffsetRow
        from pypaimon.table.row.row_kind import RowKind

        data = b"row-kind blob payload"
        with tempfile.TemporaryDirectory() as tmp_dir:
            blob_path = os.path.join(tmp_dir, "blob.bin")
            with open(blob_path, 'wb') as f:
                f.write(data)
            serialized = BlobDescriptor(blob_path, 0, len(data)).serialize()
            file_io = FileIO.get(f"file://{tmp_dir}", {})

            class _KindIterator(RecordIterator):
                def __init__(self, rows):
                    self._rows = list(rows)

                def next(self):
                    if not self._rows:
                        return None
                    return self._rows.pop(0)

            class _KindReader(RecordReader):
                def __init__(self, rows):
                    self._rows = rows
                    self._done = False

                def read_batch(self):
                    if self._done:
                        return None
                    self._done = True
                    return _KindIterator(self._rows)

                def close(self):
                    pass

            class _CatalogEnvironment:
                catalog_loader = None

            class _Table:
                options = CoreOptions(Options({
                    "blob-as-descriptor": "true",
                    "blob-descriptor-field": "picture",
                }))
                catalog_environment = _CatalogEnvironment()

            table = _Table()
            table.file_io = file_io

            class _SplitRead:
                def __init__(self):
                    self.table = table
                    self._blob_parallelism = 1

                def _create_blob_view_prescan_reader(self, names):
                    return EmptyRecordBatchReader()

            kinds = (
                RowKind.INSERT, RowKind.UPDATE_BEFORE,
                RowKind.UPDATE_AFTER, RowKind.DELETE)
            rows = []
            for kind in kinds:
                row = OffsetRow((serialized,), 0, 1)
                row.set_row_kind_byte(kind.value)
                rows.append(row)
            wrapped = wrap_record_reader_with_blob_inline_convert(
                _KindReader(rows), _SplitRead(),
                [DataField(0, "picture", AtomicType("BLOB"))])
            out = []
            batch = wrapped.read_batch()
            while batch is not None:
                row = batch.next()
                while row is not None:
                    out.append(row.get_row_kind())
                    row = batch.next()
                batch = wrapped.read_batch()
            wrapped.close()
            self.assertEqual(list(kinds), out)

    def test_limit_before_wrap_materializes_only_limited_descriptors(self):
        from pypaimon.common.options import Options
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.execution.python.read.reader.blob_view_read_support import (
            wrap_record_reader_with_blob_inline_convert,
        )
        from pypaimon.read.reader.iface.record_batch_reader import EmptyRecordBatchReader
        from pypaimon.read.reader.iface.record_iterator import RecordIterator
        from pypaimon.read.reader.iface.record_reader import RecordReader
        from pypaimon.execution.python.read.reader.limited_record_reader import (LimitedRecordReader)
        from pypaimon.schema.data_types import AtomicType, DataField
        from pypaimon.table.row.offset_row import OffsetRow

        payloads = [b"first-blob-payload", b"second-blob-payload"]
        with tempfile.TemporaryDirectory() as tmp_dir:
            serialized = []
            for index, payload in enumerate(payloads):
                blob_path = os.path.join(tmp_dir, "blob-%d.bin" % index)
                with open(blob_path, 'wb') as f:
                    f.write(payload)
                serialized.append(
                    BlobDescriptor(blob_path, 0, len(payload)).serialize())
            file_io = FileIO.get(f"file://{tmp_dir}", {})
            opened = []
            original_open = file_io.new_input_stream

            def counting_open(path):
                opened.append(path)
                return original_open(path)

            file_io.new_input_stream = counting_open

            class _Iter(RecordIterator):
                def __init__(self, rows):
                    self._rows = list(rows)

                def next(self):
                    if not self._rows:
                        return None
                    return self._rows.pop(0)

            class _Reader(RecordReader):
                def __init__(self, rows):
                    self._rows = rows
                    self._done = False

                def read_batch(self):
                    if self._done:
                        return None
                    self._done = True
                    return _Iter(self._rows)

                def close(self):
                    pass

            class _CatalogEnvironment:
                catalog_loader = None

            class _Table:
                options = CoreOptions(Options({
                    "blob-as-descriptor": "false",
                    "blob-descriptor-field": "picture",
                }))
                catalog_environment = _CatalogEnvironment()

            table = _Table()
            table.file_io = file_io

            class _SplitRead:
                def __init__(self):
                    self.table = table
                    self._blob_parallelism = 1

                def _create_blob_view_prescan_reader(self, names):
                    return EmptyRecordBatchReader()

            rows = [OffsetRow((value,), 0, 1) for value in serialized]
            limited = LimitedRecordReader(_Reader(rows), 1)
            wrapped = wrap_record_reader_with_blob_inline_convert(
                limited, _SplitRead(),
                [DataField(0, "picture", AtomicType("BLOB"))])
            batch = wrapped.read_batch()
            row = batch.next()
            self.assertEqual(row.get_blob(0).to_data(), payloads[0])
            self.assertIsNone(batch.next())
            self.assertIsNone(wrapped.read_batch())
            wrapped.close()
            self.assertEqual(1, len(opened))

    def test_needs_blob_inline_convert_when_blob_as_descriptor(self):
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.execution.python.read.reader.blob_view_read_support import (needs_blob_inline_convert)

        class _Table:
            def __init__(self, options):
                self.options = CoreOptions(Options(options))

        self.assertTrue(needs_blob_inline_convert(_Table({
            "blob-as-descriptor": "true",
            "blob-descriptor-field": "picture",
        })))
        self.assertTrue(needs_blob_inline_convert(_Table({
            "blob-as-descriptor": "false",
            "blob-descriptor-field": "picture",
        })))
        self.assertTrue(needs_blob_inline_convert(_Table({
            "blob-as-descriptor": "true",
            "blob-view-field": "picture",
        })))
        self.assertFalse(needs_blob_inline_convert(_Table({
            "blob-as-descriptor": "true",
        })))
        self.assertTrue(needs_blob_inline_convert(_Table({
            "blob.stored-descriptor-fields": "picture",
        })))

    def test_limited_record_reader_keeps_cleared_descriptor_indices(self):
        from pypaimon.common.options import Options
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.execution.python.read.reader.auth_masking_reader import (
            BatchToRecordReaderAdapter,
            RecordReaderToBatchAdapter,
        )
        from pypaimon.execution.python.read.reader.blob_view_read_support import (
            wrap_record_reader_with_blob_inline_convert,
        )
        from pypaimon.read.reader.iface.record_batch_reader import EmptyRecordBatchReader
        from pypaimon.read.reader.iface.record_iterator import RecordIterator
        from pypaimon.read.reader.iface.record_reader import RecordReader
        from pypaimon.execution.python.read.reader.limited_record_reader import (LimitedRecordReader)
        from pypaimon.schema.data_types import AtomicType, DataField, PyarrowFieldParser
        from pypaimon.table.row.blob import BlobData
        from pypaimon.table.row.offset_row import OffsetRow

        data = b"materialized through limit wrapper"
        with tempfile.TemporaryDirectory() as tmp_dir:
            blob_path = os.path.join(tmp_dir, "blob.bin")
            with open(blob_path, 'wb') as f:
                f.write(data)
            serialized = BlobDescriptor(blob_path, 0, len(data)).serialize()
            file_io = FileIO.get(f"file://{tmp_dir}", {})

            class _OnceIterator(RecordIterator):
                def __init__(self, row):
                    self._row = row
                    self._done = False

                def next(self):
                    if self._done:
                        return None
                    self._done = True
                    return self._row

            class _OnceReader(RecordReader):
                def __init__(self, row):
                    self._row = row
                    self._done = False

                def read_batch(self):
                    if self._done:
                        return None
                    self._done = True
                    return _OnceIterator(self._row)

                def close(self):
                    pass

            class _CatalogEnvironment:
                catalog_loader = None

            class _Table:
                options = CoreOptions(Options({
                    "blob-as-descriptor": "false",
                    "blob-descriptor-field": "picture",
                }))
                catalog_environment = _CatalogEnvironment()

            table = _Table()
            table.file_io = file_io

            class _SplitRead:
                def __init__(self):
                    self.table = table
                    self._blob_parallelism = 1

                def _create_blob_view_prescan_reader(self, names):
                    return EmptyRecordBatchReader()

            fields = [DataField(0, "picture", AtomicType("BLOB"))]
            wrapped = wrap_record_reader_with_blob_inline_convert(
                _OnceReader(OffsetRow((serialized,), 0, 1)), _SplitRead(), fields)
            limited = LimitedRecordReader(wrapped, 10)
            self.assertEqual(limited.descriptor_field_indices, set())

            schema = PyarrowFieldParser.from_paimon_schema(fields)
            batch_reader = RecordReaderToBatchAdapter(limited, schema)
            if getattr(batch_reader, 'blob_field_indices', None) is None:
                from pypaimon.read.reader.field_indices import (
                    blob_field_indices, descriptor_field_indices_for_table,
                    vector_field_indices)
                batch_reader.file_io = file_io
                batch_reader.blob_field_indices = blob_field_indices(fields)
                batch_reader.descriptor_field_indices = (
                    descriptor_field_indices_for_table(table, fields))
                batch_reader.vector_field_indices = vector_field_indices(fields)
            reader = BatchToRecordReaderAdapter(batch_reader)
            blob = reader.read_batch().next().get_blob(0)
            self.assertIsInstance(blob, BlobData)
            self.assertEqual(blob.to_data(), data)
            reader.close()

    def test_batch_to_record_reader_roundtrip_preserves_get_blob(self):
        from pypaimon.execution.python.read.reader.auth_masking_reader import (
            BatchToRecordReaderAdapter,
            RecordReaderToBatchAdapter,
        )
        from pypaimon.read.reader.iface.record_iterator import RecordIterator
        from pypaimon.read.reader.iface.record_reader import RecordReader
        from pypaimon.schema.data_types import AtomicType, DataField, PyarrowFieldParser
        from pypaimon.table.row.offset_row import OffsetRow

        data = b"roundtrip blob payload"
        with tempfile.TemporaryDirectory() as tmp_dir:
            blob_path = os.path.join(tmp_dir, "blob.bin")
            with open(blob_path, 'wb') as f:
                f.write(data)
            serialized = BlobDescriptor(blob_path, 0, len(data)).serialize()
            file_io = FileIO.get(f"file://{tmp_dir}", {})

            class _OnceIterator(RecordIterator):
                def __init__(self, row):
                    self._row = row
                    self._done = False

                def next(self):
                    if self._done:
                        return None
                    self._done = True
                    return self._row

            class _OnceReader(RecordReader):
                def __init__(self, row):
                    self._row = row
                    self._done = False

                def read_batch(self):
                    if self._done:
                        return None
                    self._done = True
                    return _OnceIterator(self._row)

                def close(self):
                    pass

            fields = [DataField(0, "picture", AtomicType("BLOB"))]
            schema = PyarrowFieldParser.from_paimon_schema(fields)
            batch_reader = RecordReaderToBatchAdapter(
                _OnceReader(OffsetRow((serialized,), 0, 1)), schema)
            batch_reader.file_io = file_io
            batch_reader.blob_field_indices = {0}
            batch_reader.descriptor_field_indices = {0}
            first = BatchToRecordReaderAdapter(batch_reader)
            second_batch = RecordReaderToBatchAdapter(first, schema)
            wrapped = BatchToRecordReaderAdapter(second_batch)
            row = wrapped.read_batch().next()
            blob = row.get_blob(0)
            self.assertIsInstance(blob, BlobRef)
            self.assertEqual(blob.to_data(), data)
            wrapped.close()

    def test_blob_view_prescan_limit_skips_when_predicate_present(self):
        from pypaimon.execution.python.read.split_read import (RawFileSplitRead)

        obj = RawFileSplitRead.__new__(RawFileSplitRead)
        obj.limit = 1
        obj.predicate = None
        obj._post_merge_filter = None
        self.assertEqual(1, obj._blob_view_prescan_limit())

        obj.predicate = object()
        self.assertIsNone(obj._blob_view_prescan_limit())

        obj.predicate = None
        obj._post_merge_filter = object()
        self.assertIsNone(obj._blob_view_prescan_limit())

    def test_merge_blob_view_prescan_empty_projection_uses_batch_reader(self):
        from pypaimon.read.reader.iface.record_batch_reader import EmptyRecordBatchReader
        from pypaimon.execution.python.read.split_read import (MergeFileSplitRead)
        from pypaimon.schema.data_types import AtomicType, DataField

        obj = MergeFileSplitRead.__new__(MergeFileSplitRead)
        obj.read_fields = [
            DataField(0, "_KEY_id", AtomicType("INT")),
            DataField(1, "id", AtomicType("INT")),
        ]
        obj.value_arity = 1
        reader = MergeFileSplitRead._create_blob_view_prescan_reader(
            obj, {"picture"})
        self.assertIsInstance(reader, EmptyRecordBatchReader)
        self.assertIsNone(reader.read_arrow_batch())

    def test_merge_blob_view_prescan_keeps_sequence_field(self):
        from pypaimon.common.options import Options
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.execution.python.read.split_read import (MergeFileSplitRead)
        from pypaimon.schema.data_types import AtomicType, DataField

        pic = DataField(1, "pic", AtomicType("BLOB"))
        ts = DataField(2, "ts", AtomicType("INT"))
        obj = MergeFileSplitRead.__new__(MergeFileSplitRead)
        obj.read_fields = [
            DataField(0, "_KEY_id", AtomicType("INT")),
            DataField(0, "id", AtomicType("INT")),
            ts,
            pic,
        ]
        obj.value_arity = 3

        class _Table:
            options = CoreOptions(Options({"sequence.field": "ts"}))
            fields = [
                DataField(0, "id", AtomicType("INT")),
                ts,
                pic,
            ]

        obj.table = _Table()
        names = [
            f.name for f in
            MergeFileSplitRead._blob_view_prescan_read_type(obj, {"pic"})
        ]
        self.assertEqual(names, ["pic", "ts"])

    def test_refresh_blob_view_lookup_does_not_clobber_descriptor_indices(self):
        from pypaimon.execution.python.read.reader.auth_masking_reader import (RecordReaderToBatchAdapter)
        from pypaimon.read.reader.iface.record_iterator import RecordIterator
        from pypaimon.read.reader.iface.record_reader import RecordReader
        from pypaimon.execution.python.read.reader.limited_record_reader import (LimitedRecordReader)
        from pypaimon.execution.python.read.reader.outer_projection_record_reader import (OuterProjectionRecordReader)
        from pypaimon.schema.data_types import AtomicType, DataField, PyarrowFieldParser
        from pypaimon.table.row.offset_row import OffsetRow

        class _Iter(RecordIterator):
            def __init__(self, row):
                self._row = row
                self._done = False

            def next(self):
                if self._done:
                    return None
                self._done = True
                return self._row

        class _Reader(RecordReader):
            def __init__(self, row):
                self._row = row
                self._done = False

            def read_batch(self):
                if self._done:
                    return None
                self._done = True
                return _Iter(self._row)

            def close(self):
                pass

        fields = [DataField(0, "picture", AtomicType("BLOB"))]
        schema = PyarrowFieldParser.from_paimon_schema(fields)
        limited = LimitedRecordReader(_Reader(OffsetRow((b"x",), 0, 1)), 1)
        adapter = RecordReaderToBatchAdapter(limited, schema, include_row_kind=True)
        adapter.descriptor_field_indices = {0}
        self.assertIsNotNone(adapter.read_arrow_batch())
        self.assertEqual(adapter.descriptor_field_indices, {0})

        inner_row = OffsetRow((0, 1, 2, 3, 4, b"desc"), 0, 6)
        projected = OuterProjectionRecordReader(
            _Reader(inner_row),
            ["a", "b", "c", "d", "e", "payload"],
            [["payload"]],
            descriptor_field_indices={5},
        )
        self.assertEqual(projected.descriptor_field_indices, {0})
        self.assertIsNotNone(projected.read_batch())
        self.assertEqual(projected.descriptor_field_indices, {0})

    def test_blob_inline_convert_prescan_empty_projection_reads_main_batch(self):
        from typing import Optional

        from pyarrow import RecordBatch

        from pypaimon.common.options import Options
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.execution.python.read.reader.blob_descriptor_convert_reader import (BlobInlineConvertReader)
        from pypaimon.read.reader.iface.record_batch_reader import (
            EmptyRecordBatchReader, RecordBatchReader)

        batch = RecordBatch.from_arrays(
            [pa.array([1], type=pa.int32())], names=["id"])

        class _InnerReader(RecordBatchReader):
            def __init__(self):
                self._done = False

            def read_arrow_batch(self) -> Optional[RecordBatch]:
                if self._done:
                    return None
                self._done = True
                return batch

            def close(self):
                pass

        class _CatalogLoader:
            pass

        class _CatalogEnvironment:
            catalog_loader = _CatalogLoader()

            def catalog_context(self):
                return self.catalog_loader

        class _Table:
            options = CoreOptions(Options({
                "blob-as-descriptor": "true",
                "blob-view-field": "picture",
            }))
            catalog_environment = _CatalogEnvironment()

        reader = BlobInlineConvertReader(
            _InnerReader(),
            _Table(),
            prescan_reader_factory=lambda names: EmptyRecordBatchReader(),
        )
        result = reader.read_arrow_batch()
        self.assertIsNotNone(result)
        self.assertEqual(result.column("id").to_pylist(), [1])
        reader.close()

    def test_blob_view_lookup_http_descriptor_uses_http_uri_reader(self):
        from unittest.mock import MagicMock

        from pypaimon.common.identifier import Identifier
        from pypaimon.common.uri_reader import HttpUriReader, UriReaderFactory
        from pypaimon.execution.python.read.blob_view_lookup import BlobViewLookup

        class TokenFileIO:
            def new_input_stream(self, path):
                raise AssertionError(
                    "HTTP descriptors must not use the table FileIO")

        table_key = "db.source"
        view_struct = BlobViewStruct(Identifier.from_string(table_key), 1, 0)
        http_uri = "https://example.com/blob.bin"
        descriptor = BlobDescriptor(http_uri, 0, 4)
        lookup = BlobViewLookup(MagicMock())
        lookup._uri_reader_factory_cache[table_key] = (
            UriReaderFactory.from_file_io(TokenFileIO()))
        lookup._store_chunk_results({view_struct: descriptor}, set())
        reader = lookup.resolve_uri_reader(view_struct)
        self.assertIsInstance(reader, HttpUriReader)

    def test_blob_view_http_descriptor_materializes_serial_and_parallel(self):
        from types import SimpleNamespace
        from unittest.mock import MagicMock

        from pypaimon.common.file_io import FileIO
        from pypaimon.common.identifier import Identifier
        from pypaimon.common.uri_reader import UriReader
        from pypaimon.execution.python.read.reader.blob_descriptor_convert_reader import (BlobInlineConvertReader)

        view_struct = BlobViewStruct(Identifier.from_string("db.source"), 1, 0)
        descriptor = BlobDescriptor("https://example.com/blob", 0, 4)
        batch = pa.RecordBatch.from_arrays(
            [pa.array([view_struct.serialize()], type=pa.large_binary())],
            names=["picture"],
        )

        class MemoryUriReader(UriReader):
            def __init__(self):
                self.opened = []

            def new_input_stream(self, uri):
                self.opened.append(uri)
                return io.BytesIO(b"DATA")

        class TargetFileIO:
            def read_blobs_concurrent(self, blobs, parallelism):
                return FileIO.read_blobs_concurrent(self, blobs, parallelism)

            def read_ranges_coalesced(self, ranges, parallelism):
                raise AssertionError("HTTP blobs must not use the target FileIO")

        for parallelism in (1, 4):
            with self.subTest(parallelism=parallelism):
                uri_reader = MemoryUriReader()
                lookup = MagicMock()
                lookup.resolve_to_null.return_value = False
                lookup.resolve_blob.return_value = BlobRef(uri_reader, descriptor)
                reader = BlobInlineConvertReader.__new__(BlobInlineConvertReader)
                reader._view_fields = {"picture"}
                reader._descriptor_fields = set()
                reader._blob_as_descriptor = False
                reader._blob_parallelism = parallelism
                reader._table = SimpleNamespace(file_io=TargetFileIO())

                descriptor_batch, view_blobs = reader._resolve_view_fields(
                    batch, lookup)
                result = reader._resolve_descriptor_fields(
                    descriptor_batch, view_blobs)

                self.assertEqual(result.column("picture").to_pylist(), [b"DATA"])
                self.assertEqual(uri_reader.opened, [descriptor.uri])
                lookup.resolve_blob.assert_called_once_with(view_struct)

    def test_internal_row_wrapper_iterator_passes_blob_view_lookup(self):
        from unittest.mock import MagicMock

        from pypaimon.read.reader.iface.record_batch_reader import InternalRowWrapperIterator
        from pypaimon.table.row.blob import BlobViewStruct
        from pypaimon.common.identifier import Identifier

        view_struct = BlobViewStruct(Identifier.from_string("db.source"), 1, 42)
        lookup = MagicMock()
        lookup.resolve_to_null.return_value = True
        iterator = InternalRowWrapperIterator(
            iter([(view_struct.serialize(),)]),
            1,
            blob_field_indices=[0],
            blob_view_lookup=lookup,
        )
        row = iterator.next()
        self.assertIsNone(row.get_blob(0))
        lookup.resolve_to_null.assert_called_once()

    def _token_aware_file_io(self, data):
        class FailingFactory:
            def create(self, uri):
                raise AssertionError(
                    "descriptor reads must reuse the table FileIO, not catalog factory")

        class TokenFileIO:
            def __init__(self):
                self.uri_reader_factory = FailingFactory()
                self.opened_paths = []

            def new_input_stream(self, path):
                self.opened_paths.append(path)
                return io.BytesIO(data)

        return TokenFileIO()

    def test_offset_row_get_blob_view_keeps_per_table_uri_reader(self):
        from pypaimon.common.identifier import Identifier
        from pypaimon.common.uri_reader import FileUriReader, UriReaderFactory
        from pypaimon.table.row.offset_row import OffsetRow
        from pypaimon.execution.python.read.blob_view_lookup import BlobViewLookup

        shared_uri = "s3://shared/blob"
        data_a = b"AAAA"
        data_b = b"BBBB"
        descriptor = BlobDescriptor(shared_uri, 0, len(data_a))
        view_a = BlobViewStruct(Identifier.from_string("db.src_a"), 1, 0)
        view_b = BlobViewStruct(Identifier.from_string("db.src_b"), 1, 0)

        class TokenFileIO:
            def __init__(self, payload):
                self._payload = payload
                self.opened = []

            def new_input_stream(self, path):
                self.opened.append(path)
                return io.BytesIO(self._payload)

        file_io_a = TokenFileIO(data_a)
        file_io_b = TokenFileIO(data_b)
        lookup = BlobViewLookup(object())
        lookup._uri_reader_cache["db.src_a"] = FileUriReader(file_io_a)
        lookup._uri_reader_cache["db.src_b"] = FileUriReader(file_io_b)
        lookup._uri_reader_factory_cache["db.src_a"] = (
            UriReaderFactory.from_file_io(file_io_a))
        lookup._uri_reader_factory_cache["db.src_b"] = (
            UriReaderFactory.from_file_io(file_io_b))
        lookup._store_chunk_results(
            {view_a: descriptor, view_b: descriptor}, set())

        target_file_io = TokenFileIO(b"target-must-not-be-used")
        row_a = OffsetRow(
            (view_a.serialize(),), 0, 1,
            file_io=target_file_io,
            blob_field_indices=[0],
            descriptor_field_indices=[0],
            blob_view_lookup=lookup,
        )
        row_b = OffsetRow(
            (view_b.serialize(),), 0, 1,
            file_io=target_file_io,
            blob_field_indices=[0],
            descriptor_field_indices=[0],
            blob_view_lookup=lookup,
        )
        self.assertEqual(row_a.get_blob(0).to_data(), data_a)
        self.assertEqual(row_b.get_blob(0).to_data(), data_b)
        self.assertEqual(file_io_a.opened, [shared_uri])
        self.assertEqual(file_io_b.opened, [shared_uri])
        self.assertEqual(target_file_io.opened, [])

    def test_table_read_serializes_only_configured_blob_view_fields(self):
        from types import SimpleNamespace

        from pypaimon.common.identifier import Identifier
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.read.table_read import TableRead
        from pypaimon.schema.data_types import AtomicType, DataField
        from pypaimon.table.row.offset_row import OffsetRow
        from pypaimon.execution.python.read.blob_view_lookup import BlobViewLookup

        view_struct = BlobViewStruct(Identifier.from_string("db.source"), 1, 0)
        view_bytes = view_struct.serialize()
        descriptor = BlobDescriptor("s3://source/blob", 0, 4)
        lookup = BlobViewLookup(object())
        lookup._store_chunk_results({view_struct: descriptor}, set())

        table_read = TableRead.__new__(TableRead)
        table_read.table = SimpleNamespace(options=CoreOptions(Options({
            "blob-as-descriptor": "true",
            "blob-view-field": "picture",
        })))
        table_read.read_type = [
            DataField(0, "id", AtomicType("INT")),
            DataField(1, "picture", AtomicType("BYTES")),
        ]
        table_read._blob_as_descriptor = True
        table_read._blob_view_output_indices = (1,)
        reader = SimpleNamespace(blob_view_lookup=lookup)
        row = OffsetRow((view_bytes, view_bytes), 0, 2)

        converted = PythonTableRead(table_read)._serialize_blob_view_row_tuple(row, reader)

        self.assertEqual(converted[0], view_bytes)
        self.assertEqual(converted[1], descriptor.serialize())

        table_read._blob_view_output_indices = ()
        skipped = PythonTableRead(table_read)._serialize_blob_view_row_tuple(
            row, SimpleNamespace())
        self.assertEqual(skipped, (view_bytes, view_bytes))

        table_read._blob_view_output_indices = (1,)
        table_read._blob_as_descriptor = False
        not_descriptor = PythonTableRead(table_read)._serialize_blob_view_row_tuple(row, reader)
        self.assertEqual(not_descriptor, (view_bytes, view_bytes))

    def test_offset_row_get_blob_v1_resolved_blob_view_field(self):
        from pypaimon.common.options import Options
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.read.reader.field_indices import descriptor_field_indices_for_table
        from pypaimon.schema.data_types import AtomicType, DataField
        from pypaimon.table.row.offset_row import OffsetRow

        data = b"resolved blob-view payload"
        with tempfile.TemporaryDirectory() as tmp_dir:
            blob_path = os.path.join(tmp_dir, "blob.bin")
            with open(blob_path, 'wb') as f:
                f.write(data)
            uri = blob_path.encode('utf-8')
            serialized_v1 = (
                bytes([1])
                + struct.pack('<I', len(uri))
                + uri
                + struct.pack('<q', 0)
                + struct.pack('<q', len(data))
            )

            class _Table:
                options = CoreOptions(Options({
                    "blob-as-descriptor": "true",
                    "blob-view-field": "picture",
                }))

            fields = [DataField(0, "picture", AtomicType("BYTES"))]
            descriptor_indices = descriptor_field_indices_for_table(_Table(), fields)
            file_io = FileIO.get(f"file://{tmp_dir}", {})
            row = OffsetRow(
                (serialized_v1,), 0, 1, file_io=file_io,
                blob_field_indices=[0],
                descriptor_field_indices=descriptor_indices)
            blob = row.get_blob(0)
            self.assertIsInstance(blob, BlobRef)
            self.assertEqual(blob.to_data(), data)

    def test_offset_row_get_blob_resolves_null_blob_view(self):
        from unittest.mock import MagicMock

        from pypaimon.table.row.offset_row import OffsetRow
        from pypaimon.table.row.blob import BlobViewStruct
        from pypaimon.common.identifier import Identifier

        view_struct = BlobViewStruct(Identifier.from_string("db.source"), 1, 42)
        lookup = MagicMock()
        lookup.resolve_to_null.return_value = True
        row = OffsetRow(
            (view_struct.serialize(),), 0, 1,
            blob_field_indices=[0],
            blob_view_lookup=lookup,
        )
        self.assertIsNone(row.get_blob(0))
        lookup.resolve_to_null.assert_called_once()

    def test_offset_row_get_blob_view_struct_without_view_field_indices(self):
        from unittest.mock import MagicMock

        from pypaimon.common.options import Options
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.read.reader.field_indices import descriptor_field_indices_for_table
        from pypaimon.schema.data_types import AtomicType, DataField
        from pypaimon.common.uri_reader import FileUriReader
        from pypaimon.table.row.blob import BlobRef, BlobViewStruct
        from pypaimon.table.row.offset_row import OffsetRow
        from pypaimon.common.identifier import Identifier

        data = b"resolved via view struct"
        with tempfile.TemporaryDirectory() as tmp_dir:
            blob_path = os.path.join(tmp_dir, "blob.bin")
            with open(blob_path, 'wb') as f:
                f.write(data)
            descriptor = BlobDescriptor(blob_path, 0, len(data))

            class _Table:
                options = CoreOptions(Options({
                    "blob-as-descriptor": "true",
                    "blob-view-field": "picture",
                }))

            fields = [DataField(0, "picture", AtomicType("BYTES"))]
            descriptor_indices = descriptor_field_indices_for_table(_Table(), fields)
            view_struct = BlobViewStruct(Identifier.from_string("db.source"), 1, 42)
            lookup = MagicMock()
            lookup.resolve_to_null.return_value = False
            lookup.resolve_blob.return_value = BlobRef(
                FileUriReader(FileIO.get(f"file://{tmp_dir}", {})), descriptor)

            row = OffsetRow(
                (view_struct.serialize(),), 0, 1,
                blob_field_indices=[0],
                descriptor_field_indices=descriptor_indices,
                blob_view_lookup=lookup,
            )
            blob = row.get_blob(0)
            self.assertIsInstance(blob, BlobRef)
            self.assertEqual(blob.to_data(), data)
            lookup.resolve_blob.assert_called_once_with(view_struct)

    def test_to_iterator_adapters_refresh_blob_view_lookup_after_first_read(self):
        """Merge to_iterator rebuilds OffsetRow after wrap; lookup is filled on
        the first convert read, so adapters must copy it then, not at wrap time.
        """
        from unittest.mock import MagicMock

        from pypaimon.common.identifier import Identifier
        from pypaimon.common.uri_reader import FileUriReader
        from pypaimon.execution.python.read.reader.auth_masking_reader import (
            BatchToRecordReaderAdapter,
            RecordReaderToBatchAdapter,
        )
        from pypaimon.read.reader.iface.record_iterator import RecordIterator
        from pypaimon.read.reader.iface.record_reader import RecordReader
        from pypaimon.execution.python.read.reader.limited_record_reader import (LimitedRecordReader)
        from pypaimon.schema.data_types import AtomicType, DataField, PyarrowFieldParser
        from pypaimon.table.row.offset_row import OffsetRow

        data = b"upstream blob via refreshed lookup"
        with tempfile.TemporaryDirectory() as tmp_dir:
            blob_path = os.path.join(tmp_dir, "upstream.bin")
            with open(blob_path, 'wb') as f:
                f.write(data)
            view_struct = BlobViewStruct(Identifier.from_string("db.src"), 1, 0)
            source_file_io = FileIO.get(f"file://{tmp_dir}", {})
            target_file_io = MagicMock()
            target_file_io.new_input_stream.side_effect = AssertionError(
                "target FileIO must not read upstream blob")
            lookup = MagicMock()
            lookup.resolve_to_null.return_value = False
            lookup.resolve_blob.return_value = BlobRef(
                FileUriReader(source_file_io),
                BlobDescriptor(blob_path, 0, len(data)),
            )

            class _OnceIterator(RecordIterator):
                def __init__(self, row):
                    self._row = row
                    self._done = False

                def next(self):
                    if self._done:
                        return None
                    self._done = True
                    return self._row

            class _ConvertLikeReader(RecordReader):
                def __init__(self, row):
                    self._row = row
                    self._done = False
                    self.blob_view_lookup = None
                    self.file_io = target_file_io
                    self.blob_field_indices = {0}
                    self.descriptor_field_indices = {0}

                def read_batch(self):
                    if self._done:
                        return None
                    self._done = True
                    self.blob_view_lookup = lookup
                    return _OnceIterator(self._row)

                def close(self):
                    pass

            fields = [DataField(0, "picture", AtomicType("BLOB"))]
            schema = PyarrowFieldParser.from_paimon_schema(fields)
            inner = _ConvertLikeReader(OffsetRow(
                (view_struct.serialize(),), 0, 1,
                file_io=target_file_io,
                blob_field_indices=[0],
                descriptor_field_indices=[0],
            ))
            limited = LimitedRecordReader(inner, 10)
            self.assertIsNone(limited.blob_view_lookup)
            batch_reader = RecordReaderToBatchAdapter(limited, schema)
            self.assertIsNone(batch_reader.blob_view_lookup)
            wrapped = BatchToRecordReaderAdapter(batch_reader)
            self.assertIsNone(wrapped.blob_view_lookup)
            row = wrapped.read_batch().next()
            blob = row.get_blob(0)
            self.assertIsInstance(blob, BlobRef)
            self.assertEqual(blob.to_data(), data)
            lookup.resolve_blob.assert_called_once_with(view_struct)
            target_file_io.new_input_stream.assert_not_called()
            wrapped.close()


class BlobEndToEndTest(unittest.TestCase):
    """End-to-end tests for blob functionality with schema definition, file writing, and reading."""

    def setUp(self):
        """Set up test environment."""
        self.temp_dir = tempfile.mkdtemp()
        self.warehouse = os.path.join(self.temp_dir, 'warehouse')
        # Create catalog for table operations
        self.catalog = CatalogFactory.create({
            'warehouse': self.warehouse
        })
        self.catalog.create_database('test_db', False)

    def tearDown(self):
        """Clean up test environment."""
        try:
            shutil.rmtree(self.temp_dir)
        except OSError:
            pass

    @staticmethod
    def _write_single_blob(path, field, value):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        with open(path, 'wb') as output:
            writer = BlobFormatWriter(output)
            writer.add_element(GenericRow(
                [BlobData(value)], [field], RowKind.INSERT))
            writer.close()

    def test_blob_index_cache_size_controls_repeated_file_reads(self):
        from pypaimon.catalog.catalog_context import CatalogContext

        field = DataField(0, "blob_field", AtomicType("BLOB"))
        file_io = LocalFileIO(self.temp_dir, Options({}))
        paths = [os.path.join(self.temp_dir, "cache-{}.blob".format(i)) for i in range(17)]
        for i, path in enumerate(paths):
            self._write_single_blob(path, field, bytes([i]))
        open_stream = file_io.new_input_stream
        for max_size, expected_reads, expected_entries in [
            ("1 kb", 34, None),
            ("1 mb", 0, 17),
            ("0 b", 34, 0),
        ]:
            with self.subTest(max_size=max_size):
                cache = CatalogContext.create_from_options(
                    Options({"cache.blob-index.max-size": max_size})).blob_index_cache
                streams = []

                def counted_open(path):
                    stream = counting_positional_stream(open_stream(path))
                    streams.append(stream)
                    return stream

                with patch.object(file_io, "new_input_stream", side_effect=counted_open):
                    results = []
                    reads = []
                    for _ in range(2):
                        streams.clear()
                        descriptors = []
                        for path in paths:
                            reader = FormatBlobReader(
                                file_io, path, [field.name], [field], None, True,
                                index_cache=cache)
                            try:
                                descriptors.extend(reader.read_arrow_batch().column(0).to_pylist())
                            finally:
                                reader.close()
                        results.append(descriptors)
                        reads.append(sum(stream.read.call_count + stream.read_at.call_count
                                         for stream in streams))
                    self.assertEqual(reads, [34, expected_reads])
                    self.assertEqual(results[0], results[1])
                    self.assertLessEqual(cache.size_bytes, cache.max_size_bytes)
                    if expected_entries is not None:
                        self.assertEqual(len(cache), expected_entries)

    def test_blob_index_cache_skips_oversized_entry(self):
        from pypaimon.common.blob_index_cache import BlobIndexCache
        from pypaimon.common.memory_size import MemorySize

        cache = BlobIndexCache(MemorySize.of_kibi_bytes(1))
        cache.put("small.blob", (1,), (0,))
        self.assertEqual(((1,), (0,)), cache.get("small.blob"))

        values = tuple(range(100))
        cache.put("oversized.blob", values, values)
        self.assertIsNone(cache.get("oversized.blob"))
        self.assertEqual(((1,), (0,)), cache.get("small.blob"))

    def test_blob_index_cache_accounts_for_many_small_entries(self):
        from pypaimon.common.blob_index_cache import BlobIndexCache
        from pypaimon.common.memory_size import MemorySize

        cache = BlobIndexCache(MemorySize.of_mebi_bytes(1))
        for i in range(10000):
            cache.put("small-{:05d}.blob".format(i), (1,), (0,))

        self.assertLess(len(cache), 2048)
        self.assertLessEqual(cache.size_bytes, cache.max_size_bytes)
        self.assertNotIn("small-00000.blob", cache)
        self.assertIn("small-09999.blob", cache)

    def test_blob_index_cache_catalog_scope_and_serialization(self):
        import pickle
        from pypaimon import CatalogFactory, Schema
        from pypaimon.catalog.catalog_context import CatalogContext

        self.assertEqual(
            64 * 1024 * 1024,
            CatalogContext.create_from_options(
                Options({})).blob_index_cache.max_size_bytes,
        )
        for value in ("-1 mb", "invalid"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                CatalogContext.create_from_options(
                    Options({"cache.blob-index.max-size": value}))

        options = {"warehouse": self.temp_dir, "cache.blob-index.max-size": "64 kb"}
        catalog = CatalogFactory.create(options)
        catalog.create_database("db", True)
        for name in ("a", "b"):
            catalog.create_table("db." + name, Schema.from_pyarrow_schema(
                pa.schema([("value", pa.binary())])), False)
        first = catalog.get_table("db.a")
        second = catalog.get_table("db.b")
        cache = first.catalog_environment.blob_index_cache()
        self.assertIs(cache, second.catalog_environment.blob_index_cache())
        self.assertIs(cache, first.copy({"blob-as-descriptor": "true"})
                      .catalog_environment.blob_index_cache())
        cache.put("file.blob", (1,), (0,))

        other = CatalogFactory.create(dict(options, **{"cache.blob-index.max-size": "32 kb"}))
        other_cache = other.get_table("db.a").catalog_environment.blob_index_cache()
        self.assertIsNot(cache, other_cache)
        self.assertEqual(other_cache.max_size_bytes, 32 * 1024)
        self.assertEqual(len(other_cache), 0)

        restored = pickle.loads(pickle.dumps(first.catalog_environment))
        restored_cache = restored.blob_index_cache()
        self.assertEqual(restored_cache.max_size_bytes, 64 * 1024)
        self.assertEqual(len(restored_cache), 0)
        restored_cache.put("worker.blob", (1,), (0,))
        self.assertIsNone(cache.get("worker.blob"))

    def test_blob_end_to_end(self):
        # Set up file I/O
        file_io = LocalFileIO(self.temp_dir, Options({}))

        blob_field_name = "blob_field"
        # ========== Step 1: Check Type Validation ==========
        blob_fields = [DataField(0, blob_field_name, AtomicType("BLOB"))]
        for blob_field in blob_fields:
            self.assertIsInstance(blob_field.type, AtomicType)
            self.assertEqual(blob_field.type.type, "BLOB")

        # ========== Step 2: Write Data ==========
        test_data = {blob_field_name: BlobData(b'End-to-end test: PDF header %PDF-1.4\n...')}
        blob_files = {}
        blob_data = [test_data[blob_field_name].to_data()]
        schema = pa.schema([pa.field(blob_field_name, pa.large_binary())])
        table = pa.table([blob_data], schema=schema)
        blob_file_path = Path(self.temp_dir) / (blob_field_name + ".blob")
        blob_file_url = _to_url(blob_file_path)
        blob_files[blob_field_name] = blob_file_url
        write_blob_file(file_io, blob_file_url, table)
        self.assertTrue(file_io.exists(blob_file_url))

        # ========== Step 3: Read Data and Check Data ==========
        for field_name, file_path in blob_files.items():
            read_fields = blob_fields
            reader = FormatBlobReader(
                file_io=file_io,
                file_path=str(file_path),
                read_fields=[field_name],
                full_fields=read_fields,
                push_down_predicate=None,
                blob_as_descriptor=False
            )

            # Read data
            batch = reader.read_arrow_batch()
            self.assertIsNotNone(batch, f"{field_name} batch should not be None")
            self.assertEqual(batch.num_rows, 1, f"{field_name} should have 1 row")

            # Verify data integrity
            read_blob_data = batch.column(0)[0].as_py()
            expected_blob_data = test_data[field_name].to_data()
            self.assertEqual(read_blob_data, expected_blob_data, f"{field_name} data should match")

            reader.close()

    def test_blob_read_inline_bytes_reuses_reader_stream(self):
        class CountingFileIO:

            def __init__(self, delegate):
                self._delegate = delegate
                self.input_stream_count = 0

            def __getattr__(self, name):
                return getattr(self._delegate, name)

            def new_input_stream(self, path):
                self.input_stream_count += 1
                return self._delegate.new_input_stream(path)

        file_io = LocalFileIO(self.temp_dir, Options({}))
        blob_field_name = "blob_field"
        blob_data = [b"hello", b"world"]
        schema = pa.schema([pa.field(blob_field_name, pa.large_binary())])
        table = pa.table([blob_data], schema=schema)
        blob_file_path = Path(self.temp_dir) / (blob_field_name + "_inline.blob")
        blob_file_url = _to_url(blob_file_path)
        write_blob_file(file_io, blob_file_url, table)

        counting_file_io = CountingFileIO(file_io)
        read_fields = [DataField(0, blob_field_name, AtomicType("BLOB"))]
        reader = FormatBlobReader(
            file_io=counting_file_io,
            file_path=str(blob_file_path),
            read_fields=[blob_field_name],
            full_fields=read_fields,
            push_down_predicate=None,
            blob_as_descriptor=False
        )

        batch = reader.read_arrow_batch()
        self.assertIsNotNone(batch)
        self.assertEqual(batch.num_rows, 2)
        self.assertEqual(batch.column(0)[0].as_py(), b"hello")
        self.assertEqual(batch.column(0)[1].as_py(), b"world")
        self.assertEqual(counting_file_io.input_stream_count, 1)
        reader.close()

    def test_blob_index_reads_exact_ranges_without_stream_read_ahead(self):
        field = DataField(0, "blob_field", AtomicType("BLOB"))
        path = os.path.join(self.temp_dir, "positional-index.blob")
        self._write_single_blob(path, field, b"payload")
        file_size = os.path.getsize(path)
        with open(path, "rb") as input_file:
            data = input_file.read()
        index_size = struct.unpack('<I', data[-5:-1])[0]
        file_io = CountingBlobFileIO(self.temp_dir)
        reader = FormatBlobReader(file_io, path, [field.name], [field], None, True,
                                  file_size=file_size)
        try:
            descriptor = BlobDescriptor.deserialize(reader.read_arrow_batch().column(0)[0].as_py())
            self.assertEqual((path, 4, 7), (descriptor.uri, descriptor.offset, descriptor.length))
            stream = file_io.streams[0]
            self.assertEqual([call(5, file_size - 5),
                              call(index_size, file_size - 5 - index_size)],
                             stream.read_at.call_args_list)
            stream.seek.assert_not_called()
            stream.read.assert_not_called()
            self.assertEqual(1, len(file_io.streams))
        finally:
            reader.close()
        self.assertEqual(1, file_io.streams[0].close.call_count)

    def test_blob_index_falls_back_for_streams_without_positional_reads(self):
        field = DataField(0, "blob_field", AtomicType("BLOB"))
        path = os.path.join(self.temp_dir, "stream-index.blob")
        self._write_single_blob(path, field, b"payload")
        with open(path, "rb") as input_file:
            data = input_file.read()
        stream = MagicMock(wraps=io.BytesIO(data))
        file_io = LocalFileIO(self.temp_dir, Options({}))
        with patch.object(file_io, 'new_input_stream', return_value=stream):
            reader = FormatBlobReader(file_io, path, [field.name], [field], None, True,
                                      file_size=len(data))
            try:
                descriptor = BlobDescriptor.deserialize(reader.read_arrow_batch().column(0)[0].as_py())
                self.assertEqual((path, 4, 7), (descriptor.uri, descriptor.offset, descriptor.length))
                self.assertEqual(2, stream.seek.call_count)
                self.assertEqual(2, stream.read.call_count)
            finally:
                reader.close()
        self.assertEqual(1, stream.close.call_count)

    def test_blob_index_rejects_ranges_outside_the_file(self):
        field = DataField(0, "blob_field", AtomicType("BLOB"))

        class PositionalStream(io.BytesIO):
            def read_at(self, length, offset):
                if offset < 0:
                    raise AssertionError("invalid offset must not reach the filesystem")
                return self.getvalue()[offset:offset + length]

        for content in (b"1234", struct.pack('<IB', 100, 1)):
            with self.subTest(content=content):
                stream = PositionalStream(content)
                file_io = LocalFileIO(self.temp_dir, Options({}))
                with patch.object(file_io, 'new_input_stream', return_value=stream):
                    with self.assertRaisesRegex(IOError, "Invalid blob file"):
                        FormatBlobReader(file_io, str(id(stream)) + ".blob", [field.name],
                                         [field], None, True, file_size=len(content))
                self.assertTrue(stream.closed)

    def test_blob_index_falls_back_when_os_pread_is_unavailable(self):
        field = DataField(0, "blob_field", AtomicType("BLOB"))
        path = os.path.join(self.temp_dir, "local-index.blob")
        self._write_single_blob(path, field, b"payload")
        file_io = LocalFileIO(self.temp_dir, Options({}))
        with patch.object(os, 'pread', None, create=True):
            reader = FormatBlobReader(file_io, path, [field.name], [field], None, True)
            try:
                descriptor = BlobDescriptor.deserialize(reader.read_arrow_batch().column(0)[0].as_py())
                self.assertEqual((path, 4, 7), (descriptor.uri, descriptor.offset, descriptor.length))
            finally:
                reader.close()

    def test_blob_reader_uses_provided_file_size(self):
        field = DataField(0, "blob_field", AtomicType("BLOB"))
        path = os.path.join(self.temp_dir, "provided-size.blob")
        file_io = LocalFileIO(self.temp_dir, Options({}))
        self._write_single_blob(path, field, b"value")

        reader = FormatBlobReader(
            MockFileIO(file_io, fail_on_file_size=True),
            path,
            [field.name],
            [field],
            None,
            False,
            file_size=os.path.getsize(path),
        )
        try:
            self.assertEqual(
                [b"value"], reader.read_arrow_batch().column(0).to_pylist())
        finally:
            reader.close()

    def test_blob_readers_reuse_index_by_path(self):
        from pypaimon.execution.python.read.reader.format_blob_reader import (_BLOB_INDEX_CACHE)

        field = DataField(0, "blob_field", AtomicType("BLOB"))
        path = os.path.join(self.temp_dir, "cached-index.blob")
        file_io = CountingBlobFileIO(self.temp_dir)
        self._write_single_blob(path, field, b"cached-value")
        _BLOB_INDEX_CACHE.clear()
        results = []

        try:
            with patch.object(
                    DeltaVarintCompressor,
                    "decompress",
                    wraps=DeltaVarintCompressor.decompress,
            ) as decompress:
                for _ in range(2):
                    reader = FormatBlobReader(
                        file_io,
                        path,
                        [field.name],
                        [field],
                        None,
                        True,
                        file_size=os.path.getsize(path),
                    )
                    try:
                        results.append(reader.read_arrow_batch().column(0).to_pylist())
                    finally:
                        reader.close()
                        reader.close()
                    self.assertEqual((0, 1, 2, 1), file_io.counts())

                self.assertEqual(1, decompress.call_count)
                self.assertEqual(results[0], results[1])
                descriptor = BlobDescriptor.deserialize(results[0][0])
                self.assertEqual((path, 4, len(b"cached-value")),
                                 (descriptor.uri, descriptor.offset, descriptor.length))
        finally:
            _BLOB_INDEX_CACHE.clear()

    def test_blob_cached_index_keeps_payload_reads(self):
        field = DataField(0, "blob_field", AtomicType("BLOB"))
        path = os.path.join(self.temp_dir, "cached-payload.blob")
        file_io = CountingBlobFileIO(self.temp_dir)
        self._write_single_blob(path, field, b"payload")
        for descriptor, parallelism in [(True, 1), (False, 1), (False, 4)]:
            with self.subTest(descriptor=descriptor, parallelism=parallelism):
                previous_opens = len(file_io.streams)
                reader = FormatBlobReader(
                    file_io, path, [field.name], [field], None, descriptor,
                    blob_parallelism=parallelism, file_size=os.path.getsize(path))
                try:
                    values = reader.read_arrow_batch().column(0).to_pylist()
                    if not descriptor:
                        self.assertEqual([b"payload"], values)
                        self.assertEqual(previous_opens + 1, len(file_io.streams))
                finally:
                    reader.close()
                    reader.close()
        self.assertEqual(0, file_io.stat_count)
        self.assertTrue(all(stream._mock_wraps.closed for stream in file_io.streams))
        self.assertTrue(all(stream.close.call_count == 1 for stream in file_io.streams))

    def test_blob_cached_index_reader_isolation(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        field = DataField(0, "blob_field", AtomicType("BLOB"))
        path = os.path.join(self.temp_dir, "cached-selection.blob")
        file_io = CountingBlobFileIO(self.temp_dir)
        with open(path, 'wb') as output:
            writer = BlobFormatWriter(output)
            for value in [BlobData(b"first"), None, Blob.PLACE_HOLDER, BlobData(b"last")]:
                writer.add_element(GenericRow([value], [field], RowKind.INSERT))
            writer.close()
        readers = []
        try:
            for indices in ([3, 1, 0], [0, 3]):
                readers.append(FormatBlobReader(
                    file_io, path, [field.name], [field], None, False,
                    row_indices=indices, file_size=os.path.getsize(path)))
            self.assertIsNot(readers[0]._input_stream, readers[1]._input_stream)
            self.assertEqual([b"last", None, b"first"],
                             readers[0].read_arrow_batch().column(0).to_pylist())
            readers[0].blob_lengths[0] = -1
            readers[0].blob_offsets[0] = -1
            readers[0].close()
            self.assertEqual([b"first", b"last"],
                             readers[1].read_arrow_batch().column(0).to_pylist())
            previous = file_io.counts()
            unselected = FormatBlobReader(
                file_io, path, [field.name], [field], None, True,
                file_size=os.path.getsize(path))
            readers.append(unselected)
            unselected.blob_lengths[3] = -1
            unselected.blob_offsets[3] = -1
            descriptor_reader = FormatBlobReader(
                file_io, path, [field.name], [field], None, True,
                row_indices=[3, 1, 2], file_size=os.path.getsize(path))
            readers.append(descriptor_reader)
            values = descriptor_reader.read_values_at([0, 1, 2])
            self.assertEqual((len(b"first") + 16 + 4, len(b"last")),
                             (values[0].to_descriptor().offset, values[0].to_descriptor().length))
            self.assertIsNone(values[1])
            self.assertIs(Blob.PLACE_HOLDER, values[2])
            descriptor_values = descriptor_reader.read_arrow_batch().column(0).to_pylist()
            last_descriptor = BlobDescriptor.deserialize(descriptor_values[0])
            self.assertEqual(path, last_descriptor.uri)
            self.assertEqual(len(b"last"), last_descriptor.length)
            self.assertIsNone(descriptor_values[1])
            self.assertIsNone(descriptor_values[2])
            with self.assertRaises(IndexError):
                FormatBlobReader(
                    file_io, path, [field.name], [field], None, True,
                    row_indices=[4], file_size=os.path.getsize(path))
            self.assertEqual(previous, file_io.counts())
        finally:
            for reader in readers:
                reader.close()
                reader.close()
        self.assertTrue(all(stream._mock_wraps.closed for stream in file_io.streams))

    def test_blob_cached_nested_layout_reads(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        for data_type, value in [
            (ArrayType(True, AtomicType("BLOB")), [BlobData(b"a"), None, BlobData(b"bc")]),
            (MapType(True, AtomicType("STRING"), AtomicType("BLOB")),
             [("a", BlobData(b"a")), ("n", None), ("b", BlobData(b"bc"))]),
        ]:
            field = DataField(0, "blob_field", data_type)
            path = os.path.join(self.temp_dir, type(data_type).__name__ + ".blob")
            file_io = CountingBlobFileIO(self.temp_dir)
            with open(path, 'wb') as output:
                writer = BlobFormatWriter(output)
                writer.add_element(GenericRow([value], [field], RowKind.INSERT))
                writer.close()
            for descriptor, parallelism in [(True, 1), (False, 1), (False, 4)]:
                results = []
                for _ in range(2):
                    previous = len(file_io.streams)
                    reader = FormatBlobReader(
                        file_io, path, [field.name], [field], None, descriptor,
                        blob_parallelism=parallelism, file_size=os.path.getsize(path))
                    try:
                        self.assertEqual(previous + 1, len(file_io.streams))
                        results.append(reader.read_arrow_batch().column(0)[0].as_py())
                    finally:
                        reader.close()
                        reader.close()
                self.assertEqual(results[0], results[1])
                values = list(dict(results[0]).values()) if isinstance(data_type, MapType) else results[0]
                if descriptor:
                    self.assertEqual([1, None, 2], [
                        BlobDescriptor.deserialize(item).length if item is not None else None for item in values])
                else:
                    self.assertEqual([b"a", None, b"bc"], values)
            self.assertEqual(0, file_io.stat_count)
            self.assertTrue(all(stream._mock_wraps.closed for stream in file_io.streams))

    def test_blob_index_failures_close_stream(self):
        from pypaimon.execution.python.read.reader.format_blob_reader import (_BLOB_INDEX_CACHE)

        field = DataField(0, "blob_field", AtomicType("BLOB"))
        for failure in ('version', 'header', 'index', 'read', 'row_indices'):
            with self.subTest(failure=failure):
                path = os.path.join(self.temp_dir, failure + ".blob")
                self._write_single_blob(path, field, b"value")
                file_io = CountingBlobFileIO(self.temp_dir)
                file_size = os.path.getsize(path)
                if failure == 'version':
                    with open(path, 'r+b') as output:
                        output.seek(-1, os.SEEK_END)
                        output.write(b'\x63')
                elif failure == 'header':
                    file_size += 3
                original_open = file_io.new_input_stream

                def open_stream(file_path):
                    stream = original_open(file_path)
                    if failure == 'read':
                        stream.read_at.side_effect = IOError("injected read failure")
                    elif failure == 'index':
                        read_at = stream.read_at.side_effect
                        stream.read_at.side_effect = lambda size, offset: (
                            read_at(size, offset) if size == 5 else read_at(size, offset)[:-1])
                    return stream

                with patch.object(file_io, 'new_input_stream', side_effect=open_stream):
                    with self.assertRaises(IndexError if failure == 'row_indices' else IOError):
                        FormatBlobReader(
                            file_io, path, [field.name], [field], None, True,
                            row_indices=[1] if failure == 'row_indices' else None,
                            file_size=file_size)
                self.assertEqual(1, len(file_io.streams))
                self.assertTrue(file_io.streams[0]._mock_wraps.closed)
                self.assertEqual(1, file_io.streams[0].close.call_count)
                if failure != 'row_indices':
                    self.assertNotIn(path, _BLOB_INDEX_CACHE)

    def test_blob_reader_falls_back_to_file_size_lookup(self):
        field = DataField(0, "blob_field", AtomicType("BLOB"))
        path = os.path.join(self.temp_dir, "fallback-size.blob")
        self._write_single_blob(path, field, b"value")

        for file_size in [None, 0, -1]:
            for descriptor in (False, True):
                with self.subTest(file_size=file_size, descriptor=descriptor):
                    file_io = CountingBlobFileIO(self.temp_dir)
                    reader = FormatBlobReader(
                        file_io, path, [field.name], [field], None, descriptor,
                        file_size=file_size)
                    try:
                        values = reader.read_arrow_batch().column(0).to_pylist()
                        if descriptor:
                            self.assertEqual(BlobDescriptor(path, 4, 5).serialize(), values[0])
                            self.assertEqual((1, 0, 0, 0), file_io.counts())
                        else:
                            self.assertEqual([b"value"], values)
                            self.assertEqual(1, file_io.stat_count)
                            self.assertEqual(1, len(file_io.streams))
                    finally:
                        reader.close()

    def test_split_read_passes_blob_file_size(self):
        from pypaimon.read.split import DataSplit
        from pypaimon.execution.python.read.split_read import (DataEvolutionSplitRead, RawFileSplitRead)

        fields = [
            DataField(0, "id", AtomicType("INT")),
            DataField(1, "blob_field", AtomicType("BLOB")),
        ]
        self.catalog.create_table(
            "test_db.blob_file_size_forwarding",
            Schema(fields, options={
                "blob.file-format": "blob",
                "data-evolution.enabled": "true",
                "row-tracking.enabled": "true",
            }),
            False,
        )
        table = self.catalog.get_table("test_db.blob_file_size_forwarding")
        field = fields[1]
        file = DataFileMeta(
            file_name="data.blob",
            file_size=123,
            row_count=1,
            min_key=None,
            max_key=None,
            key_stats=None,
            value_stats=None,
            min_sequence_number=0,
            max_sequence_number=0,
            schema_id=0,
            level=0,
            extra_files=[],
            first_row_id=0,
            write_cols=[field.name],
            file_path="data.blob",
        )
        split = DataSplit([file], GenericRow([], []), 0)
        raw_read = RawFileSplitRead(table, None, [field], split, False)
        evolution_read = DataEvolutionSplitRead(
            table, None, [field], split, False)

        from pypaimon.common.blob_index_cache import BlobIndexCache
        from pypaimon.common.memory_size import MemorySize
        cache = BlobIndexCache(MemorySize.of_kibi_bytes(32))
        with patch.object(table.catalog_environment, "blob_index_cache", return_value=cache), \
                patch("pypaimon.execution.python.read.split_read.FormatBlobReader") as reader_cls:
            def assert_file_size():
                args, kwargs = reader_cls.call_args
                arguments = inspect.signature(FormatBlobReader).bind_partial(
                    *args, **kwargs
                ).arguments
                self.assertEqual(123, arguments.get("file_size"))
                self.assertIs(cache, arguments.get("index_cache"))

            raw_read.file_reader_supplier(file, False, [field.name], False)
            assert_file_size()

            reader_cls.reset_mock()
            evolution_read._create_raw_blob_file_reader(file, [field.name])
            assert_file_size()

    def test_blob_reader_row_indices_pushdown(self):
        file_io = LocalFileIO(self.temp_dir, Options({}))
        blob_field_name = "blob_field"
        blob_data = [f"value_{i}".encode("utf-8") for i in range(6)]
        schema = pa.schema([pa.field(blob_field_name, pa.large_binary())])
        table = pa.table([blob_data], schema=schema)
        blob_file_path = Path(self.temp_dir) / "row_indices.blob"
        blob_file_url = _to_url(blob_file_path)
        write_blob_file(file_io, blob_file_url, table)

        read_fields = [DataField(0, blob_field_name, AtomicType("BLOB"))]
        reader = FormatBlobReader(
            file_io=file_io,
            file_path=str(blob_file_path),
            read_fields=[blob_field_name],
            full_fields=read_fields,
            push_down_predicate=None,
            blob_as_descriptor=False,
            batch_size=2,
            row_indices=[1, 3, 4],
        )
        try:
            batch = reader.read_arrow_batch()
            self.assertIsNotNone(batch)
            self.assertEqual(batch.column(0).to_pylist(), [blob_data[1], blob_data[3]])

            batch = reader.read_arrow_batch()
            self.assertIsNotNone(batch)
            self.assertEqual(batch.column(0).to_pylist(), [blob_data[4]])

            self.assertIsNone(reader.read_arrow_batch())
        finally:
            reader.close()

    def test_blob_reader_row_indices_out_of_range(self):
        file_io = LocalFileIO(self.temp_dir, Options({}))
        blob_field_name = "blob_field"
        blob_data = [b"value_0", b"value_1"]
        schema = pa.schema([pa.field(blob_field_name, pa.large_binary())])
        table = pa.table([blob_data], schema=schema)
        blob_file_path = Path(self.temp_dir) / "row_indices_out_of_range.blob"
        blob_file_url = _to_url(blob_file_path)
        write_blob_file(file_io, blob_file_url, table)

        read_fields = [DataField(0, blob_field_name, AtomicType("BLOB"))]
        with self.assertRaises(IndexError) as context:
            FormatBlobReader(
                file_io=file_io,
                file_path=str(blob_file_path),
                read_fields=[blob_field_name],
                full_fields=read_fields,
                push_down_predicate=None,
                blob_as_descriptor=False,
                row_indices=[0, 2],
            )

        self.assertIn("Blob row index 2 is out of range", str(context.exception))

    def test_blob_complex_types_throw_exception(self):
        """Test that complex types containing BLOB elements throw exceptions during read/write operations."""
        from pypaimon.schema.data_types import DataField, AtomicType, ArrayType, MultisetType, MapType
        from pypaimon.table.row.blob import BlobData
        from pypaimon.table.row.generic_row import GenericRow, GenericRowSerializer
        from pypaimon.table.row.row_kind import RowKind

        # Set up file I/O
        file_io = LocalFileIO(self.temp_dir, Options({}))

        # ========== Test ArrayType(nullable=True, element_type=AtomicType("BLOB")) ==========
        array_fields = [
            DataField(0, "id", AtomicType("INT")),
            DataField(1, "blob_array", ArrayType(nullable=True, element_type=AtomicType("BLOB"))),
        ]

        # Test serialization throws exception for ArrayType<BLOB>
        array_blob_data = [
            BlobData(b"Array blob 1"),
            BlobData(b"Array blob 2"),
            BlobData(b"Array blob 3")
        ]

        array_row = GenericRow([1, array_blob_data], array_fields, RowKind.INSERT)

        # GenericRowSerializer should throw exception for complex types
        with self.assertRaises(ValueError) as context:
            GenericRowSerializer.to_bytes(array_row)
        self.assertIn("AtomicType", str(context.exception))

        # Note: Python blob codec validation for complex types is tested separately below

        # ========== Test MultisetType(nullable=True, element_type=AtomicType("BLOB")) ==========
        multiset_fields = [
            DataField(0, "id", AtomicType("INT")),
            DataField(1, "blob_multiset", MultisetType(nullable=True, element_type=AtomicType("BLOB"))),
        ]

        # Test serialization throws exception for MultisetType<BLOB>
        multiset_blob_data = [
            BlobData(b"Multiset blob 1"),
            BlobData(b"Multiset blob 2"),
            BlobData(b"Multiset blob 1"),  # Duplicate allowed in multiset
        ]

        multiset_row = GenericRow([2, multiset_blob_data], multiset_fields, RowKind.INSERT)

        # GenericRowSerializer should throw exception for complex types
        with self.assertRaises(ValueError) as context:
            GenericRowSerializer.to_bytes(multiset_row)
        self.assertIn("AtomicType", str(context.exception))
        map_fields = [
            DataField(0, "id", AtomicType("INT")),
            DataField(1, "blob_map", MapType(
                nullable=True, key_type=AtomicType("STRING"), value_type=AtomicType("BLOB")
            )),
        ]

        # Test serialization throws exception for MapType<STRING, BLOB>
        map_blob_data = {
            "document": BlobData(b"Document content"),
            "image": BlobData(b"Image data"),
            "metadata": BlobData(b"Metadata content")
        }

        map_row = GenericRow([3, map_blob_data], map_fields, RowKind.INSERT)

        # GenericRowSerializer should throw exception for complex types
        with self.assertRaises(ValueError) as context:
            GenericRowSerializer.to_bytes(map_row)
        self.assertIn("AtomicType", str(context.exception))

        # ========== Test Python blob codec validation for complex types ==========
        # Test that Python blob codec properly validates and rejects complex types

        # Create a table with multiple columns (should fail - blob format requires single column)
        multi_column_schema = pa.schema([
            pa.field("blob1", pa.large_binary()),
            pa.field("blob2", pa.large_binary())
        ])
        multi_column_table = pa.table([
            [b"blob1_data"],
            [b"blob2_data"]
        ], schema=multi_column_schema)

        multi_column_file = Path(self.temp_dir) / "multi_column.blob"
        multi_column_url = _to_url(multi_column_file)

        # Should throw RuntimeError for multiple columns
        with self.assertRaises(RuntimeError) as context:
            write_blob_file(file_io, multi_column_url, multi_column_table)
        self.assertIn("single column", str(context.exception))

        # Test that Python blob codec supports null values and round-trips correctly
        null_schema = pa.schema([pa.field("blob_with_nulls", pa.large_binary())])
        null_table = pa.table([[b"data", None]], schema=null_schema)

        null_file = Path(self.temp_dir) / "null_data.blob"
        null_file_url = _to_url(null_file)
        write_blob_file(file_io, null_file_url, null_table)

        null_read_fields = [DataField(0, "blob_with_nulls", AtomicType("BLOB"))]
        null_reader = FormatBlobReader(
            file_io=file_io,
            file_path=str(null_file),
            read_fields=["blob_with_nulls"],
            full_fields=null_read_fields,
            push_down_predicate=None,
            blob_as_descriptor=False
        )
        null_batch = null_reader.read_arrow_batch()
        self.assertEqual(null_batch.num_rows, 2)
        self.assertEqual(null_batch.column(0)[0].as_py(), b"data")
        self.assertIsNone(null_batch.column(0)[1].as_py())
        null_reader.close()

        # ========== Test FormatBlobReader with complex type schema ==========
        # Create a valid blob file first
        valid_blob_data = [b"Valid blob content"]
        valid_schema = pa.schema([pa.field("valid_blob", pa.large_binary())])
        valid_table = pa.table([valid_blob_data], schema=valid_schema)

        valid_blob_file = Path(self.temp_dir) / "valid_blob.blob"
        valid_blob_url = _to_url(valid_blob_file)
        write_blob_file(file_io, valid_blob_url, valid_table)

        # Try to read with complex type field definition - this should fail
        # because FormatBlobReader tries to create PyArrow schema with complex types
        complex_read_fields = [
            DataField(0, "valid_blob", ArrayType(nullable=True, element_type=AtomicType("BLOB")))
        ]

        # FormatBlobReader creation should work, but reading should fail due to schema mismatch
        reader = FormatBlobReader(
            file_io=file_io,
            file_path=str(valid_blob_file),
            read_fields=["valid_blob"],
            full_fields=complex_read_fields,
            push_down_predicate=None,
            blob_as_descriptor=False
        )

        # Reading should fail because the schema expects complex type but data is atomic
        with self.assertRaises(Exception) as context:
            reader.read_arrow_batch()
        # The error could be ArrowTypeError or other PyArrow-related errors
        self.assertTrue(
            "ArrowTypeError" in str(type(context.exception)) or
            "TypeError" in str(type(context.exception)) or
            "ValueError" in str(type(context.exception))
        )

        reader.close()

    def test_blob_advanced_scenarios(self):
        """Test advanced blob scenarios: corruption, truncation, zero-length, large blobs, compression, cross-format."""
        from pypaimon.schema.data_types import DataField, AtomicType
        from pypaimon.common.delta_varint_compressor import DeltaVarintCompressor

        # Set up file I/O
        file_io = LocalFileIO(self.temp_dir, Options({}))

        # ========== Test 1: Corrupted file header test ==========

        # Create a valid blob file first
        valid_blob_data = [b"Test blob content for corruption test"]
        valid_schema = pa.schema([pa.field("test_blob", pa.large_binary())])
        valid_table = pa.table([valid_blob_data], schema=valid_schema)

        header_test_file = Path(self.temp_dir) / "header_test.blob"
        header_test_url = _to_url(header_test_file)
        write_blob_file(file_io, header_test_url, valid_table)

        # Read the file and corrupt the header (last 5 bytes: index_length + version)
        with open(header_test_file, 'rb') as f:
            original_data = f.read()

        # Corrupt the version byte (last byte)
        corrupted_data = bytearray(original_data)
        corrupted_data[-1] = 99  # Invalid version (should be 1)

        corrupted_header_file = Path(self.temp_dir) / "corrupted_header.blob"
        with open(corrupted_header_file, 'wb') as f:
            f.write(corrupted_data)

        # Try to read corrupted file - should detect invalid version
        fields = [DataField(0, "test_blob", AtomicType("BLOB"))]

        # Reading should fail due to invalid version
        with self.assertRaises(IOError) as context:
            FormatBlobReader(
                file_io=file_io,
                file_path=str(corrupted_header_file),
                read_fields=["test_blob"],
                full_fields=fields,
                push_down_predicate=None,
                blob_as_descriptor=False
            )
        self.assertIn("Unsupported blob file version", str(context.exception))

        # ========== Test 2: Truncated blob file (mid-blob) read ==========

        # Create a blob file with substantial content
        large_content = b"Large blob content: " + b"X" * 1000 + b" End of content"
        large_blob_data = [large_content]
        large_schema = pa.schema([pa.field("large_blob", pa.large_binary())])
        large_table = pa.table([large_blob_data], schema=large_schema)

        full_blob_file = Path(self.temp_dir) / "full_blob.blob"
        full_blob_url = _to_url(full_blob_file)
        write_blob_file(file_io, full_blob_url, large_table)

        # Read the full file and truncate it in the middle
        with open(full_blob_file, 'rb') as f:
            full_data = f.read()

        # Truncate to about 50% of original size (mid-blob)
        truncated_size = len(full_data) // 2
        truncated_data = full_data[:truncated_size]

        truncated_file = Path(self.temp_dir) / "truncated.blob"
        with open(truncated_file, 'wb') as f:
            f.write(truncated_data)

        # Try to read truncated file - should fail gracefully
        with self.assertRaises((IOError, OSError)) as context:
            FormatBlobReader(
                file_io=file_io,
                file_path=str(truncated_file),
                read_fields=["large_blob"],
                full_fields=fields,
                push_down_predicate=None,
                blob_as_descriptor=False
            )
        # Should detect truncation/incomplete data (either invalid header or invalid version)
        self.assertTrue(
            "cannot read header" in str(context.exception) or
            "Unsupported blob file version" in str(context.exception)
        )

        # ========== Test 3: Zero-length blob handling ==========

        # Create blob with zero-length content
        zero_blob_data = [b""]  # Empty blob
        zero_schema = pa.schema([pa.field("zero_blob", pa.large_binary())])
        zero_table = pa.table([zero_blob_data], schema=zero_schema)

        zero_blob_file = Path(self.temp_dir) / "zero_length.blob"
        zero_blob_url = _to_url(zero_blob_file)
        write_blob_file(file_io, zero_blob_url, zero_table)

        # Verify file was created
        self.assertTrue(file_io.exists(zero_blob_url))
        file_size = file_io.get_file_size(zero_blob_url)
        self.assertGreater(file_size, 0)  # File should have headers even with empty blob

        # Read zero-length blob
        zero_fields = [DataField(0, "zero_blob", AtomicType("BLOB"))]
        zero_reader = FormatBlobReader(
            file_io=file_io,
            file_path=str(zero_blob_file),
            read_fields=["zero_blob"],
            full_fields=zero_fields,
            push_down_predicate=None,
            blob_as_descriptor=False
        )

        zero_batch = zero_reader.read_arrow_batch()
        self.assertIsNotNone(zero_batch)
        self.assertEqual(zero_batch.num_rows, 1)

        # Verify empty blob content
        read_zero_blob = zero_batch.column(0)[0].as_py()
        self.assertEqual(read_zero_blob, b"")
        self.assertEqual(len(read_zero_blob), 0)
        zero_reader.close()

        # ========== Test 4: Large blob (multi-GB range) simulation ==========
        # Simulate large blob without actually creating multi-GB data
        # Test chunked writing and memory-safe reading patterns

        # Create moderately large blob (10MB) to test chunking behavior
        chunk_size = 1024 * 1024  # 1MB chunks
        large_blob_content = b"LARGE_BLOB_CHUNK:" + b"L" * (chunk_size - 17)  # Fill to 1MB

        # Simulate multiple chunks
        simulated_large_data = [large_blob_content * 10]  # 10MB total
        large_sim_schema = pa.schema([pa.field("large_sim_blob", pa.large_binary())])
        large_sim_table = pa.table([simulated_large_data], schema=large_sim_schema)

        large_sim_file = Path(self.temp_dir) / "large_simulation.blob"
        large_sim_url = _to_url(large_sim_file)
        write_blob_file(file_io, large_sim_url, large_sim_table)

        # Verify large file was written
        large_sim_size = file_io.get_file_size(large_sim_url)
        self.assertGreater(large_sim_size, 10 * 1024 * 1024)  # Should be > 10MB

        # Read large blob in memory-safe manner
        large_sim_fields = [DataField(0, "large_sim_blob", AtomicType("BLOB"))]
        large_sim_reader = FormatBlobReader(
            file_io=file_io,
            file_path=str(large_sim_file),
            read_fields=["large_sim_blob"],
            full_fields=large_sim_fields,
            push_down_predicate=None,
            blob_as_descriptor=False
        )

        large_sim_batch = large_sim_reader.read_arrow_batch()
        self.assertIsNotNone(large_sim_batch)
        self.assertEqual(large_sim_batch.num_rows, 1)

        # Verify large blob content (check prefix to avoid loading all into memory for comparison)
        read_large_blob = large_sim_batch.column(0)[0].as_py()
        self.assertTrue(read_large_blob.startswith(b"LARGE_BLOB_CHUNK:"))
        self.assertEqual(len(read_large_blob), len(large_blob_content) * 10)
        large_sim_reader.close()

        # ========== Test 5: Index compression/decompression validation ==========
        # Test DeltaVarintCompressor roundtrip
        test_indices = [0, 100, 250, 1000, 5000, 10000, 50000]

        # Compress indices
        compressed_indices = DeltaVarintCompressor.compress(test_indices)
        self.assertIsInstance(compressed_indices, bytes)
        self.assertGreater(len(compressed_indices), 0)

        # Decompress indices
        decompressed_indices = DeltaVarintCompressor.decompress(compressed_indices)
        self.assertEqual(decompressed_indices, test_indices)

        # Test corruption detection in compressed indices
        if len(compressed_indices) > 1:
            # Corrupt the compressed data
            corrupted_indices = bytearray(compressed_indices)
            corrupted_indices[-1] = (corrupted_indices[-1] + 1) % 256  # Flip last byte

            # Decompression should fail or produce different results
            try:
                corrupted_result = DeltaVarintCompressor.decompress(bytes(corrupted_indices))
                # If decompression succeeds, result should be different
                self.assertNotEqual(corrupted_result, test_indices)
            except Exception:
                pass

        # ========== Test 6: Cross-format guard (multi-field tables) ==========
        # Test that blob format rejects multi-field tables
        multi_field_schema = pa.schema([
            pa.field("blob_field", pa.large_binary()),
            pa.field("string_field", pa.string()),
            pa.field("int_field", pa.int64())
        ])

        multi_field_table = pa.table([
            [b"blob_data_1", b"blob_data_2"],
            ["string_1", "string_2"],
            [100, 200]
        ], schema=multi_field_schema)

        multi_field_file = Path(self.temp_dir) / "multi_field.blob"
        multi_field_url = _to_url(multi_field_file)

        # Should reject multi-field table
        with self.assertRaises(RuntimeError) as context:
            write_blob_file(file_io, multi_field_url, multi_field_table)
        self.assertIn("single column", str(context.exception))

        # Test that blob format rejects non-binary field types
        non_binary_schema = pa.schema([pa.field("string_field", pa.string())])
        non_binary_table = pa.table([["not_binary_data"]], schema=non_binary_schema)

        non_binary_file = Path(self.temp_dir) / "non_binary.blob"
        non_binary_url = _to_url(non_binary_file)

        # Should reject non-binary field
        with self.assertRaises(RuntimeError) as context:
            write_blob_file(file_io, non_binary_url, non_binary_table)
        # Should fail due to type conversion issues (non-binary field can't be converted to BLOB)
        self.assertTrue(
            "large_binary" in str(context.exception) or
            "to_paimon_type" in str(context.exception) or
            "missing" in str(context.exception) or
            "Field must be Blob/BlobData instance" in str(context.exception)
        )

        # Test that blob format supports tables with null values (round-trip)
        null_schema = pa.schema([pa.field("blob_with_null", pa.large_binary())])
        null_table = pa.table([[b"data", None, b"more_data"]], schema=null_schema)

        null_file = Path(self.temp_dir) / "with_nulls.blob"
        null_file_url = _to_url(null_file)
        write_blob_file(file_io, null_file_url, null_table)

        null_read_fields = [DataField(0, "blob_with_null", AtomicType("BLOB"))]
        null_reader = FormatBlobReader(
            file_io=file_io,
            file_path=str(null_file),
            read_fields=["blob_with_null"],
            full_fields=null_read_fields,
            push_down_predicate=None,
            blob_as_descriptor=False
        )
        null_batch = null_reader.read_arrow_batch()
        self.assertEqual(null_batch.num_rows, 3)
        self.assertEqual(null_batch.column(0)[0].as_py(), b"data")
        self.assertIsNone(null_batch.column(0)[1].as_py())
        self.assertEqual(null_batch.column(0)[2].as_py(), b"more_data")
        null_reader.close()

    def test_blob_write_with_raw_bytes_starting_with_v1_prefix(self):
        file_io = LocalFileIO(self.temp_dir, Options({}))
        raw_bytes = b"\x01not-a-blob-descriptor-payload"

        blob_file_path = Path(self.temp_dir) / "raw_prefix_bytes.blob"
        blob_file_url = _to_url(blob_file_path)
        schema = pa.schema([pa.field("payload", pa.large_binary())])
        table = pa.table([[raw_bytes]], schema=schema)

        # Should be treated as plain bytes instead of descriptor bytes.
        write_blob_file(file_io, blob_file_url, table)

        fields = [DataField(0, "payload", AtomicType("BLOB"))]
        reader = FormatBlobReader(
            file_io=file_io,
            file_path=str(blob_file_path),
            read_fields=["payload"],
            full_fields=fields,
            push_down_predicate=None,
            blob_as_descriptor=False
        )
        try:
            batch = reader.read_arrow_batch()
            self.assertIsNotNone(batch)
            self.assertEqual(batch.column(0)[0].as_py(), raw_bytes)
        finally:
            reader.close()

    def test_blob_end_to_end_with_descriptor(self):
        # Set up file I/O
        file_io = LocalFileIO(self.temp_dir, Options({}))

        # ========== Step 1: Write data to local file ==========
        # Create test data and write it to a local file
        test_content = b'This is test blob content stored in an external file for descriptor testing.'
        # Write the test content to a local file
        local_data_file = Path(self.temp_dir) / "external_blob"
        with open(local_data_file, 'wb') as f:
            f.write(test_content)
        # Verify the file was created and has the correct content
        self.assertTrue(local_data_file.exists())
        with open(local_data_file, 'rb') as f:
            written_content = f.read()
        self.assertEqual(written_content, test_content)

        # ========== Step 2: Use this file as blob descriptor ==========
        # Create a BlobDescriptor pointing to the local file
        blob_descriptor = BlobDescriptor(
            uri=str(local_data_file),
            offset=0,
            length=len(test_content)
        )
        # Serialize the descriptor to bytes (this is what would be stored in the blob column)
        descriptor_bytes = blob_descriptor.serialize()
        self.assertIsInstance(descriptor_bytes, bytes)
        self.assertGreater(len(descriptor_bytes), 0)

        # Create PyArrow table with the serialized descriptor
        blob_field_name = "blob_descriptor_field"
        schema = pa.schema([pa.field(blob_field_name, pa.large_binary())])
        table = pa.table([[descriptor_bytes]], schema=schema)

        # Write the blob file. The write path adaptively handles descriptor bytes.
        blob_file_path = Path(self.temp_dir) / "descriptor_blob.blob"
        blob_file_url = _to_url(blob_file_path)
        write_blob_file(file_io, blob_file_url, table)
        # Verify the blob file was created
        self.assertTrue(file_io.exists(blob_file_url))
        file_size = file_io.get_file_size(blob_file_url)
        self.assertGreater(file_size, 0)

        # ========== Step 3: Read data and check ==========
        # Define schema for reading
        read_fields = [DataField(0, blob_field_name, AtomicType("BLOB"))]
        reader = FormatBlobReader(
            file_io=file_io,
            file_path=str(blob_file_path),
            read_fields=[blob_field_name],
            full_fields=read_fields,
            push_down_predicate=None,
            blob_as_descriptor=True
        )

        # Read with blob_as_descriptor=True (read output as descriptor bytes)
        batch = reader.read_arrow_batch()
        self.assertIsNotNone(batch)
        self.assertEqual(batch.num_rows, 1)
        self.assertEqual(batch.num_columns, 1)

        read_blob_bytes = batch.column(0)[0].as_py()
        self.assertIsInstance(read_blob_bytes, bytes)

        # Deserialize the returned descriptor
        returned_descriptor = BlobDescriptor.deserialize(read_blob_bytes)

        # The returned descriptor should point to the blob file (simplified implementation)
        # because the current implementation creates a descriptor pointing to the blob file location
        self.assertEqual(returned_descriptor.uri, str(blob_file_path))
        self.assertGreater(returned_descriptor.offset, 0)  # Should have some offset in the blob file

        reader.close()

        reader_content = FormatBlobReader(
            file_io=file_io,
            file_path=str(blob_file_path),
            read_fields=[blob_field_name],
            full_fields=read_fields,
            push_down_predicate=None,
            blob_as_descriptor=False
        )
        batch_content = reader_content.read_arrow_batch()
        self.assertIsNotNone(batch_content)
        self.assertEqual(batch_content.num_rows, 1)
        read_content_bytes = batch_content.column(0)[0].as_py()
        self.assertIsInstance(read_content_bytes, bytes)
        # With blob_as_descriptor=False, we should get the actual blob content
        self.assertEqual(read_content_bytes, test_content)
        reader_content.close()

    def test_null_blob_write(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        output = io.BytesIO()
        writer = BlobFormatWriter(output)

        row_with_null = GenericRow(
            [None],
            [DataField(0, "blob_field", AtomicType("BLOB"))],
            RowKind.INSERT
        )
        writer.add_element(row_with_null)
        self.assertEqual(writer.lengths, [-1])
        self.assertEqual(writer.position, 0)

    @staticmethod
    def _write_blob_record_with_crc_backend(backend):
        from pypaimon.execution.python.write import blob_format_writer

        output = io.BytesIO()
        payload = b'blob-crc-payload' * 1024
        with patch.object(blob_format_writer, 'crc_backend', backend):
            writer = blob_format_writer.BlobFormatWriter(output)
            writer.add_blob('blob_field', BlobData(payload))
        return output.getvalue(), payload

    def test_blob_crc_fallback_matches_zlib(self):
        record, _ = self._write_blob_record_with_crc_backend(zlib)
        self._assert_record_crc(record)

    def test_blob_array_crc_includes_record_length(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        output = io.BytesIO()
        writer = BlobFormatWriter(output)
        writer.add_blob_array(
            'blob_field', [BlobData(b'first'), None, BlobData(b'second')])
        self._assert_record_crc(output.getvalue())

    def test_blob_map_crc_includes_record_length(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        output = io.BytesIO()
        writer = BlobFormatWriter(output)
        writer.add_blob_map(
            'blob_field', {'key': BlobData(b'value')}, AtomicType('STRING'))
        self._assert_record_crc(output.getvalue())

    def _assert_record_crc(self, record):
        expected_crc = zlib.crc32(record[:-4]) & 0xffffffff
        actual_crc = struct.unpack('<I', record[-4:])[0]
        self.assertEqual(expected_crc, actual_crc)

    def test_blob_crc_isal_matches_zlib(self):
        try:
            from isal import isal_zlib
        except ImportError:
            self.skipTest('isal is not available on this platform')

        zlib_record, _ = self._write_blob_record_with_crc_backend(zlib)
        isal_record, _ = self._write_blob_record_with_crc_backend(isal_zlib)
        self.assertEqual(zlib_record, isal_record)

    def test_null_blob_read(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        file_io = LocalFileIO(self.temp_dir, Options({}))
        blob_file_path = os.path.join(self.temp_dir, "null_blob.blob")

        output = open(blob_file_path, 'wb')
        writer = BlobFormatWriter(output)
        fields = [DataField(0, "blob_field", AtomicType("BLOB"))]
        writer.add_element(GenericRow([BlobData(b"hello")], fields, RowKind.INSERT))
        writer.add_element(GenericRow([None], fields, RowKind.INSERT))
        writer.add_element(GenericRow([BlobData(b"world")], fields, RowKind.INSERT))
        writer.close()

        blob_field_name = "blob_field"
        read_fields = [DataField(0, blob_field_name, AtomicType("BLOB"))]
        reader = FormatBlobReader(
            file_io=file_io,
            file_path=blob_file_path,
            read_fields=[blob_field_name],
            full_fields=read_fields,
            push_down_predicate=None,
            blob_as_descriptor=False
        )

        batch = reader.read_arrow_batch()
        self.assertIsNotNone(batch)
        self.assertEqual(batch.num_rows, 3)
        self.assertEqual(batch.column(0)[0].as_py(), b"hello")
        self.assertIsNone(batch.column(0)[1].as_py())
        self.assertEqual(batch.column(0)[2].as_py(), b"world")
        reader.close()

    def test_null_blob_read_as_descriptor(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        file_io = LocalFileIO(self.temp_dir, Options({}))
        blob_file_path = os.path.join(self.temp_dir, "null_desc.blob")

        output = open(blob_file_path, 'wb')
        writer = BlobFormatWriter(output)
        fields = [DataField(0, "blob_field", AtomicType("BLOB"))]
        writer.add_element(GenericRow([BlobData(b"hello")], fields, RowKind.INSERT))
        writer.add_element(GenericRow([None], fields, RowKind.INSERT))
        writer.add_element(GenericRow([BlobData(b"world")], fields, RowKind.INSERT))
        writer.close()

        blob_field_name = "blob_field"
        read_fields = [DataField(0, blob_field_name, AtomicType("BLOB"))]
        reader = FormatBlobReader(
            file_io=file_io,
            file_path=blob_file_path,
            read_fields=[blob_field_name],
            full_fields=read_fields,
            push_down_predicate=None,
            blob_as_descriptor=True
        )

        batch = reader.read_arrow_batch()
        self.assertIsNotNone(batch)
        self.assertEqual(batch.num_rows, 3)
        desc0 = BlobDescriptor.deserialize(batch.column(0)[0].as_py())
        self.assertEqual(desc0.uri, blob_file_path)
        self.assertIsNone(batch.column(0)[1].as_py())
        desc2 = BlobDescriptor.deserialize(batch.column(0)[2].as_py())
        self.assertEqual(desc2.uri, blob_file_path)
        reader.close()

    def test_placeholder_blob_write_read(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        file_io = LocalFileIO(self.temp_dir, Options({}))
        blob_file_path = os.path.join(self.temp_dir, "placeholder_blob.blob")

        output = open(blob_file_path, 'wb')
        writer = BlobFormatWriter(output)
        fields = [DataField(0, "blob_field", AtomicType("BLOB"))]
        writer.add_element(GenericRow([BlobData(b"hello")], fields, RowKind.INSERT))
        writer.add_element(GenericRow([Blob.PLACE_HOLDER], fields, RowKind.INSERT))
        writer.add_element(GenericRow([None], fields, RowKind.INSERT))
        writer.add_element(GenericRow([BlobData(b"world")], fields, RowKind.INSERT))
        self.assertEqual(
            writer.lengths[1:3],
            [BlobFormatWriter.PLACE_HOLDER_LENGTH, BlobFormatWriter.NULL_LENGTH])
        writer.close()

        with open(blob_file_path, 'rb') as blob_file:
            blob_file.seek(-1, os.SEEK_END)
            self.assertEqual(blob_file.read(1), struct.pack('<B', BlobFormatWriter.VERSION))

        blob_field_name = "blob_field"
        read_fields = [DataField(0, blob_field_name, AtomicType("BLOB"))]
        reader = FormatBlobReader(
            file_io=file_io,
            file_path=blob_file_path,
            read_fields=[blob_field_name],
            full_fields=read_fields,
            push_down_predicate=None,
            blob_as_descriptor=False
        )

        self.assertEqual(reader.blob_lengths[1], BlobFormatWriter.PLACE_HOLDER_LENGTH)
        iterator = BlobRecordIterator(
            file_io, blob_file_path, reader.blob_lengths, reader.blob_offsets, blob_field_name)
        self.assertEqual(next(iterator).values[0].to_data(), b"hello")
        self.assertIs(next(iterator).values[0], Blob.PLACE_HOLDER)
        self.assertIsNone(next(iterator).values[0])
        self.assertEqual(next(iterator).values[0].to_data(), b"world")

        self.assertEqual(
            [b"hello", None, None, b"world"],
            reader.read_arrow_batch().column(0).to_pylist())
        reader.close()

    def test_placeholder_blob_read_as_descriptor(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        file_io = LocalFileIO(self.temp_dir, Options({}))
        blob_file_path = os.path.join(self.temp_dir, "placeholder_desc.blob")

        output = open(blob_file_path, 'wb')
        writer = BlobFormatWriter(output)
        fields = [DataField(0, "blob_field", AtomicType("BLOB"))]
        writer.add_element(GenericRow([Blob.PLACE_HOLDER], fields, RowKind.INSERT))
        writer.add_element(GenericRow([BlobData(b"world")], fields, RowKind.INSERT))
        writer.close()

        blob_field_name = "blob_field"
        read_fields = [DataField(0, blob_field_name, AtomicType("BLOB"))]
        reader = FormatBlobReader(
            file_io=file_io,
            file_path=blob_file_path,
            read_fields=[blob_field_name],
            full_fields=read_fields,
            push_down_predicate=None,
            blob_as_descriptor=True
        )

        values = reader.read_arrow_batch().column(0).to_pylist()
        self.assertIsNone(values[0])
        descriptor = BlobDescriptor.deserialize(values[1])
        self.assertEqual(blob_file_path, descriptor.uri)
        self.assertEqual(len(b"world"), descriptor.length)
        reader.close()

    def test_array_blob_write_read(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        file_io = LocalFileIO(self.temp_dir, Options({}))
        blob_file_path = os.path.join(self.temp_dir, "array_blob.blob")

        fields = [
            DataField(
                0,
                "blob_array",
                ArrayType(True, AtomicType("BLOB")),
            )
        ]
        with open(blob_file_path, 'wb') as output:
            writer = BlobFormatWriter(output)
            writer.add_element(GenericRow(
                [[BlobData(b"hello"), None, BlobData(b"world")]],
                fields,
                RowKind.INSERT,
            ))
            writer.add_element(GenericRow([None], fields, RowKind.INSERT))
            writer.add_element(GenericRow([[]], fields, RowKind.INSERT))
            writer.add_element(GenericRow(
                [[BlobData(b"last")]],
                fields,
                RowKind.INSERT,
            ))
            writer.close()

        reader = FormatBlobReader(
            file_io=file_io,
            file_path=blob_file_path,
            read_fields=["blob_array"],
            full_fields=fields,
            push_down_predicate=None,
            blob_as_descriptor=False,
        )
        batch = reader.read_arrow_batch()
        self.assertEqual(batch.column(0).to_pylist(), [
            [b"hello", None, b"world"],
            None,
            [],
            [b"last"],
        ])
        reader.close()

    def test_array_blob_parallelism_uses_concurrent_resolver(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        file_io = LocalFileIO(self.temp_dir, Options({}))
        blob_file_path = os.path.join(self.temp_dir, "array_blob_parallel.blob")
        fields = [DataField(
            0,
            "blob_array",
            ArrayType(True, AtomicType("BLOB")),
        )]
        with open(blob_file_path, 'wb') as output:
            writer = BlobFormatWriter(output)
            writer.add_element(GenericRow(
                [[BlobData(b"a"), None, BlobData(b"bc")]],
                fields,
                RowKind.INSERT,
            ))
            writer.add_element(GenericRow(
                [[BlobData(b"def")]],
                fields,
                RowKind.INSERT,
            ))
            writer.close()

        calls = []
        range_reads = []
        original_read = file_io.read_blobs_concurrent
        original_open = file_io.new_input_stream

        def read_blobs_concurrent(blobs, parallelism):
            calls.append((list(blobs), parallelism))
            return original_read(blobs, parallelism)

        def new_input_stream(path):
            stream = original_open(path)

            class TrackingStream:
                def read(self, length=-1):
                    return stream.read(length)

                def seek(self, offset, whence=0):
                    return stream.seek(offset, whence)

                def tell(self):
                    return stream.tell()

                def read_at(self, length, offset):
                    range_reads.append((path, offset, length))
                    return os.pread(stream.fileno(), length, offset)

                def close(self):
                    stream.close()

            return TrackingStream()

        file_io.read_blobs_concurrent = read_blobs_concurrent
        file_io.new_input_stream = new_input_stream
        reader = FormatBlobReader(
            file_io=file_io,
            file_path=blob_file_path,
            read_fields=["blob_array"],
            full_fields=fields,
            push_down_predicate=None,
            blob_as_descriptor=False,
            blob_parallelism=4,
        )

        # The reader has already fetched its footer/index; count payload ranges below.
        range_reads.clear()
        batch = reader.read_arrow_batch()

        self.assertEqual(
            batch.column(0).to_pylist(),
            [[b"a", None, b"bc"], [b"def"]],
        )
        self.assertEqual(len(calls), 1)
        self.assertEqual(len(calls[0][0]), 3)
        self.assertEqual(calls[0][1], 4)
        self.assertEqual(len(range_reads), 1)
        reader.close()

    def test_array_blob_serial_read_uses_single_payload_read(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        file_io = LocalFileIO(self.temp_dir, Options({}))
        blob_file_path = os.path.join(self.temp_dir, "array_blob_serial.blob")
        fields = [DataField(
            0,
            "blob_array",
            ArrayType(True, AtomicType("BLOB")),
        )]
        with open(blob_file_path, 'wb') as output:
            writer = BlobFormatWriter(output)
            writer.add_element(GenericRow(
                [[BlobData(b"a"), BlobData(b"bc"), BlobData(b"def")]],
                fields,
                RowKind.INSERT,
            ))
            writer.close()

        reader = FormatBlobReader(
            file_io=file_io,
            file_path=blob_file_path,
            read_fields=["blob_array"],
            full_fields=fields,
            push_down_predicate=None,
            blob_as_descriptor=False,
        )
        blob_lengths = list(reader.blob_lengths)
        blob_offsets = list(reader.blob_offsets)
        reader.close()

        class TrackingStream:
            def __init__(self, path):
                self.stream = open(path, 'rb')
                self.read_sizes = []

            def seek(self, position, whence=0):
                return self.stream.seek(position, whence)

            def read(self, size=-1):
                self.read_sizes.append(size)
                return self.stream.read(size)

            def close(self):
                self.stream.close()

        stream = TrackingStream(blob_file_path)
        iterator = BlobRecordIterator(
            file_io,
            blob_file_path,
            blob_lengths,
            blob_offsets,
            fields[0],
            stream,
        )

        blobs = next(iterator).values[0]

        self.assertEqual([blob.to_data() for blob in blobs], [b"a", b"bc", b"def"])
        self.assertEqual(stream.read_sizes[-1], 6)
        stream.close()

    def test_file_io_write_array_blob(self):
        file_io = LocalFileIO(self.temp_dir, Options({}))
        blob_file_path = Path(self.temp_dir) / "array_blob_file_io.blob"
        blob_file_url = _to_url(blob_file_path)

        arrow_type = pa.list_(pa.large_binary())
        table = pa.table(
            [pa.array([[b"one", None], None, [b"two"]], type=arrow_type)],
            schema=pa.schema([pa.field("blob_array", arrow_type)]),
        )
        write_blob_file(file_io, blob_file_url, table)

        fields = [
            DataField(
                0,
                "blob_array",
                ArrayType(True, AtomicType("BLOB")),
            )
        ]
        reader = FormatBlobReader(
            file_io=file_io,
            file_path=str(blob_file_path),
            read_fields=["blob_array"],
            full_fields=fields,
            push_down_predicate=None,
            blob_as_descriptor=False,
        )
        batch = reader.read_arrow_batch()
        self.assertEqual(batch.column(0).to_pylist(), [
            [b"one", None],
            None,
            [b"two"],
        ])
        reader.close()

    def test_array_blob_read_as_descriptor(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        file_io = LocalFileIO(self.temp_dir, Options({}))
        blob_file_path = os.path.join(self.temp_dir, "array_blob_desc.blob")

        fields = [
            DataField(
                0,
                "blob_array",
                ArrayType(True, AtomicType("BLOB")),
            )
        ]
        with open(blob_file_path, 'wb') as output:
            writer = BlobFormatWriter(output)
            writer.add_element(GenericRow(
                [[BlobData(b"hello"), None, BlobData(b"world")]],
                fields,
                RowKind.INSERT,
            ))
            writer.close()

        reader = FormatBlobReader(
            file_io=file_io,
            file_path=blob_file_path,
            read_fields=["blob_array"],
            full_fields=fields,
            push_down_predicate=None,
            blob_as_descriptor=True,
        )
        batch = reader.read_arrow_batch()
        values = batch.column(0)[0].as_py()
        self.assertEqual(len(values), 3)
        desc0 = BlobDescriptor.deserialize(values[0])
        self.assertEqual(desc0.uri, blob_file_path)
        self.assertEqual(desc0.length, len(b"hello"))
        self.assertIsNone(values[1])
        desc2 = BlobDescriptor.deserialize(values[2])
        self.assertEqual(desc2.uri, blob_file_path)
        self.assertEqual(desc2.length, len(b"world"))
        reader.close()

    def test_array_blob_placeholder_write_read(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        file_io = LocalFileIO(self.temp_dir, Options({}))
        blob_file_path = os.path.join(self.temp_dir, "array_placeholder.blob")

        fields = [
            DataField(
                0,
                "blob_array",
                ArrayType(True, AtomicType("BLOB")),
            )
        ]
        with open(blob_file_path, 'wb') as output:
            writer = BlobFormatWriter(output)
            writer.add_element(GenericRow(
                [[BlobData(b"hello")]],
                fields,
                RowKind.INSERT,
            ))
            writer.add_element(GenericRow(
                [Blob.ARRAY_PLACE_HOLDER],
                fields,
                RowKind.INSERT,
            ))
            writer.close()

        reader = FormatBlobReader(
            file_io=file_io,
            file_path=blob_file_path,
            read_fields=["blob_array"],
            full_fields=fields,
            push_down_predicate=None,
            blob_as_descriptor=False,
        )
        iterator = BlobRecordIterator(
            file_io,
            blob_file_path,
            reader.blob_lengths,
            reader.blob_offsets,
            fields[0],
        )
        self.assertEqual(next(iterator).values[0][0].to_data(), b"hello")
        self.assertIs(next(iterator).values[0], Blob.ARRAY_PLACE_HOLDER)
        self.assertEqual(
            [[b"hello"], None],
            reader.read_arrow_batch().column(0).to_pylist())
        reader.close()

    def test_reject_malformed_array_blob_payloads(self):
        cases = [
            (
                self._array_blob_payload(b"a", [1], version=0),
                "Unsupported ARRAY<BLOB> payload version",
            ),
            (
                self._array_blob_payload(b"a", [1], element_count=0x80000000),
                "Invalid ARRAY<BLOB> element count",
            ),
            (
                self._array_blob_payload(b"a", [1], index_length=100),
                "Invalid ARRAY<BLOB> element index length",
            ),
            (
                self._array_blob_payload(b"", [], index=b"\x80"),
                "Invalid ARRAY<BLOB> element index",
            ),
            (
                self._array_blob_payload(b"a", [-2]),
                "Invalid ARRAY<BLOB> element length",
            ),
            (
                self._array_blob_payload(b"a", [2]),
                "element lengths exceed the payload data length",
            ),
        ]

        field = DataField(0, "blob_array", ArrayType(True, AtomicType("BLOB")))
        for payload, expected_message in cases:
            with self.subTest(expected_message=expected_message):
                iterator = BlobRecordIterator(
                    None,
                    "unused",
                    [],
                    [],
                    field,
                    input_stream=io.BytesIO(payload),
                )
                with self.assertRaisesRegex(ValueError, expected_message):
                    iterator._read_blob_array(0, len(payload))

    @staticmethod
    def _array_blob_payload(
        data, element_lengths, version=BlobRecordIterator.ARRAY_VERSION,
        element_count=None, index_length=None, index=None,
    ):
        if index is None:
            index = DeltaVarintCompressor.compress(element_lengths)
        if element_count is None:
            element_count = len(element_lengths)
        if index_length is None:
            index_length = len(index)
        return (
            struct.pack(
                '<IBI',
                BlobRecordIterator.ARRAY_MAGIC_NUMBER,
                version,
                element_count,
            )
            + data
            + index
            + struct.pack('<I', index_length)
        )

    def test_blob_golden_bytes(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        source_file_path = os.path.join(self.temp_dir, "source.bin")
        with open(source_file_path, 'wb') as source_file:
            source_file.write(b"descriptor")

        blob_file_path = os.path.join(self.temp_dir, "blob_golden.blob")
        fields = [DataField(0, "blob", AtomicType("BLOB"))]
        writer = BlobFormatWriter(open(blob_file_path, 'wb'))
        writer.add_element(GenericRow([BlobData(b"inline")], fields, RowKind.INSERT))
        writer.add_element(
            GenericRow([Blob.from_local(source_file_path)], fields, RowKind.INSERT)
        )
        writer.add_element(GenericRow([None], fields, RowKind.INSERT))
        writer.add_element(GenericRow([Blob.PLACE_HOLDER], fields, RowKind.INSERT))
        writer.close()

        with open(blob_file_path, 'rb') as blob_file:
            self.assertEqual(
                blob_file.read().hex(),
                "cf114e58696e6c696e6516000000000000002960c8e9"
                "cf114e5864657363726970746f721a000000000000003f69146b"
                "2c0835010400000001",
            )

    def test_array_blob_golden_bytes(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        source_file_path = os.path.join(self.temp_dir, "source.bin")
        with open(source_file_path, 'wb') as source_file:
            source_file.write(b"descriptor")

        blob_file_path = os.path.join(self.temp_dir, "array_golden.blob")
        fields = [DataField(
            0,
            "blob_array",
            ArrayType(True, AtomicType("BLOB")),
        )]
        writer = BlobFormatWriter(open(blob_file_path, 'wb'))
        writer.add_element(GenericRow([[]], fields, RowKind.INSERT))
        writer.add_element(GenericRow(
            [[
                BlobData(b"inline"),
                None,
                BlobData(b""),
                Blob.from_local(source_file_path),
            ]],
            fields,
            RowKind.INSERT,
        ))
        writer.add_element(GenericRow([None], fields, RowKind.INSERT))
        writer.add_element(
            GenericRow([Blob.ARRAY_PLACE_HOLDER], fields, RowKind.INSERT)
        )
        writer.close()

        with open(blob_file_path, 'rb') as blob_file:
            self.assertEqual(
                blob_file.read().hex(),
                "cf114e58424342410100000000000000001d000000000000009bd49157"
                "cf114e58424342410104000000696e6c696e6564657363726970746f72"
                "0c0d0214040000003100000000000000d08307713a2863010400000001",
            )

    def test_map_blob_golden_bytes(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        blob_file_path = os.path.join(self.temp_dir, "map_golden.blob")
        fields = [DataField(
            0,
            "blob_map",
            MapType(True, AtomicType("STRING"), AtomicType("BLOB")),
        )]
        entries = [
            (None, None),
            ("", BlobData(b"")),
            ("inline", BlobData(b"data")),
            ("descriptor", BlobData(b"descriptor")),
        ]

        writer = BlobFormatWriter(open(blob_file_path, 'wb'))
        writer.add_element(GenericRow([{}], fields, RowKind.INSERT))
        writer.add_element(GenericRow([entries], fields, RowKind.INSERT))
        writer.add_element(GenericRow([None], fields, RowKind.INSERT))
        writer.add_element(GenericRow([Blob.MAP_PLACE_HOLDER], fields, RowKind.INSERT))
        writer.close()

        with open(blob_file_path, 'rb') as blob_file:
            self.assertEqual(
                blob_file.read().hex(),
                "cf114e584243424d010000000000000000000000002100000000000000"
                "8360591ecf114e584243424d0104000000696e6c696e65646573637269"
                "70746f726461746164657363726970746f7201020c080102080c040000"
                "000400000047000000000000006c9f5981424c8f01010500000001",
            )

    def test_read_java_map_blob_golden_bytes(self):
        file_io = LocalFileIO(self.temp_dir, Options({}))
        blob_file_path = os.path.join(self.temp_dir, "java_map_golden.blob")
        java_golden_bytes = bytes.fromhex(
            "cf114e584243424d010000000000000000000000002100000000000000"
            "8360591ecf114e584243424d0104000000696e6c696e65646573637269"
            "70746f726461746164657363726970746f7201020c080102080c040000"
            "000400000047000000000000006c9f5981424c8f01010500000001"
        )
        with open(blob_file_path, 'wb') as blob_file:
            blob_file.write(java_golden_bytes)

        field = DataField(
            0,
            "blob_map",
            MapType(True, AtomicType("STRING"), AtomicType("BLOB")),
        )
        reader = FormatBlobReader(
            file_io=file_io,
            file_path=blob_file_path,
            read_fields=[field.name],
            full_fields=[field],
            push_down_predicate=None,
            blob_as_descriptor=False,
        )
        try:
            self.assertEqual(reader.blob_lengths, [33, 71, -1, -2])
            iterator = BlobRecordIterator(
                file_io,
                blob_file_path,
                reader.blob_lengths,
                reader.blob_offsets,
                field,
                input_stream=reader._input_stream,
            )

            self.assertEqual(next(iterator).values[0], {})
            blob_map = next(iterator).values[0]
            self.assertEqual(list(blob_map), [None, "", "inline", "descriptor"])
            self.assertIsNone(blob_map[None])
            self.assertEqual(blob_map[""].to_data(), b"")
            self.assertEqual(blob_map["inline"].to_data(), b"data")
            self.assertEqual(blob_map["descriptor"].to_data(), b"descriptor")
            self.assertIsNone(next(iterator).values[0])
            self.assertIs(next(iterator).values[0], Blob.MAP_PLACE_HOLDER)
            with self.assertRaises(StopIteration):
                next(iterator)
        finally:
            reader.close()

    def test_map_blob_write_read(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        file_io = LocalFileIO(self.temp_dir, Options({}))
        blob_file_path = os.path.join(self.temp_dir, "map_blob.blob")
        fields = [DataField(
            0,
            "blob_map",
            MapType(True, AtomicType("STRING"), AtomicType("BLOB")),
        )]

        writer = BlobFormatWriter(open(blob_file_path, 'wb'))
        writer.write_value(
            {"alpha": b"a", "null": None, "empty": b""},
            fields,
        )
        writer.add_element(GenericRow([None], fields, RowKind.INSERT))
        writer.add_element(GenericRow([{}], fields, RowKind.INSERT))
        writer.add_element(GenericRow(
            [{"omega": BlobData(b"last")}],
            fields,
            RowKind.INSERT,
        ))
        writer.close()

        reader = FormatBlobReader(
            file_io=file_io,
            file_path=blob_file_path,
            read_fields=["blob_map"],
            full_fields=fields,
            push_down_predicate=None,
            blob_as_descriptor=False,
        )
        self.assertEqual(
            [("value", b"body"), ("null", None)],
            reader._map_value_for_arrow(
                {"value": BlobData(b"body"), "null": None},
                "blob_map",
                0,
                [],
            ),
        )
        values = reader.read_arrow_batch().column(0).to_pylist()
        self.assertEqual(dict(values[0]), {"alpha": b"a", "null": None, "empty": b""})
        self.assertIsNone(values[1])
        self.assertEqual(values[2], [])
        self.assertEqual(dict(values[3]), {"omega": b"last"})
        reader.close()

        selected_reader = FormatBlobReader(
            file_io=file_io,
            file_path=blob_file_path,
            read_fields=["blob_map"],
            full_fields=fields,
            push_down_predicate=None,
            blob_as_descriptor=False,
            row_indices=[3, 0],
        )
        selected = selected_reader.read_arrow_batch().column(0).to_pylist()
        self.assertEqual(dict(selected[0]), {"omega": b"last"})
        self.assertEqual(
            dict(selected[1]),
            {"alpha": b"a", "null": None, "empty": b""},
        )
        selected_reader.close()

    def test_map_blob_descriptor_and_parallel_reads(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        file_io = LocalFileIO(self.temp_dir, Options({}))
        blob_file_path = os.path.join(self.temp_dir, "map_blob_descriptor.blob")
        fields = [DataField(
            0,
            "blob_map",
            MapType(True, AtomicType("STRING"), AtomicType("BLOB")),
        )]

        writer = BlobFormatWriter(open(blob_file_path, 'wb'))
        writer.add_element(GenericRow(
            [[("a", BlobData(b"x")), ("b", BlobData(b"yz")), ("n", None)]],
            fields,
            RowKind.INSERT,
        ))
        writer.close()

        descriptor_reader = FormatBlobReader(
            file_io=file_io,
            file_path=blob_file_path,
            read_fields=["blob_map"],
            full_fields=fields,
            push_down_predicate=None,
            blob_as_descriptor=True,
        )
        descriptors = dict(descriptor_reader.read_arrow_batch().column(0)[0].as_py())
        descriptor_a = BlobDescriptor.deserialize(descriptors["a"])
        descriptor_b = BlobDescriptor.deserialize(descriptors["b"])
        self.assertEqual((descriptor_a.offset, descriptor_a.length), (16, 1))
        self.assertEqual((descriptor_b.offset, descriptor_b.length), (17, 2))
        self.assertIsNone(descriptors["n"])
        descriptor_reader.close()

        calls = []
        original_read = file_io.read_blobs_concurrent

        def read_blobs_concurrent(blobs, parallelism):
            calls.append((list(blobs), parallelism))
            return original_read(blobs, parallelism)

        file_io.read_blobs_concurrent = read_blobs_concurrent
        parallel_reader = FormatBlobReader(
            file_io=file_io,
            file_path=blob_file_path,
            read_fields=["blob_map"],
            full_fields=fields,
            push_down_predicate=None,
            blob_as_descriptor=False,
            blob_parallelism=4,
        )
        blobs_to_resolve = []
        self.assertEqual(
            [("a", None), ("n", None), ("b", None)],
            parallel_reader._map_value_for_arrow(
                {
                    "a": BlobData(b"x"),
                    "n": None,
                    "b": BlobData(b"yz"),
                },
                "blob_map",
                0,
                blobs_to_resolve,
            ),
        )
        self.assertEqual([0, 2], [target[3] for target in blobs_to_resolve])
        values = dict(parallel_reader.read_arrow_batch().column(0)[0].as_py())
        self.assertEqual(values, {"a": b"x", "b": b"yz", "n": None})
        self.assertEqual(len(calls), 1)
        self.assertEqual(len(calls[0][0]), 2)
        self.assertEqual(calls[0][1], 4)
        parallel_reader.close()

    def test_map_blob_descriptor_coalesces_indexes_without_reading_values(self):
        field = DataField(
            0, "blob_map", MapType(True, AtomicType("STRING"), AtomicType("BLOB")))
        value_data = b"payload" * 1024
        key_lengths = [1, 1, 1]
        value_lengths = [len(value_data), -1, 0]
        payload = self._map_blob_payload(
            b"abc", value_data, key_lengths, value_lengths)
        prefix = b"preceding row"
        value_start = len(prefix) + BlobRecordIterator.MAP_HEADER_SIZE + 3
        index_start = value_start + len(value_data)
        index_length = (len(DeltaVarintCompressor.compress(key_lengths))
                        + len(DeltaVarintCompressor.compress(value_lengths)))
        reads = []

        class TrackingStream(io.BytesIO):
            def read(self, size=-1):
                start = self.tell()
                reads.append((start, size))
                if start < index_start and start + size > value_start:
                    raise AssertionError("Descriptor read touched BLOB value data")
                return super().read(size)

        with TrackingStream(prefix + payload) as stream:
            iterator = BlobRecordIterator(
                None, "test.blob", [], [], field,
                input_stream=stream, blob_as_descriptor=True)
            result = iterator._read_blob_map(len(prefix), len(payload))
            self.assertEqual(list(result), ['a', 'b', 'c'])
            descriptor = result['a'].to_descriptor()
            self.assertEqual((descriptor.offset, descriptor.length),
                             (value_start, len(value_data)))
            self.assertIsNone(result['b'])
            self.assertEqual(result['c'].to_descriptor().length, 0)

        self.assertEqual(reads, [
            (len(prefix), BlobRecordIterator.MAP_HEADER_SIZE),
            (len(prefix) + len(payload) - BlobRecordIterator.MAP_INDEX_LENGTHS_SIZE,
             BlobRecordIterator.MAP_INDEX_LENGTHS_SIZE),
            (index_start, index_length),
            (len(prefix) + BlobRecordIterator.MAP_HEADER_SIZE, 3),
        ])

    def test_map_blob_consumer_descriptors_and_flush(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        class TrackingOutput:
            def __init__(self, path):
                self.output = open(path, 'wb')
                self.flush_count = 0

            def write(self, data):
                return self.output.write(data)

            def flush(self):
                self.flush_count += 1
                return self.output.flush()

            def close(self):
                return self.output.close()

        blob_file_path = os.path.join(self.temp_dir, "map_blob_consumer.blob")
        fields = [DataField(
            0,
            "blob_map",
            MapType(True, AtomicType("STRING"), AtomicType("BLOB")),
        )]
        descriptors = []

        def consumer(field_name, descriptor):
            descriptors.append((field_name, descriptor))
            return descriptor.length == 2

        output = TrackingOutput(blob_file_path)
        writer = BlobFormatWriter(output, consumer, blob_file_path)
        writer.add_element(GenericRow(
            [[("a", BlobData(b"x")), ("b", BlobData(b"yz")), (None, None)]],
            fields,
            RowKind.INSERT,
        ))

        self.assertEqual(output.flush_count, 1)
        self.assertEqual(len(descriptors), 2)
        self.assertEqual([item[0] for item in descriptors], ["blob_map", "blob_map"])
        self.assertEqual(
            [(item[1].offset, item[1].length) for item in descriptors],
            [(15, 1), (16, 2)],
        )
        writer.close()

    def test_map_blob_write_value_from_serialized_descriptor(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        source_uri = "custom://bucket/source.bin"
        source_data = b"prefix-selected-suffix"
        selected_data = b"selected"
        source_descriptor = BlobDescriptor(
            source_uri,
            len(b"prefix-"),
            len(selected_data),
        )

        class TrackingStream(io.BytesIO):

            def __init__(self, data):
                super().__init__(data)
                self.close_count = 0

            def close(self):
                self.close_count += 1
                super().close()

        class TrackingUriReader:

            def __init__(self):
                self.opened_uris = []
                self.streams = []

            def new_input_stream(self, uri):
                self.opened_uris.append(uri)
                stream = TrackingStream(source_data)
                self.streams.append(stream)
                return stream

        class TrackingUriReaderFactory:

            def __init__(self, uri_reader):
                self.uri_reader = uri_reader
                self.created_uris = []

            def create(self, uri):
                self.created_uris.append(uri)
                return self.uri_reader

        output_path = os.path.join(self.temp_dir, "map_descriptor_input.blob")
        field = DataField(
            0,
            "blob_map",
            MapType(True, AtomicType("STRING"), AtomicType("BLOB")),
        )
        consumed_descriptors = []

        def consumer(field_name, descriptor):
            consumed_descriptors.append((field_name, descriptor))
            return False

        uri_reader = TrackingUriReader()
        uri_reader_factory = TrackingUriReaderFactory(uri_reader)
        writer = BlobFormatWriter(
            open(output_path, 'wb'),
            blob_consumer=consumer,
            file_path=output_path,
        )
        writer.write_value(
            {"slice": source_descriptor.serialize()},
            [field],
            uri_reader_factory=uri_reader_factory,
        )
        writer.close()

        self.assertEqual(uri_reader_factory.created_uris, [source_uri])
        self.assertEqual(uri_reader.opened_uris, [source_uri])
        self.assertEqual(len(uri_reader.streams), 1)
        self.assertTrue(uri_reader.streams[0].closed)
        self.assertEqual(uri_reader.streams[0].close_count, 1)
        self.assertEqual(len(consumed_descriptors), 1)
        output_descriptor = consumed_descriptors[0][1]
        self.assertEqual(consumed_descriptors[0][0], field.name)
        self.assertEqual(output_descriptor.uri, output_path)
        self.assertEqual(output_descriptor.offset, 18)
        self.assertEqual(output_descriptor.length, len(selected_data))

        file_io = LocalFileIO(self.temp_dir, Options({}))
        reader = FormatBlobReader(
            file_io=file_io,
            file_path=output_path,
            read_fields=[field.name],
            full_fields=[field],
            push_down_predicate=None,
            blob_as_descriptor=False,
        )
        try:
            value = dict(reader.read_arrow_batch().column(0)[0].as_py())
            self.assertEqual(value, {"slice": selected_data})
        finally:
            reader.close()

    def test_map_blob_placeholder_and_null_key(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        file_io = LocalFileIO(self.temp_dir, Options({}))
        blob_file_path = os.path.join(self.temp_dir, "map_blob_null_key.blob")
        fields = [DataField(
            0,
            "blob_map",
            MapType(True, AtomicType("STRING"), AtomicType("BLOB")),
        )]

        writer = BlobFormatWriter(open(blob_file_path, 'wb'))
        writer.add_element(GenericRow(
            [[(None, BlobData(b"null-key"))]],
            fields,
            RowKind.INSERT,
        ))
        writer.add_element(GenericRow(
            [Blob.MAP_PLACE_HOLDER],
            fields,
            RowKind.INSERT,
        ))
        lengths = list(writer.lengths)
        writer.close()

        iterator = BlobRecordIterator(
            file_io,
            blob_file_path,
            lengths,
            [0, lengths[0]],
            fields[0],
        )
        result = next(iterator).values[0]
        self.assertEqual(result[None].to_data(), b"null-key")
        self.assertIs(next(iterator).values[0], Blob.MAP_PLACE_HOLDER)

        null_key_reader = FormatBlobReader(
            file_io=file_io,
            file_path=blob_file_path,
            read_fields=["blob_map"],
            full_fields=fields,
            push_down_predicate=None,
            blob_as_descriptor=False,
            row_indices=[0],
        )
        with self.assertRaisesRegex(ValueError, "null keys cannot be converted"):
            null_key_reader.read_arrow_batch()
        null_key_reader.close()

        placeholder_reader = FormatBlobReader(
            file_io=file_io,
            file_path=blob_file_path,
            read_fields=["blob_map"],
            full_fields=fields,
            push_down_predicate=None,
            blob_as_descriptor=False,
            row_indices=[1],
        )
        self.assertEqual(
            [None],
            placeholder_reader.read_arrow_batch().column(0).to_pylist())
        placeholder_reader.close()

    def test_reject_duplicate_map_blob_key_on_write(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        fields = [DataField(
            0,
            "blob_map",
            MapType(True, AtomicType("STRING"), AtomicType("BLOB")),
        )]
        output = io.BytesIO()
        writer = BlobFormatWriter(output)
        with self.assertRaisesRegex(ValueError, "MAP<X, BLOB> keys must be unique"):
            writer.add_element(GenericRow(
                [[
                    ("duplicate", BlobData(b"first")),
                    ("duplicate", BlobData(b"second")),
                ]],
                fields,
                RowKind.INSERT,
            ))
        self.assertEqual(output.getvalue(), b"")

    def test_reject_duplicate_map_blob_key_payload(self):
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        file_io = LocalFileIO(self.temp_dir, Options({}))
        blob_file_path = os.path.join(self.temp_dir, "map_blob_duplicate.blob")
        fields = [DataField(
            0,
            "blob_map",
            MapType(True, AtomicType("STRING"), AtomicType("BLOB")),
        )]
        writer = BlobFormatWriter(open(blob_file_path, 'wb'))
        writer.add_element(GenericRow(
            [[
                ("duplicate", BlobData(b"first")),
                ("duplicatE", BlobData(b"second")),
                ("tail", BlobData(b"third")),
            ]],
            fields,
            RowKind.INSERT,
        ))
        record_length = writer.lengths[0]
        writer.close()

        with open(blob_file_path, 'r+b') as blob_file:
            second_key_position = (
                BlobRecordIterator.MAGIC_NUMBER_SIZE
                + BlobRecordIterator.MAP_HEADER_SIZE
                + len("duplicate")
            )
            bytes_data = bytearray(blob_file.read())
            bytes_data[second_key_position + len("duplicatE") - 1] = ord("e")
            blob_file.seek(0)
            blob_file.write(bytes_data)

        for blob_as_descriptor in (False, True):
            iterator = BlobRecordIterator(
                file_io,
                blob_file_path,
                [record_length],
                [0],
                fields[0],
                blob_as_descriptor=blob_as_descriptor,
            )
            with self.subTest(blob_as_descriptor=blob_as_descriptor):
                with self.assertRaisesRegex(
                    ValueError, "Invalid MAP<X, BLOB> payload: duplicate key"
                ):
                    next(iterator)

    def test_map_blob_key_types_and_rejections(self):
        from pypaimon.execution.python.map_blob_key_serializer import create_map_blob_key_serializer
        from pypaimon.execution.python.write.blob_format_writer import BlobFormatWriter

        file_io = LocalFileIO(self.temp_dir, Options({}))
        cases = [
            (AtomicType("TINYINT"), -128),
            (AtomicType("SMALLINT"), -32768),
            (AtomicType("INT"), -2147483648),
            (AtomicType("INTEGER"), 0x01020304),
            (AtomicType("BIGINT"), -9223372036854775808),
            (AtomicType("BOOLEAN"), True),
            (AtomicType("DECIMAL(10, 2)"), Decimal("12.34")),
            (
                AtomicType("DECIMAL(20, 2)"),
                Decimal("123456789012345678.90"),
            ),
            (AtomicType("DATE"), datetime.date(1969, 12, 31)),
            (AtomicType("TIME(3)"), datetime.time(12, 34, 56, 789000)),
            (AtomicType("BINARY(4)"), bytes([0, 255])),
            (AtomicType("VARBINARY(8)"), b""),
            (AtomicType("BYTES"), b"bytes"),
            (AtomicType("STRING"), "string"),
            (AtomicType("CHAR(3)"), "abc"),
            (AtomicType("VARCHAR(10)"), "varchar"),
        ]
        serialized_keys = [
            b"\x80",
            b"\x00\x80",
            b"\x00\x00\x00\x80",
            b"\x04\x03\x02\x01",
            b"\x00\x00\x00\x00\x00\x00\x00\x80",
            b"\x01",
            b"\xd2\x04\x00\x00\x00\x00\x00\x00",
            b"\x00\xab\x54\xa9\x8c\xeb\x1f\x0a\xd2",
            b"\xff\xff\xff\xff",
            b"\x95\x2c\xb3\x02",
            b"\x00\xff",
            b"",
            b"bytes",
            b"string",
            b"abc",
            b"varchar",
        ]
        for index, (key_type, key) in enumerate(cases):
            with self.subTest(key_type=key_type):
                blob_file_path = os.path.join(self.temp_dir, f"map_key_{index}.blob")
                fields = [DataField(
                    0,
                    "blob_map",
                    MapType(True, key_type, AtomicType("BLOB")),
                )]
                writer = BlobFormatWriter(open(blob_file_path, 'wb'))
                writer.add_element(GenericRow(
                    [[(key, BlobData(b"value"))]],
                    fields,
                    RowKind.INSERT,
                ))
                record_length = writer.lengths[0]
                writer.close()
                iterator = BlobRecordIterator(
                    file_io,
                    blob_file_path,
                    [record_length],
                    [0],
                    fields[0],
                )
                result = next(iterator).values[0]
                self.assertEqual(result[key].to_data(), b"value")

                with open(blob_file_path, 'rb') as blob_file:
                    blob_file.seek(BlobRecordIterator.MAGIC_NUMBER_SIZE
                                   + BlobRecordIterator.MAP_HEADER_SIZE)
                    self.assertEqual(
                        blob_file.read(len(serialized_keys[index])),
                        serialized_keys[index],
                    )

                reader = FormatBlobReader(
                    file_io=file_io,
                    file_path=blob_file_path,
                    read_fields=["blob_map"],
                    full_fields=fields,
                    push_down_predicate=None,
                    blob_as_descriptor=False,
                )
                try:
                    value = dict(reader.read_arrow_batch().column(0)[0].as_py())
                    self.assertEqual(value, {key: b"value"})
                finally:
                    reader.close()

        time_serializer = create_map_blob_key_serializer(AtomicType("TIME(9)"))
        serialized_time = time_serializer.serialize(datetime.time(12, 34, 56, 789999))
        self.assertEqual(serialized_time, b"\x95\x2c\xb3\x02")
        self.assertEqual(
            time_serializer.deserialize(serialized_time),
            datetime.time(12, 34, 56, 789000),
        )

        output = io.BytesIO()
        unsupported_key_writer = BlobFormatWriter(output)
        unsupported_key_field = DataField(
            0,
            "blob_map",
            MapType(True, AtomicType("FLOAT"), AtomicType("BLOB")),
        )
        with self.assertRaisesRegex(ValueError, "Unsupported key type"):
            unsupported_key_writer.add_element(GenericRow(
                [{1.0: BlobData(b"value")}],
                [unsupported_key_field],
                RowKind.INSERT,
            ))

        invalid_value_writer = BlobFormatWriter(io.BytesIO())
        invalid_value_field = DataField(
            0,
            "blob_map",
            MapType(True, AtomicType("STRING"), AtomicType("STRING")),
        )
        with self.assertRaisesRegex(ValueError, "value type must be BLOB"):
            invalid_value_writer.add_element(GenericRow(
                [{"key": "value"}],
                [invalid_value_field],
                RowKind.INSERT,
            ))

        invalid_key_writer = BlobFormatWriter(io.BytesIO())
        int_key_field = DataField(
            0,
            "blob_map",
            MapType(True, AtomicType("INT"), AtomicType("BLOB")),
        )
        with self.assertRaisesRegex(ValueError, "key must be an integer"):
            invalid_key_writer.add_element(GenericRow(
                [{"not-an-int": BlobData(b"value")}],
                [int_key_field],
                RowKind.INSERT,
            ))

        invalid_binary_key_writer = BlobFormatWriter(io.BytesIO())
        binary_key_field = DataField(
            0,
            "blob_map",
            MapType(True, AtomicType("BINARY(4)"), AtomicType("BLOB")),
        )
        with self.assertRaisesRegex(ValueError, "key must be bytes"):
            invalid_binary_key_writer.add_element(GenericRow(
                [{"not-bytes": BlobData(b"value")}],
                [binary_key_field],
                RowKind.INSERT,
            ))

        invalid_time_key_writer = BlobFormatWriter(io.BytesIO())
        time_key_field = DataField(
            0,
            "blob_map",
            MapType(True, AtomicType("TIME(3)"), AtomicType("BLOB")),
        )
        with self.assertRaisesRegex(ValueError, "key must be a datetime.time"):
            invalid_time_key_writer.add_element(GenericRow(
                [{"not-a-time": BlobData(b"value")}],
                [time_key_field],
                RowKind.INSERT,
            ))

    def test_reject_malformed_map_blob_payloads(self):
        string_field = DataField(
            0,
            "blob_map",
            MapType(True, AtomicType("STRING"), AtomicType("BLOB")),
        )
        int_field = DataField(
            0,
            "blob_map",
            MapType(True, AtomicType("INT"), AtomicType("BLOB")),
        )
        cases = [
            (
                self._map_blob_payload(b"", b"", [], [], magic=0),
                string_field,
                "Invalid MAP<X, BLOB> payload magic number",
            ),
            (
                self._map_blob_payload(b"", b"", [], [], version=0),
                string_field,
                "Unsupported MAP<X, BLOB> payload version",
            ),
            (
                self._map_blob_payload(b"", b"", [], [], entry_count=0x80000000),
                string_field,
                "Invalid MAP<X, BLOB> entry count",
            ),
            (
                self._map_blob_payload(b"", b"", [], [], key_index_length=100),
                string_field,
                "Invalid MAP<X, BLOB> key index length",
            ),
            (
                self._map_blob_payload(b"", b"", [], [], value_index_length=100),
                string_field,
                "Invalid MAP<X, BLOB> value index length",
            ),
            (
                self._map_blob_payload(
                    b"", b"", [], [], key_index=b"\x80", value_index=b""
                ),
                string_field,
                "Invalid MAP<X, BLOB> key index",
            ),
            (
                self._map_blob_payload(
                    b"", b"", [], [], key_index=b"", value_index=b"\x80"
                ),
                string_field,
                "Invalid MAP<X, BLOB> value index",
            ),
            (
                self._map_blob_payload(b"", b"", [-2], [-1]),
                string_field,
                "Invalid MAP<X, BLOB> key length",
            ),
            (
                self._map_blob_payload(b"abc", b"", [3], [-1]),
                int_field,
                "Invalid MAP<X, BLOB> fixed-width key length",
            ),
            (
                self._map_blob_payload(b"a", b"", [2], [-1]),
                string_field,
                "key lengths exceed the payload data length",
            ),
            (
                self._map_blob_payload(b"a", b"", [1], [-2]),
                string_field,
                "Invalid MAP<X, BLOB> value length",
            ),
            (
                self._map_blob_payload(b"a", b"b", [1], [2]),
                string_field,
                "value lengths exceed the payload data length",
            ),
            (
                self._map_blob_payload(b"a", b"b", [1], [0]),
                string_field,
                "key/value lengths do not match the payload data length",
            ),
            (
                self._map_blob_payload(
                    b"", b"", [], [],
                    entry_count=2,
                    key_index=DeltaVarintCompressor.compress([128]),
                    value_index=DeltaVarintCompressor.compress([128]),
                ),
                string_field,
                "entry count does not match key index length",
            ),
        ]

        for payload, field, expected_message in cases:
            with self.subTest(expected_message=expected_message):
                iterator = BlobRecordIterator(
                    None,
                    "unused",
                    [],
                    [],
                    field,
                    input_stream=io.BytesIO(payload),
                )
                with self.assertRaisesRegex(ValueError, expected_message):
                    iterator._read_blob_map(0, len(payload))

    @staticmethod
    def _map_blob_payload(
        key_data,
        value_data,
        key_lengths,
        value_lengths,
        magic=BlobRecordIterator.MAP_MAGIC_NUMBER,
        version=BlobRecordIterator.MAP_VERSION,
        entry_count=None,
        key_index=None,
        value_index=None,
        key_index_length=None,
        value_index_length=None,
    ):
        if key_index is None:
            key_index = DeltaVarintCompressor.compress(key_lengths)
        if value_index is None:
            value_index = DeltaVarintCompressor.compress(value_lengths)
        if entry_count is None:
            entry_count = len(key_lengths)
        if key_index_length is None:
            key_index_length = len(key_index)
        if value_index_length is None:
            value_index_length = len(value_index)
        return (
            struct.pack('<IBI', magic, version, entry_count)
            + key_data
            + value_data
            + key_index
            + value_index
            + struct.pack('<II', key_index_length, value_index_length)
        )


class BlobParallelismTest(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.catalog = CatalogFactory.create({'warehouse': os.path.join(self.temp_dir, 'wh')})
        self.catalog.create_database('default', True)
        pa_schema = pa.schema([('id', pa.int32()), ('img', pa.large_binary())])
        self.catalog.create_table('default.bp_test', Schema.from_pyarrow_schema(
            pa_schema, options={'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'}), False)
        self.payloads = [os.urandom(512) for _ in range(20)]
        t = self.catalog.get_table('default.bp_test')
        w = t.new_batch_write_builder().new_write()
        w.write_arrow(pa.Table.from_pydict(
            {'id': list(range(20)), 'img': self.payloads}, schema=pa_schema))
        t.new_batch_write_builder().new_commit().commit(w.prepare_commit())
        w.close()

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_to_arrow_blob_parallelism(self):
        t = self.catalog.get_table('default.bp_test')
        rb = t.new_read_builder()
        splits = rb.new_scan().plan().splits()
        serial = rb.new_read().to_arrow(splits)
        parallel = rb.new_read().to_arrow(splits, blob_parallelism=4)
        self.assertEqual(serial.num_rows, parallel.num_rows)
        for i in range(serial.num_rows):
            self.assertEqual(serial['img'][i].as_py(), parallel['img'][i].as_py())

    def test_to_arrow_batch_reader_blob_parallelism(self):
        t = self.catalog.get_table('default.bp_test')
        rb = t.new_read_builder()
        splits = rb.new_scan().plan().splits()
        serial = rb.new_read().to_arrow(splits)
        batches = []
        for batch in rb.new_read().to_arrow_batch_reader(splits, blob_parallelism=4):
            batches.append(batch)
        parallel = pa.Table.from_batches(batches)
        self.assertEqual(serial.num_rows, parallel.num_rows)
        for i in range(serial.num_rows):
            self.assertEqual(serial['img'][i].as_py(), parallel['img'][i].as_py())

    def test_blob_parallelism_with_projection(self):
        t = self.catalog.get_table('default.bp_test')
        rb = t.new_read_builder()
        rb = rb.with_projection(['id', 'img'])
        splits = rb.new_scan().plan().splits()
        result = rb.new_read().to_arrow(splits, blob_parallelism=4)
        self.assertEqual(result.column_names, ['id', 'img'])
        got = dict(zip(result['id'].to_pylist(), result['img'].to_pylist()))
        for i in range(20):
            self.assertEqual(got[i], self.payloads[i])

    @pytest.mark.python_read
    def test_blob_fallback_parallelism_end_to_end(self):
        t = self.catalog.get_table('default.bp_test')

        row_id_builder = t.new_read_builder().with_projection(['id', '_ROW_ID'])
        row_id_result = row_id_builder.new_read().to_arrow(
            row_id_builder.new_scan().plan().splits())
        row_ids_by_id = dict(zip(
            row_id_result['id'].to_pylist(),
            row_id_result['_ROW_ID'].to_pylist(),
        ))

        updated_payload = os.urandom(512)
        update_builder = t.new_batch_write_builder()
        table_update = update_builder.new_update().with_update_type(['img'])
        update_messages = table_update.update_by_arrow_with_row_id(
            pa.Table.from_pydict({
                '_ROW_ID': pa.array([row_ids_by_id[1]], type=pa.int64()),
                'img': pa.array([updated_payload], type=pa.large_binary()),
            }))
        update_builder.new_commit().commit(update_messages)

        update_blob_files = [
            file
            for message in update_messages
            for file in message.new_files
            if file.file_name.endswith('.blob')
        ]
        self.assertEqual(1, len(update_blob_files))
        blob_reader = FormatBlobReader(
            t.file_io,
            update_blob_files[0].file_path,
            ['img'],
            t.fields,
            None,
            False,
        )
        try:
            self.assertIn(
                FormatBlobReader.PLACE_HOLDER_LENGTH,
                blob_reader.blob_lengths,
            )
        finally:
            blob_reader.close()

        rb = t.new_read_builder().with_projection(['id', 'img'])
        splits = rb.new_scan().plan().splits()
        serial = rb.new_read().to_arrow(splits, blob_parallelism=1)

        resolve_calls = []
        original_resolve = BlobFallbackBatchReader._resolve_selected_blobs

        def tracking_resolve(reader, values):
            resolve_calls.append(len(values))
            return original_resolve(reader, values)

        with patch.object(
            BlobFallbackBatchReader,
            '_resolve_selected_blobs',
            tracking_resolve,
        ):
            parallel = rb.new_read().to_arrow(splits, blob_parallelism=4)

        self.assertEqual(20, serial.num_rows)
        self.assertEqual(serial.to_pydict(), parallel.to_pydict())
        self.assertEqual(updated_payload, parallel['img'][1].as_py())
        self.assertGreater(len(resolve_calls), 0)


class CapBlobParallelismTest(unittest.TestCase):
    """Peak blob threads on the parallel path (workers * blob_parallelism)
    must stay within TableRead._MAX_TOTAL_BLOB_WORKERS."""

    def test_cap(self):
        from pypaimon.read.table_read import TableRead
        cap = TableRead._MAX_TOTAL_BLOB_WORKERS
        f = TableRead._cap_blob_parallelism
        self.assertEqual(f(1, 1), 1)             # serial blobs, untouched
        self.assertEqual(f(16, 1), 1)            # B<=1 untouched
        self.assertEqual(f(4, 8), 8)             # 32 <= cap, untouched
        self.assertEqual(f(16, 16), cap // 16)   # 256 -> shrink to cap/workers
        self.assertEqual(f(cap, 2), 1)           # workers==cap -> 1
        self.assertEqual(f(cap + 100, 2), 1)     # workers>cap -> floor to 1
        for w in (2, 4, 8, 16, 32, 64):
            self.assertLessEqual(w * f(w, 999), cap)


class CoalesceRangesTest(unittest.TestCase):
    """read_ranges_coalesced merges same-file adjacent reads into fewer requests
    (JingsongLi's IO-merging suggestion) while returning identical bytes."""

    def test_single_lane_runs_without_executor(self):
        from pypaimon.filesystem.local_file_io import LocalFileIO
        from unittest.mock import patch

        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "data")
            with open(path, "wb") as stream:
                stream.write(b"0123456789")
            file_io = LocalFileIO()
            # Adjacent requests coalesce to one lane even with parallelism > 1.
            for parallelism in (1, 8):
                with self.subTest(parallelism=parallelism), patch(
                        "concurrent.futures.ThreadPoolExecutor",
                        side_effect=AssertionError("Unexpected executor")):
                    ranges = [(path, 4, 2), (path, 2, 2)]
                    self.assertEqual([b"45", b"23"],
                                     file_io.read_ranges_coalesced(ranges, parallelism))
                    views = file_io.read_ranges_coalesced_views(ranges, parallelism)
                    self.assertEqual([b"45", b"23"], [bytes(view) for view in views])
                    self.assertTrue(all(isinstance(view, memoryview) for view in views))
                    with self.assertRaises(FileNotFoundError):
                        file_io.read_ranges_coalesced(
                            [(path + "-missing", 0, 1)], parallelism)

    def test_single_lane_close_errors(self):
        for parallelism in (1, 8):
            for return_views in (False, True):
                for fail_read in (False, True):
                    with self.subTest(parallelism=parallelism,
                                      return_views=return_views, fail_read=fail_read):
                        read_error = IOError("read failed")
                        close_error = IOError("close failed")
                        stream = MagicMock(spec=["read_at", "close"])
                        stream.read_at.return_value = b"2345"
                        if fail_read:
                            stream.read_at.side_effect = read_error
                        stream.close.side_effect = close_error
                        file_io = LocalFileIO()
                        file_io.new_input_stream = MagicMock(return_value=stream)
                        file_io.read_file_range = MagicMock()
                        read = (file_io.read_ranges_coalesced_views if return_views
                                else file_io.read_ranges_coalesced)
                        # Both requests merge into one lane, regardless of parallelism.
                        with patch("concurrent.futures.ThreadPoolExecutor",
                                   side_effect=AssertionError("Unexpected executor")):
                            with self.assertRaises(IOError) as raised:
                                read([("blob", 4, 2), ("blob", 2, 2)], parallelism)
                        self.assertIs(raised.exception,
                                      read_error if fail_read else close_error)
                        stream.read_at.assert_called_once_with(4, 2)
                        stream.close.assert_called_once_with()
                        file_io.read_file_range.assert_not_called()

    def test_coalesce_ranges_grouping(self):
        from pypaimon.common.file_io import _coalesce_ranges
        items = [(0, "a", 0, 10), (1, "a", 10, 10), (2, "a", 1000, 10), (3, "b", 0, 5)]
        # a:[0,20) merged, a:[1000,1010) split by gap, b:[0,5) separate file
        spans = _coalesce_ranges(items, max_gap=100, max_span=1 << 30)
        self.assertEqual(len(spans), 3)
        self.assertEqual(sorted(i for _, _, _, mem in spans for i, _, _ in mem), [0, 1, 2, 3])
        # max_span forces a split even when contiguous
        self.assertEqual(len(_coalesce_ranges(
            [(0, "a", 0, 10), (1, "a", 10, 10)], max_gap=100, max_span=15)), 2)

    def test_read_ranges_coalesced(self):
        from pypaimon.common.file_io import FileIO
        data = bytes(range(256)) * 4  # 1024 bytes
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = os.path.join(tmp_dir, "f.bin")
            with open(path, 'wb') as f:
                f.write(data)
            fio = FileIO.get(f"file://{tmp_dir}", {})
            ranges = [(path, 0, 10), (path, 10, 10), None, (path, 500, 20),
                      (path, 100, -1), (path, None, None)]
            got = fio.read_ranges_coalesced(ranges, parallelism=4)
            self.assertIsInstance(got[0], bytes)
            self.assertIsInstance(got[1], bytes)
            self.assertEqual(got[0], data[0:10])
            self.assertEqual(got[1], data[10:20])   # contiguous with got[0], merged
            self.assertIsNone(got[2])
            self.assertEqual(got[3], data[500:520])
            self.assertEqual(got[4], data[100:])     # length -1 => read to EOF
            self.assertIsNone(got[5])                # None offset/length => skipped

    def test_coalesce_limits_from_file_io_options(self):
        from pypaimon.common.options.config import FileIOOptions
        self.assertEqual(1 << 20, Options({}).get(
            FileIOOptions.READ_COALESCE_MAX_GAP).get_bytes())
        self.assertEqual(8 << 20, Options({}).get(
            FileIOOptions.READ_COALESCE_MAX_BLOCK).get_bytes())
        data = bytes(range(256))
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = os.path.join(tmp_dir, "f.bin")
            with open(path, "wb") as output:
                output.write(data)
            file_io = FileIO.get(
                "file://" + tmp_dir,
                Options({
                    "file-io.read-coalesce.max-gap": "64 b",
                    "file-io.read-coalesce.max-block": "100 b",
                }),
            )
            reads = []
            original_open = file_io.new_input_stream

            def new_input_stream(file_path):
                stream = original_open(file_path)

                class TrackingStream:
                    def read_at(self, length, offset):
                        reads.append((offset, length))
                        return os.pread(stream.fileno(), length, offset)

                    def close(self):
                        stream.close()

                return TrackingStream()

            file_io.new_input_stream = new_input_stream
            ranges = [(path, 0, 10), (path, 60, 10), (path, 120, 10)]

            self.assertEqual(
                [data[0:10], data[60:70], data[120:130]],
                file_io.read_ranges_coalesced(ranges, parallelism=3),
            )
            self.assertEqual([(0, 70), (120, 10)], sorted(reads))

            reads.clear()
            views = file_io.read_ranges_coalesced_views(ranges, parallelism=3)
            self.assertEqual([data[0:10], data[60:70], data[120:130]],
                             [bytes(view) for view in views])
            self.assertEqual([(0, 70), (120, 10)], sorted(reads))

            reads.clear()
            file_io.properties.set(
                FileIOOptions.READ_COALESCE_MAX_GAP, "0 b")
            file_io.read_ranges_coalesced(
                ranges, parallelism=3)
            self.assertEqual([(0, 10), (60, 10), (120, 10)], sorted(reads))

            reads.clear()
            file_io.properties.set(
                FileIOOptions.READ_COALESCE_MAX_GAP, "64 b")
            file_io.read_ranges_coalesced(ranges, parallelism=3)
            self.assertEqual([(0, 70), (120, 10)], sorted(reads))

    def test_read_ranges_coalesced_views(self):
        from pypaimon.common.file_io import FileIO
        data = bytes(range(256)) * 4
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = os.path.join(tmp_dir, "f.bin")
            with open(path, 'wb') as output:
                output.write(data)
            file_io = FileIO.get(
                f"file://{tmp_dir}",
                Options({"file-io.read-coalesce.max-gap": "100 b"}))
            ranges = [(path, 0, 10), (path, 10, 10), None,
                      (path, 500, 20), (path, 100, -1)]
            got = file_io.read_ranges_coalesced_views(
                ranges, parallelism=4)

            self.assertIsInstance(got[0], memoryview)
            self.assertIsInstance(got[1], memoryview)
            self.assertEqual(bytes(got[0]), data[0:10])
            self.assertEqual(bytes(got[1]), data[10:20])
            self.assertIs(got[0].obj, got[1].obj)
            self.assertIsNone(got[2])
            self.assertEqual(bytes(got[3]), data[500:520])
            self.assertIsNot(got[0].obj, got[3].obj)
            self.assertEqual(bytes(got[4]), data[100:])

            array = pa.array(got, type=pa.binary())
            self.assertEqual(array.to_pylist(), [
                data[0:10], data[10:20], None, data[500:520], data[100:],
            ])

    def test_sparse_views_preserve_coalesced_read(self):
        from pypaimon.common.file_io import FileIO
        data = bytes(range(256)) * 4
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = os.path.join(tmp_dir, "f.bin")
            with open(path, 'wb') as output:
                output.write(data)
            file_io = FileIO.get(
                f"file://{tmp_dir}",
                Options({"file-io.read-coalesce.max-gap": "1000 b",
                         "file-io.read-coalesce.max-block": "1 mb"}))
            reads = []
            original_open = file_io.new_input_stream

            def new_input_stream(file_path):
                stream = original_open(file_path)

                class TrackingStream:
                    def read_at(self, length, offset):
                        reads.append((file_path, offset, length))
                        return os.pread(stream.fileno(), length, offset)

                    def close(self):
                        stream.close()

                return TrackingStream()

            file_io.new_input_stream = new_input_stream
            got = file_io.read_ranges_coalesced_views(
                [(path, 0, 10), (path, 1000, 10)],
                parallelism=4,
            )

            self.assertEqual(reads, [(path, 0, 1010)])
            self.assertEqual(bytes(got[0]), data[0:10])
            self.assertEqual(bytes(got[1]), data[1000:1010])
            self.assertIsNot(got[0].obj, got[1].obj)

            reads.clear()
            shared = file_io.read_ranges_coalesced_views(
                [(path, 0, 10), (path, 1000, 10)],
                parallelism=4,
                max_retained_amplification=0,
            )
            self.assertEqual(reads, [(path, 0, 1010)])
            self.assertIs(shared[0].obj, shared[1].obj)

    def test_lane_stream_failure_reopens_range(self):
        from pypaimon.common.file_io import FileIO

        data = bytes(range(64))
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = os.path.join(tmp_dir, "blob.bin")
            with open(path, "wb") as output:
                output.write(data)
            file_io = FileIO.get(
                f"file://{tmp_dir}",
                Options({"file-io.read-coalesce.max-gap": "0 b"}))
            fallbacks = []

            class FailingStream:
                def read_at(self, length, offset):
                    raise IOError("shared stream failed")

                def close(self):
                    pass

            def read_file_range(file_path, offset, length):
                fallbacks.append((file_path, offset, length))
                return data[offset:offset + length]

            file_io.new_input_stream = lambda _: FailingStream()
            file_io.read_file_range = read_file_range
            ranges = [(path, 0, 4), (path, 16, 4)]

            self.assertEqual(
                [data[0:4], data[16:20]],
                file_io.read_ranges_coalesced(ranges, parallelism=2),
            )
            self.assertEqual(2, len(fallbacks))

    def test_fallback_reads_do_not_exceed_parallelism(self):
        from pypaimon.common.file_io import FileIO

        parallelism = 8
        file_io = FileIO.get("file:///tmp", {})
        barrier = threading.Barrier(parallelism)
        lock = threading.Lock()
        open_streams = 0
        max_open_streams = 0

        def opened():
            nonlocal open_streams, max_open_streams
            with lock:
                open_streams += 1
                max_open_streams = max(max_open_streams, open_streams)

        def closed():
            nonlocal open_streams
            with lock:
                open_streams -= 1

        class FailingStream:
            def __init__(self):
                self.closed = False
                opened()

            def read_at(self, length, offset):
                barrier.wait(timeout=5)
                raise IOError("pooled read failed")

            def close(self):
                if not self.closed:
                    self.closed = True
                    closed()

        def read_file_range(path, offset, length):
            opened()
            try:
                time.sleep(0.01)
                return b"ok"
            finally:
                closed()

        file_io.new_input_stream = lambda _: FailingStream()
        file_io.read_file_range = read_file_range
        ranges = [
            ("blob-%d" % index, 0, 2)
            for index in range(parallelism)
        ]

        self.assertEqual(
            [b"ok"] * parallelism,
            file_io.read_ranges_coalesced(
                ranges, parallelism=parallelism),
        )
        self.assertLessEqual(max_open_streams, parallelism)
        self.assertEqual(0, open_streams)
        self.assertFalse(barrier.broken)

    def test_known_and_unknown_lengths_share_exclusive_lane(self):
        from pypaimon.common.file_io import FileIO

        file_io = FileIO.get("file:///tmp", {})
        operations = []
        streams = []

        class LaneStream:
            def __init__(self):
                self.position = 0
                self.closed = False

            def read_at(self, length, offset):
                operations.append(("read_at", offset, length))
                return b"known"

            def seek(self, offset):
                operations.append(("seek", offset))
                self.position = offset

            def read(self):
                operations.append(("read", self.position))
                return b"tail"

            def close(self):
                self.closed = True

        def new_input_stream(_):
            stream = LaneStream()
            streams.append(stream)
            return stream

        file_io.new_input_stream = new_input_stream
        file_io.read_file_range = lambda *args: self.fail(
            "exclusive lane unexpectedly used fallback")

        self.assertEqual(
            [b"known", b"tail"],
            file_io.read_ranges_coalesced(
                [("blob", 0, 5), ("blob", 5, -1)],
                parallelism=1,
            ),
        )
        self.assertEqual([
            ("read_at", 0, 5),
            ("seek", 5),
            ("read", 5),
        ], operations)
        self.assertEqual(1, len(streams))
        self.assertTrue(streams[0].closed)

    def test_non_positional_streams_are_exclusive(self):
        from pypaimon.common.file_io import FileIO

        data = bytes(range(128))
        file_io = FileIO.get(
            "file:///tmp", Options({"file-io.read-coalesce.max-gap": "0 b"}))

        class SerialStream:
            def __init__(self):
                self.position = 0
                self.reading = False

            def seek(self, position):
                self.position = position

            def read(self, length):
                if self.reading:
                    raise AssertionError("non-positional reads overlapped")
                self.reading = True
                try:
                    time.sleep(0.001)
                    result = data[self.position:self.position + length]
                    self.position += len(result)
                    return result
                finally:
                    self.reading = False

            def close(self):
                pass

        streams = []

        def new_input_stream(_):
            stream = SerialStream()
            streams.append(stream)
            return stream

        file_io.new_input_stream = new_input_stream
        ranges = [("blob", i * 4, 2) for i in range(16)]

        self.assertEqual(
            [data[i * 4:i * 4 + 2] for i in range(16)],
            file_io.read_ranges_coalesced(ranges, parallelism=8),
        )
        self.assertGreater(len(streams), 1)
        self.assertLessEqual(len(streams), 8)

    def test_same_path_reuses_bounded_exclusive_lanes(self):
        from pypaimon.common.file_io import FileIO

        data = bytes(range(256)) * 64
        file_io = FileIO.get(
            "file:///tmp", Options({"file-io.read-coalesce.max-gap": "0 b"}))
        streams = []

        class PositionalStream:
            def __init__(self):
                self.reading = False
                self.reads = 0
                self.closed = False

            def read_at(self, length, offset):
                if self.reading:
                    raise AssertionError("one stream was used concurrently")
                self.reading = True
                try:
                    time.sleep(0.01)
                    self.reads += 1
                    return data[offset:offset + length]
                finally:
                    self.reading = False

            def close(self):
                self.closed = True

        def new_input_stream(_):
            stream = PositionalStream()
            streams.append(stream)
            return stream

        file_io.new_input_stream = new_input_stream
        ranges = [("blob", i * 128, 16) for i in range(64)]

        self.assertEqual(
            [data[offset:offset + length]
             for _, offset, length in ranges],
            file_io.read_ranges_coalesced(ranges, parallelism=64),
        )
        self.assertEqual(16, len(streams))
        self.assertTrue(all(stream.reads == 4 for stream in streams))
        self.assertEqual(64, sum(stream.reads for stream in streams))
        self.assertTrue(all(stream.closed for stream in streams))

    def test_same_path_lanes_balance_estimated_io(self):
        from pypaimon.common.file_io import FileIO

        large = 8 << 20
        file_io = FileIO.get(
            "file:///tmp", Options({"file-io.read-coalesce.max-gap": "0 b"}))
        streams = []

        class PositionalStream:
            def __init__(self):
                self.lengths = []

            def read_at(self, length, offset):
                self.lengths.append(length)
                return b"x"

            def close(self):
                pass

        def new_input_stream(_):
            stream = PositionalStream()
            streams.append(stream)
            return stream

        file_io.new_input_stream = new_input_stream
        ranges = []
        offset = 0
        for index in range(256):
            length = large if index % 16 == 0 else 1
            ranges.append(("blob", offset, length))
            offset += length + 1

        file_io.read_ranges_coalesced(ranges, parallelism=64)

        self.assertEqual(16, len(streams))
        self.assertEqual(
            [1] * 16,
            sorted(stream.lengths.count(large) for stream in streams),
        )

    def test_skewed_paths_redistribute_capped_lanes(self):
        from collections import Counter

        from pypaimon.common.file_io import FileIO

        file_io = FileIO.get(
            "file:///tmp", Options({"file-io.read-coalesce.max-gap": "0 b"}))
        streams = Counter()
        lock = threading.Lock()

        class PositionalStream:
            def __init__(self, path):
                self.path = path

            def read_at(self, length, offset):
                return self.path[0].encode() * length

            def close(self):
                pass

        def new_input_stream(path):
            with lock:
                streams[path] += 1
            return PositionalStream(path)

        file_io.new_input_stream = new_input_stream
        ranges = (
            [("hot", index * 2, 1) for index in range(9900)]
            + [("cold", index * 2, 1) for index in range(100)]
        )

        result = file_io.read_ranges_coalesced(ranges, parallelism=64)

        self.assertEqual([b"h"] * 9900 + [b"c"] * 100, result)
        self.assertEqual(Counter({"hot": 16, "cold": 16}), streams)

    def test_path_memberships_can_exceed_worker_count(self):
        from collections import Counter

        from pypaimon.common.file_io import FileIO

        file_io = FileIO.get(
            "file:///tmp", Options({"file-io.read-coalesce.max-gap": "0 b"}))
        streams = Counter()
        lock = threading.Lock()
        active_streams = 0
        max_active_streams = 0

        class PositionalStream:
            def __init__(self, path):
                self.path = path
                self.closed = False

            def read_at(self, length, offset):
                return self.path[0].encode() * length

            def close(self):
                nonlocal active_streams
                if self.closed:
                    return
                self.closed = True
                with lock:
                    active_streams -= 1

        def new_input_stream(path):
            nonlocal active_streams, max_active_streams
            with lock:
                streams[path] += 1
                active_streams += 1
                max_active_streams = max(
                    max_active_streams, active_streams)
            return PositionalStream(path)

        file_io.new_input_stream = new_input_stream
        ranges = (
            [("hot", index * 2, 1) for index in range(10000)]
            + [("cold-%d" % index, 0, 1) for index in range(63)]
        )

        result = file_io.read_ranges_coalesced(ranges, parallelism=64)

        self.assertEqual(10063, len(result))
        self.assertEqual(16, streams["hot"])
        self.assertLessEqual(max_active_streams, 64)
        self.assertEqual(0, active_streams)

    def test_stream_count_is_bounded_across_paths(self):
        from pypaimon.common.file_io import FileIO

        file_io = FileIO.get(
            "file:///tmp", Options({"file-io.read-coalesce.max-gap": "0 b"}))
        lock = threading.Lock()
        open_streams = 0
        max_open_streams = 0
        total_streams = 0

        class PositionalStream:
            def read_at(self, length, offset):
                time.sleep(0.03 if offset == 0 else 0.001)
                return bytes([offset]) * length

            def close(self):
                nonlocal open_streams
                with lock:
                    open_streams -= 1

        def new_input_stream(_):
            nonlocal open_streams, max_open_streams, total_streams
            with lock:
                open_streams += 1
                total_streams += 1
                max_open_streams = max(max_open_streams, open_streams)
            return PositionalStream()

        file_io.new_input_stream = new_input_stream
        ranges = [
            ("blob-%d" % path, offset, 4)
            for path in range(4)
            for offset in range(0, 32, 8)
        ]

        self.assertEqual(
            [bytes([offset]) * length for _, offset, length in ranges],
            file_io.read_ranges_coalesced(ranges, parallelism=4),
        )
        self.assertLessEqual(max_open_streams, 4)
        self.assertEqual(4, total_streams)
        self.assertEqual(0, open_streams)

    def test_closes_all_streams_before_raising_close_error(self):
        from pypaimon.common.file_io import FileIO

        data = bytes(range(128))
        file_io = FileIO.get(
            "file:///tmp", Options({"file-io.read-coalesce.max-gap": "0 b"}))
        streams = []

        class CloseStream:
            def __init__(self, index):
                self.index = index
                self.closed = False

            def read_at(self, length, offset):
                time.sleep(0.01)
                return data[offset:offset + length]

            def close(self):
                self.closed = True
                if self.index == 0:
                    raise IOError("first close failed")

        def new_input_stream(_):
            stream = CloseStream(len(streams))
            streams.append(stream)
            return stream

        file_io.new_input_stream = new_input_stream
        ranges = [("blob", offset, 4) for offset in range(0, 64, 8)]

        with self.assertRaisesRegex(IOError, "first close failed"):
            file_io.read_ranges_coalesced(ranges, parallelism=4)

        self.assertGreater(len(streams), 1)
        self.assertTrue(all(stream.closed for stream in streams))

    def test_close_error_does_not_mask_read_error(self):
        from pypaimon.common.file_io import FileIO

        file_io = FileIO.get("file:///tmp", {})

        class FailingStream:
            def __init__(self, path):
                self.path = path

            def read_at(self, length, offset):
                if self.path == "read-error":
                    raise IOError("shared read failed")
                return b"ok"

            def close(self):
                raise IOError("close failed")

        def fail_fallback(path, offset, length):
            raise IOError("fallback read failed")

        file_io.new_input_stream = FailingStream
        file_io.read_file_range = fail_fallback

        with self.assertRaisesRegex(IOError, "shared read failed"):
            file_io.read_ranges_coalesced(
                [("close-error", 0, 2), ("read-error", 0, 2)],
                parallelism=2,
            )

    def test_failed_stream_close_stops_before_fallback(self):
        from pypaimon.common.file_io import FileIO

        file_io = FileIO.get("file:///tmp", {})
        fallbacks = []

        class FailingStream:
            def read_at(self, length, offset):
                raise IOError("pooled read failed")

            def close(self):
                raise IOError("discard close failed")

        def read_file_range(path, offset, length):
            fallbacks.append((path, offset, length))
            return b"ok"

        file_io.new_input_stream = lambda _: FailingStream()
        file_io.read_file_range = read_file_range

        with self.assertRaisesRegex(IOError, "pooled read failed"):
            file_io.read_ranges_coalesced(
                [("blob", 0, 2)], parallelism=1)
        self.assertEqual([], fallbacks)


class ReadFileRangeTest(unittest.TestCase):
    """read_file_range must accept length == -1 (read to EOF) -- the valid
    unknown-length BlobDescriptor case -- not pass -1 into pread."""

    def test_negative_length_reads_to_eof(self):
        from pypaimon.common.file_io import FileIO
        data = bytes(range(64))
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = os.path.join(tmp_dir, "blob.bin")
            with open(path, 'wb') as f:
                f.write(data)
            file_io = FileIO.get(f"file://{tmp_dir}", {})
            # -1: offset to EOF; positive: exact range (pread)
            self.assertEqual(file_io.read_file_range(path, 0, -1), data)
            self.assertEqual(file_io.read_file_range(path, 10, -1), data[10:])
            self.assertEqual(file_io.read_file_range(path, 10, 8), data[10:18])

    def test_descriptor_negative_length_roundtrip(self):
        from pypaimon.common.file_io import FileIO
        data = b"actual blob content"
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = os.path.join(tmp_dir, "blob.bin")
            with open(path, 'wb') as f:
                f.write(data)
            file_io = FileIO.get(f"file://{tmp_dir}", {})
            blob = Blob.from_bytes(BlobDescriptor(path, 0, -1).serialize(), file_io)
            self.assertIsInstance(blob, BlobRef)
            self.assertEqual(blob.to_data(), data)


class OffsetInputStreamTest(unittest.TestCase):

    def setUp(self):
        self.test_data = bytes(range(20))
        self.wrapped = io.BytesIO(self.test_data)

    def test_constructor(self):
        from pypaimon.table.row.blob import OffsetInputStream
        stream = OffsetInputStream(io.BytesIO(self.test_data), 5, 10)
        self.assertEqual(stream.tell(), 0)
        stream.close()

    def test_get_pos_and_seek(self):
        from pypaimon.table.row.blob import OffsetInputStream
        stream = OffsetInputStream(io.BytesIO(self.test_data), 5, 10)
        stream.seek(3)
        self.assertEqual(stream.tell(), 3)
        stream.seek(10)
        self.assertEqual(stream.tell(), 10)
        stream.seek(0)
        self.assertEqual(stream.tell(), 0)
        stream.close()

    def test_read_single_byte(self):
        from pypaimon.table.row.blob import OffsetInputStream
        stream = OffsetInputStream(io.BytesIO(self.test_data), 5, 10)
        data = stream.read(1)
        self.assertEqual(data[0], self.test_data[5])
        self.assertEqual(stream.tell(), 1)
        stream.seek(9)
        data = stream.read(1)
        self.assertEqual(data[0], self.test_data[14])
        self.assertEqual(stream.tell(), 10)
        stream.close()

    def test_read_single_byte_at_end(self):
        from pypaimon.table.row.blob import OffsetInputStream
        stream = OffsetInputStream(io.BytesIO(self.test_data), 5, 10)
        stream.seek(10)
        data = stream.read(1)
        self.assertEqual(data, b'')
        stream.close()

    def test_read_byte_array(self):
        from pypaimon.table.row.blob import OffsetInputStream
        stream = OffsetInputStream(io.BytesIO(self.test_data), 5, 10)
        data = stream.read(5)
        self.assertEqual(data, self.test_data[5:10])
        self.assertEqual(stream.tell(), 5)
        stream.close()

    def test_read_byte_array_hitting_end(self):
        from pypaimon.table.row.blob import OffsetInputStream
        stream = OffsetInputStream(io.BytesIO(self.test_data), 5, 10)
        stream.seek(7)
        data = stream.read(5)
        self.assertEqual(len(data), 3)
        self.assertEqual(data, self.test_data[12:15])
        self.assertEqual(stream.tell(), 10)
        stream.close()

    def test_read_byte_array_at_end(self):
        from pypaimon.table.row.blob import OffsetInputStream
        stream = OffsetInputStream(io.BytesIO(self.test_data), 5, 10)
        stream.seek(10)
        data = stream.read(5)
        self.assertEqual(data, b'')
        stream.close()

    def test_read_with_unlimited_length(self):
        from pypaimon.table.row.blob import OffsetInputStream
        stream = OffsetInputStream(io.BytesIO(self.test_data), 5, -1)
        data = stream.read(10)
        self.assertEqual(data, self.test_data[5:15])
        self.assertEqual(stream.tell(), 10)
        stream.close()

    def test_seek_set_negative_raises(self):
        from pypaimon.table.row.blob import OffsetInputStream
        stream = OffsetInputStream(io.BytesIO(self.test_data), 5, 10)
        with self.assertRaises(ValueError):
            stream.seek(-1, io.SEEK_SET)
        stream.close()

    def test_seek_cur_underflow_clamps_to_zero(self):
        from pypaimon.table.row.blob import OffsetInputStream
        stream = OffsetInputStream(io.BytesIO(self.test_data), 5, 10)
        stream.seek(2)
        stream.seek(-5, io.SEEK_CUR)
        self.assertEqual(stream.tell(), 0)
        data = stream.read(1)
        self.assertEqual(data[0], self.test_data[5])
        stream.close()

    def test_seek_end_underflow_clamps_to_zero(self):
        from pypaimon.table.row.blob import OffsetInputStream
        stream = OffsetInputStream(io.BytesIO(self.test_data), 5, 10)
        stream.seek(-20, io.SEEK_END)
        self.assertEqual(stream.tell(), 0)
        data = stream.read(1)
        self.assertEqual(data[0], self.test_data[5])
        stream.close()

    def test_seek_end_underflow_unlimited_length(self):
        from pypaimon.table.row.blob import OffsetInputStream
        stream = OffsetInputStream(io.BytesIO(self.test_data), 5, -1)
        stream.seek(-30, io.SEEK_END)
        self.assertEqual(stream.tell(), 0)
        data = stream.read(2)
        self.assertEqual(data, self.test_data[5:7])
        stream.close()

    def test_seek_end_with_real_file(self):
        from pypaimon.table.row.blob import OffsetInputStream
        with tempfile.NamedTemporaryFile(delete=False) as tmp:
            tmp.write(self.test_data)
            tmp_path = tmp.name
        try:
            f = open(tmp_path, 'rb')
            stream = OffsetInputStream(f, 5, 10)
            stream.seek(0, io.SEEK_END)
            self.assertEqual(stream.tell(), 10)
            stream.seek(-3, io.SEEK_END)
            self.assertEqual(stream.tell(), 7)
            data = stream.read(3)
            self.assertEqual(data, self.test_data[12:15])
            stream.close()

            f = open(tmp_path, 'rb')
            stream = OffsetInputStream(f, 5, -1)
            stream.seek(-30, io.SEEK_END)
            self.assertEqual(stream.tell(), 0)
            data = stream.read(2)
            self.assertEqual(data, self.test_data[5:7])
            stream.close()
        finally:
            os.remove(tmp_path)


class BlobFromViewBackwardCompatibilityTest(unittest.TestCase):
    """Test backward compatibility of Blob.from_view keyword argument."""

    def test_from_view_keyword_argument_backward_compatible(self):
        """Test that existing keyword-argument calls still work."""
        from pypaimon.common.identifier import Identifier
        from pypaimon.table.row.blob import Blob, BlobViewStruct

        view_struct = BlobViewStruct(Identifier.from_string("default.test_compat"), 1, 42)
        blob_view = Blob.from_view(view_struct=view_struct)

        self.assertEqual(blob_view.view_struct.identifier.get_full_name(), "default.test_compat")
        self.assertEqual(blob_view.view_struct.field_id, 1)
        self.assertEqual(blob_view.view_struct.row_id, 42)

    def test_from_view_positional_argument_still_works(self):
        """Test that positional argument form still works."""
        from pypaimon.common.identifier import Identifier
        from pypaimon.table.row.blob import Blob, BlobViewStruct

        view_struct = BlobViewStruct(Identifier.from_string("default.test_pos"), 2, 100)
        blob_view = Blob.from_view(view_struct)

        self.assertEqual(blob_view.view_struct.identifier.get_full_name(), "default.test_pos")
        self.assertEqual(blob_view.view_struct.field_id, 2)
        self.assertEqual(blob_view.view_struct.row_id, 100)

    def test_from_view_cannot_mix_keyword_and_positional(self):
        """Test that mixing keyword and positional is rejected."""
        from pypaimon.common.identifier import Identifier
        from pypaimon.table.row.blob import Blob, BlobViewStruct

        view_struct = BlobViewStruct(Identifier.from_string("default.test_mix"), 3, 200)
        with self.assertRaises(ValueError) as cm:
            Blob.from_view(view_struct, view_struct=view_struct)
        self.assertIn("Cannot provide both", str(cm.exception))


if __name__ == '__main__':
    unittest.main()
