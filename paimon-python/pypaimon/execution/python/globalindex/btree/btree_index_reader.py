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

"""The BTreeIndexReader implementation for btree index.

Synchronous index reader for a single BTree index file. Parallelism across
multiple files is handled by LazyFilteredBTreeReader.
"""

import struct
import threading
import zlib
from contextlib import suppress
from typing import List, Optional

from pypaimon.common.file_io import FileIO, supports_pread, pread
from pypaimon.execution.python.globalindex.btree.btree_index_meta import BTreeIndexMeta
from pypaimon.globalindex.global_index_meta import GlobalIndexIOMeta
from pypaimon.globalindex.global_index_result import GlobalIndexResult
from pypaimon.execution.python.globalindex.key_serializer import IntSerializer, KeySerializer, LongSerializer
from pypaimon.utils.roaring_bitmap import RoaringBitmap64
from pypaimon.execution.python.globalindex.btree.btree_file_footer import BTreeFileFooter
from pypaimon.execution.python.globalindex.btree.sst_file_reader import SstFileReader
from pypaimon.execution.python.globalindex.btree.btree_posting_list import add_row_ids, posting_rows
from pypaimon.execution.python.globalindex.sorted_file_meta_selector import SortedFileMetaSelector


class BTreeIndexReader:
    """Synchronous index reader for a single BTree index file.

    Parallelism across multiple files is handled by LazyFilteredBTreeReader.
    """

    FOOTER_ENCODED_LENGTH = 52

    def __init__(
        self,
        key_serializer: KeySerializer,
        file_io: FileIO,
        index_path: str,
        io_meta: GlobalIndexIOMeta,
    ):
        self.key_serializer = key_serializer
        self.comparator = key_serializer.create_comparator()
        self.io_meta = io_meta

        # Deserialize index metadata
        index_meta = BTreeIndexMeta.deserialize(io_meta.metadata)

        if index_meta.first_key is not None:
            self.min_key = key_serializer.deserialize(index_meta.first_key)
            self.max_key = key_serializer.deserialize(index_meta.last_key)
        else:
            self.min_key = None
            self.max_key = None

        self.has_nulls = index_meta.has_nulls
        file_path = (io_meta.external_path
                     if io_meta.external_path
                     else index_path + "/" + io_meta.file_name)
        self.input_stream = file_io.new_input_stream(file_path)
        try:
            self._supports_pread = supports_pread(self.input_stream)
            self._io_lock = threading.Lock()

            # Lazy-loaded null bitmap
            self._null_bitmap: Optional[RoaringBitmap64] = None
            self._null_bitmap_lock = threading.Lock()

            # Read footer to get index and bloom filter handles
            self.footer = self._read_footer()
            if self.footer.version not in (BTreeFileFooter.VERSION_1, BTreeFileFooter.VERSION_2):
                raise ValueError(
                    f"Unsupported BTree index file version: {self.footer.version}")

            # Initialize SST file reader
            self.reader = self._create_sst_reader()
        except BaseException:
            with suppress(Exception):
                self.input_stream.close()
            raise

    def _read_from(self, offset: int, length: int) -> bytes:
        if self._supports_pread:
            return pread(self.input_stream, length, offset)
        with self._io_lock:
            self.input_stream.seek(offset)
            return self.input_stream.read(length)

    def _read_footer(self) -> BTreeFileFooter:
        file_size = self.io_meta.file_size
        footer_data = self._read_from(
            file_size - BTreeFileFooter.ENCODED_LENGTH,
            BTreeFileFooter.ENCODED_LENGTH)
        return BTreeFileFooter.read_footer(footer_data)

    def _create_sst_reader(self) -> SstFileReader:
        def comparator(a: bytes, b: bytes) -> int:
            o1 = self.key_serializer.deserialize(a)
            o2 = self.key_serializer.deserialize(b)
            return self.comparator(o1, o2)

        return SstFileReader(
            self.input_stream, comparator, self.footer.index_block_handle,
            bloom_filter_handle=self.footer.bloom_filter_handle,
            use_pread=self._supports_pread, io_lock=self._io_lock)

    def _read_null_bitmap(self) -> RoaringBitmap64:
        if self._null_bitmap is not None:
            return self._null_bitmap

        with self._null_bitmap_lock:
            if self._null_bitmap is not None:
                return self._null_bitmap

            bitmap = RoaringBitmap64()

            if self.footer.null_bitmap_handle is not None:
                data = self._read_from(
                    self.footer.null_bitmap_handle.offset,
                    self.footer.null_bitmap_handle.size + 4)
                bitmap_length = len(data) - 4
                bitmap_bytes = data[:bitmap_length]
                crc32_value = struct.unpack('<I', data[bitmap_length:bitmap_length + 4])[0]

                actual_crc32 = zlib.crc32(bitmap_bytes) & 0xFFFFFFFF
                if actual_crc32 != crc32_value:
                    raise ValueError(f"CRC32 mismatch: expected {crc32_value}, got {actual_crc32}")
                bitmap = RoaringBitmap64.deserialize(bitmap_bytes)

            self._null_bitmap = bitmap
            return bitmap

    def _all_non_null_rows(self) -> RoaringBitmap64:
        if self.min_key is None:
            return RoaringBitmap64()
        return self._range_query(self.min_key, self.max_key, True, True)

    def _entries_from(self, serialized_key: bytes):
        file_iter = self.reader.create_iterator()
        file_iter.seek_to(serialized_key)
        while True:
            data_iter = file_iter.read_batch()
            if data_iter is None:
                return
            while data_iter.has_next():
                entry = data_iter.__next__()
                if entry is None:
                    break
                yield entry

    def iter_key_row_ids(self, lower, upper):
        """Yield (key, file-local row ID) in key order for an inclusive range.

        A range bitmap loses the association between each key and its postings.
        """
        for key, value in self._range_entries(lower, upper, True, True):
            for row in posting_rows(value, self.footer.version):
                yield key, row

    def _range_entries(self, from_key, to_key, from_inclusive, to_inclusive):
        for entry in self._entries_from(self.key_serializer.serialize(from_key)):
            key = self.key_serializer.deserialize(entry.key)
            if not from_inclusive and self.comparator(key, from_key) == 0:
                continue
            difference = self.comparator(key, to_key)
            if difference > 0 or (not to_inclusive and difference == 0):
                break
            yield key, entry.value

    def _range_query(
        self,
        from_key: object,
        to_key: object,
        from_inclusive: bool,
        to_inclusive: bool
    ) -> RoaringBitmap64:
        result = RoaringBitmap64()
        for _, value in self._range_entries(from_key, to_key, from_inclusive, to_inclusive):
            add_row_ids(value, self.footer.version, result)

        return result

    def visit_is_not_null(self) -> Optional[GlobalIndexResult]:
        return GlobalIndexResult.create(self._all_non_null_rows())

    def visit_is_null(self) -> Optional[GlobalIndexResult]:
        return GlobalIndexResult.create(self._read_null_bitmap())

    def visit_less_than(self, literal: object) -> Optional[GlobalIndexResult]:
        return GlobalIndexResult.create(self.less_than(literal))

    def visit_greater_or_equal(self, literal: object) -> Optional[GlobalIndexResult]:
        return GlobalIndexResult.create(
            self._range_query(literal, self.max_key, True, True))

    def visit_not_equal(self, literal: object) -> Optional[GlobalIndexResult]:
        result = self._all_non_null_rows()
        equal_result = self._range_query(literal, literal, True, True)
        return GlobalIndexResult.create(
            RoaringBitmap64.remove_all(result, equal_result))

    def visit_less_or_equal(self, literal: object) -> Optional[GlobalIndexResult]:
        return GlobalIndexResult.create(
            self._range_query(self.min_key, literal, True, True))

    def visit_equal(self, literal: object) -> Optional[GlobalIndexResult]:
        return GlobalIndexResult.create(self._point_query(literal))

    def visit_greater_than(self, literal: object) -> Optional[GlobalIndexResult]:
        return GlobalIndexResult.create(self.greater_than(literal))

    def visit_in(self, literals: List[object]) -> Optional[GlobalIndexResult]:
        result = RoaringBitmap64()
        keys = (self.key_serializer.serialize(literal) for literal in literals if literal is not None)
        # Only these encodings guarantee that byte equality matches key equality.
        exact_bytes = type(self.key_serializer) in (IntSerializer, LongSerializer)
        for posting in self.reader.lookup_many(keys, exact_bytes=exact_bytes):
            add_row_ids(posting, self.footer.version, result)
        return GlobalIndexResult.create(result)

    def visit_not_in(self, literals: List[object]) -> Optional[GlobalIndexResult]:
        result = self._all_non_null_rows()
        for literal in literals:
            range_result = self._range_query(literal, literal, True, True)
            result = RoaringBitmap64.remove_all(result, range_result)
        return GlobalIndexResult.create(result)

    def visit_starts_with(self, literal: object) -> Optional[GlobalIndexResult]:
        result = RoaringBitmap64()
        if self.min_key is None:
            return GlobalIndexResult.create(result)
        prefix = self.key_serializer.serialize(literal)
        upper_bound = SortedFileMetaSelector._prefix_upper_bound(prefix)
        # STRING keys follow Java's unsigned UTF-8 order. The exclusive byte
        # boundary need not be a valid Unicode string, so do not deserialize it.
        for entry in self._entries_from(prefix):
            if upper_bound is not None and entry.key >= upper_bound:
                break
            add_row_ids(entry.value, self.footer.version, result)
        return GlobalIndexResult.create(result)

    def visit_ends_with(self, literal: object) -> Optional[GlobalIndexResult]:
        return GlobalIndexResult.create(self._all_non_null_rows(), is_exact=False)

    def visit_contains(self, literal: object) -> Optional[GlobalIndexResult]:
        return GlobalIndexResult.create(self._all_non_null_rows(), is_exact=False)

    def visit_like(self, literal: object) -> Optional[GlobalIndexResult]:
        return GlobalIndexResult.create(self._all_non_null_rows(), is_exact=False)

    def visit_between(self, min_v: object, max_v: object) -> Optional[GlobalIndexResult]:
        return GlobalIndexResult.create(
            self._range_query(min_v, max_v, True, True))

    def less_than(self, literal: object) -> RoaringBitmap64:
        return self._range_query(self.min_key, literal, True, False)

    def greater_than(self, literal: object) -> RoaringBitmap64:
        return self._range_query(literal, self.max_key, False, True)

    def _point_query(self, key: object) -> RoaringBitmap64:
        result = RoaringBitmap64()
        row_ids = self.reader.lookup(self.key_serializer.serialize(key))
        if row_ids is not None:
            add_row_ids(row_ids, self.footer.version, result)
        return result

    def close(self) -> None:
        if self.input_stream is not None:
            self.input_stream.close()
