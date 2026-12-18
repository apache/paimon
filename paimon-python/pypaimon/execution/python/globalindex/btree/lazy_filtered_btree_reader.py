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

"""BTree global index reader for sorted index files."""

from pypaimon.execution.python.globalindex.btree.btree_index_reader import BTreeIndexReader
from pypaimon.globalindex.global_index_meta import GlobalIndexIOMeta
from pypaimon.globalindex.global_index_reader import _completed_future
from pypaimon.globalindex.global_index_result import GlobalIndexResult
from pypaimon.utils.range import Range
from pypaimon.execution.python.globalindex.sorted_file_global_index_reader import SortedFileGlobalIndexReader


class LazyFilteredBTreeReader(SortedFileGlobalIndexReader):
    """Manages multiple BTree index files for one row-id range."""

    def __init__(self, key_serializer, file_io, index_path, io_metas, executor,
                 fallback_scan_max_size, total_row_count=None):
        super().__init__(key_serializer, file_io, index_path, io_metas, executor, fallback_scan_max_size)
        self._bounds = self._selector.full_range_bounds(total_row_count)
        self._total_row_count = total_row_count
        self._compare = key_serializer.create_comparator()

    def open_reader(self, meta: GlobalIndexIOMeta) -> BTreeIndexReader:
        return BTreeIndexReader(
            key_serializer=self._key_serializer,
            file_io=self._file_io,
            index_path=self._index_path,
            io_meta=meta,
        )

    def _all_match(self, predicate):
        # Both endpoints suffice only for predicates matching one contiguous interval.
        return self._bounds is not None and predicate(self._bounds[0]) and predicate(self._bounds[1])

    def _all_rows(self):
        return _completed_future(GlobalIndexResult.from_range(Range(0, self._total_row_count - 1)))

    def visit_equal(self, field_ref, literal):
        if literal is not None and self._all_match(lambda key: self._compare(key, literal) == 0):
            return self._all_rows()
        return super().visit_equal(field_ref, literal)

    def visit_less_than(self, field_ref, literal):
        if literal is not None and self._all_match(lambda key: self._compare(key, literal) < 0):
            return self._all_rows()
        return super().visit_less_than(field_ref, literal)

    def visit_less_or_equal(self, field_ref, literal):
        if literal is not None and self._all_match(lambda key: self._compare(key, literal) <= 0):
            return self._all_rows()
        return super().visit_less_or_equal(field_ref, literal)

    def visit_greater_than(self, field_ref, literal):
        if literal is not None and self._all_match(lambda key: self._compare(key, literal) > 0):
            return self._all_rows()
        return super().visit_greater_than(field_ref, literal)

    def visit_greater_or_equal(self, field_ref, literal):
        if literal is not None and self._all_match(lambda key: self._compare(key, literal) >= 0):
            return self._all_rows()
        return super().visit_greater_or_equal(field_ref, literal)

    def visit_between(self, field_ref, from_v, to_v):
        if (from_v is not None and to_v is not None
                and self._all_match(lambda key: self._compare(key, from_v) >= 0 and self._compare(key, to_v) <= 0)):
            return self._all_rows()
        return super().visit_between(field_ref, from_v, to_v)
