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

"""Bitmap global index reader for sorted index files."""

from concurrent.futures import Future
from typing import List, Optional

from pypaimon.execution.python.globalindex.bitmap.bitmap_index_reader import BitmapIndexReader
from pypaimon.globalindex.global_index_meta import GlobalIndexIOMeta
from pypaimon.globalindex.global_index_reader import (
    FieldRef,
    _collect_futures,
    _completed_future,
    _map_future,
)
from pypaimon.globalindex.global_index_result import GlobalIndexResult
from pypaimon.execution.python.globalindex.sorted_file_global_index_reader import SortedFileGlobalIndexReader


class LazyFilteredBitmapReader(SortedFileGlobalIndexReader):
    """Manages multiple bitmap index files for one row-id range."""

    def open_reader(self, meta: GlobalIndexIOMeta) -> BitmapIndexReader:
        return BitmapIndexReader(
            key_serializer=self._key_serializer,
            file_io=self._file_io,
            index_path=self._index_path,
            io_meta=meta,
        )

    def visit_all_keys(
        self, field_ref: FieldRef, literals: List[object]
    ) -> 'Future[Optional[GlobalIndexResult]]':
        """Return rows that match every non-null literal in ``literals``."""
        unique_literals = []
        seen = set()
        for literal in literals:
            if literal is None:
                return _completed_future(GlobalIndexResult.create_empty())
            encoded = self._key_serializer.serialize(literal)
            if encoded not in seen:
                seen.add(encoded)
                unique_literals.append(literal)

        if not unique_literals:
            return _completed_future(None)
        if len(unique_literals) == 1:
            return self.visit_equal(field_ref, unique_literals[0])

        futures = [self.visit_equal(field_ref, literal) for literal in unique_literals]

        def combine(results: List[Optional[GlobalIndexResult]]) -> Optional[GlobalIndexResult]:
            combined: Optional[GlobalIndexResult] = None
            for current in results:
                if current is None:
                    return None
                if combined is None:
                    combined = current
                else:
                    combined = combined.and_(current)
                if combined.is_empty():
                    return combined
            return combined

        return _map_future(_collect_futures(futures), combine)
