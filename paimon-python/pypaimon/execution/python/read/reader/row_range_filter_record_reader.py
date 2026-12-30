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

from typing import Optional, List
import pyarrow

from pypaimon.execution.python.read.reader.iface.record_batch_reader import RecordBatchReader
from pypaimon.execution.python.utils.arrow_utils import zero_column_batch
from pypaimon.utils.range import Range
from pyarrow import RecordBatch


def select_batch_ranges(batch, spans):
    """Return one batch for the selected disjoint half-open spans, in physical order."""
    if not spans:
        return None
    if len(spans) == 1:
        start, end = spans[0]
        return batch.slice(start, end - start)
    if not batch.num_columns:
        return zero_column_batch(sum(end - start for start, end in spans), batch.schema.metadata)

    import numpy as np
    mask = np.zeros(batch.num_rows, dtype=bool)
    for start, end in spans:
        mask[start:end] = True
    return batch.filter(pyarrow.array(mask))


class RowIdFilterRecordBatchReader(RecordBatchReader):
    """
    A RecordBatchReader that filters records based on row ID ranges.
    """

    def __init__(self, reader: RecordBatchReader, first_row_id: int, row_id_ranges: List[Range]):
        self.reader = reader
        self.current_row_id = first_row_id
        self._ranges = iter(Range.sort_and_merge_overlap(row_id_ranges))
        self._current = next(self._ranges, None)
        self._adopt_metadata(reader)

    def read_arrow_batch(self) -> Optional[RecordBatch]:
        while self._current is not None:
            batch = self.reader.read_arrow_batch()
            if batch is None:
                return None
            self._refresh_blob_view_lookup(self.reader)
            if batch.num_rows == 0:
                return batch

            start = self.current_row_id
            end = start + batch.num_rows
            self.current_row_id = end
            # Advance each range once, retaining a range that spans batches.
            spans = []
            while self._current is not None and self._current.from_ < end:
                if self._current.to >= start:
                    spans.append((max(start, self._current.from_) - start, min(end, self._current.to + 1) - start))
                if self._current.to >= end:
                    break
                self._current = next(self._ranges, None)
            if spans:
                return select_batch_ranges(batch, spans)
        return None

    def close(self) -> None:
        self.reader.close()
