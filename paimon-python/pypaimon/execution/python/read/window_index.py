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

"""Select contiguous frames within each group in a sorted window dataset."""

from bisect import bisect_right
from dataclasses import dataclass

import pyarrow as pa


@dataclass(frozen=True)
class WindowSelection:
    row_ids: pa.Int64Array
    indices: pa.FixedSizeListArray
    is_pad: pa.FixedSizeListArray


class PythonWindowIndex:
    def __init__(self, row_ids, group_starts):
        self.row_ids = row_ids
        self.group_starts = group_starts

    def select(self, anchors, offsets, *, padding="edge"):
        positions, indices, is_pad = {}, [], []
        for anchor in anchors:
            anchor = int(anchor)
            next_group = bisect_right(self.group_starts, anchor)
            first = int(self.group_starts[next_group - 1])
            end = (int(self.group_starts[next_group]) if next_group < len(self.group_starts)
                   else len(self.row_ids))
            for delta in offsets:
                pos = anchor + delta
                clipped = min(max(pos, first), end - 1)
                is_pad.append(pos != clipped)
                if padding == "constant" and pos != clipped:
                    indices.append(None)
                else:
                    row_id = int(self.row_ids[clipped])
                    indices.append(positions.setdefault(row_id, len(positions)))
        return WindowSelection(
            pa.array(list(positions), type=pa.int64()),
            pa.FixedSizeListArray.from_arrays(pa.array(indices, type=pa.int64()), len(offsets)),
            pa.FixedSizeListArray.from_arrays(pa.array(is_pad, type=pa.bool_()), len(offsets)),
        )
