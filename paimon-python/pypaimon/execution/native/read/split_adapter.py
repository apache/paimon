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

"""Pass native splits through and transport explicitly supplied Python splits."""

from pypaimon.globalindex.indexed_split import normalize_file_slices
from pypaimon.read import split_serializer
from pypaimon.read.split import is_native_split


def plan_split(split):
    if is_native_split(split):
        return split
    from pypaimon_rust.datafusion import Split
    return Split.deserialize(split_serializer.serialize_split_v1(split))


def native_split_from_python(split, *, ranges_use_row_ids=None, table=None):
    """Convert a Python-planned split for the Rust reader.

    Vector scores intentionally stay on the Python IndexedSplit. Rust needs
    only its row ranges to perform the physical read. File slices need the
    reader's tracking mode to map their local offsets to those ranges.
    """
    from pypaimon.table.format.format_data_split import FormatDataSplit
    from pypaimon.table.object.object_split import ObjectSplit
    if isinstance(split, (FormatDataSplit, ObjectSplit)):
        if split._native_split is None:
            raise ValueError("Native reads require splits planned by the native table")
        return split._native_split
    data = split_serializer.serialize_split_v1(
        normalize_file_slices(split, ranges_use_row_ids, table=table), include_scores=False)
    from pypaimon_rust.datafusion import Split as NativeSplit
    return NativeSplit.deserialize(data)


def read_split(split, ranges_use_row_ids=None, *, table=None):
    if is_native_split(split):
        return split
    return native_split_from_python(split, ranges_use_row_ids=ranges_use_row_ids, table=table)


class NativeRowIdReadIndex:
    """Keep the captured files and authorization in Rust between batches."""

    def __init__(self, splits):
        from pypaimon.read.plan import resolve_read_input
        from pypaimon_rust import Plan as NativePlan, RowIdReadIndex

        plan = resolve_read_input(splits)
        if not isinstance(plan, NativePlan):
            plan = [read_split(split, True) for split in plan]
        self._index = RowIdReadIndex(plan)
        self._count = self._index.position_count()

    @staticmethod
    def take_indices(found, requested):
        from pypaimon.utils.arrow_utils import as_array
        from pypaimon_rust import RowIdReadIndex
        return RowIdReadIndex.take_indices(as_array(found), as_array(requested))

    def __contains__(self, row_id):
        return row_id in self._index

    def positions(self):
        return self if self._count is not None else None

    def __len__(self):
        return self._count or 0

    def take(self, indices):
        return self._index.row_ids_at(indices)

    def preload_blob_descriptors(self, read, max_bytes):
        return read.preload_blob_descriptors(self._index, max_bytes)

    def read(self, read, row_ids, *, blob_parallelism=None):
        import pyarrow as pa
        from pypaimon.execution.native.read.table_read import _table_reader, arrow_reader, project_reader

        reader = _table_reader(read, blob_parallelism).read_row_ids(
            self._index, pa.array(row_ids, type=pa.int64()))
        with arrow_reader(project_reader(reader, read), read) as batches:
            return batches.read_all()
