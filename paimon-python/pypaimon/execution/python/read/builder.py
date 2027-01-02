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

"""Python read builders and file-store operations."""

from pypaimon.common.options.core_options import CoreOptions, StartupMode
from pypaimon.execution.common.read import ReadBuilder, StreamReadBuilder
from pypaimon.execution.python.read.scan_distribution import normalize_file_slices
from pypaimon.execution.python.read.split_adapter import read_split as adapt_split
from pypaimon.execution.python.read.table_read import PythonReader, PythonTableRead
from pypaimon.execution.python.read.table_scan import PythonTableScan

schema_for_fields = ReadBuilder.schema_for_fields
torch = PythonTableRead
blob_as_descriptor = True


def reader_type(table, predicate, read_type, *args, **kwargs):
    return PythonReader(table, predicate, table.fields if read_type is None else read_type, *args, **kwargs)


class PythonReadBuilder(ReadBuilder):
    def _with_row_ids(self, ids):
        if self.table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED):
            return super()._with_row_ids(ids)
        # Ordinary Python append readers evaluate row IDs as a residual filter.
        from pypaimon.common.predicate_builder import PredicateBuilder
        from pypaimon.table.special_fields import SpecialFields
        fields = self.table.fields + [SpecialFields.ROW_ID]
        selection = PredicateBuilder(fields).is_in(SpecialFields.ROW_ID.name, ids.to_pylist())
        return self.with_filter(PredicateBuilder.and_predicates([self._predicate, selection])
                                if self._predicate is not None else selection)

    def new_scan(self):
        from pypaimon.execution.python.read.scan_config import validate_scan_options
        validate_scan_options(self.table)
        return PythonTableScan(
            self.table, read_predicate=self._validated_filter(), read_limit=self._limit,
            partition_filter=self._partition_filter, row_ranges=self._row_ranges, read_type=self._read_type)


class PythonStreamReadBuilder(StreamReadBuilder):
    def new_streaming_scan(self):
        from pypaimon.execution.python.read.streaming_table_scan import AsyncStreamingTableScan
        if self.table.options.get(CoreOptions.SCAN_MODE) == StartupMode.LATEST_DELTA:
            raise ValueError("scan.mode 'latest-delta' is only supported for batch reads.")
        return AsyncStreamingTableScan(
            self.table, predicate=self._validated_filter(), read_type=self.read_type(),
            poll_interval_ms=self._poll_interval_ms, bucket_filter=self._bucket_filter,
            consumer_id=self._consumer_id)


def read_split(table, split):
    use_ids = (table.options.get(CoreOptions.ROW_TRACKING_ENABLED)
               or table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED))
    return normalize_file_slices(adapt_split(table, split), use_ids)


def load_system_table(table, name):
    return None


def system_table_type(table):
    from pypaimon.execution.python.read.system.definitions import SYSTEM_SCHEMAS
    return SYSTEM_SCHEMAS[table.system_table_name()]


def read_system_table(read, splits):
    from pypaimon.execution.python.read.system.reader import read_system_table
    return read_system_table(read, splits)


def frame_reader(table, snapshot, columns):
    from pypaimon.execution.python.read.lerobot import frame_reader
    return frame_reader(table, snapshot, columns)


def explain(scan):
    from pypaimon.execution.python.read.explain import explain
    return explain(scan)


group_by_bucket = PythonTableScan.group_by_bucket
range_input = PythonTableScan.ranged_splits


def group_by_range(left, right, key, other_key, count):
    from pypaimon.execution.python.read.range_distribution import group_by_range
    return group_by_range(left, right, count)
