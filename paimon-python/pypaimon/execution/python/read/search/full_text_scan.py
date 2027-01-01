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

"""Full-text scan to scan index files."""

from collections import defaultdict

from pypaimon.execution.python.manifest.index_manifest_file import IndexManifestFile
from pypaimon.execution.python.globalindex.sorted_index_schema import compatible_index_files
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.execution.python.read.predicate import evaluate
from pypaimon.execution.python.read.search.search_types import (FullTextScanPlan, FullTextScan)
from pypaimon.execution.python.globalindex.data_evolution_global_index_coverage import DataEvolutionGlobalIndexCoverage
from pypaimon.globalindex.index_types import FULL_TEXT_IDENTIFIER
from pypaimon.execution.python.read.search.full_text_search_split import (
    IndexFullTextSearchSplit,
    RawFullTextSearchSplit,
)
from pypaimon.utils.range import Range


class DataEvolutionFullTextScan(FullTextScan):
    """Implementation for FullTextScan."""

    def __init__(
            self,
            table: 'FileStoreTable',
            text_columns,
            partition_filter=None,
            filter_=None):
        self._table = table
        self._text_columns = list(text_columns)
        self._partition_filter = partition_filter
        self._filter = filter_

    def scan(self) -> FullTextScanPlan:

        if not self._text_columns:
            return FullTextScanPlan([])

        text_column_ids = {field.id for field in self._text_columns}
        id_to_column = {field.id: field.name for field in self._text_columns}

        from pypaimon.execution.python.snapshot.time_travel_util import TimeTravelUtil
        snapshot = TimeTravelUtil.resolve_snapshot(self._table)
        if snapshot is None:
            return FullTextScanPlan([])

        partition_filter = self._partition_filter

        def index_file_filter(entry):
            if partition_filter is not None:
                if not evaluate(partition_filter, entry.partition):
                    return False
            global_index_meta = entry.index_file.global_index_meta
            if global_index_meta is None:
                return False
            return (
                global_index_meta.index_field_id in text_column_ids
                and _supports_full_text_search(entry.index_file.index_type)
            )

        from pypaimon.common.predicate_utils import predicate_field_names
        filter_names = predicate_field_names(self._filter) if self._filter is not None else set()
        filter_ids = {field.id for field in self._table.fields if field.name in filter_names}

        def selected(entry):
            if index_file_filter(entry):
                return True
            if partition_filter is not None and not evaluate(partition_filter, entry.partition):
                return False
            file = entry.index_file
            meta = file.global_index_meta
            return (meta is not None and file.index_type in ('btree', 'bitmap')
                    and bool(filter_ids.intersection([meta.index_field_id] + list(meta.extra_field_ids or []))))

        entries = IndexManifestFile(self._table).read_snapshot(snapshot, selected)
        all_index_files = [entry.index_file for entry in entries if index_file_filter(entry)]
        scalar_files = [entry.index_file for entry in entries if entry.index_file.index_type in ('btree', 'bitmap')]
        scalar_files = compatible_index_files(self._table, scalar_files)
        # Java requires an existing full-text definition before admitting raw ranges.
        if not all_index_files:
            return FullTextScanPlan([], snapshot)

        # Group full-text index files by column and (rowRangeStart, rowRangeEnd).
        by_column_and_range = defaultdict(lambda: defaultdict(list))
        for index_file in all_index_files:
            meta = index_file.global_index_meta
            assert meta is not None
            range_key = Range(meta.row_range_start, meta.row_range_end)
            column_name = id_to_column[meta.index_field_id]
            by_column_and_range[column_name][range_key].append(index_file)

        splits = []
        for column_name, by_range in by_column_and_range.items():
            for range_key, files in by_range.items():
                splits.append(
                    IndexFullTextSearchSplit(
                        column_name, range_key.from_, range_key.to, files,
                        [file for file in scalar_files
                         if file.global_index_meta.row_range_start <= range_key.to
                         and file.global_index_meta.row_range_end >= range_key.from_]))

        raw_row_ranges = DataEvolutionGlobalIndexCoverage(
            self._table,
            snapshot,
            partition_filter,
            all_index_files,
        ).unindexed_ranges(
            list(text_column_ids),
            search_mode=py_options.full_text_index_search_mode(self._table.options),
        )
        if raw_row_ranges:
            splits.append(RawFullTextSearchSplit(raw_row_ranges))

        return FullTextScanPlan(splits, snapshot)


def _supports_full_text_search(index_type):
    return index_type == FULL_TEXT_IDENTIFIER
