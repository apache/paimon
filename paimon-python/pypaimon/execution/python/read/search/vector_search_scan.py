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

"""Vector search scan to scan index files."""

from collections import defaultdict

from pypaimon.execution.python.manifest.index_manifest_file import IndexManifestFile
from pypaimon.execution.python.globalindex.sorted_index_schema import compatible_index_files
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.execution.python.read.predicate import evaluate
from pypaimon.execution.python.read.search.search_types import (VectorSearchScanPlan, VectorSearchScan)
from pypaimon.common.options.core_options import CoreOptions, GlobalIndexSearchMode
from pypaimon.common.options.options import Options
from pypaimon.execution.python.globalindex.vector_index_options import VectorIndexOptions
from pypaimon.execution.python.globalindex.data_evolution_global_index_coverage import DataEvolutionGlobalIndexCoverage
from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
    is_supported_scalar_index,
)
from pypaimon.execution.python.read.search.vector_search_split import (
    IndexVectorSearchSplit,
    RawVectorSearchSplit,
)
from pypaimon.execution.python.read.search.vector_search_split import VectorSearchSplit  # noqa F401
from pypaimon.utils.range import Range


class DataEvolutionVectorScan(VectorSearchScan):
    """Implementation for VectorSearchScan."""

    def __init__(
        self,
        table,
        vector_column,
        filter_=None,
        partition_filter=None,
        options=None,
    ):
        self._table = table
        self._vector_column = vector_column
        self._filter = filter_
        self._partition_filter = partition_filter
        self._options = dict(options or {})

    def scan(self):
        from pypaimon.common.predicate_utils import predicate_field_names
        from pypaimon.execution.python.snapshot.time_travel_util import TimeTravelUtil

        vector_column = self._vector_column

        # Field IDs referenced by the scalar filter — used to pull in scalar
        # index files for pre-filtering.
        referenced = predicate_field_names(self._filter) if self._filter is not None else set()
        filter_field_ids = {field.id for field in self._table.fields if field.name in referenced}

        snapshot = TimeTravelUtil.resolve_snapshot(self._table)
        if snapshot is None:
            return VectorSearchScanPlan([])

        partition_filter = self._partition_filter

        # A partition predicate restricts the rows to search, but the metric
        # belongs to the column. Keep one source from this exact snapshot.
        metric_file = None
        all_index_files = []
        for entry in IndexManifestFile(self._table).read_snapshot(snapshot):
            file = entry.index_file
            meta = file.global_index_meta
            if meta is None:
                continue
            if meta.index_field_id == vector_column.id:
                if metric_file is None:
                    metric_file = file
            elif not is_supported_scalar_index(file) or filter_field_ids.isdisjoint(
                    (meta.index_field_id, *(meta.extra_field_ids or ()))):
                continue
            if partition_filter is None or evaluate(partition_filter, entry.partition):
                all_index_files.append(file)
        all_index_files = compatible_index_files(self._table, all_index_files)

        # Group vector index files by (rowRangeStart, rowRangeEnd).
        vector_by_range = defaultdict(list)
        vector_index_files = []
        for index_file in all_index_files:
            meta = index_file.global_index_meta
            assert meta is not None
            if meta.index_field_id != vector_column.id:
                continue
            range_key = Range(meta.row_range_start, meta.row_range_end)
            vector_by_range[range_key].append(index_file)
            vector_index_files.append(index_file)

        vector_index_type = _vector_index_type(vector_column, all_index_files)
        if vector_index_type is None and metric_file is not None:
            vector_index_type = metric_file.index_type
        if vector_index_type is None:
            vector_index_type = _configured_vector_index_type(
                self._table, vector_column, self._options)

        # For each vector range, attach matching scalar index files whose
        # row range intersects the vector range.
        splits = []
        for range_key, vector_files in vector_by_range.items():
            scalar_files = []
            for index_file in all_index_files:
                meta = index_file.global_index_meta
                assert meta is not None
                if (meta.index_field_id == vector_column.id
                        or not is_supported_scalar_index(index_file)):
                    continue
                scalar_range = Range(meta.row_range_start, meta.row_range_end)
                if range_key.overlaps(scalar_range):
                    scalar_files.append(index_file)
            splits.append(
                IndexVectorSearchSplit(
                    range_key.from_,
                    range_key.to,
                    vector_files,
                    scalar_files,
                )
            )

        # Java's DataEvolutionVectorScan overlays query options before resolving
        # the family search modes, without changing the table's configuration.
        effective_options = dict(self._table.options.to_map())
        effective_options.update(self._options)
        effective_core = CoreOptions(effective_options)
        vector_search_mode = py_options.vector_index_search_mode(effective_core)
        raw_row_ranges = DataEvolutionGlobalIndexCoverage(
            self._table,
            snapshot,
            partition_filter,
            vector_index_files,
        ).unindexed_ranges(
            vector_column.id,
            search_mode=vector_search_mode,
        )
        scalar_index_files = [
            f for f in all_index_files
            if f.global_index_meta is not None
            and f.global_index_meta.index_field_id != vector_column.id
            and is_supported_scalar_index(f)
        ]
        if self._filter is not None:
            scalar_unindexed_ranges = DataEvolutionGlobalIndexCoverage(
                self._table,
                snapshot,
                partition_filter,
                scalar_index_files,
            ).unindexed_ranges(
                self._table.fields,
                self._filter,
                search_mode=py_options.scalar_prefilter_search_mode(effective_core),
            )
            if vector_search_mode == GlobalIndexSearchMode.FAST:
                scalar_unindexed_ranges = Range.and_(
                    scalar_unindexed_ranges,
                    Range.sort_and_merge_overlap(
                        list(vector_by_range.keys()), True),
                )
            raw_row_ranges = Range.sort_and_merge_overlap(
                raw_row_ranges + scalar_unindexed_ranges,
                True,
            )
        if raw_row_ranges:
            metric_source = None
            if not vector_index_files and metric_file is not None:
                meta = metric_file.global_index_meta
                metric_source = IndexVectorSearchSplit(meta.row_range_start, meta.row_range_end, [metric_file])
            splits.append(
                RawVectorSearchSplit(
                    raw_row_ranges,
                    _scalar_index_files_for_ranges(
                        all_index_files,
                        raw_row_ranges,
                        vector_column.id,
                    ),
                    vector_index_type,
                    _metric_source=metric_source,
                )
            )

        return VectorSearchScanPlan(splits, snapshot)


def _has_intersection(ranges, row_range):
    for r in ranges:
        if r.overlaps(row_range):
            return True
    return False


def _scalar_index_files_for_ranges(all_index_files, row_ranges, vector_field_id):
    scalar_files = []
    for index_file in all_index_files:
        meta = index_file.global_index_meta
        if (meta is None
                or meta.index_field_id == vector_field_id
                or not is_supported_scalar_index(index_file)):
            continue
        if _has_intersection(row_ranges, Range(meta.row_range_start, meta.row_range_end)):
            scalar_files.append(index_file)
    return scalar_files


def _vector_index_type(vector_column, index_files):
    index_type = None
    for index_file in index_files:
        meta = index_file.global_index_meta
        if meta is None or meta.index_field_id != vector_column.id:
            continue
        if index_type is None:
            index_type = index_file.index_type
        elif index_type != index_file.index_type:
            raise ValueError(
                "Vector column '%s' has multiple index types: %s and %s."
                % (vector_column.name, index_type, index_file.index_type)
            )
    return index_type


def _configured_vector_index_type(table, vector_column, options):
    table_options = getattr(table, "options", None)
    values = dict(table_options.to_map()) if table_options is not None else {}
    values.update(options)
    return VectorIndexOptions.resolve(Options(values), None, vector_column.name, default_metric=False).index_type
