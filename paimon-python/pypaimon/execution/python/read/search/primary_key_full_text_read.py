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

from pypaimon.execution.python.read.split_adapter import primary_key_plan
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.execution.python.deletionvectors.deletion_vector import DeletionVector
from pypaimon.execution.python.read.search.full_text_read import (
    DataEvolutionFullTextRead, _search_raw_full_text)
from pypaimon.execution.python.read.search.primary_key_full_text_scan import PrimaryKeyFullTextScanPlan
from pypaimon.execution.python.read.search.primary_key_splits import _partition_bytes
from pypaimon.table.source.primary_key_scored_result import PrimaryKeyScoredResult, PrimaryKeySearchPosition
from pypaimon.execution.python.read.search.primary_key_index_read import (
    _position_allowed, search_indexed_candidates)
from pypaimon.table.source.split import DataSplit
from pypaimon.table.source.indexed_split import IndexedSplit
from pypaimon.common.options.core_options import GlobalIndexSearchMode


class PrimaryKeyFullTextRead(DataEvolutionFullTextRead):
    """Search PK full-text payloads and localize hits to data-file positions."""

    def __init__(self, table, limit, text_column, query, definition,
                 partition_filter=None):
        mode = py_options.full_text_index_search_mode(table.options)
        if mode != GlobalIndexSearchMode.FAST:
            raise NotImplementedError(
                "Primary-key full-text search only supports the FAST "
                "full-text index search mode; FULL and DETAIL require "
                "merge-aware logical-row fallback.")
        self._definition = definition
        super().__init__(table, limit, text_column, query, partition_filter)

    def read_plan(self, plan, executor=None):
        if executor is not None:
            return self._with_executor(executor).read_plan(plan)
        if not isinstance(plan, PrimaryKeyFullTextScanPlan):
            raise ValueError("Primary-key full-text read requires a PrimaryKeyFullTextScanPlan.")
        plan = primary_key_plan(self._table, plan)

        def evaluate(row_count, payload, include):
            return self._eval(0, row_count - 1, [payload], include)

        candidates = search_indexed_candidates(self._table, plan, self._limit, evaluate)
        return PrimaryKeyScoredResult(plan.snapshot_id, [s.data_split for s in plan.splits()], candidates)

    def _raw_candidates(self, plan):
        result = []
        column = self._text_columns[0]
        read_table = self._table
        reader = read_table.new_read_builder().with_projection(
            [column.name]).new_read()
        for split in plan.splits():
            uncovered = set(split.uncovered_data_files)
            for file_index, data_file in enumerate(split.data_split.files):
                if data_file.file_name not in uncovered:
                    continue
                deletion_file = None
                if split.data_split.data_deletion_files is not None:
                    deletion_file = split.data_split.data_deletion_files[file_index]
                single = DataSplit([data_file], split.data_split.partition,
                                   split.data_split.bucket, False,
                                   [deletion_file] if deletion_file is not None else None)
                ranges = split.row_ranges_by_file.get(data_file.file_name)
                read_split = IndexedSplit(single, list(ranges), None) if ranges else single
                arrow = reader.to_arrow([read_split])
                texts = arrow.column(column.name).to_pylist()
                deleted = (DeletionVector.read(self._table.file_io, deletion_file).bit_map()
                           if deletion_file is not None else ())
                positions = [position for position in range(data_file.row_count)
                             if position not in deleted and _position_allowed(split, data_file.file_name, position)]
                if len(texts) != len(positions):
                    raise ValueError("Raw full-text row count does not match physical positions.")
                index_bytes = self._build_raw_index(positions, texts, 0)
                if index_bytes is None:
                    continue
                scored = _search_raw_full_text(
                    index_bytes, 0, self._query, data_file.row_count)
                getter = scored.score_getter()
                for row_position in scored.results():
                    result.append(PrimaryKeySearchPosition(
                        _partition_bytes(split.data_split.partition),
                        split.data_split.bucket, data_file.file_name,
                        row_position, getter(row_position)))
        return result
