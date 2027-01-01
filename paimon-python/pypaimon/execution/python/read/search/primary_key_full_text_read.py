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
from pypaimon.execution.python.read.search.full_text_read import DataEvolutionFullTextRead
from pypaimon.execution.python.read.search.primary_key_index_read import search_indexed_candidates
from pypaimon.table.source.primary_key_scored_result import PrimaryKeyScoredResult
from pypaimon.execution.python.read.search.search_types import PrimaryKeyFullTextScanPlan
from pypaimon.common.options.core_options import GlobalIndexSearchMode


class PrimaryKeyFullTextRead(DataEvolutionFullTextRead):
    """Search PK full-text payloads and localize hits to data-file positions."""

    def __init__(self, table, limit, text_column, query, partition_filter=None):
        mode = py_options.full_text_index_search_mode(table.options)
        if mode != GlobalIndexSearchMode.FAST:
            raise NotImplementedError(
                "Primary-key full-text search only supports the FAST "
                "full-text index search mode; FULL and DETAIL require "
                "merge-aware logical-row fallback.")
        super().__init__(table, limit, text_column, query, partition_filter)

    def read(self, splits):
        return self.read_plan(PrimaryKeyFullTextScanPlan._from_splits(splits))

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
