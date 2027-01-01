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

"""Accept user-supplied index selections and read SDK search results."""

from pypaimon.execution.native.read.split_adapter import plan_split
from pypaimon.table.source.global_index_split_result import GlobalIndexSplitResult


def to_native_scored_result(result, *, default_score=None):
    """Only convert scores for results supplied by Python callers."""
    from pypaimon_rust import GlobalIndexResult

    if isinstance(result, GlobalIndexResult):
        return result

    rows = result.results()
    scores = {}
    if not rows.is_empty():
        get_score = result.score_getter()
        for row_id in rows:
            score = get_score(row_id)
            if score is None:
                if default_score is None:
                    raise ValueError("Missing score for a selected search row.")
                score = default_score
            scores[row_id] = score
    return GlobalIndexResult.from_scored_row_ids(scores)


def to_native_index_result(table, result):
    """Adapt the public scan selection once, retaining physical PK splits."""
    from pypaimon_rust import GlobalIndexResult

    if isinstance(result, GlobalIndexResult):
        return result
    # With query authorization Core validates the result kind but ignores the
    # raw selection. Do not evaluate lazy splits or scores just to discard them.
    if isinstance(result, GlobalIndexSplitResult):
        if table.options.query_auth_enabled:
            return GlobalIndexResult.from_splits(None, [])
        splits = [plan_split(split) for split in result.splits]
        return GlobalIndexResult.from_splits(result.snapshot_id, splits)
    from pypaimon.globalindex.global_index_result import GlobalIndexResult as RowRangeResult
    if not isinstance(result, RowRangeResult):
        raise TypeError("Expected a global-index result")
    if table.options.query_auth_enabled:
        return GlobalIndexResult.from_row_ranges([])
    from pypaimon.globalindex.vector_search_result import ScoredGlobalIndexResult
    if isinstance(result, ScoredGlobalIndexResult):
        return to_native_scored_result(result)
    return GlobalIndexResult.from_bitmap(result.results().serialize())


def selection(result):
    hits = to_native_scored_result(result)
    return hits, len(hits) == 0


def scored_rows(result, *, sort_by_score, vector):
    return to_native_scored_result(result).scored_rows(sort_by_score=sort_by_score)


def score_rows(result, ids, *, sort_by_score, vector):
    from pypaimon_rust import GlobalIndexResult

    (indices, scores), = GlobalIndexResult.select_rows(
        [to_native_scored_result(result)], ids.combine_chunks(), sort_by_score=sort_by_score)
    if len(indices) != len(ids):
        raise ValueError("Missing score for a selected search row.")
    return indices, scores


def read_split_batch(query, results):
    import pyarrow as pa

    builder = query._configured_read_builder()
    read = builder.new_read()
    plans = [builder.new_scan().with_global_index_result(result).plan() for result in results]
    tables = []
    for reader in read.read_plans(plans):
        if read.output_projection is not None:
            reader.project(read.output_projection.columns)
        with pa.RecordBatchReader.from_stream(reader) as batches:
            tables.append(batches.read_all())
    return tables


def read_batch(query, results):
    from pypaimon_rust import GlobalIndexResult

    if any(isinstance(result, GlobalIndexSplitResult) or
           isinstance(result, GlobalIndexResult) and result.is_split_result() for result in results):
        return read_split_batch(query, results)
    hits = [to_native_scored_result(result) for result in results]
    table, ids, added = query._read_shared_rows(GlobalIndexResult.union_row_ids(hits))
    matches = GlobalIndexResult.select_rows(
        hits, ids.combine_chunks(), limit=query._limit, sort_by_score=query._sort_by_score)
    return [query._with_scores(table.take(indices), scores, added) for indices, scores in matches]
