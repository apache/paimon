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

"""Combine search hits and match scores to the rows returned by a Python scan."""

import math
from typing import Optional, Tuple

import pyarrow as pa

from pypaimon.globalindex.global_index_result import GlobalIndexResult
from pypaimon.utils.roaring_bitmap import RoaringBitmap64


def vector_score_order(row: Tuple[int, Optional[float]]) -> Tuple[bool, float, int]:
    """Best first: higher scores, then smaller row IDs. NaNs follow all numbers."""
    row_id, score = row
    if score is None:
        score = 0.0  # Same missing-score fallback as ScoredGlobalIndexResult.top_k.
    if math.isnan(score):
        return True, 0.0, row_id
    return False, -score, row_id


def union_row_ids(results):
    row_ids = RoaringBitmap64()
    for result in results:
        row_ids.or_inplace(result.results())
    return GlobalIndexResult.create(row_ids)


def select_rows(results, row_ids, limit):
    positions = {row_id: i for i, row_id in enumerate(row_ids.to_pylist())}
    for result in results:
        # Apply the limit in physical read order, before ordering by score.
        selected = sorted(positions[row_id] for row_id in result.results() if row_id in positions)
        if limit is not None:
            selected = selected[:limit]
        yield result, pa.array(selected, type=pa.int64())


def score_rows(result, ids, *, sort_by_score, vector):
    row_ids = ids.to_pylist()
    scores = []
    if row_ids:
        getter = result.score_getter()
        scores = [getter(row_id) for row_id in row_ids]
        if any(score is None for score in scores):
            raise ValueError("Missing score for a selected search row.")
    if not sort_by_score:
        return None, pa.array(scores, type=pa.float64())

    if vector:
        order = sorted(range(len(row_ids)), key=lambda i: vector_score_order((row_ids[i], scores[i])))
    else:
        order = sorted(range(len(row_ids)), key=lambda i: (-scores[i], row_ids[i]))
    return pa.array(order, type=pa.int64()), pa.array([scores[i] for i in order], type=pa.float64())


def selection(result):
    return result, result.is_empty()


def scored_rows(result, *, sort_by_score, vector):
    ids = pa.array(list(result.results()), type=pa.int64())
    order, scores = score_rows(result, ids, sort_by_score=sort_by_score, vector=vector)
    return (ids.take(order) if sort_by_score else ids), scores


def read_split_batch(query, results):
    from pypaimon.execution.python.read.search.primary_key_batch_lookup import read_primary_key_batch

    shared = read_primary_key_batch(query, results)
    if shared is not None:
        return shared
    return [query._read_global_index_result(result) for result in results]


def read_batch(query, results):
    from pypaimon.table.source.global_index_split_result import GlobalIndexSplitResult
    if any(isinstance(result, GlobalIndexSplitResult) for result in results):
        return read_split_batch(query, results)
    table, ids, added = query._read_shared_rows(union_row_ids(results))
    return [query._finish_search_result(table.take(indices), result, added)
            for result, indices in select_rows(results, ids, query._limit)]
