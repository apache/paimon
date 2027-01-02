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

"""Vector search global index result."""

from abc import abstractmethod
from functools import partial
from typing import Callable, Dict, Optional

from pypaimon.globalindex.global_index_result import GlobalIndexResult, _offset_bitmap
from pypaimon.utils.roaring_bitmap import RoaringBitmap64


# Type alias for score getter function
ScoreGetter = Callable[[int], Optional[float]]


def _offset_score(getter: ScoreGetter, offset: int, row_id: int) -> Optional[float]:
    return getter(row_id - offset)


def _empty_score(row_id: int) -> float:
    return 0.0


class ScoredGlobalIndexResult(GlobalIndexResult):
    """
    Vector search global index result for vector index.

    This extends GlobalIndexResult with score information for each row ID.
    """

    def is_scored(self) -> bool:
        return True

    @abstractmethod
    def score_getter(self) -> ScoreGetter:
        """Returns a function to get the score for a given row ID."""
        pass

    def offset(self, offset: int) -> 'ScoredGlobalIndexResult':
        """Returns a new result with row IDs offset by the given amount."""
        if offset == 0:
            return self

        rows = self.results()
        getter = self.score_getter()
        return SimpleScoredGlobalIndexResult(_offset_bitmap(rows, offset), partial(_offset_score, getter, offset))

    def or_(self, other: GlobalIndexResult) -> GlobalIndexResult:
        """Returns the union of this result and the other result."""
        if not isinstance(other, ScoredGlobalIndexResult):
            return super().or_(other)

        left, left_score = self.results(), self.score_getter()
        right, right_score = other.results(), other.score_getter()
        scores = {row_id: right_score(row_id) for row_id in right}
        scores.update((row_id, left_score(row_id)) for row_id in left)
        return SimpleScoredGlobalIndexResult(RoaringBitmap64.or_(left, right), scores.get)

    def top_k(self, k: int) -> 'ScoredGlobalIndexResult':
        """Return the top-k results by score."""
        import heapq

        if k < 0:
            raise ValueError("k must be non-negative")
        row_ids = self.results()
        if row_ids.cardinality() <= k:
            return self

        getter = self.score_getter()

        def rank(row_id):
            score = getter(row_id)
            return (0.0 if score is None else score, -row_id)

        selected = RoaringBitmap64()
        for row_id in heapq.nlargest(k, row_ids, key=rank):
            selected.add(row_id)
        return SimpleScoredGlobalIndexResult(selected, getter)

    @staticmethod
    def create_empty() -> 'ScoredGlobalIndexResult':
        """Returns an empty ScoredGlobalIndexResult."""
        return SimpleScoredGlobalIndexResult(RoaringBitmap64(), _empty_score)

    @staticmethod
    def create(
        bitmap: RoaringBitmap64,
        score_getter: ScoreGetter
    ) -> 'ScoredGlobalIndexResult':
        """Creates a new ScoredGlobalIndexResult wrapping the given bitmap."""
        return SimpleScoredGlobalIndexResult(bitmap, score_getter)


class SimpleScoredGlobalIndexResult(ScoredGlobalIndexResult):
    """Simple implementation of ScoredGlobalIndexResult."""

    def __init__(self, bitmap: RoaringBitmap64, score_getter_fn: ScoreGetter):
        self._bitmap = bitmap
        self._score_getter_fn = score_getter_fn

    def results(self) -> RoaringBitmap64:
        return self._bitmap

    def score_getter(self) -> ScoreGetter:
        return self._score_getter_fn


class DictBasedScoredIndexResult(ScoredGlobalIndexResult):
    """Vector search result backed by a dictionary of row_id -> score."""

    def __init__(self, id_to_scores: Dict[int, float]):
        self._id_to_scores = id_to_scores
        self._bitmap: Optional[RoaringBitmap64] = None

    def results(self) -> RoaringBitmap64:
        if self._bitmap is None:
            self._bitmap = RoaringBitmap64()
            for row_id in self._id_to_scores.keys():
                self._bitmap.add(row_id)
        return self._bitmap

    def score_getter(self) -> ScoreGetter:
        return self._id_to_scores.get
