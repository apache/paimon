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

from dataclasses import dataclass, replace
import math

from pypaimon.table.source.global_index_split_result import GlobalIndexSplitResult


@dataclass(frozen=True, order=True)
class PrimaryKeySearchPosition:
    """A scored row addressed by its primary-key data-file position."""

    partition_bytes: bytes
    bucket: int
    data_file_name: str
    row_position: int
    score: float

    def __post_init__(self):
        if self.row_position < 0:
            raise ValueError("Row position must not be negative: %s." % self.row_position)
        if not self.data_file_name:
            raise ValueError("Data file name must not be empty.")
        if not math.isfinite(self.score):
            raise ValueError("Search score must be finite: %s." % self.score)

    def with_score(self, score):
        return replace(self, score=score)


class PrimaryKeyScoredResult(GlobalIndexSplitResult):
    """Scored result materialized as single-file physical-position splits."""

    def __init__(self, snapshot_id, source_splits, positions):
        from pypaimon.execution.python.read.search.primary_key_splits import materialize_splits

        self._snapshot_id = snapshot_id
        self._positions = tuple(positions)
        self._splits = tuple(materialize_splits(source_splits, self._positions, snapshot_id))

    @property
    def snapshot_id(self):
        return self._snapshot_id

    @property
    def positions(self):
        return self._positions

    @property
    def splits(self):
        return self._splits
