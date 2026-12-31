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

"""Search interfaces and transportable plans shared by execution backends."""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import List, Optional

from pypaimon.table.source.search_split import SearchSplit
from pypaimon.globalindex.global_index_result import GlobalIndexResult
from pypaimon.table.source.split import PlannedSplit
from pypaimon.table.source.full_text_search_split import FullTextSearchSplit
from pypaimon.table.source.search_execution import SearchTaskExecutor


class _SearchScanPlan:
    """Keep a captured execution plan until the mutable split list is requested."""

    def __init__(self, splits, snapshot=None):
        self._splits = splits if callable(splits) or isinstance(splits, (list, tuple)) else list(splits)
        self._snapshot = snapshot

    def splits(self):
        # type: () -> list
        if callable(self._splits):
            self._splits = self._splits()
            self.snapshot()  # Release the captured plan once its mutable view is exposed.
        return self._splits

    def __copy__(self):
        # A shallow copy shares the mutable public list with the original.
        self.splits()
        other = type(self).__new__(type(self))
        vars(other).update(vars(self))
        return other

    def snapshot(self):
        if callable(self._snapshot):
            self._snapshot = self._snapshot()
        return self._snapshot


class VectorSearchScanPlan(_SearchScanPlan):
    """Plan of vector search scan."""


class VectorSearchScan(ABC):
    """Vector search scan to scan index files."""

    @abstractmethod
    def scan(self):
        # type: () -> VectorSearchScanPlan
        pass


class VectorSearchRead(ABC):
    """Vector search read to read index files."""

    def read_plan(self, plan, executor=None):
        # type: (VectorSearchScanPlan, Optional[SearchTaskExecutor]) -> GlobalIndexResult
        """Execute the complete captured plan with an optional task scheduler."""
        reader = self if executor is None else self._with_executor(executor)
        return reader._read(plan.splits(), plan.snapshot())

    def _with_executor(self, executor):
        raise NotImplementedError('This vector reader does not support task execution')

    def read(self, splits):
        # type: (List[VectorSearchSplit]) -> GlobalIndexResult
        return self._read(splits, None)

    @abstractmethod
    def _read(self, splits, snapshot):
        pass


class BatchVectorSearchRead(ABC):
    """Batch vector search read to read index files."""

    def read_batch_plan(self, plan, executor=None):
        # type: (VectorSearchScanPlan, Optional[SearchTaskExecutor]) -> List[GlobalIndexResult]
        """Execute all queries over the captured plan, retaining input order."""
        reader = self if executor is None else self._with_executor(executor)
        return reader._read_batch(plan.splits(), plan.snapshot())

    def _with_executor(self, executor):
        raise NotImplementedError('This batch vector reader does not support task execution')

    def read_batch(self, splits):
        # type: (List[VectorSearchSplit]) -> List[GlobalIndexResult]
        return self._read_batch(splits, None)

    @abstractmethod
    def _read_batch(self, splits, snapshot):
        pass


class FullTextScanPlan(_SearchScanPlan):
    """Plan of full-text scan."""

    def __init__(self, splits: List[FullTextSearchSplit], snapshot=None):
        super().__init__(splits, snapshot)


class FullTextScan(ABC):
    """Full-text scan to scan index files."""

    @abstractmethod
    def scan(self) -> FullTextScanPlan:
        pass


class FullTextRead(ABC):
    """Full-text read to read index files."""

    def read_plan(self, plan: FullTextScanPlan, executor: Optional[SearchTaskExecutor] = None) -> GlobalIndexResult:
        """Execute a complete plan, keeping corpus-wide ranking in the backend."""
        reader = self if executor is None else self._with_executor(executor)
        return reader.read(plan.splits())

    def _with_executor(self, executor):
        raise NotImplementedError('This full-text reader does not support task execution')

    @abstractmethod
    def read(self, splits: List[FullTextSearchSplit]) -> GlobalIndexResult:
        pass


@dataclass(frozen=True)
class PrimaryKeyVectorSearchSplit(SearchSplit):
    data_split: PlannedSplit
    payloads: tuple
    uncovered_data_files: tuple
    row_ranges_by_file: dict


class PrimaryKeyVectorScanPlan(VectorSearchScanPlan):
    @classmethod
    def _from_splits(cls, splits, snapshot=None):
        if snapshot is not None:
            return cls(snapshot.id, splits, snapshot)
        # Only an empty result is independent of the captured vector scan.
        if splits:
            raise ValueError("Primary-key vector search requires a captured plan. "
                             "Use read_plan() or read_batch_plan().")
        return cls(0, [])

    def __init__(self, snapshot_id, splits, snapshot=None):
        if snapshot is not None and not callable(snapshot) and snapshot.id != snapshot_id:
            raise ValueError('Primary-key plan snapshot ID does not match its captured snapshot')
        super().__init__(splits, snapshot)
        self.snapshot_id = snapshot_id


@dataclass(frozen=True)
class PrimaryKeyFullTextSearchSplit(SearchSplit):
    data_split: PlannedSplit
    payloads: tuple
    uncovered_data_files: tuple
    row_ranges_by_file: dict


class PrimaryKeyFullTextScanPlan(FullTextScanPlan):
    @classmethod
    def _from_splits(cls, splits):
        from pypaimon.table.source.split import is_native_split

        splits = list(splits)
        snapshot_id = None
        for split in splits:
            data = split.data_split
            current = data.snapshot_id() if is_native_split(data) else data.snapshot_id
            if current is None or (snapshot_id is not None and current != snapshot_id):
                raise ValueError("Primary-key search splits must share a captured snapshot")
            snapshot_id = current
        return cls(snapshot_id or 0, splits)

    def __init__(self, snapshot_id, splits, snapshot=None):
        if snapshot is not None and not callable(snapshot) and snapshot.id != snapshot_id:
            raise ValueError('Primary-key plan snapshot ID does not match its captured snapshot')
        super().__init__(splits, snapshot)
        self.snapshot_id = snapshot_id
