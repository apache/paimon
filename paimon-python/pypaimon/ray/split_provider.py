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

"""SplitProvider abstraction used by ``RayDatasource``.

The datasource only needs four things to build read tasks: the underlying
table, the planned splits, the scan read type, and the optional predicate.
``SplitProvider`` decouples how those four items are obtained so the same
datasource can serve both the public ``read_paimon`` facade (which only has
a table identifier + catalog options) and the legacy ``TableRead.to_ray()``
bridge (which already has a fully resolved ``TableRead``).
"""

import heapq
from abc import ABC, abstractmethod
from collections.abc import Iterator
from copy import copy
from functools import partial
from operator import itemgetter
from typing import Any, Dict, Iterable, List, Optional, Union

from pypaimon.common.read_projection import _add_row_kind_to_schema
from pypaimon.common.read_support import read_options
from pypaimon.table.source.indexed_split import IndexedSplit, has_nested_selection
from pypaimon.table.source.plan import ScanPlan, plan_splits, resolve_read_input
from pypaimon.table.source.split import DataSplit, PlannedSplit, is_native_split, split_metadata
from pypaimon.table.table import Table
from pypaimon.utils.path import to_file_io_path


def estimate_split_size(split: PlannedSplit) -> int:
    """Estimate selected bytes using the average on-disk row size."""
    if is_native_split(split):
        return split.estimated_size()
    file_size = max(0, getattr(split, "file_size", 0))
    if not isinstance(split, IndexedSplit) or not file_size:
        return file_size
    selected = split.row_count
    if not selected:
        return 0
    total = DataSplit.row_count_before_deletions(split.files)
    if selected >= total:
        return file_size
    return (file_size * selected + total - 1) // total


def _estimated_size(splits):
    if hasattr(splits, "estimated_size"):
        return splits.estimated_size()
    return sum(estimate_split_size(split) for split in splits)


def _chunk_row_count(splits, table):
    # Physical positions cannot count visible keys before a primary-key merge.
    if table is not None and table.is_primary_key_table:
        return None
    if hasattr(splits, "estimated_size"):
        return splits.merged_row_count()

    total = 0
    for split in splits:
        if table is not None and (isinstance(split, IndexedSplit) or has_nested_selection(split)):
            rows = table._read.read_split(table, split).merged_row_count()
        else:
            count = getattr(split, "merged_row_count", None)
            rows = count() if count is not None else None
        if rows is None:
            return None
        total += rows
    return total


def _chunk_metadata(splits, table=None):
    if hasattr(splits, "estimated_size"):
        paths = [to_file_io_path(path) for path in splits.file_paths()]
    else:
        paths = []
        for split in splits:
            paths.extend(getattr(split_metadata(split), "file_paths", None) or [])
    return _chunk_row_count(splits, table), _estimated_size(splits), paths


def _split_by_size(
        splits: Iterable[PlannedSplit], n_chunks: int
) -> List[List[PlannedSplit]]:
    """
    Implement a greedy knapsack algorithm to distribute the splits across tasks,
    based on their file size, as evenly as possible.
    """
    if hasattr(splits, "split_by_size"):
        return splits.split_by_size(n_chunks)
    chunks = [list() for _ in range(n_chunks)]
    chunk_sizes = [(0, chunk_id) for chunk_id in range(n_chunks)]
    heapq.heapify(chunk_sizes)

    # From largest to smallest, add the splits to the smallest chunk one at a time
    sized_splits = ((estimate_split_size(split), split) for split in splits)
    for split_size, split in sorted(sized_splits, key=itemgetter(0), reverse=True):
        smallest_chunk = heapq.heappop(chunk_sizes)
        chunks[smallest_chunk[1]].append(split)
        heapq.heappush(
            chunk_sizes,
            (smallest_chunk[0] + split_size, smallest_chunk[1]),
        )

    return chunks


class SplitProvider(ABC):
    """Source of the planning artefacts required by ``RayDatasource``."""

    _worker_options = {}

    def _read_schema(self):
        from pypaimon.common.read_projection import table_arrow_schema
        return table_arrow_schema(self.table(), self.read_type())

    def arrow_schema(self):
        from pypaimon.common.read_projection import output_schema
        schema = output_schema(self._read_schema(), self.output_projection())
        if self.include_row_kind():
            schema = _add_row_kind_to_schema(schema)
        return schema

    @abstractmethod
    def table(self) -> Table:
        """Return the table to read."""

    @abstractmethod
    def splits(self) -> List[PlannedSplit]:
        """Return the planned splits."""

    @abstractmethod
    def read_type(self):
        """Return the scan read type (row / record type)."""

    @abstractmethod
    def predicate(self):
        """Return the scan-time predicate, or ``None``."""

    @abstractmethod
    def display_name(self) -> str:
        """Return a short, human-readable name for the source.

        Used by ``RayDatasource.get_name()`` so the datasource doesn't have
        to peek at concrete provider types to format its name.
        """

    def limit(self) -> Optional[int]:
        """Optional row limit applied at scan/read time.

        Subclasses override when the limit is known up front so the
        datasource can thread it through to per-task ``TableRead``
        instances and stop reading once the budget is met.
        """
        return None

    def include_row_kind(self) -> bool:
        """Whether Arrow output should include the row kind column."""
        return False

    def reader_factory(self, limit):
        """Create a worker reader without serializing the provider or its full split list."""
        return partial(_resolved_reader, table=self.table(), predicate=self.predicate(), read_type=self.read_type(),
                       limit=limit, output_projection=self.output_projection(),
                       include_row_kind=self.include_row_kind(), **self._worker_options)

    def output_projection(self):
        """Final result aliases/order, separate from the canonical reader type."""
        return None


def _resolved_reader(table, **options):
    # TableRead.to_ray() already resolved its physical fields and output mapping.
    return table._read.reader_type(table, **options)


class CatalogSplitProvider(SplitProvider):
    """Plan splits from a fully-qualified table identifier and catalog options.

    Resolves the catalog and the table lazily on first access, then runs a
    single ``ReadBuilder`` plan to populate splits + read type together. The
    same provider should be reused across calls — the planning is cached.
    """

    def __init__(
        self,
        table_identifier: str,
        catalog_options: Dict[str, str],
        predicate=None,
        projection: Optional[Union[List[str], Dict[str, str]]] = None,
        limit: Optional[int] = None,
        snapshot_id: Optional[int] = None,
        tag_name: Optional[str] = None,
        dynamic_options: Optional[Dict[str, str]] = None,
        preserve_current_schema: bool = False,
        for_merge: bool = False,
    ):
        if not table_identifier:
            raise ValueError("table_identifier is required")
        if catalog_options is None:
            raise ValueError("catalog_options is required")
        from pypaimon.snapshot.time_travel_util import SCAN_KEYS
        scan_keys = set(SCAN_KEYS)

        if snapshot_id is not None and tag_name is not None:
            raise ValueError(
                "snapshot_id and tag_name cannot be set at the same time"
            )

        if dynamic_options:
            dynamic_tt_keys = scan_keys & dynamic_options.keys()
            if (snapshot_id is not None or tag_name is not None) and dynamic_tt_keys:
                raise ValueError(
                    "snapshot_id/tag_name and dynamic_options "
                    "time-travel keys cannot be set at the same time, "
                    "got: {}".format(", ".join(sorted(dynamic_tt_keys)))
                )
            if len(dynamic_tt_keys) > 1:
                raise ValueError(
                    "dynamic_options contains multiple time-travel "
                    "keys which are mutually exclusive: {}".format(
                        ", ".join(sorted(dynamic_tt_keys)))
                )
        self._table_identifier = table_identifier
        self._catalog_options = catalog_options
        self._predicate = predicate
        self._projection = projection
        self._limit = limit
        self._snapshot_id = snapshot_id
        self._tag_name = tag_name
        self._dynamic_options = dynamic_options
        self._preserve_current_schema = preserve_current_schema
        self._for_merge = for_merge
        self._table_cached = None
        self._splits_cached = None
        self._read_type_cached = None
        self._read_builder = None

    def _ensure_table(self):
        if self._table_cached is None:
            from pypaimon.catalog.catalog_factory import CatalogFactory
            catalog = CatalogFactory.create(self._catalog_options)
            table = catalog.get_table(self._table_identifier)
            dynamic_options = {}
            if self._snapshot_id is not None:
                if self._for_merge:
                    from pypaimon.snapshot.time_travel_util import full_snapshot_options
                    dynamic_options = full_snapshot_options(table.options())
                dynamic_options["scan.snapshot-id"] = str(self._snapshot_id)
            if self._tag_name is not None:
                dynamic_options["scan.tag-name"] = self._tag_name
            if self._dynamic_options:
                dynamic_options.update(self._dynamic_options)
            if dynamic_options:
                if self._preserve_current_schema:
                    table = table.copy_without_time_travel(dynamic_options)
                else:
                    table = table.copy(dynamic_options)
            self._table_cached = table
        return self._table_cached

    def _ensure_planned(self):
        if self._splits_cached is not None and self._read_type_cached is not None:
            return
        rb = self._ensure_table().new_read_builder()
        if self._for_merge:
            rb.for_update()
        if self._predicate is not None:
            rb = rb.with_filter(self._predicate)
        if self._projection is not None:
            rb = rb.with_projection(self._projection)
        if self._limit is not None:
            rb = rb.with_limit(self._limit)
        self._read_type_cached = rb.read_type()
        self._read_builder = rb
        self._splits_cached = resolve_read_input(rb.new_scan().plan())

    @property
    def table_identifier(self) -> str:
        return self._table_identifier

    def table(self):
        return self._ensure_table()

    def splits(self) -> List[PlannedSplit]:
        self._ensure_planned()
        return plan_splits(self._splits_cached)

    def read_input(self):
        self._ensure_planned()
        return self._splits_cached

    def read_type(self):
        self._ensure_planned()
        return self._read_type_cached

    def output_projection(self):
        self._ensure_planned()
        return self._read_builder.output_projection()

    def _read_schema(self):
        self._ensure_planned()
        return self._read_builder.arrow_schema()

    def reader_factory(self, limit):
        self._ensure_planned()
        # A per-task limit must not change the cached plan or other tasks.
        builder = self._read_builder
        if limit is not None:
            builder = copy(builder).with_limit(limit)
        return builder.new_read

    def predicate(self):
        return self._predicate

    def limit(self) -> Optional[int]:
        return self._limit

    def display_name(self) -> str:
        return self._table_identifier


class PreResolvedSplitProvider(SplitProvider):
    """Wrap an already-planned ``(table, splits, read_type, predicate)`` tuple.

    Used by ``TableRead.to_ray()`` where the caller has already built a
    ``TableRead`` and planned splits, so the catalog round-trip should be
    skipped.
    """

    @classmethod
    def from_read(cls, read, splits):
        return cls(splits=splits, **read_options(read))

    def __init__(self, table, splits: Union[ScanPlan, List[PlannedSplit]], read_type, predicate=None,
                 limit: Optional[int] = None, output_projection=None,
                 include_row_kind: bool = False, **options):
        self._splits = resolve_read_input(splits)
        self._table = table
        self._read_type = list(read_type) if isinstance(read_type, Iterator) else read_type
        self._predicate = predicate
        self._limit = limit
        self._output_projection = output_projection
        self._include_row_kind = include_row_kind
        self._worker_options = options

    def table(self):
        return self._table

    def splits(self) -> List[PlannedSplit]:
        return plan_splits(self._splits)

    def read_input(self):
        # Explicit lists belong to the caller and can change before task creation.
        splits = self._splits
        if isinstance(splits, (list, tuple)) and splits and all(map(is_native_split, splits)):
            from pypaimon_rust import Plan
            snapshot = splits[0].snapshot_id()
            if all(split.snapshot_id() == snapshot for split in splits):
                return Plan(snapshot, splits)
        return splits

    def read_type(self):
        return self._read_type

    def output_projection(self):
        return self._output_projection

    def include_row_kind(self) -> bool:
        return self._include_row_kind

    def predicate(self):
        return self._predicate

    def limit(self) -> Optional[int]:
        return self._limit

    def display_name(self) -> str:
        identifier = self._table.identifier
        if hasattr(identifier, 'get_full_name'):
            return identifier.get_full_name()
        return str(identifier)


def to_ray(
    read,
    splits: Union[ScanPlan, List[PlannedSplit]],
    *,
    ray_remote_args: Optional[Dict[str, Any]] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    **read_args,
) -> "ray.data.dataset.Dataset":
    """Read a plan or explicit splits as a Ray Dataset using the captured options."""
    from pypaimon.ray.datasource import create_ray_dataset
    return create_ray_dataset(
        PreResolvedSplitProvider.from_read(read, splits),
        ray_remote_args=ray_remote_args, concurrency=concurrency,
        override_num_blocks=override_num_blocks, read_args=read_args)
