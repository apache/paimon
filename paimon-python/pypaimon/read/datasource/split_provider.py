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

from abc import ABC, abstractmethod
from copy import copy
from functools import partial
from typing import Dict, List, Optional, Union

from pypaimon.read.plan import Plan
from pypaimon.read.split import Split
from pypaimon.table.table import Table


class SplitProvider(ABC):
    """Source of the planning artefacts required by ``RayDatasource``."""

    def _read_schema(self):
        from pypaimon.schema.data_types import PyarrowFieldParser
        return PyarrowFieldParser.from_paimon_schema(self.read_type())

    def arrow_schema(self):
        from pypaimon.read.read_type import output_schema
        schema = output_schema(self._read_schema(), self.output_projection())
        if self.include_row_kind():
            from pypaimon.read.table_read import TableRead
            schema = TableRead._add_row_kind_to_schema(schema)
        return schema

    @abstractmethod
    def table(self) -> Table:
        """Return the table to read."""

    @abstractmethod
    def splits(self) -> List[Split]:
        """Return the planned splits."""

    def read_input(self):
        return self.splits()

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
        return partial(_resolved_reader, self.table(), self.predicate(), self.read_type(),
                       limit, self.output_projection(), self.include_row_kind())

    def output_projection(self):
        """Final result aliases/order, separate from the canonical reader type."""
        return None


def _resolved_reader(table, predicate, read_type, limit, output_projection, include_row_kind):
    # TableRead.to_ray() already resolved its physical fields and output mapping.
    from pypaimon.read.table_read import TableRead
    return TableRead(table, predicate, read_type, limit=limit,
                     output_projection=output_projection, include_row_kind=include_row_kind)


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
        if self._predicate is not None:
            rb = rb.with_filter(self._predicate)
        if self._projection is not None:
            rb = rb.with_projection(self._projection)
        if self._limit is not None:
            rb = rb.with_limit(self._limit)
        self._read_type_cached = rb.read_type()
        self._read_builder = rb
        plan = rb.plan_for_merge() if self._for_merge else rb.new_scan().plan()
        self._splits_cached = plan if isinstance(plan, Plan) else plan.splits()

    @property
    def table_identifier(self) -> str:
        return self._table_identifier

    def table(self):
        return self._ensure_table()

    def splits(self) -> List[Split]:
        self._ensure_planned()
        splits = self._splits_cached
        return splits.splits() if isinstance(splits, Plan) else splits

    def read_input(self):
        self._ensure_planned()
        splits = self._splits_cached
        return splits._read_input() if isinstance(splits, Plan) else splits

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
        return builder.new_merge_read if self._for_merge else builder.new_read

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

    def __init__(self, table, splits: List[Split], read_type, predicate=None,
                 limit: Optional[int] = None, output_projection=None,
                 include_row_kind: bool = False):
        self._table = table
        self._splits = splits
        self._read_type = read_type
        self._predicate = predicate
        self._limit = limit
        self._output_projection = output_projection
        self._include_row_kind = include_row_kind

    def table(self):
        return self._table

    def splits(self) -> List[Split]:
        splits = self._splits
        return splits.splits() if isinstance(splits, Plan) else splits

    def read_input(self):
        splits = self._splits
        return splits._read_input() if isinstance(splits, Plan) else splits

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
