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

from abc import ABC, abstractmethod
from typing import Callable, Dict, List, Optional, Tuple, Union, TYPE_CHECKING, TypeVar

from pypaimon.common.predicate import Predicate
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.common.predicate_utils import (
    ReadPredicateBuilder, normalize_filter, partition_selector, validate_map_key_filter, validate_predicate_paths)
from pypaimon.diagnostics.explain import ExplainResult
from pypaimon.common.read_projection import OutputProjection, bind_read_type, output_fields, table_arrow_schema
from pypaimon.common.projection_parser import parse_projection
from pypaimon.schema.data_types import DataField
from pypaimon.table import source


if TYPE_CHECKING:
    from pypaimon.table.table import Table


_Builder = TypeVar('_Builder', bound='_ReadOptions')


class _ReadOptions:
    """Row filtering, projection and reader creation shared by batch and streaming reads."""

    _include_row_kind = False
    _update_read = False
    _limit: Optional[int] = None

    def __init__(self, table: "Table"):
        self.table = table
        self._predicate: Optional[Predicate] = None
        self._read_type: Optional[Tuple[DataField, ...]] = None
        self._output_projection: Optional[OutputProjection] = None

    def with_filter(self: _Builder, predicate: Union[str, Predicate]) -> _Builder:
        """Filter rows by Predicate or SQL WHERE expression. An empty string clears the filter.

        See :mod:`pypaimon.common.where_parser` for supported operators and syntax.
        """
        self._predicate = normalize_filter(predicate, self.table.fields)
        return self

    def with_projection(
        self: _Builder,
        projection: Union[List[str], Dict[str, str]],
    ) -> _Builder:
        """Select columns, nested ROW fields and MAP keys by name.

        A mapping assigns output aliases to columns or to native float32
        ``variant_get`` and ``try_variant_get`` expressions.
        """
        fields, self._output_projection = parse_projection(self.table, projection)
        self._read_type = tuple(fields)
        return self

    def with_read_type(self: _Builder, read_type: List[DataField],
                       output_projection: Optional[OutputProjection] = None) -> _Builder:
        """Replace the complete reader request, including any output mapping."""
        self._read_type, self._output_projection = bind_read_type(self.table, read_type, output_projection)
        return self

    def read_type(self) -> List[DataField]:
        """Return source fields with their original IDs, before output aliasing and flattening."""
        return list(self.table.fields if self._read_type is None else self._read_type)

    def new_predicate_builder(self) -> PredicateBuilder:
        return ReadPredicateBuilder.for_projection(self.table, self._read_type, self._output_projection)

    def _validated_filter(self, *, reading=False):
        if isinstance(self._predicate, Predicate):
            validate_map_key_filter(self.table, self._predicate, self._output_projection)
            if reading:
                validate_predicate_paths(self._predicate, self._output_projection)
        return self._predicate

    def new_read(self) -> source.TableRead:
        """Create a reader with this builder's current settings."""
        return self.table._read.reader_type(
            table=self.table,
            predicate=self._validated_filter(reading=True),
            # Native readers recognize the default projection by the identity of table.fields.
            read_type=self.table.fields if self._read_type is None else self.read_type(),
            output_projection=self._output_projection,
            include_row_kind=self._include_row_kind,
            limit=self._limit,
            update_read=self._update_read,
        )


class ReadBuilder(_ReadOptions, source.ReadBuilder):
    """Configure a batch read and its scan."""

    _partition_filter: Optional[Union[Predicate, dict]] = None
    _row_ranges = None

    def arrow_schema(self):
        return table_arrow_schema(self.table, self._read_type)

    def with_partition_filter(self, partition_filter: Optional[Union[Predicate, dict]]) -> 'ReadBuilder':
        """Restrict scan partitions independently of the row filter.

        A dict selects partition values, {} clears the selector and None restores derived pruning.
        """
        self._partition_filter = partition_selector(self.table, partition_filter)
        return self

    def with_limit(self, limit: int) -> 'ReadBuilder':
        self._limit = limit
        return self

    def for_update(self) -> 'ReadBuilder':
        """Request original rows for native update planning and worker reads. Python ignores this flag."""
        self._update_read = True
        return self

    def _with_row_ids(self, ids):
        self._row_ranges = ids
        return self

    def _output_fields(self):
        return output_fields(self.read_type(), self._output_projection)

    def explain(self, verbose: bool = False) -> ExplainResult:
        """Plan once and report pruning, the selected snapshot and optional split details."""
        from pypaimon.diagnostics.read_explain import explain_with_splits
        return explain_with_splits(self, verbose)[0]


class StreamReadBuilder(_ReadOptions, ABC):
    """Configure streaming reads and consumer progress."""

    _poll_interval_ms = 1000
    _bucket_filter: Optional[Callable[[int], bool]] = None
    _consumer_id: Optional[str] = None

    def with_poll_interval_ms(self, poll_interval_ms: int) -> 'StreamReadBuilder':
        """Set the poll interval in ms for checking new snapshots (default: 1000)."""
        self._poll_interval_ms = poll_interval_ms
        return self

    def with_include_row_kind(self, include: bool = True) -> 'StreamReadBuilder':
        """Prepend _row_kind with +I, -U, +U or -D for each change."""
        self._include_row_kind = include
        return self

    def with_consumer_id(self, consumer_id: str) -> 'StreamReadBuilder':
        """Set a consumer ID for persisting streaming read progress."""
        self._consumer_id = consumer_id
        return self

    def with_bucket_filter(self, bucket_filter: Callable[[int], bool]) -> 'StreamReadBuilder':
        self._bucket_filter = bucket_filter
        return self

    def with_buckets(self, bucket_ids: List[int]) -> 'StreamReadBuilder':
        return self.with_bucket_filter(frozenset(bucket_ids).__contains__)

    @abstractmethod
    def new_streaming_scan(self):
        """Create a cursor with its own projection and consumer state."""
