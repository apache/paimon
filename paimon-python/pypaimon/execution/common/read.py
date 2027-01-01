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
from pypaimon.common.read_projection import OutputProjection, output_fields
from pypaimon.common.projection_parser import parse_projection
from pypaimon.schema.data_types import DataField
from pypaimon.table import source


if TYPE_CHECKING:
    from pypaimon.table.table import Table


_Builder = TypeVar('_Builder', bound='_ReadOptions')


class _ReadOptions:
    """Row filtering, projection and reader creation shared by batch and streaming reads."""

    reader_type: type
    _include_row_kind = False
    _update_read = False
    _limit: Optional[int] = None

    def __init__(self, table: "Table"):
        self.table = table
        self._predicate: Optional[Predicate] = None
        self._read_type: Optional[Tuple[DataField, ...]] = None
        self._output_projection: Optional[OutputProjection] = None

    def with_filter(self: _Builder, predicate: Union[str, Predicate]) -> _Builder:
        """Set the row filter from a Predicate or a SQL-like WHERE string.

        A string is parsed against the table schema. Supported syntax:
        ``=, !=, <>, <, <=, >, >=, IS [NOT] NULL, [NOT] IN, [NOT] BETWEEN,
        LIKE`` combined with ``AND``/``OR`` and parentheses; see
        :mod:`pypaimon.common.where_parser`. An empty string clears the filter.
        """
        self._predicate = normalize_filter(predicate, self.table.fields)
        return self

    def with_projection(
        self: _Builder,
        projection: Union[List[str], Dict[str, str]],
    ) -> _Builder:
        """Project columns, nested ROW fields, MAP values or VARIANT expressions.

        Lists retain column, nested ROW and MAP-key projection semantics.
        A mapping assigns output names to source columns or float32
        ``variant_get`` / ``try_variant_get`` expressions. Variant
        expressions require native reading.
        """
        return self._set_projection(*parse_projection(self.table, projection))

    def with_read_type(self: _Builder, read_type: List[DataField]) -> _Builder:
        """Set one complete reader request, resetting the result projection."""
        return self._set_projection(read_type)

    def _set_projection(self: _Builder, read_type, output_projection=None) -> _Builder:
        self._read_type = tuple(read_type) if read_type is not None else None
        self._output_projection = output_projection
        return self

    def read_type(self) -> List[DataField]:
        """Return the structured reader request, preserving source field IDs.

        Nested ROWs are pruned in place. Selected MAP keys and VARIANT
        extractions use field-description metadata, as in Java. Result aliases
        and flat list-projection outputs are applied separately by TableRead.
        """
        return list(self.table.fields if self._read_type is None else self._read_type)

    def new_predicate_builder(self) -> PredicateBuilder:
        return ReadPredicateBuilder.for_projection(self.table, self._read_type, self._output_projection)

    def _validate_map_key_filter(self):
        if isinstance(self._predicate, Predicate):
            validate_map_key_filter(self.table, self._predicate, self._output_projection)

    def new_read(self) -> source.TableRead:
        """Create a reader with this builder's current settings."""
        self._validate_map_key_filter()
        if isinstance(self._predicate, Predicate):
            validate_predicate_paths(self._predicate, self._output_projection)
        return self.reader_type(
            table=self.table,
            predicate=self._predicate,
            read_type=self.table.fields if self._read_type is None else self.read_type(),
            output_projection=self._output_projection,
            include_row_kind=self._include_row_kind,
            limit=self._limit,
            update_read=self._update_read,
        )


class ReadBuilder(_ReadOptions, source.ReadBuilder):
    """Configure a batch read and its scan."""

    scan_type: type
    _partition_filter: Optional[Union[Predicate, dict]] = None
    _row_ranges = None

    def with_partition_filter(self, partition_filter: Optional[Union[Predicate, dict]]) -> 'ReadBuilder':
        """Replace scan-only partition selection; None restores derived pruning.

        A dictionary maps partition names to values, for example {"pt": "10"}.
        An empty dictionary clears the selector. Only partition fields are allowed.
        Ordinary row predicates remain independent and are checked by the reader.
        """
        self._partition_filter = partition_selector(self.table, partition_filter)
        return self

    def with_limit(self, limit: int) -> 'ReadBuilder':
        self._limit = limit
        return self

    def for_update(self) -> 'ReadBuilder':
        """Use the same update read semantics for planning and worker reads."""
        self._update_read = True
        return self

    def _with_row_ids(self, ids):
        self._row_ranges = ids
        return self

    def new_scan(self) -> source.TableScan:
        self._validate_map_key_filter()
        return self.scan_type(
            self.table, read_predicate=self._predicate, read_limit=self._limit, update_read=self._update_read,
            partition_filter=self._partition_filter, row_ranges=self._row_ranges, read_type=self._read_type)

    def _output_name_paths(self):
        return self._output_projection.nested_name_paths() if self._output_projection else None

    def _output_fields(self):
        return output_fields(self.read_type(), self._output_projection)

    def explain(self, verbose: bool = False) -> ExplainResult:
        """Plan once and report pruning, the selected snapshot and optional split details."""
        from pypaimon.diagnostics.read_explain import explain
        return explain(self, verbose)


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
        """Include row kind column (_row_kind) in the output.

        When enabled, the output will include a _row_kind column as the first
        column with values: +I (insert), -U (update before), +U (update after),
        -D (delete).
        """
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
