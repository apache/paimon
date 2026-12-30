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

from typing import Dict, List, Optional, Union, TYPE_CHECKING, TypeVar

from pypaimon.common.predicate import Predicate
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.common.predicate_utils import (
    ReadPredicateBuilder, normalize_filter, normalize_scalar_literals,
    predicate_field_names, predicate_matches_physical_names, validate_map_key_filter, validate_predicate_paths)
from pypaimon.diagnostics.explain import ExplainResult
from pypaimon.read.table_read import TableRead
from pypaimon.read.table_scan import TableScan
from pypaimon.common.read_projection import OutputProjection, output_fields, project_columns, table_read_fields
from pypaimon.common.projection_parser import parse_projection, resolve_projection_columns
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
        self._read_type: Optional[List[DataField]] = None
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
        self._read_type, self._output_projection = parse_projection(self.table, projection)
        return self

    def with_read_type(self: _Builder, read_type: List[DataField]) -> _Builder:
        """Set one complete reader request, resetting the result projection."""
        self._read_type = read_type
        self._output_projection = None
        return self

    def read_type(self) -> List[DataField]:
        """Return the structured reader request, preserving source field IDs.

        Nested ROWs are pruned in place. Selected MAP keys and VARIANT
        extractions use field-description metadata, as in Java. Result aliases
        and flat list-projection outputs are applied separately by TableRead.
        """
        return self._read_type if self._read_type is not None else self.table.fields

    def _nested_name_paths(self):
        """List-projection paths available to the predicate builder."""
        return self._output_projection.predicate_paths() if self._output_projection else None

    def new_predicate_builder(self) -> PredicateBuilder:
        return ReadPredicateBuilder.for_projection(self.table, self._read_type, self._output_projection)

    def _validate_map_key_filter(self):
        validate_map_key_filter(self.table, self._predicate, self._output_projection)

    def new_read(self) -> TableRead:
        """Create a reader with this builder's current settings."""
        self._validate_map_key_filter()
        validate_predicate_paths(self._predicate, self._output_projection)
        return TableRead(
            table=self.table,
            predicate=self._predicate,
            read_type=self.read_type(),
            output_projection=self._output_projection,
            include_row_kind=self._include_row_kind,
            limit=self._limit,
            update_read=self._update_read,
        )


class ReadBuilder(_ReadOptions, source.ReadBuilder):
    """Configure a batch read and its scan."""

    _partition_filter: Optional[Union[Predicate, dict]] = None

    def with_partition_filter(self, partition_filter: Optional[Union[Predicate, dict]]) -> 'ReadBuilder':
        """Replace scan-only partition selection; None restores derived pruning.

        A dictionary maps partition names to values, for example {"pt": "10"}.
        An empty dictionary clears the selector. Only partition fields are allowed.
        Ordinary row predicates remain independent and are checked by the reader.
        """
        self._partition_filter = self._partition_selector(self.table, partition_filter)
        return self

    @staticmethod
    def _partition_selector(table, selector):
        if isinstance(selector, dict):
            return dict(selector) or None
        if selector is not None and (
                not table.partition_keys or not predicate_matches_physical_names(selector)
                or not predicate_field_names(selector).issubset(table.partition_keys)):
            raise ValueError('Partition filter must reference only partition keys of a partitioned table')
        return normalize_scalar_literals(selector)

    def _resolve_projection_columns(self, projection):
        return resolve_projection_columns(table_read_fields(self.table), projection)

    def _with_projection_columns(self, columns):
        self._read_type, self._output_projection = project_columns(table_read_fields(self.table), columns)
        return self

    def with_limit(self, limit: int) -> 'ReadBuilder':
        self._limit = limit
        return self

    def for_update(self) -> 'ReadBuilder':
        """Use the same update read semantics for planning and worker reads."""
        self._update_read = True
        return self

    def new_scan(self) -> TableScan:
        self._validate_map_key_filter()
        return TableScan(
            table=self.table,
            predicate=self._predicate,
            limit=self._limit,
            update_read=self._update_read,
            partition_predicate=self._partition_filter,
            read_type=self._read_type,
        )

    def _output_name_paths(self):
        return self._output_projection.nested_name_paths() if self._output_projection else None

    def _output_fields(self):
        return output_fields(self.read_type(), self._output_projection)

    def explain(self, verbose: bool = False) -> ExplainResult:
        """Produce a structured scan plan for this builder.

        Runs one planning pass (manifest list + manifest reads, no data
        files) and returns an :class:`ExplainResult` summarising the
        target snapshot, the pushed-down predicate / projection / limit,
        the partition / bucket / file-stats pruning funnel, and split-
        level execution signals (raw-convertible ratio, deletion-vector
        ratio, level histogram, files-per-split and split-size
        distribution). With ``verbose=True``, every split is listed.

        Native reports the counters collected during ordinary planning.
        Python counts candidates before LIMIT and suppresses early bucket
        and sidecar pruning to report before/after counts, so it can read
        more metadata than a regular ``new_scan().plan()``.
        """
        from pypaimon.diagnostics.read_explain import explain
        return explain(self, verbose)
