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

from typing import Dict, List, Optional, Union, TYPE_CHECKING

import pyarrow

from pypaimon.common.predicate import ARRAY_METHODS, Predicate, TimeLiterals, TimestampLiterals, _unwrap_encoded_scalar
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.common.where_parser import parse_where_clause
from pypaimon.read.explain import ExplainResult
from pypaimon.read.push_down_utils import predicate_field_names, predicate_matches_physical_names
from pypaimon.read.table_read import TableRead
from pypaimon.read.table_scan import TableScan
from pypaimon.read.read_type import OutputProjection, output_fields, project_read_type, table_read_fields
from pypaimon.read.projection_parser import (
    map_key_output_names, parse_expression_projection, resolve_projection_columns)
from pypaimon.schema.data_types import DataField
from pypaimon.table import source


if TYPE_CHECKING:
    from pypaimon.table.table import Table


def _normalize_filter(predicate: Union[str, Predicate], fields: List[DataField]) -> Optional[Predicate]:
    """Parse a SQL-like WHERE string or normalize Arrow literals in a Predicate."""
    if isinstance(predicate, str):
        return parse_where_clause(predicate, fields)
    return _normalize_scalar_literals(predicate)


def _normalize_scalar_literals(predicate: Optional[Predicate]) -> Optional[Predicate]:
    """Prepare Arrow literals once for both scan planning and row filtering."""
    if predicate is None or not predicate.literals or isinstance(predicate.literals, (TimeLiterals, TimestampLiterals)):
        return predicate
    literals = predicate.literals
    if predicate.method in ('and', 'or'):
        values = [_normalize_scalar_literals(child) for child in literals]
    else:
        # Keep valid timestamps in Arrow units; as_py() can lose precision
        # or turn the earliest valid nanosecond timestamp into pandas.NaT.
        if not any(isinstance(value, pyarrow.Scalar) for value in literals):
            return predicate
        values = []
        has_submicro_time = False
        for value in literals:
            value = _unwrap_encoded_scalar(value)
            if (isinstance(value, pyarrow.Time64Scalar) and value.is_valid
                    and value.type == pyarrow.time64('ns') and TimeLiterals.to_nanos(value) % 1000):
                has_submicro_time = True
            elif isinstance(value, pyarrow.Scalar) and (not value.is_valid or not isinstance(
                    value, pyarrow.TimestampScalar)):
                value = value.as_py()
            values.append(value)
        if has_submicro_time:
            return predicate.new_literals(TimeLiterals(values))
        if predicate.method not in ARRAY_METHODS and any(isinstance(v, pyarrow.TimestampScalar) for v in values):
            return predicate.new_literals(TimestampLiterals(values, predicate.method))
    if all(value is original for value, original in zip(values, literals)):
        return predicate
    return predicate.new_literals(values)


class _ReadPredicateBuilder(PredicateBuilder):

    def __init__(self, fields, unsupported_fields, paths=None):
        super().__init__(fields)
        self._unsupported_fields = unsupported_fields
        self._paths = paths or {}

    def _build_predicate(self, method, field, literals=None):
        predicate = super()._build_predicate(method, field, literals)
        path = self._paths.get(field)
        if path:
            predicate.field_path = list(path)
        return predicate

    def _get_field_index(self, field: str) -> int:
        if field in self._unsupported_fields:
            raise NotImplementedError(
                "Filtering projected MAP keys is not supported: {}".format(
                    field))
        return super()._get_field_index(field)


class ReadBuilder(source.ReadBuilder):
    """Read builder for Paimon tables."""

    def __init__(self, table: "Table"):
        self.table = table
        self._predicate: Optional[Predicate] = None
        self._read_type: Optional[List[DataField]] = None
        self._output_projection: Optional[OutputProjection] = None
        self._partition_filter: Optional[Union[Predicate, dict]] = None
        self._limit: Optional[int] = None
        self._update_read = False

    def with_filter(self, predicate: Union[str, Predicate]) -> 'ReadBuilder':
        """Set the row filter from a Predicate or a SQL-like WHERE string.

        A string is parsed against the table schema. Supported syntax:
        ``=, !=, <>, <, <=, >, >=, IS [NOT] NULL, [NOT] IN, [NOT] BETWEEN,
        LIKE`` combined with ``AND``/``OR`` and parentheses; see
        :mod:`pypaimon.common.where_parser`. An empty string clears the filter.
        """
        self._predicate = _normalize_filter(predicate, self.table.fields)
        return self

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
        return _normalize_scalar_literals(selector)

    def with_projection(
        self,
        projection: Union[List[str], Dict[str, str]],
    ) -> 'ReadBuilder':
        """Project columns, nested ROW fields, MAP values or VARIANT expressions.

        Lists retain column, nested ROW and MAP-key projection semantics.
        A mapping assigns output names to source columns or float32
        ``variant_get`` / ``try_variant_get`` expressions. Variant
        expressions require native reading.
        """
        if isinstance(projection, dict):
            read_type, output = parse_expression_projection(table_read_fields(self.table), projection)
            self.with_read_type(read_type)
            self._output_projection = output
            return self
        if projection is None:
            return self.with_read_type(self.table.fields)
        return self._with_projection_columns(self._resolve_projection_columns(projection))

    def _resolve_projection_columns(self, projection):
        return resolve_projection_columns(table_read_fields(self.table), projection)

    def _with_projection_columns(self, columns):
        paths = [path for _, path in columns]
        self.with_read_type(project_read_type(table_read_fields(self.table), paths))
        self._output_projection = OutputProjection(columns)
        return self

    def with_read_type(self, read_type: List[DataField]) -> 'ReadBuilder':
        """Set one complete reader request, resetting the result projection."""
        self._read_type = read_type
        self._output_projection = None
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
        scan = TableScan(
            table=self.table,
            predicate=self._predicate,
            limit=self._limit,
            update_read=self._update_read,
            partition_predicate=self._partition_filter,
        )
        scan._read_type = self._read_type
        return scan

    def new_read(self) -> TableRead:
        return self._new_read(include_row_kind=False)

    def _new_read(self, include_row_kind: bool) -> TableRead:
        self._validate_map_key_filter()
        # An alias bound to a leaf must not become a different column after
        # with_projection changes the output, even if the names coincide.
        projected_paths = None
        pending = [self._predicate] if self._predicate is not None else []
        while pending:
            node = pending.pop()
            if node.method in ('and', 'or'):
                pending.extend(node.literals)
            elif node.field_path and len(node.field_path) > 1:
                if projected_paths is None:
                    projected_paths = {tuple(path) for path in self._output_name_paths() or ()}
                if tuple(node.field_path) not in projected_paths:
                    raise ValueError("Predicate field %r with path %r is not in the reader projection"
                                     % (node.field, node.field_path))
        return TableRead(
            table=self.table,
            predicate=self._predicate,
            read_type=self.read_type(),
            output_projection=self._output_projection,
            include_row_kind=include_row_kind,
            limit=self._limit,
            update_read=self._update_read,
        )

    def _nested_name_paths(self):
        """List-projection paths available to the predicate builder."""
        if self._output_projection is not None and self._output_projection.named:
            return None
        return self._output_name_paths()

    def _output_name_paths(self):
        return self._output_projection.nested_name_paths() if self._output_projection else None

    def new_predicate_builder(self) -> PredicateBuilder:
        fields = self.read_type()
        paths = {}
        # Nested list projections already carry the public leaf names and
        # physical paths. Named aliases apply only to the final output.
        if self._nested_name_paths() is not None:
            fields = self._output_fields()
            paths = dict(self._output_projection.columns)
        elif self._read_type is not None:
            # Bind top-level predicates to their source columns for file pruning.
            paths = {field.name: [field.name] for field in fields}
        return _ReadPredicateBuilder(
            fields, self._map_key_output_names(), paths)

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
        from pypaimon.read.read_explain import explain
        return explain(self, verbose)

    def read_type(self) -> List[DataField]:
        """Return the structured reader request, preserving source field IDs.

        Nested ROWs are pruned in place. Selected MAP keys and VARIANT
        extractions use field-description metadata, as in Java. Result aliases
        and flat list-projection outputs are applied separately by TableRead.
        """
        return self._read_type if self._read_type is not None else self.table.fields

    def output_projection(self) -> Optional[OutputProjection]:
        return self._output_projection

    def _output_fields(self):
        return output_fields(self.read_type(), self._output_projection)

    def _validate_map_key_filter(self):
        if self._predicate is None:
            return
        keys = self._map_key_output_names()
        if not keys:
            return
        unsupported = predicate_field_names(self._predicate) & keys
        if unsupported:
            raise NotImplementedError("Filtering projected MAP keys is not supported: {}".format(sorted(unsupported)))

    def _map_key_output_names(self):
        projection = self._output_projection
        if projection is None or projection.named:
            # Named result aliases do not participate in source predicates.
            return set()
        return map_key_output_names(table_read_fields(self.table), projection)
