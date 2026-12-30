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

"""Column projection utilities.

A projection maps a source row type to a flat list of ``DataField``: the
columns the user wants to read. Two flavours:

* :class:`TopLevelProjection` selects fields by their top-level index.
* :class:`NestedProjection` accepts paths that walk into ROW children or end
  in a literal MAP key. The result is flattened into top-level fields whose
  names are the underscore-joined original path (``a_b`` for ``a.b``, with a
  ``__N`` suffix on collisions).
"""

from abc import ABC, abstractmethod
from copy import copy
from typing import List, NamedTuple, Optional, Sequence

from pypaimon.schema.data_types import DataField, MapType, RowType


class MapKey(NamedTuple):
    """A literal MAP key in an internal projection path."""

    value: str


class Projection(ABC):
    """Abstract base for column projection."""

    @abstractmethod
    def project(self, row_type) -> List[DataField]:
        """Apply the projection and return the resulting flat fields."""

    @abstractmethod
    def is_nested(self) -> bool:
        """Whether any path goes deeper than the top level."""

    @abstractmethod
    def to_top_level_indexes(self) -> List[int]:
        """Top-level positions touched by this projection.

        For nested projections, returns unique top-level indexes in path
        order. Useful for fallback paths that can only push down at the
        top level.
        """

    @abstractmethod
    def to_nested_indexes(self) -> List[List[int]]:
        """Return the internal paths, one per output field."""

    @abstractmethod
    def to_name_paths(self, row_type) -> List[List[str]]:
        """Translate internal paths to field-name paths against ``row_type``.

        For a path ``[1, 0]`` against a row whose top-level field at index 1
        is a struct ``mv_col`` with sub-fields ``[LATEST_VERSION, ...]``,
        returns ``[["mv_col", "LATEST_VERSION"], ...]``. Used by format
        readers to push nested projection down to the underlying engine
        (e.g. PyArrow's ``ds.field(*name_path)``).
        """

    def columns(self, row_type):
        """Resolve output names and the literal source paths used by the reader."""
        return [(path[0], path) for path in self.to_name_paths(row_type)]

    @staticmethod
    def empty() -> "Projection":
        """The empty projection: no columns selected."""
        return _EmptyProjection()

    @staticmethod
    def of(indexes_or_paths) -> "Projection":
        """Build a projection from either ``int[]`` or ``int[][]``.

        Empty input returns :func:`empty`. The input must be uniformly
        shaped — either all integers or all sequences of integers; mixing
        the two raises ``TypeError`` so the failure is reported at the
        ``of`` call site rather than as an opaque error deep in
        ``project``.
        """
        if not indexes_or_paths:
            return _EmptyProjection()
        first_is_path = isinstance(indexes_or_paths[0], (list, tuple))
        for entry in indexes_or_paths[1:]:
            entry_is_path = isinstance(entry, (list, tuple))
            if entry_is_path != first_is_path:
                raise TypeError(
                    "Projection.of expects either all top-level indexes "
                    "or all nested paths; got a mix")
        if first_is_path:
            return NestedProjection(indexes_or_paths)
        return TopLevelProjection(indexes_or_paths)

    @staticmethod
    def range(start_inclusive: int, end_exclusive: int) -> "Projection":
        """Top-level projection over a contiguous index range."""
        if end_exclusive <= start_inclusive:
            return _EmptyProjection()
        return TopLevelProjection(range(start_inclusive, end_exclusive))


class _EmptyProjection(Projection):

    def project(self, row_type) -> List[DataField]:
        return []

    def is_nested(self) -> bool:
        return False

    def to_top_level_indexes(self) -> List[int]:
        return []

    def to_nested_indexes(self) -> List[List[int]]:
        return []

    def to_name_paths(self, row_type) -> List[List[str]]:
        return []


class TopLevelProjection(Projection):
    """Single-level projection: pick fields by their top-level index."""

    def __init__(self, indexes: Sequence[int]):
        self.indexes = list(indexes)

    def project(self, row_type) -> List[DataField]:
        fields = _row_fields(row_type)
        return [fields[i] for i in self.indexes]

    def is_nested(self) -> bool:
        return False

    def to_top_level_indexes(self) -> List[int]:
        return list(self.indexes)

    def to_nested_indexes(self) -> List[List[int]]:
        return [[i] for i in self.indexes]

    def to_name_paths(self, row_type) -> List[List[str]]:
        fields = _row_fields(row_type)
        return [[fields[i].name] for i in self.indexes]


class _ResolvedPath(NamedTuple):
    field: DataField
    names: List[str]
    nullable: bool
    is_map_key: bool = False


class NestedProjection(Projection):
    """Projection over paths that may walk into ROW children or MAP keys.

    Each path navigates from a top-level field through successive ROW
    children, or ends with a literal :class:`MapKey`. A path of length 1 is
    equivalent to a top-level selection.
    """

    def __init__(self, paths: Sequence[Sequence]):
        if not paths:
            raise ValueError("NestedProjection requires at least one path")
        self.paths = [list(p) for p in paths]
        for p in self.paths:
            if len(p) == 0:
                raise ValueError(
                    "Each projection path must have at least one index")
        self._has_nested = any(len(p) > 1 for p in self.paths)

    def is_nested(self) -> bool:
        return self._has_nested

    def to_top_level_indexes(self) -> List[int]:
        return list(dict.fromkeys(path[0] for path in self.paths))

    def to_nested_indexes(self) -> List[List[int]]:
        return [list(p) for p in self.paths]

    def _resolve(self, fields):
        for path in self.paths:
            field = fields[path[0]]
            names = [field.name]
            nullable = field.type.nullable
            for index in path[1:]:
                if isinstance(index, MapKey):
                    if not isinstance(field.type, MapType):
                        raise ValueError(
                            "Map-key projection expected a MAP type but got %s "
                            "for field '%s'" % (field.type, field.name))
                    names.append(index.value)
                    # A missing key yields NULL even for a required value type.
                    yield _ResolvedPath(field, names, nullable=True, is_map_key=True)
                    break
                if not is_row_type(field.type):
                    raise ValueError(
                        "Nested projection step expected a ROW type but got %s "
                        "for field '%s'" % (field.type, field.name))
                field = _row_fields(field.type)[index]
                names.append(field.name)
                nullable = nullable or field.type.nullable
            else:
                yield _ResolvedPath(field, names, nullable)

    def to_name_paths(self, row_type) -> List[List[str]]:
        return [path.names for path in self._resolve(_row_fields(row_type))]

    def _outputs(self, row_type):
        fields = _row_fields(row_type)
        top_level_names = {field.name for field in fields}
        seen_names = set()
        dup_count = 0
        for path in self._resolve(fields):
            # Dots in a MAP key only affect the output alias, never the lookup.
            names = path.names
            if path.is_map_key:
                names = names[:-1] + [names[-1].replace('.', '_')]
            base_name = "_".join(names)
            name = base_name
            while name in seen_names or (path.is_map_key and name in top_level_names):
                name = "%s__%d" % (base_name, dup_count)
                dup_count += 1
            seen_names.add(name)
            yield name, path

    def columns(self, row_type):
        return [(name, path.names) for name, path in self._outputs(row_type)]

    def project(self, row_type) -> List[DataField]:
        out = []
        for name, path in self._outputs(row_type):
            field, is_map_key = path.field, path.is_map_key
            field_type = field.type.value if is_map_key else field.type
            if is_map_key or (path.nullable and not field_type.nullable):
                field_type = copy(field_type)
                field_type.nullable = True
            # Preserve the leaf ID across schema evolution. A selected MAP key
            # inherits the ID but has no description or default of its own.
            out.append(DataField(
                id=field.id, name=name, type=field_type,
                description=None if is_map_key else getattr(field, "description", None),
                default_value=None if is_map_key else getattr(field, "default_value", None)))
        return out


def _row_fields(row_type) -> List[DataField]:
    """Return the field list of a row-like type. Accepts a RowType, a plain
    list of DataField, or anything else with a ``.fields`` attribute.
    """
    if isinstance(row_type, list):
        return row_type
    fields: Optional[List[DataField]] = getattr(row_type, 'fields', None)
    if fields is None:
        raise ValueError(
            "Projection target must be a RowType or have a .fields attribute, "
            "got %s" % type(row_type).__name__)
    return list(fields)


def is_row_type(data_type) -> bool:
    if isinstance(data_type, RowType):
        return True
    return getattr(data_type, 'fields', None) is not None
