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

import sys
from dataclasses import dataclass
from typing import Any, List

from pypaimon.schema.data_types import DataField
from pypaimon.table.row.internal_row import InternalRow, RowKind


# Keep legacy imports and pickles working without loading execution for a row.
_CODEC_NAMES = (
    'GenericRowDeserializer', 'GenericRowSerializer', '_datetime_to_millis_and_nanos',
    '_decimal_to_unscaled_with_check', '_is_ltz_type', '_millis_nanos_to_datetime',
    '_normalize_ltz', '_parse_type_precision_scale',
)


def __getattr__(name):
    if name not in _CODEC_NAMES:
        raise AttributeError(name)
    from pypaimon.execution.common import generic_row_codec
    return getattr(generic_row_codec, name)


if sys.version_info < (3, 7):
    globals().update({name: __getattr__(name) for name in _CODEC_NAMES})


@dataclass
class GenericRow(InternalRow):

    def __init__(self, values: List[Any], fields: List[DataField], row_kind: RowKind = RowKind.INSERT):
        self.values = values
        self.fields = fields
        self.row_kind = row_kind

    def to_dict(self):
        return {self.fields[i].name: self.values[i] for i in range(len(self.fields))}

    def get_field(self, pos: int) -> Any:
        if pos >= len(self.values):
            raise IndexError(f"Position {pos} is out of bounds for row arity {len(self.values)}")
        return self.values[pos]

    def get_blob(self, pos: int):
        from pypaimon.table.row.blob import Blob
        value = self.get_field(pos)
        if value is None:
            return None
        if isinstance(value, Blob):
            return value
        raise TypeError(f"Cannot get Blob from {type(value)} at position {pos}")

    def get_vector(self, pos: int):
        from pypaimon.table.row.vector import Vector
        value = self.get_field(pos)
        if value is None:
            return None
        if isinstance(value, Vector):
            return value
        raise TypeError(f"Cannot get Vector from {type(value)} at position {pos}")

    def get_row_kind(self) -> RowKind:
        return self.row_kind

    def __len__(self) -> int:
        return len(self.values)

    def __eq__(self, other):
        if self is other:
            return True
        if not isinstance(other, GenericRow):
            return False
        return self.values == other.values and self.row_kind == other.row_kind

    def __hash__(self):
        return hash((tuple(self.values), tuple(self.fields), self.row_kind))

    def __str__(self):
        field_strs = [f"{field.name}={repr(value)}" for field, value in zip(self.fields, self.values)]
        return f"GenericRow(row_kind={self.row_kind.name}, {', '.join(field_strs)})"
