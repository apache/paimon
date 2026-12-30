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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Row adapter metadata and compatibility exports for projection types."""

from typing import Iterable, List, Set

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.read_projection import (
    OutputProjection, output_fields, output_schema, project_read_type, table_read_fields)
from pypaimon.schema.data_types import DataField, VectorType

__all__ = [
    'OutputProjection', 'output_fields', 'output_schema', 'project_read_type', 'table_read_fields',
    'blob_field_indices', 'descriptor_field_indices', 'descriptor_field_names_for_table',
    'descriptor_field_indices_for_table', 'vector_field_indices',
]


def blob_field_indices(fields: List[DataField]) -> Set[int]:
    return {
        i for i, f in enumerate(fields)
        if hasattr(f.type, 'type') and f.type.type == 'BLOB'
    }


def descriptor_field_indices(
        fields: List[DataField], descriptor_field_names: Iterable[str]) -> Set[int]:
    names = set(descriptor_field_names)
    if not names:
        return set()
    return {i for i, f in enumerate(fields) if f.name in names}


def descriptor_field_names_for_table(table) -> Set[str]:

    names = set(CoreOptions.blob_descriptor_fields(table.options))
    # Video readers return lazy frame references even in payload mode. Keep
    # their frame/index locators through row filters and result projection.
    names |= CoreOptions.video_frame_fields(table.options)
    if table.options.get(CoreOptions.BLOB_AS_DESCRIPTOR):
        names |= CoreOptions.blob_view_fields(table.options)
    return names


def descriptor_field_indices_for_table(table, fields: List[DataField]) -> Set[int]:
    return descriptor_field_indices(
        fields, descriptor_field_names_for_table(table))


def vector_field_indices(fields: List[DataField]) -> Set[int]:
    return {i for i, f in enumerate(fields) if isinstance(f.type, VectorType)}
