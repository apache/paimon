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

"""Physical value layouts used by the Python file readers and writers."""

from typing import List, Optional

from pypaimon.execution.python.common import table_options as py_options
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.python.common.table_options import MergeEngine
from pypaimon.schema.data_types import DataField, VectorType, is_blob_file_field
from pypaimon.table.special_fields import SpecialFields


def data_file_fields(schema, write_cols: Optional[List[str]] = None) -> List[DataField]:
    """Return fields physically stored in a data file.

    A null ``write_cols`` normally represents the full value schema,
    including sparse-update metadata when enabled. For a
    data-evolution schema which enables compact metadata and has dedicated
    BLOB or vector fields, it represents every non-dedicated field instead.
    Dedicated files retain explicit write columns.
    """
    if write_cols is not None:
        fields_by_name = {field.name: field for field in schema.fields}
        return [
            fields_by_name[name]
            for name in write_cols
            if name in fields_by_name
        ]

    core_options = CoreOptions.from_dict(schema.options)
    if schema.primary_keys and core_options.get(py_options.MERGE_ENGINE) == MergeEngine.SPARSE_UPDATE:
        return list(schema.fields) + [SpecialFields.SPARSE_UPDATE]
    if (
        not core_options.get(CoreOptions.DATA_EVOLUTION_ENABLED)
        or not core_options.get(py_options.DATA_EVOLUTION_WRITE_COLS_OPTIMIZATION_ENABLED, False)
    ):
        return list(schema.fields)
    inline_blob_fields = (
        core_options.blob_descriptor_fields()
        | core_options.blob_view_fields()
    )
    return [
        field
        for field in schema.fields
        if not (
            is_blob_file_field(field)
            and field.name not in inline_blob_fields
        )
        and not (
            core_options.contains(CoreOptions.VECTOR_FILE_FORMAT)
            and isinstance(field.type, VectorType)
        )
    ]


def partial_file_write_cols(
    schema, write_cols: Optional[List[str]]
) -> Optional[List[str]]:
    """Resolve columns for a partial file using compact metadata."""
    if write_cols is not None:
        return list(write_cols)
    physical_fields = data_file_fields(schema)
    if len(physical_fields) == len(schema.fields):
        return None
    return [field.name for field in physical_fields]
