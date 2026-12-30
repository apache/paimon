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

"""Shared reader ownership, row selection and read options."""

from typing import List, Optional

import pyarrow

from pypaimon.read.constants import ROW_KIND_COLUMN
from pypaimon.utils.arrow_utils import zero_column_batch


def restore_state(obj, state):
    """Restore both normal attributes and slots declared by reader subclasses."""
    attributes, slots = state if isinstance(state, tuple) else (state, {})
    vars(obj).update(attributes)
    for name, value in slots.items():
        setattr(obj, name, value)


def _add_row_kind_to_schema(schema: pyarrow.Schema, column_name=ROW_KIND_COLUMN) -> pyarrow.Schema:
    """Prepend the row-kind transport column, normally named _row_kind."""
    row_kind_field = pyarrow.field(column_name, pyarrow.string())
    return pyarrow.schema([row_kind_field] + list(schema))


def close_read_source(source, primary_error=None):
    """Close a stream without replacing a failure from reading or adapting it."""
    try:
        close = getattr(source, 'close', None)
        if close is not None:
            close()
    except BaseException:
        # GeneratorExit is ordinary early cancellation, rather than a read
        # failure: an explicit close must still surface its own cleanup error.
        if primary_error is None or isinstance(primary_error, GeneratorExit):
            raise


def _resolve_blob_parallelism(runtime: Optional[int]) -> int:
    if runtime is None:
        return 1
    if runtime < 1:
        raise ValueError(f"blob_parallelism must be >= 1, got {runtime}")
    return runtime


def convert_rows_to_arrow_batch(row_tuples: List[tuple], schema: pyarrow.Schema) -> pyarrow.RecordBatch:
    if not schema:
        return zero_column_batch(len(row_tuples), schema.metadata)
    arrays = [pyarrow.array([row[i] for row in row_tuples], type=field.type)
              for i, field in enumerate(schema)]
    return pyarrow.RecordBatch.from_arrays(arrays, schema=schema)
