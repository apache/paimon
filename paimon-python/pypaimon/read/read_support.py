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

import os
from typing import List, Optional

import pyarrow

from pypaimon.read.constants import ROW_KIND_COLUMN


def read_row_ids(read, index, row_ids, id_column, *, blob_parallelism=None, exact=False):
    """Read the selected rows once and map their positions back to the request."""
    requested = pyarrow.array(row_ids, type=pyarrow.int64())
    data = read.to_arrow(index.select(requested, exact=exact), blob_parallelism=blob_parallelism)
    return data, index.take_indices(data.column(id_column), requested)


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


def _resolve_parallelism(self, runtime: Optional[int], num_splits: Optional[int] = None) -> int:
    """Pick the effective parallelism and reject illegal values.

    Priority: explicit ``parallelism`` argument > ``read.parallelism``
    table option > auto. When neither the argument nor the option is set
    Native sizes the worker pool by file groups. Python caps it by split count. A value >= 1
    caps the thread pool; ``1`` forces serial reads. The validation
    message names whichever source produced the offending value.
    """
    if runtime is not None:
        value, source = runtime, "parallelism"
    elif self._read_parallelism is not None:
        value, source = self._read_parallelism, "read.parallelism"
    else:
        cpus = os.cpu_count() or 1
        return cpus if num_splits is None else max(1, min(num_splits, cpus))
    if value < 1:
        raise ValueError(f"{source} must be >= 1, got {value}")
    return value


def _resolve_blob_parallelism(runtime: Optional[int]) -> int:
    if runtime is None:
        return 1
    if runtime < 1:
        raise ValueError(f"blob_parallelism must be >= 1, got {runtime}")
    return runtime


def _cap_blob_parallelism(cls, workers: int, blob_parallelism: int) -> int:
    """Reduce per-split concurrency toward the budget, keeping at least one."""
    if blob_parallelism <= 1 or workers * blob_parallelism <= cls._MAX_TOTAL_BLOB_WORKERS:
        return blob_parallelism
    return max(1, cls._MAX_TOTAL_BLOB_WORKERS // workers)


def convert_rows_to_arrow_batch(row_tuples: List[tuple], schema: pyarrow.Schema) -> pyarrow.RecordBatch:
    columns_data = zip(*row_tuples)
    pydict = {name: list(column) for name, column in zip(schema.names, columns_data)}
    return pyarrow.RecordBatch.from_pydict(pydict, schema=schema)
