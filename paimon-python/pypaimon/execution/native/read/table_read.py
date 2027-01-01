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

"""Native reads and adaptation to the public Arrow and row contracts."""

import pyarrow as pa

from pypaimon.common.read_projection import ROW_KIND_COLUMN
from pypaimon.common.read_support import _resolve_blob_parallelism, close_read_source
from pypaimon.execution.native import runtime
from pypaimon.execution.native.table import new_read_builder
from pypaimon.table.source.plan import SplitPlan
from pypaimon.execution.native.schema import arrow_schema


def prepare_read(read):
    builder = new_read_builder(read.table)
    if read.update_read:
        builder.for_update()
    builder.with_read_type(None if read.read_type is read.table.fields else read.read_type)
    if read.predicate is not None:
        builder.with_filter(read.predicate)
    if read.limit is not None:
        builder.with_limit(read.limit)
    return builder.with_include_row_kind(read.include_row_kind).new_read()


def project_reader(reader, read, *, internal_rows=False):
    columns = read.output_projection.columns if read.output_projection is not None else None
    kind = 'rowkind' if internal_rows else ROW_KIND_COLUMN if read.include_row_kind else None
    if kind is None and (columns is None or columns == [(f.name, [f.name]) for f in read.read_type]):
        return reader
    return reader.project(columns, row_kind_name=kind)


def native_read(read, splits, *, parallelism=None, ordered=False, blob_parallelism=None, internal_rows=False):
    from pypaimon.execution.native.read.split_adapter import read_splits

    batches = read._execution.read_arrow(
        read_splits(read.table, splits), parallelism=parallelism, ordered=ordered,
        blob_parallelism=blob_parallelism, include_row_kind=internal_rows or read.include_row_kind)
    return project_reader(batches, read, internal_rows=internal_rows)


def read_batches(read, splits, parallelism=None, blob_parallelism=1, *, ordered=False, internal_rows=False):
    _resolve_blob_parallelism(blob_parallelism)
    if parallelism is not None and parallelism < 1:
        raise ValueError(f"parallelism must be >= 1, got: {parallelism}")
    try:
        return native_read(read, splits, parallelism=parallelism, ordered=ordered,
                           blob_parallelism=blob_parallelism, internal_rows=internal_rows)
    except Exception as error:
        runtime.propagate_fork_safety_error(error)
        raise


def arrow_batch_reader(read, splits, parallelism, blob_parallelism, *, ordered=False, managed=False):
    return pa.RecordBatchReader.from_stream(
        read_batches(read, splits, parallelism, blob_parallelism, ordered=ordered))


def to_arrow(read, splits, parallelism, blob_parallelism):
    with arrow_batch_reader(read, splits, parallelism, blob_parallelism, ordered=True) as reader:
        return reader.read_all()


def read_row_ids(read, plan, row_ids, *, blob_parallelism=None):
    _resolve_blob_parallelism(blob_parallelism)
    from pypaimon.utils.arrow_utils import as_array
    reader = read._execution.read_row_ids(plan, as_array(pa.array(row_ids, type=pa.int64())),
                                          blob_parallelism=blob_parallelism)
    with pa.RecordBatchReader.from_stream(project_reader(reader, read)) as batches:
        return batches.read_all()


def schema_for_read(read):
    from pypaimon_rust import TableType
    return arrow_schema(read.read_type, runtime=read.table.table_type is not TableType.OBJECT_TABLE)


def read_rows(read, splits, parallelism=1):
    from pypaimon.execution.native.read.row_iterator import native_rows
    from pypaimon.common.read_projection import output_fields

    fields = output_fields(read.read_type, read.output_projection)
    if not splits or (isinstance(splits, SplitPlan) and not splits.splits()):
        return iter(())
    # InternalRow carries row kind separately from projected fields.
    batches = read_batches(read, splits, parallelism=parallelism, ordered=True, internal_rows=True)

    def rows():
        failure = None
        try:
            yield from native_rows(batches, read.table, fields)
        except BaseException as error:
            failure = error
            raise
        finally:
            close_read_source(batches, failure)

    return rows()
