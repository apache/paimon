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

"""Attach Python row and framework conversions to the SDK reader."""

import pyarrow as pa

from pypaimon.common.read_projection import output_fields, output_schema
from pypaimon.common.read_support import ReadOptions
from pypaimon.execution.native.read.split_adapter import read_splits
from pypaimon.execution.native.schema import arrow_schema
from pypaimon.execution.native.table import new_read_builder
from pypaimon.torch.factory import TorchReadMixin


class _ReadContext(ReadOptions):
    """Portable reader inputs and conversions for Python-specific output types."""

    torch = staticmethod(TorchReadMixin.to_torch)

    def read_splits(self, splits):
        try:
            return read_splits(self.table, splits)
        except Exception as error:
            from pypaimon.execution.native.runtime import propagate_fork_safety_error
            propagate_fork_safety_error(error)
            raise

    def rows(self, batches):
        from pypaimon.execution.native.read.row_iterator import native_rows
        return native_rows(batches, self.table, output_fields(self.read_type, self.output_projection))

    def output_schema(self):
        from pypaimon_rust import TableType
        schema = arrow_schema(self.read_type, runtime=self.table.table_type is not TableType.OBJECT_TABLE)
        return output_schema(schema, self.output_projection)

    @staticmethod
    def row_ids(values):
        from pypaimon.utils.arrow_utils import as_array
        return as_array(pa.array(values, type=pa.int64()))

    @staticmethod
    def ray(reader, splits, **options):
        from pypaimon.ray.split_provider import to_ray
        return to_ray(reader, splits, **options)

    def reduce_read(self):
        return _open_reader, (self,)


def new_reader(*args, **kwargs):
    return _open_reader(_ReadContext(*args, **kwargs))


def _open_reader(read):
    builder = new_read_builder(read.table, predicate=read.predicate, limit=read.limit, update_read=read.update_read)
    builder.with_read_type(None if read.read_type is read.table.fields else read.read_type)
    builder.with_include_row_kind(read.include_row_kind)
    columns = read.output_projection.columns if read.output_projection is not None else None
    if columns == [(f.name, [f.name]) for f in read.read_type]:
        columns = None
    return builder.new_read(context=read, columns=columns)
