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

from typing import Any, Callable, Mapping

from pypaimon.common.read_projection import output_fields, output_schema
from pypaimon.common.read_support import ReadOptions
from pypaimon.execution.native.schema import arrow_schema
from pypaimon.execution.native.table import new_read_builder
from pypaimon.torch.factory import TorchReadMixin


def to_ray(read, splits, **options):
    from pypaimon.ray.split_provider import to_ray
    return to_ray(read, splits, **options)


class NativeReadContext(ReadOptions):
    """Portable reader inputs and conversions for Python-specific output types."""

    reader_methods: Mapping[str, Callable[..., Any]] = {"to_torch": TorchReadMixin.to_torch, "to_ray": to_ray}

    @property
    def fields(self):
        return self.table.fields if self.read_type is None else self.read_type

    def __call__(self):
        builder = new_read_builder(self.table, predicate=self.predicate, limit=self.limit, update_read=self.update_read)
        builder.with_read_type(self.read_type)
        builder.with_include_row_kind(self.include_row_kind)
        columns = self.output_projection.columns if self.output_projection is not None else None
        if columns is not None and columns == [(f.name, [f.name]) for f in self.fields]:
            columns = None
        return builder.new_read(context=self, columns=columns)

    def read_split(self, split):
        return self.table._read.read_split(self.table, split)

    def rows(self, batches):
        from pypaimon.execution.native.read.row_iterator import native_rows
        return native_rows(batches, self.table, output_fields(self.fields, self.output_projection))

    def output_schema(self):
        from pypaimon_rust import TableType
        schema = arrow_schema(self.fields, runtime=self.table.table_type is not TableType.OBJECT_TABLE)
        return output_schema(schema, self.output_projection)


def new_reader(*args, **kwargs):
    context = NativeReadContext(*args, **kwargs)
    return context()
