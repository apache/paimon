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

from functools import lru_cache

from pypaimon.common.read_projection import output_fields, output_schema
from pypaimon.common.read_support import ReadOptions
from pypaimon.execution.native.schema import arrow_schema
from pypaimon.execution.native.table import new_read_builder
from pypaimon.torch.factory import TorchReadMixin


class _ReadContext(ReadOptions):
    """Portable reader inputs and conversions for Python-specific output types."""

    def __call__(self):
        builder = new_read_builder(self.table, predicate=self.predicate, limit=self.limit, update_read=self.update_read)
        builder.with_read_type(None if self.read_type is self.table.fields else self.read_type)
        builder.with_include_row_kind(self.include_row_kind)
        columns = self.output_projection.columns if self.output_projection is not None else None
        if columns is not None and columns == [(f.name, [f.name]) for f in self.read_type]:
            columns = None
        _register_frameworks()
        return builder.new_read(context=self, columns=columns)

    def read_split(self, split):
        return self.table.read_split(split)

    def rows(self, batches):
        from pypaimon.execution.native.read.row_iterator import native_rows
        return native_rows(batches, self.table, output_fields(self.read_type, self.output_projection))

    def output_schema(self):
        from pypaimon_rust import TableType
        schema = arrow_schema(self.read_type, runtime=self.table.table_type is not TableType.OBJECT_TABLE)
        return output_schema(schema, self.output_projection)


def new_reader(*args, **kwargs):
    context = _ReadContext(*args, **kwargs)
    return context()


def to_ray(read, splits, **options):
    from pypaimon.ray.split_provider import to_ray
    return to_ray(read, splits, **options)


def _framework_method(method):
    @property
    def bind(reader):
        if not isinstance(reader._read_options, _ReadContext):
            raise AttributeError(method.__name__)
        return method.__get__(reader)
    return bind


@lru_cache(maxsize=1)
def _register_frameworks():
    """Keep the SDK reader type and expose framework methods only for PyPaimon readers."""
    from pypaimon_rust import TableRead
    TableRead.to_torch = _framework_method(TorchReadMixin.to_torch)
    TableRead.to_ray = _framework_method(to_ray)
