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

from typing import List, Optional

from pypaimon.table.source import ReadBuilder, TableRead
from pypaimon.common.predicate import Predicate
from pypaimon.execution.python.read.push_down_utils import extract_partition_spec_from_predicate
from pypaimon.schema.data_types import ArrayType, DataField, MapType, RowType
from pypaimon.execution.python.table.format.format_table import FormatTable
from pypaimon.execution.python.table.format.format_table_scan import FormatTableScan
from pypaimon.execution.python.table.format.format_table_read import FormatTableRead


def format_arrow_field(field, data_type):
    """Keep sub-millisecond TIME values in text files and distributed read schemas."""
    import pyarrow
    if pyarrow.types.is_time(field.type):
        from pypaimon.table.row.generic_row import _parse_type_precision_scale
        precision, _ = _parse_type_precision_scale(data_type)
        # Schemas inferred from Arrow use TIME(0) even for fractional values.
        if 1 <= precision <= 3:
            return field
        return field.with_type(pyarrow.time64('us' if 4 <= precision <= 6 else 'ns'))
    if isinstance(data_type, ArrayType):
        return field.with_type(pyarrow.list_(format_arrow_field(field.type.value_field, data_type.element)))
    if isinstance(data_type, MapType):
        return field.with_type(pyarrow.map_(format_arrow_field(field.type.key_field, data_type.key),
                                            format_arrow_field(field.type.item_field, data_type.value)))
    if isinstance(data_type, RowType):
        return field.with_type(pyarrow.struct([format_arrow_field(child, f.type)
                                               for child, f in zip(field.type, data_type.fields)]))
    return field


class FormatReadBuilder(ReadBuilder):
    def __init__(self, table: FormatTable):
        self.table = table
        self._projection: Optional[List[str]] = None
        self._limit: Optional[int] = None
        self._predicate: Optional[Predicate] = None
        self._partition_filter: Optional[dict] = None

    def with_filter(self, predicate: Predicate) -> "FormatReadBuilder":
        self._predicate = predicate
        return self

    def arrow_schema(self):
        import pyarrow
        from pypaimon.schema.data_types import PyarrowFieldParser
        return pyarrow.schema([format_arrow_field(PyarrowFieldParser.from_paimon_field(f), f.type)
                               for f in self.read_type()])

    def with_limit(self, limit: int) -> "FormatReadBuilder":
        self._limit = limit
        return self

    def with_partition_filter(
        self, partition_spec: Optional[dict]
    ) -> "FormatReadBuilder":
        self._partition_filter = partition_spec
        return self

    def new_scan(self) -> FormatTableScan:
        partition_filter = self._partition_filter
        if partition_filter is None:
            partition_filter = extract_partition_spec_from_predicate(
                self._predicate, self.table.partition_keys
            )
        return FormatTableScan(self.table, partition_filter=partition_filter,
                               include_unknown_partitions=True)

    def new_read(self) -> TableRead:
        return self._project_reader(FormatTableRead(
            table=self.table,
            projection=self._projection,
            limit=self._limit,
            predicate=self._predicate,
            partition_filter=self._partition_filter,
        ))

    def read_type(self) -> List[DataField]:
        if self._projection:
            fields = {field.name: field for field in self.table.fields}
            return [fields[name] for name in self._projection if name in fields]
        return list(self.table.fields)
