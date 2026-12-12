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

from pypaimon.common.predicate import Predicate
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.read.push_down_utils import extract_partition_spec_from_predicate, has_array_predicate
from pypaimon.schema.data_types import DataField
from pypaimon.table.format.format_table import FormatTable
from pypaimon.table.format.format_table_scan import FormatTableScan
from pypaimon.table.format.format_table_read import FormatTableRead


class FormatReadBuilder:
    def __init__(self, table: FormatTable):
        self.table = table
        self._projection: Optional[List[str]] = None
        self._limit: Optional[int] = None
        self._partition_filter: Optional[dict] = None

    def with_filter(self, predicate: Predicate) -> "FormatReadBuilder":
        if has_array_predicate(predicate):
            raise NotImplementedError("Array membership filters require a FileStore table")
        ok = (
            self._partition_filter is None
            and self.table.partition_keys
            and predicate
        )
        if ok:
            spec = extract_partition_spec_from_predicate(
                predicate, self.table.partition_keys
            )
            if spec is not None:
                self._partition_filter = spec
        return self

    def with_projection(self, projection: List[str]) -> "FormatReadBuilder":
        self._projection = projection
        return self

    def with_limit(self, limit: int) -> "FormatReadBuilder":
        self._limit = limit
        return self

    def with_partition_filter(
        self, partition_spec: Optional[dict]
    ) -> "FormatReadBuilder":
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.execution.python.write.partition_spec import (
            _UNREPRESENTABLE_PARTITION_VALUE, _typed_partition_value)

        types = {f.name: f.type for f in self.table.fields if f.name in self.table.partition_keys}
        default_name = CoreOptions.from_dict(self.table.options()).options.get(CoreOptions.PARTITION_DEFAULT_NAME)

        def filter_value(key, value):
            if value is None or isinstance(value, str) and value == default_name:
                return None
            # A value converts as a static partition's does. Only None and the default partition name select the
            # null partition, not a failed conversion nor a missing value of pandas or NumPy, such as NaT.
            parsed = _typed_partition_value(value, types[key])
            if parsed is None or parsed is _UNREPRESENTABLE_PARTITION_VALUE:
                raise ValueError(f"Partition value {value!r} cannot be represented as {types[key]}")
            return parsed

        self._partition_filter = None if partition_spec is None else {
            key: filter_value(key, value) for key, value in partition_spec.items()
        }
        return self

    def new_scan(self) -> FormatTableScan:
        return FormatTableScan(
            self.table,
            partition_filter=self._partition_filter,
        )

    def new_read(self) -> FormatTableRead:
        return FormatTableRead(
            table=self.table,
            projection=self._projection,
            limit=self._limit,
        )

    def new_predicate_builder(self) -> PredicateBuilder:
        return PredicateBuilder(self.read_type())

    def read_type(self) -> List[DataField]:
        if self._projection:
            return [f for f in self.table.fields if f.name in self._projection]
        return list(self.table.fields)
