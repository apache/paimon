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

"""Abstract base class for read-only system tables.

System tables expose snapshot, schema, manifest and other catalog
metadata as queryable tables. They share the :class:`Table` contract
so callers use the same ``new_read_builder().new_read().to_arrow()``
flow as a regular data table, but every write or search builder
raises :class:`NotImplementedError` to signal the read-only contract.
"""

from abc import abstractmethod
from typing import TYPE_CHECKING, List, Optional

from pypaimon.common.identifier import Identifier
from pypaimon.common.predicate import Predicate
from pypaimon.schema.data_types import DataField, RowType
from pypaimon.table.source import ReadBuilder, TableRead
from pypaimon.table.table import Table, TableOptions

if TYPE_CHECKING:  # pragma: no cover - import for type hints only
    from pypaimon.table.system.system_table_scan import SystemTableScan


class _SystemPrimaryKeys(list):
    """Keep the original system_table.primary_keys() accessor working."""

    def __call__(self) -> List[str]:
        return list(self)


class SystemTable(Table):
    """Read-only view backed by metadata of a base data table.

    Subclasses declare the system table name, schema and primary keys.
    The base table's execution backend reads the metadata.
    """

    _schema = None

    def __init__(self, base_table: Table):
        self.base_table = base_table
        self.file_io = base_table.file_io
        self.table_path = base_table.location()
        self._row_type = None
        self.fields = list(self.row_type().fields)
        self.field_names = [field.name for field in self.fields]
        self.primary_keys = _SystemPrimaryKeys(self._primary_keys())
        self.partition_keys = []
        self.options = TableOptions.from_none()
        self.identifier = Identifier.create(
            base_table.identifier.get_database_name(),
            base_table.identifier.get_table_name(),
            branch=base_table.identifier.get_branch_name(),
            system_table=self.system_table_name(),
        )

    @abstractmethod
    def system_table_name(self) -> str:
        """Return the short name appearing after the ``$`` separator."""

    def row_type(self) -> RowType:
        if self._row_type is None:
            self._row_type = self.base_table._read_builder_type.system_table_type(self)
        return self._row_type

    def location(self) -> str:
        return self.table_path

    def _with_base(self, base):
        return type(self)(base)

    def copy(self, options: dict) -> "SystemTable":
        result = self._with_base(self.base_table.copy(options))
        # Preserve explicit selectors when serializing a system-table read.
        overrides = self.options()
        overrides.update(options)
        result.options = TableOptions({k: v for k, v in overrides.items() if v is not None})
        return result

    def _primary_keys(self) -> List[str]:
        """Return primary key column names; default is no primary key."""
        return []

    def _new_scan(self):
        from pypaimon.table.system.system_table_scan import SystemTableScan
        return SystemTableScan()

    def new_read_builder(self) -> "SystemReadBuilder":
        return SystemReadBuilder(self)

    def _unsupported(self, operation: str) -> NotImplementedError:
        return NotImplementedError("System table is read-only and does not support %s." % operation)


class SystemReadBuilder(ReadBuilder):
    """Plan a read of a system table's metadata."""

    def __init__(self, system_table: SystemTable):
        self.system_table = system_table
        self._predicate: Optional[Predicate] = None
        self._projection: Optional[List[str]] = None
        self._limit: Optional[int] = None

    def with_filter(self, predicate: Predicate) -> "SystemReadBuilder":
        self._predicate = predicate
        return self

    def with_limit(self, limit: int) -> "SystemReadBuilder":
        self._limit = limit
        return self

    def read_type(self) -> List[DataField]:
        all_fields = self.system_table.row_type().fields
        if not self._projection:
            return list(all_fields)
        field_map = {f.name: f for f in all_fields}
        # Silently skip unknown names to match ReadBuilder.with_projection.
        return [field_map[name] for name in self._projection
                if name in field_map]

    def new_scan(self) -> "SystemTableScan":
        return self.system_table._new_scan()

    def arrow_schema(self):
        return self.system_table.base_table._read_builder_type.schema_for_fields(self.read_type())

    def new_read(self) -> TableRead:
        from pypaimon.table.system.system_table_read import SystemTableRead
        return self._project_reader(SystemTableRead(
            system_table=self.system_table,
            read_type=self.read_type(),
            predicate=self._predicate,
            limit=self._limit,
        ))
