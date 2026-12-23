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

"""Shared metadata for tables whose location and schema come from the catalog."""

from copy import copy
from typing import Dict, Optional, TypeVar

from pypaimon.common.file_io import FileIO
from pypaimon.common.identifier import Identifier
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options import Options
from pypaimon.schema.table_schema import TableSchema
from pypaimon.table.table import Table, TableOptions

_T = TypeVar("_T", bound="SimpleTable")


class _SimpleTableOptions(TableOptions):
    def __call__(self) -> Dict[str, str]:
        # Format, object and Iceberg tables historically expose a mutable map.
        return self.options.to_map()


class SimpleTable(Table):
    """Table with a fixed schema and no Paimon snapshot or branch resolution."""

    def __init__(self, file_io: FileIO, identifier: Identifier, table_schema: TableSchema,
                 location: str, options: Optional[Dict[str, str]] = None,
                 comment: Optional[str] = None, uuid: Optional[str] = None):
        self.file_io = file_io
        self.identifier = identifier
        self.table_schema = table_schema
        self._location = location.rstrip("/")
        self._comment = comment if comment is not None else table_schema.comment
        self._uuid = uuid
        self.options = _SimpleTableOptions(Options(options or dict(table_schema.options)))
        self.fields = table_schema.fields
        self.field_names = [field.name for field in self.fields]
        self.partition_keys = table_schema.partition_keys or []
        self.primary_keys = []

    def schema(self) -> TableSchema:
        return self.table_schema

    def location(self) -> str:
        return self._location

    def uuid(self) -> str:
        return self._uuid or super().uuid()

    def comment(self) -> Optional[str]:
        return self._comment

    def _validate_read_options(self) -> None:
        from pypaimon.snapshot.time_travel_util import SCAN_KEYS
        options = self.options()
        mode = options.get(CoreOptions.SCAN_MODE.key(), "default")
        if (any(options.get(key) is not None for key in SCAN_KEYS + CoreOptions.INCREMENTAL_SCAN_KEYS)
                or mode not in ("default", "latest-full", "full", "latest")):
            raise self._unsupported("time travel or incremental scans")

    def copy(self: _T, options: Optional[dict] = None, *, dynamic_options: Optional[dict] = None) -> _T:
        # ObjectTable and IcebergTable previously named this argument dynamic_options.
        if options is not None and dynamic_options is not None:
            raise TypeError("Specify either options or dynamic_options")
        overrides = options or dynamic_options or {}
        merged = dict(self.options())
        for key, value in overrides.items():
            if value is None:
                merged.pop(key, None)
            else:
                merged[key] = value
        result = copy(self)
        result.options = _SimpleTableOptions(Options(merged))
        result.table_schema = self.table_schema.copy(new_options=merged)
        result._validate_read_options()
        return result
