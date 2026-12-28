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

from enum import Enum
from typing import Dict, Optional

from pypaimon.common.file_io import FileIO
from pypaimon.common.identifier import Identifier
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.schema.table_schema import TableSchema
from pypaimon.table.simple_table import SimpleTable


class Format(str, Enum):
    ORC = "orc"
    PARQUET = "parquet"
    CSV = "csv"
    TEXT = "text"
    JSON = "json"

    @classmethod
    def parse(cls, file_format: str) -> "Format":
        s = (file_format or "parquet").strip().upper()
        try:
            return cls[s]
        except KeyError:
            raise ValueError(
                f"Format table unsupported file format: {file_format}. "
                f"Supported: {[f.name for f in cls]}"
            )


class FormatTable(SimpleTable):
    _table_type_name = "format-table"

    def __init__(
        self,
        file_io: FileIO,
        identifier: Identifier,
        table_schema: TableSchema,
        location: str,
        format: Format,
        options: Optional[Dict[str, str]] = None,
        comment: Optional[str] = None,
        uuid: Optional[str] = None,
    ):
        super().__init__(file_io, identifier, table_schema, location, options, comment, uuid)
        self._format = format

    def format(self) -> Format:
        return self._format

    def validate_write_columns(self, names) -> None:
        target = self.field_names
        if len(set(names)) != len(names) or len(names) != len(target) or set(names) != set(target):
            raise ValueError(f"Format table write schema mismatch: expected {target}, got {names}")

    def partition_default_name(self) -> str:
        name = self.options.options.get(CoreOptions.PARTITION_DEFAULT_NAME)
        if self.partition_path_only_value() and name.lower() in ("schema", "_schema"):
            raise ValueError("Invalid default partition directory: %r" % name)
        return name

    def partition_path_only_value(self) -> bool:
        return self.options().get("format-table.partition-path-only-value", "false").lower() == "true"

    def partition_directory(self, spec: dict) -> str:
        only_value = self.partition_path_only_value()
        default = self.partition_default_name()
        parts = [self.location()]
        for key in self.partition_keys:
            value = spec[key]
            if value is not None and str(value) == default:
                raise ValueError("Partition value conflicts with partition.default-name")
            text = default if value is None else str(value)
            part = text if only_value else f"{key}={text}"
            if (not part or "/" in part or part in (".", "..") or part.lower() in ("schema", "_schema")
                    or (part.startswith(("_", ".")) and not (only_value and part == default))):
                raise ValueError(f"Invalid partition directory: {part!r}")
            parts.append(part)
        return "/".join(parts)

    def new_read_builder(self):
        from pypaimon.table.format.format_read_builder import FormatReadBuilder
        return FormatReadBuilder(self)

    def new_batch_write_builder(self):
        from pypaimon.table.format.format_batch_write_builder import \
            FormatBatchWriteBuilder
        return FormatBatchWriteBuilder(self)
