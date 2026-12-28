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

"""The ``$files`` system table — per-data-file detail of the latest snapshot."""

from typing import List

import pyarrow

from pypaimon.schema.data_types import (ArrayType, AtomicType, DataField,
                                        RowType)
from pypaimon.table.system.system_table import SystemTable


TABLE_TYPE = RowType(False, [
    DataField(0, "partition", AtomicType("STRING", nullable=True)),
    DataField(1, "bucket", AtomicType("INT", nullable=False)),
    DataField(2, "file_path", AtomicType("STRING", nullable=False)),
    DataField(3, "file_format", AtomicType("STRING", nullable=False)),
    DataField(4, "schema_id", AtomicType("BIGINT", nullable=False)),
    DataField(5, "level", AtomicType("INT", nullable=False)),
    DataField(6, "record_count", AtomicType("BIGINT", nullable=False)),
    DataField(7, "file_size_in_bytes", AtomicType("BIGINT", nullable=False)),
    DataField(8, "min_key", AtomicType("STRING", nullable=True)),
    DataField(9, "max_key", AtomicType("STRING", nullable=True)),
    DataField(10, "null_value_counts", AtomicType("STRING", nullable=False)),
    DataField(11, "min_value_stats", AtomicType("STRING", nullable=False)),
    DataField(12, "max_value_stats", AtomicType("STRING", nullable=False)),
    DataField(13, "min_sequence_number", AtomicType("BIGINT", nullable=True)),
    DataField(14, "max_sequence_number", AtomicType("BIGINT", nullable=True)),
    DataField(15, "creation_time", AtomicType("TIMESTAMP(3)", nullable=True)),
    # ``deleteRowCount`` is intentionally camelCase to keep the on-wire
    # column name stable.
    DataField(16, "deleteRowCount", AtomicType("BIGINT", nullable=True)),
    DataField(17, "file_source", AtomicType("STRING", nullable=True)),
    DataField(18, "first_row_id", AtomicType("BIGINT", nullable=True)),
    DataField(
        19,
        "write_cols",
        ArrayType(nullable=True,
                  element_type=AtomicType("STRING", nullable=True))),
])


def _metadata_file_path(table, entry):
    return table.metadata_reader().data_file_path(entry)


def _data_file_format(file_name):
    parts = file_name.rsplit('.', 2)
    if len(parts) < 2:
        raise ValueError('{} is not a legal file name'.format(file_name))
    if parts[-1].lower() in ('gz', 'bz2', 'deflate', 'snappy', 'lz4', 'zst'):
        if len(parts) < 3:
            raise ValueError('{} is not a legal file name'.format(file_name))
        return parts[-2]
    return parts[-1]


class FilesTable(SystemTable):
    """The ``$files`` system table."""

    def system_table_name(self) -> str:
        return "files"

    def row_type(self) -> RowType:
        return TABLE_TYPE

    def _primary_keys(self) -> List[str]:
        return ["file_path"]

    def _build_arrow_table(self) -> pyarrow.Table:
        from pypaimon.execution.python.read.system.files import build_files

        return build_files(self.base_table)
