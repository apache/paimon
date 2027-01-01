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

import io
import uuid
from collections import defaultdict
from typing import Dict, List, Optional

import pyarrow

from pypaimon.execution.common.write import require_format_columns
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.utils.arrow_utils import cast_arrow
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.python.read.format_table_read import _partition_key_types
from pypaimon.execution.python.read.format_table_scan import _partition_matches
from pypaimon.schema.data_types import PyarrowFieldParser
from pypaimon.table.sink import WrittenFile
from pypaimon.execution.python.write.format_commit_message import (
    FormatTableCommitMessage,
    NULL_TEXT_FILE_PREFIX,
)
from pypaimon.execution.python.table.format.format_table import (
    Format,
    FormatTable,
)
from pypaimon.execution.python.write.writer.parquet_writer_options import create_parquet_writer_options


def _validate_partition_columns(
    partition_keys: List[str],
    data: pyarrow.RecordBatch,
) -> None:
    """Raise if partition key missing from data (wrong column indexing)."""
    names = set(data.schema.names) if data.schema else set()
    missing = [k for k in partition_keys if k not in names]
    if missing:
        raise ValueError(
            f"Partition column(s) missing from input data: {missing}. "
            f"Data columns: {list(names)}. "
            "Ensure partition keys exist in the Arrow schema."
        )


def _partition_from_row(
    row: pyarrow.RecordBatch,
    partition_keys: List[str],
    row_index: int,
) -> tuple:
    out = []
    for k in partition_keys:
        col = row.column(row.schema.get_field_index(k))
        val = col[row_index]
        is_none = val is None or (
            hasattr(val, "as_py") and val.as_py() is None
        )
        if is_none:
            out.append(None)
        else:
            out.append(val.as_py() if hasattr(val, "as_py") else val)
    return tuple(out)


def _write_arrow(writer, data: pyarrow.Table) -> None:
    """Fan out through the public batch hook, including caller overrides."""
    for batch in data.to_batches():
        writer.write_arrow_batch(batch)


def _write_pandas(writer, df) -> None:
    pa_schema = PyarrowFieldParser.from_paimon_schema(writer.table.fields)
    batch = pyarrow.RecordBatch.from_pandas(df, schema=pa_schema)
    writer.write_arrow_batch(batch)


class PythonFormatTableWrite:
    """Batch write for format table: Arrow/Pandas to partition dirs."""

    def __init__(
        self,
        table: FormatTable,
        overwrite: bool = False,
        static_partitions: Optional[Dict[str, str]] = None,
    ):
        self.table = table
        self._overwrite = overwrite
        self._task_schema = None
        self._static_partitions = dict(static_partitions or {})
        self._partition_types = _partition_key_types(table) if self._static_partitions else None
        self._written_paths: List[str] = []
        self._file_stats: List[WrittenFile] = []
        self._file_format = table.format()
        options = CoreOptions.from_dict(table.options())
        self._parquet_writer_options = (
            create_parquet_writer_options(options)
            if self._file_format == Format.PARQUET else {}
        )
        self._target_file_row_num = options.get(py_options.TARGET_FILE_ROW_NUM)
        max_target_file_row_num = (
            py_options.TARGET_FILE_ROW_NUM.default_value()
        )
        if self._target_file_row_num < 1:
            raise ValueError(
                f"{py_options.TARGET_FILE_ROW_NUM.key()} "
                "should be at least 1"
            )
        if self._target_file_row_num > max_target_file_row_num:
            raise ValueError(
                f"{py_options.TARGET_FILE_ROW_NUM.key()} "
                f"should be at most {max_target_file_row_num}"
            )
        self._data_file_prefix = "data-"
        self._suffix = {
            "parquet": ".parquet",
            "csv": ".csv",
            "json": ".json",
            "orc": ".orc",
            "text": ".txt",
        }.get(self._file_format.value, ".parquet")

    def prepare_for_task(self) -> None:
        # Task retries must not publish files until the coordinator has chosen
        # the successful attempt. Normalize every block to the same file schema.
        self._task_schema = self.table.new_read_builder().arrow_schema()

    def _align_task_batch(self, data: pyarrow.RecordBatch) -> pyarrow.RecordBatch:
        target = self._task_schema
        names = data.schema.names
        require_format_columns(self.table, names)
        if names != target.names:
            data = data.select(target.names)
        for field, column in zip(target, data.columns):
            if not field.nullable and column.null_count:
                raise ValueError(f"Null value in required field {field.name}")
        return data if data.schema == target else cast_arrow(data, target)

    def write_arrow(self, data: pyarrow.Table) -> None:
        return _write_arrow(self, data)

    def write_arrow_batch(self, data: pyarrow.RecordBatch) -> None:
        if self._task_schema is not None:
            data = self._align_task_batch(data)
        partition_keys = self.table.partition_keys
        if not partition_keys:
            part_spec = {}
            self._write_single_batch(data, part_spec)
            return
        _validate_partition_columns(partition_keys, data)
        # Group rows by partition
        parts_to_indices = defaultdict(list)
        for i in range(data.num_rows):
            part = _partition_from_row(data, partition_keys, i)
            parts_to_indices[part].append(i)
        for part_tuple, indices in parts_to_indices.items():
            part_spec = dict(zip(partition_keys, part_tuple))
            sub = data.take(pyarrow.array(indices))
            self._write_single_batch(sub, part_spec)

    def write_pandas(self, df) -> None:
        return _write_pandas(self, df)

    def _write_single_batch(
        self,
        data: pyarrow.RecordBatch,
        partition_spec: dict,
    ) -> None:
        if data.num_rows == 0:
            return
        if self._overwrite and any(
                not _partition_matches(partition_spec[k], v, self._partition_types[k], False,
                                       self.table.partition_default_name())
                for k, v in self._static_partitions.items()):
            raise ValueError("Row does not match the static overwrite partition")
        dir_path = self.table.partition_directory(partition_spec)
        self.table.file_io.check_or_mkdirs(dir_path)

        if data.num_rows <= self._target_file_row_num:
            self._write_file(data, dir_path)
            return

        for offset in range(
                0, data.num_rows, self._target_file_row_num):
            self._write_file(
                data.slice(offset, self._target_file_row_num),
                dir_path,
            )

    def _write_file(
        self,
        data: pyarrow.RecordBatch,
        dir_path: str,
    ) -> None:
        prefix = self._data_file_prefix
        if self._file_format == Format.TEXT and any(data.column(key).null_count for key in self.table.partition_keys):
            prefix = NULL_TEXT_FILE_PREFIX
        file_name = f"{prefix}{uuid.uuid4().hex}{self._suffix}"
        staged = self._overwrite or self._task_schema is not None
        path = f"{dir_path}/.{file_name}" if staged else f"{dir_path}/{file_name}"

        fmt = self._file_format
        tbl = pyarrow.Table.from_batches([data])
        if fmt == Format.PARQUET:
            import pyarrow.parquet as pq
            buf = io.BytesIO()
            pq.write_table(tbl, buf, compression="zstd", **self._parquet_writer_options)
            raw = buf.getvalue()
        elif fmt == Format.CSV:
            import pyarrow.csv as csv
            buf = io.BytesIO()
            csv.write_csv(tbl, buf)
            raw = buf.getvalue()
        elif fmt == Format.JSON:
            import json
            lines = []
            for i in range(tbl.num_rows):
                row = {
                    tbl.column_names[j]: tbl.column(j)[i].as_py()
                    for j in range(tbl.num_columns)
                }
                lines.append(json.dumps(row) + "\n")
            raw = "".join(lines).encode("utf-8")
        elif fmt == Format.ORC:
            import pyarrow.orc as orc
            buf = io.BytesIO()
            orc.write_table(tbl, buf)
            raw = buf.getvalue()
        elif fmt == Format.TEXT:
            partition_keys = self.table.partition_keys
            if partition_keys:
                data_cols = [
                    c for c in tbl.column_names if c not in partition_keys
                ]
                tbl = tbl.select(data_cols)
            pa_f0 = tbl.schema.field(0).type
            if tbl.num_columns != 1 or not pyarrow.types.is_string(pa_f0):
                raise ValueError(
                    "TEXT format only supports a single string column, "
                    f"got {tbl.num_columns} columns"
                )
            line_delimiter = self.table.options().get(
                "text.line-delimiter", "\n"
            )
            lines = []
            col = tbl.column(0)
            for i in range(tbl.num_rows):
                val = col[i]
                py_val = val.as_py() if hasattr(val, "as_py") else val
                line = "" if py_val is None else str(py_val)
                lines.append(line + line_delimiter)
            raw = "".join(lines).encode("utf-8")
        else:
            raise ValueError(f"Format table write not implemented for {fmt}")

        with self.table.file_io.new_output_stream(path) as out:
            out.write(raw)

        self._written_paths.append(path)
        self._file_stats.append(WrittenFile(file_name, data.num_rows, len(raw)))

    def prepare_commit(self) -> List[FormatTableCommitMessage]:
        return [
            FormatTableCommitMessage(
                written_paths=list(self._written_paths), file_stats=list(self._file_stats),
                overwrite_partition=dict(self._static_partitions) if self._overwrite else None,
                staged=self._overwrite or self._task_schema is not None,
            )
        ]

    def close(self) -> None:
        pass
