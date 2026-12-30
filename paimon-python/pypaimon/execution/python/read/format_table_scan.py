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

import re
from datetime import datetime
from typing import List, Optional

import pyarrow as pa
import pyarrow.fs as pafs

from pypaimon.common.file_io import FileIO
from pypaimon.execution.python.read.plan import Plan
from pypaimon.execution.python.table.format.format_data_split import FormatDataSplit
from pypaimon.execution.python.table.format.format_table import Format


def _is_data_file_name(name: str) -> bool:
    if name is None:
        return False
    return not name.startswith(".") and not name.startswith("_")


def _is_reserved_dir_name(name: str) -> bool:
    if not name:
        return True
    if name.startswith(".") or name.startswith("_"):
        return True
    if name.lower() in ("schema", "_schema"):
        return True
    return False


def _list_data_files_recursive(
    file_io: FileIO,
    path: str,
    partition_keys: List[str],
    partition_only_value: bool,
    default_partition: str,
    text_format: bool,
    rel_path_parts: Optional[List[str]] = None,
) -> List[FormatDataSplit]:
    splits: List[FormatDataSplit] = []
    rel_path_parts = rel_path_parts or []
    try:
        infos = file_io.list_status(path)
    except FileNotFoundError:
        # The directory vanished after its parent listed it.
        return splits
    if not infos:
        return splits
    path_rstrip = path.rstrip("/")
    for info in infos:
        name = info.path.split("/")[-1] if "/" in info.path else info.path
        full_path = f"{path_rstrip}/{name}" if path_rstrip else name
        if info.path.startswith("/") or info.path.startswith("file:"):
            full_path = info.path
        if info.type == pafs.FileType.Directory:
            if _is_reserved_dir_name(name) and not (partition_only_value and name == default_partition):
                continue
            part_value = name
            if not partition_only_value and "=" in name:
                part_value = name.split("=", 1)[1]
            child_parts = rel_path_parts + [None if part_value == default_partition else part_value]
            if len(child_parts) <= len(partition_keys):
                sub_splits = _list_data_files_recursive(
                    file_io,
                    full_path,
                    partition_keys,
                    partition_only_value,
                    default_partition,
                    text_format,
                    child_parts,
                )
                splits.extend(sub_splits)
        elif info.type == pafs.FileType.File and _is_data_file_name(name):
            size = getattr(info, "size", None) or 0
            # Older writers stopped at the first null key. Keep the prefix
            # for files such as TEXT that do not store partition columns.
            part_spec = dict(zip(partition_keys, rel_path_parts)) or None
            if text_format and part_spec and re.fullmatch(r"data-[0-9a-f]{32}\.txt", name):
                # Python used to omit the null suffix entirely. In a legacy
                # writer's directory the marker therefore denotes a literal.
                part_spec = {key: default_partition if val is None else val for key, val in part_spec.items()}
            splits.append(
                FormatDataSplit(
                    file_path=full_path,
                    file_size=size,
                    partition=part_spec,
                )
            )
    return splits


def _partition_token(value, data_type):
    try:
        # Arrow infers microseconds for datetime subclasses such as pandas.Timestamp.
        plain_datetime = type(value) is datetime and value.tzinfo is None
        scalar = pa.scalar(value if plain_datetime else str(value)).cast(data_type)
    except (ValueError, NotImplementedError):
        if not (pa.types.is_timestamp(data_type) and data_type.tz):
            raise
        # Arrow 6 does not parse numeric UTC offsets.
        import pandas as pd
        stamp = pd.Timestamp(value)
        if stamp.tz is None:
            raise
        scalar = pa.scalar(stamp.asm8).cast(data_type)
    return scalar.value if pa.types.is_timestamp(data_type) else scalar.as_py()


def _partition_matches(actual, expected, data_type, recheck, default_partition):
    if actual is None:
        # A legacy file can contain the literal string used by a later null
        # marker. Let the row predicate distinguish the two in that directory.
        if recheck and isinstance(expected, datetime):
            # The parser may have changed the spelling of a literal timestamp marker.
            actual = default_partition
        else:
            return expected is None or (recheck and str(expected) == default_partition)
    if expected is None:
        return False
    if str(actual) == str(expected):
        return True
    if pa.types.is_string(data_type) or pa.types.is_large_string(data_type):
        return False
    try:
        return _partition_token(actual, data_type) == _partition_token(expected, data_type)
    except (ValueError, TypeError, OverflowError, NotImplementedError):
        # A failed conversion is insufficient evidence to prune a file.
        return recheck


def list_partition_entries(scan):
    """Discover complete partition directories, including empty ones, without reading data files."""
    from urllib.parse import unquote

    from pypaimon.execution.python.manifest.partition_listing import PartitionEntry
    from pypaimon.execution.python.read.format_table_read import _partition_key_types
    from pypaimon.execution.python.write.partition_spec import _partition_spec_value
    from pypaimon.table.row.generic_row import GenericRow, GenericRowSerializer

    table = scan.table
    table._validate_read_options()
    default = table.partition_default_name()
    only_value = table.partition_path_only_value()
    types = _partition_key_types(table)
    fields = {field.name: field for field in table.fields}
    paths = [(table.location(), {})]
    for key in table.partition_keys:
        children = []
        for path, spec in paths:
            try:
                infos = table.file_io.list_status(path)
            except FileNotFoundError:
                continue
            for info in infos:
                if info.type != pafs.FileType.Directory:
                    continue
                name = info.path.rstrip('/').rsplit('/', 1)[-1]
                if _is_reserved_dir_name(name) and not (only_value and name == default):
                    continue
                if not only_value and not name.startswith(key + '='):
                    continue
                value = unquote(name if only_value else name[len(key) + 1:])
                if scan.partition_filter and key in scan.partition_filter and not _partition_matches(
                        None if value == default else value, scan.partition_filter[key], types[key],
                        scan.include_unknown_partitions, default):
                    continue
                children.append((info.path, {**spec, key: value}))
        paths = children

    entries = []
    for _, spec in paths:
        values = [None if value == default else _partition_spec_value(value, fields[key].type)
                  for key, value in spec.items()]
        row = GenericRow(values, [fields[key] for key in spec])
        entries.append(PartitionEntry(bytes(GenericRowSerializer.to_bytes(row)), spec, -1, -1, -1, -1, -1))
    return entries


def plan(self) -> Plan:
    self.table._validate_read_options()
    default_partition = self.table.partition_default_name()
    splits = _list_data_files_recursive(
        self.table.file_io,
        self.table.location(),
        self.table.partition_keys,
        self.table.partition_path_only_value(),
        default_partition,
        self.table.format() == Format.TEXT,
    )
    if self.partition_filter:
        from pypaimon.execution.python.read.format_table_read import _partition_key_types
        types = _partition_key_types(self.table)
        filtered = []
        for s in splits:
            if s.partition is None:
                if self.include_unknown_partitions:
                    filtered.append(s)
                continue
            match = all(
                self.include_unknown_partitions if k not in s.partition else _partition_matches(
                    s.partition[k], v, types[k], self.include_unknown_partitions, default_partition)
                for k, v in self.partition_filter.items()
            )
            if match:
                filtered.append(s)
        splits = filtered
    return Plan(_splits=splits)
