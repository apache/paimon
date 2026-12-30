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

"""Typed partition formatting and physical file paths for Python execution."""

from datetime import date, timezone
from pathlib import Path
from typing import List, Optional, Tuple

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.python.utils.numeric_utils import java_floating_string
from pypaimon.schema.data_types import DataType
from pypaimon.table.row.generic_row import _is_ltz_type, _normalize_ltz, _parse_type_precision_scale
from pypaimon.utils.file_store_path_factory import TablePaths, _is_null_or_whitespace_only
from pypaimon.utils.path import resolve_path
from pypaimon.utils.row_to_string import cast_value_to_string, _is_unsupported
from pypaimon.utils.temporal_string import format_timestamp


def _decode_java_utf8(value: bytes) -> str:
    """BinaryString.toString replaces a malformed surrogate as one sequence."""
    value = bytes(value)
    parts = []
    while value:
        try:
            parts.append(value.decode('utf-8'))
            break
        except UnicodeDecodeError as error:
            parts.append(value[:error.start].decode('utf-8'))
            value = value[error.start:]
            length = error.end - error.start
            if len(value) >= 2 and value[0] == 0xed and 0xa0 <= value[1] <= 0xbf:
                length = 3 if len(value) >= 3 and value[2] & 0xc0 == 0x80 else 2
            parts.append('\ufffd')
            value = value[length:]
    return ''.join(parts)


def _escape_partition_component(value: str) -> str:
    # Java PartitionPathUtils.CHAR_TO_ESCAPE (spaces and Unicode stay as-is).
    escape_chars = "\"#%'*/:=?\\{}[]^"
    return ''.join('%{:02X}'.format(ord(char))
                   if ord(char) < 32 or ord(char) == 127 or char in escape_chars else char
                   for char in value)


def canonical_data_file_path(table, partition, bucket, file_name):
    """Locate a file in Java's escaped partition directory."""
    factory = table.path_factory()
    bucket_path = factory.bucket_path(
        tuple(partition), bucket, canonical_partition=True)
    path = f"{bucket_path.rstrip('/')}/{file_name}"
    data_root = factory.data_file_path()
    root = resolve_path(data_root, '.').rstrip('/')
    if not root.startswith('file:') or not path.startswith(root + '/'):
        return path
    relative_path = path[len(root) + 1:]
    if any(char in relative_path for char in '%?#'):
        # Resolve the original URI through the table's FileIO to honor FUSE mounts.
        # Append the literal suffix afterwards so URI parsing cannot decode %2F
        # or truncate a file name at '?' or '#'.
        return str(Path(table.file_io.to_filesystem_path(data_root)) / relative_path)
    return path


class FileStorePathFactory(TablePaths):
    INDEX_MANIFEST_PREFIX = "index-manifest-"
    INDEX_PREFIX = "index-"

    @classmethod
    def from_table(cls, table):
        options = table.options
        return cls(
            root=str(table.table_path),
            partition_keys=table.partition_keys,
            partition_types=[field.type for field in table.partition_keys_fields],
            default_part_value=options.get(CoreOptions.PARTITION_DEFAULT_NAME),
            legacy_partition_name=options.get(CoreOptions.PARTITION_GENERATE_LEGACY_NAME),
            data_file_path_directory=options.get(CoreOptions.DATA_FILE_PATH_DIRECTORY),
            index_file_in_data_file_dir=options.get(CoreOptions.INDEX_FILE_IN_DATA_FILE_DIR),
        )

    def __init__(
        self,
        root: str,
        partition_keys: List[str],
        default_part_value: str,
        legacy_partition_name: bool,
        data_file_path_directory: Optional[str] = None,
        index_file_in_data_file_dir: bool = False,
        partition_types: Optional[List[DataType]] = None,
    ):
        super().__init__(root, partition_keys, default_part_value, data_file_path_directory,
                         index_file_in_data_file_dir)
        self.partition_types = partition_types
        self.legacy_partition_name = legacy_partition_name

    def _canonical_partition(self, partition: Tuple) -> Tuple[str, ...]:
        values = []
        for i, value in enumerate(partition):
            data_type = self.partition_types[i] if self.partition_types is not None else None
            type_name = str(data_type).split('(', 1)[0].split()[0]
            if value is not None and type_name in ('BINARY', 'VARBINARY', 'BYTES'):
                value = _decode_java_utf8(value)
            if value is not None and _is_ltz_type(str(data_type).upper()):
                # Legacy Timestamp.toString() uses UTC fields. Java's non-legacy
                # cast uses TimeZone.getDefault(); neither includes an offset.
                value = _normalize_ltz(value)
                if not self.legacy_partition_name:
                    value = value.replace(tzinfo=timezone.utc).astimezone().replace(tzinfo=None)
            if _is_null_or_whitespace_only(value):
                text = self.default_part_value
            elif type_name in ('FLOAT', 'REAL', 'DOUBLE'):
                text = java_floating_string(value, type_name != 'DOUBLE')
            elif self.legacy_partition_name and type_name == 'DATE':
                text = str((value - date(1970, 1, 1)).days)
            elif self.legacy_partition_name and type_name.startswith('TIMESTAMP'):
                text = value.isoformat(timespec='minutes')
                nanos = getattr(value, 'nanosecond', 0)
                if nanos:
                    text = '{}.{:09d}'.format(
                        value.isoformat(timespec='seconds'), value.microsecond * 1000 + nanos)
                elif value.second or value.microsecond:
                    text = value.isoformat(timespec='microseconds' if value.microsecond else 'seconds')
                    if value.microsecond and value.microsecond % 1000 == 0:
                        text = text[:-3]
            elif type_name.startswith('TIMESTAMP'):
                precision, _ = _parse_type_precision_scale(data_type)
                text = format_timestamp(value, precision)
            elif self.legacy_partition_name and type_name.startswith('TIME'):
                text = str(((value.hour * 60 + value.minute) * 60 + value.second) * 1000
                           + value.microsecond // 1000)
            elif type_name in ('BINARY', 'VARBINARY', 'BYTES'):
                # Java uses the binary-to-string cast even in legacy mode:
                # byte[].toString contains a fresh allocation identity.
                text = value
            elif data_type is not None and not _is_unsupported(data_type):
                text = cast_value_to_string(value, data_type)
            else:
                text = str(value).lower() if isinstance(value, bool) else str(value)
            values.append(text)
        return tuple(values)

    def partition_path_components(self, partition):
        if len(partition) != len(self.partition_keys):
            raise ValueError("partition arity does not match partition fields")
        values = self._canonical_partition(partition)
        return ['{}={}'.format(_escape_partition_component(key), _escape_partition_component(value))
                for key, value in zip(self.partition_keys, values)]

    def _canonical_relative_bucket_path(self, partition, bucket):
        return self._relative_bucket_path(self.partition_path_components(partition), bucket)
