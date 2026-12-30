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

from datetime import date, timezone
from pathlib import Path
from typing import List, Optional, Tuple

from pypaimon.utils.numeric_utils import java_floating_string
from pypaimon.utils.row_to_string import cast_value_to_string, _format_timestamp, _is_unsupported
from pypaimon.utils.path import resolve_path, to_file_io_path
from pypaimon.schema.data_types import DataType
from pypaimon.table.bucket_mode import BucketMode
from pypaimon.table.row.generic_row import _is_ltz_type, _normalize_ltz, _parse_type_precision_scale


def _is_null_or_whitespace_only(value) -> bool:
    if value is None:
        return True
    s = str(value)
    # Character.isWhitespace, as used by Java StringUtils. Python isspace also
    # folds NBSP, NEL and other characters Java keeps in a partition name.
    return all(char in '\t\n\v\f\r\x1c\x1d\x1e\x1f \u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006'
               '\u2008\u2009\u200a\u2028\u2029\u205f\u3000' for char in s)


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


class FileStorePathFactory:
    @classmethod
    def from_table(cls, table):
        from pypaimon.common.options.core_options import CoreOptions
        options = table.options
        return cls(
            root=str(table.table_path),
            partition_keys=table.partition_keys,
            partition_types=[field.type for field in table.partition_keys_fields],
            default_part_value=options.options.get(
                CoreOptions.PARTITION_DEFAULT_NAME, "__DEFAULT_PARTITION__"),
            format_identifier=options.file_format(),
            data_file_prefix="data-",
            changelog_file_prefix="changelog-",
            legacy_partition_name=options.options.get(CoreOptions.PARTITION_GENERATE_LEGACY_NAME),
            file_suffix_include_compression=False,
            file_compression=options.file_compression(),
            data_file_path_directory=options.data_file_path_directory(),
            index_file_in_data_file_dir=options.index_file_in_data_file_dir(),
            global_index_external_paths=options.global_index_external_paths(),
        )

    MANIFEST_PATH = "manifest"
    MANIFEST_PREFIX = "manifest-"
    MANIFEST_LIST_PREFIX = "manifest-list-"
    INDEX_MANIFEST_PREFIX = "index-manifest-"

    INDEX_PATH = "index"
    INDEX_PREFIX = "index-"

    STATISTICS_PATH = "statistics"
    STATISTICS_PREFIX = "stat-"

    BUCKET_PATH_PREFIX = "bucket-"

    def __init__(
        self,
        root: str,
        partition_keys: List[str],
        default_part_value: str,
        format_identifier: str,
        data_file_prefix: str,
        changelog_file_prefix: str,
        legacy_partition_name: bool,
        file_suffix_include_compression: bool,
        file_compression: str,
        data_file_path_directory: Optional[str] = None,
        index_file_in_data_file_dir: bool = False,
        global_index_external_paths: Optional[List[str]] = None,
        partition_types: Optional[List[DataType]] = None,
    ):
        self._root = root.rstrip('/')
        self.partition_keys = partition_keys
        self.partition_types = partition_types
        self.default_part_value = default_part_value
        self.format_identifier = format_identifier
        self.data_file_prefix = data_file_prefix
        self.changelog_file_prefix = changelog_file_prefix
        self.file_suffix_include_compression = file_suffix_include_compression
        self.file_compression = file_compression
        if data_file_path_directory == '':
            raise ValueError('data-file.path-directory must not be empty')
        self.data_file_path_directory = data_file_path_directory
        self.index_file_in_data_file_dir = index_file_in_data_file_dir
        self.legacy_partition_name = legacy_partition_name
        self._global_index_path_factory = IndexPathFactory(
            self.index_path(), global_index_external_paths)

    def root(self) -> str:
        return self._root

    def manifest_path(self) -> str:
        return f"{self._root}/{self.MANIFEST_PATH}"

    def index_path(self) -> str:
        return f"{self._root}/{self.INDEX_PATH}"

    def statistics_path(self) -> str:
        return f"{self._root}/{self.STATISTICS_PATH}"

    def data_file_path(self) -> str:
        path = resolve_path(self._root, self.data_file_path_directory)
        return to_file_io_path(path) if self.data_file_path_directory is not None else path

    def relative_bucket_path(self, partition: Tuple, bucket: int, canonical_partition: bool = False) -> str:
        if canonical_partition and partition:
            partition = self._canonical_partition(partition)
        return self._relative_bucket_path(partition, bucket, canonical_partition)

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
                text = _format_timestamp(value, precision)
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

    def _relative_bucket_path(self, partition: Tuple, bucket: int, canonical_partition: bool) -> str:
        bucket_name = str(bucket)
        if bucket == BucketMode.POSTPONE_BUCKET.value:
            bucket_name = "postpone"

        relative_parts = [f"{self.BUCKET_PATH_PREFIX}{bucket_name}"]

        # Add partition path
        if partition:
            partition_parts = []
            for i, field_name in enumerate(self.partition_keys):
                val = partition[i]
                if _is_null_or_whitespace_only(val):
                    val = self.default_part_value
                else:
                    val = str(val).lower() if canonical_partition and isinstance(val, bool) else str(val)
                if canonical_partition:
                    field_name = _escape_partition_component(field_name)
                    val = _escape_partition_component(val)
                partition_parts.append(f"{field_name}={val}")
            if partition_parts:
                relative_parts = partition_parts + relative_parts

        # Add data file path directory if specified
        relative = "/".join(relative_parts)
        # Legacy Python timestamp partitions contain literal colons. Prefix a
        # relative path so URI resolution cannot mistake the first field for a scheme.
        if ':' in relative.split('/', 1)[0]:
            relative = './' + relative
        if self.data_file_path_directory:
            return resolve_path(self.data_file_path_directory, relative)
        return relative

    def bucket_path(self, partition: Tuple, bucket: int, canonical_partition: bool = False) -> str:
        relative_path = self.relative_bucket_path(partition, bucket, canonical_partition)
        path = resolve_path(self._root, relative_path)
        return to_file_io_path(path) if self.data_file_path_directory is not None else path

    def global_index_path_factory(self) -> 'IndexPathFactory':
        return self._global_index_path_factory

    def bucket_index_path(self, partition: Tuple, bucket: int, index_file) -> str:
        """Resolve a bucket index using Java partition paths and explicit locations."""
        if index_file.external_path:
            return to_file_io_path(index_file.external_path)
        if not self.index_file_in_data_file_dir:
            return f"{self.index_path()}/{index_file.file_name}"
        return to_file_io_path(f"{self.bucket_path(partition, bucket, True)}/{index_file.file_name}")


class IndexPathFactory:

    def __init__(
        self,
        index_path: str,
        external_paths: Optional[List[str]] = None,
    ):
        self._index_path = index_path
        self.external_paths = [path.rstrip('/') for path in external_paths or []]

    def index_path(self) -> str:
        """Return the default table index directory."""
        return self._index_path

    def global_index_root_path(self) -> str:
        """Return the default root for the single-directory layout."""
        return self.external_paths[0] if self.external_paths else self._index_path

    def to_path(self, file_name: str) -> str:
        """Resolve an existing file whose metadata has no external path."""
        return f"{self._index_path}/{file_name}"

    def is_external_path(self) -> bool:
        """Return whether this is an external path."""
        return bool(self.external_paths)
