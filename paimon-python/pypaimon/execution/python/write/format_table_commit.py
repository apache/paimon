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

from collections import defaultdict
from typing import List, Optional

import pyarrow as pa
import pyarrow.fs as pafs

from pypaimon.table.format.format_table import Format, FormatTable
from pypaimon.execution.python.read.format_table_read import _partition_key_types
from pypaimon.execution.python.read.format_table_scan import _is_data_file_name, _is_reserved_dir_name
from pypaimon.table.format.format_commit_message import FormatTableCommitMessage, NULL_TEXT_FILE_PREFIX
from pypaimon.table.format.format_data_split import FormatDataSplit


class PythonFormatTableCommit:
    """Publish all replacements together before removing the old files in each partition."""

    def __init__(self, table: FormatTable, overwrite_partition: Optional[dict] = None):
        self.table = table
        self._overwrite_partition = None if overwrite_partition is None else dict(overwrite_partition)
        self._committed = False

    def commit(self, commit_messages: List[FormatTableCommitMessage]) -> None:
        if self._committed:
            raise RuntimeError("FormatTableCommit supports only one commit.")
        self._committed = True
        overwrite = self._overwrite_partition
        if overwrite is None and commit_messages:
            # A directly constructed commit must also handle an overwrite writer.
            overwrite = commit_messages[0].overwrite_partition
        if any(message.overwrite_partition != overwrite for message in commit_messages):
            raise ValueError("Inconsistent format table overwrite partitions")
        if overwrite is None and not any(message.staged for message in commit_messages):
            return
        if any(not message.staged for message in commit_messages):
            raise ValueError("Cannot mix staged and visible format files")

        # Dynamic overwrite touches only partitions with output. A fully specified
        # partition (including the unpartitioned table) also accepts empty input.
        directories = set()
        if overwrite is not None and len(overwrite) == len(self.table.partition_keys):
            directories.add(self.table.partition_directory(overwrite))
        replacements = {}
        prefix = self.table.location() + "/"
        for message in commit_messages:
            for path in message.written_paths:
                directory, name = path.rsplit("/", 1)
                parts = path[len(prefix):].split("/")
                if (not path.startswith(prefix) or not name.startswith(".data-")
                        or len(parts) != len(self.table.partition_keys) + 1
                        or any(part in ("", ".", "..") for part in parts)):
                    raise ValueError(f"Invalid staged format file: {path}")
                directories.add(directory)
                replacements[path] = directory + "/" + name[1:]

        file_io = self.table.file_io
        published = []
        try:
            old_files = list(self._old_files(directories)) if overwrite is not None else []
            for staged, target in replacements.items():
                if not file_io.rename(staged, target):
                    raise IOError(f"Failed to publish format file {target}")
                published.append(target)
        except Exception:
            file_io.delete_files_quietly(published)
            file_io.delete_files_quietly(list(replacements))
            raise

        for path in old_files:
            if not file_io.delete(path, False) and file_io.exists(path):
                raise IOError(f"Failed to remove old format file {path}")

        for message in commit_messages:
            message.written_paths = [replacements[path] for path in message.written_paths]

    def _data_files(self, directory):
        # Never recurse into other partitions or metadata directories.
        if self.table.file_io.exists(directory):
            for info in self.table.file_io.list_status(directory):
                name = info.path.rsplit("/", 1)[-1]
                if info.type == pafs.FileType.File and _is_data_file_name(name):
                    yield directory + "/" + name, info.size

    def _partition_index(self, parent, prefix, dtype):
        index = defaultdict(set)
        if not self.table.file_io.exists(parent):
            return index
        marker = prefix + self.table.partition_default_name()
        for info in self.table.file_io.list_status(parent):
            name = info.path.rsplit("/", 1)[-1]
            if (info.type != pafs.FileType.Directory or _is_reserved_dir_name(name)
                    or not name.startswith(prefix) or name == marker):
                continue
            try:
                value = pa.scalar(name[len(prefix):]).cast(dtype).as_py()
            except (ValueError, TypeError, OverflowError):
                continue
            index[value].add(parent + "/" + name)
        return index

    def _equivalent_directories(self, directories):
        # A decimal written with an inferred scale may be stored under pt=1,
        # while the declared type writes pt=1.00. Index siblings once per
        # parent, without walking unrelated partition subtrees.
        types = {key: dtype for key, dtype in (_partition_key_types(self.table) or {}).items()
                 if pa.types.is_decimal(dtype) or pa.types.is_integer(dtype) or pa.types.is_boolean(dtype)}
        if not types:
            return directories
        default = self.table.partition_default_name()
        only_value = self.table.partition_path_only_value()
        root = self.table.location()
        indexes = {}
        result = set()
        for directory in directories:
            parents = {root}
            for key, part in zip(self.table.partition_keys, directory[len(root) + 1:].split("/")):
                prefix = "" if only_value else key + "="
                value = part[len(prefix):]
                children = {parent + "/" + part for parent in parents}
                if value != default and key in types:
                    token = pa.scalar(value).cast(types[key]).as_py()
                    for parent in parents:
                        if parent not in indexes:
                            indexes[parent] = self._partition_index(parent, prefix, types[key])
                        children.update(indexes[parent].get(token, ()))
                parents = children
            result.update(parents)
        return result

    def _old_files(self, directories):
        directories = self._equivalent_directories(directories)
        legacy_parents = {}
        default = self.table.partition_default_name()
        only_value = self.table.partition_path_only_value()
        for directory in directories:
            # Older writers stopped at the first null partition component.
            parent = self.table.location()
            parts = directory[len(parent) + 1:].split("/")
            null_keys = []
            for key, part in zip(self.table.partition_keys, parts):
                if part == (default if only_value else f"{key}={default}"):
                    if not null_keys:
                        legacy_parents[parent] = key
                    null_keys.append(key)
                parent += "/" + part
            for path, size in self._data_files(directory):
                if null_keys:
                    self._validate_null_partition(path, size, null_keys)
                yield path

        for parent, first_null in legacy_parents.items():
            for path, size in self._data_files(parent):
                if self.table.format() == Format.TEXT:
                    # The parent encodes every preceding key. Later keys cannot
                    # be recovered from a TEXT payload, so never guess them.
                    if first_null != self.table.partition_keys[-1]:
                        raise ValueError(f"Cannot resolve missing TEXT partition keys in {path}")
                    yield path
                    continue
                # A file outside a complete partition path can only be removed
                # after checking its rows. Never discard a different partition.
                reader = self.table.new_read_builder().with_projection(self.table.partition_keys).new_read()
                rows = reader.to_arrow([FormatDataSplit(path, size)])
                matches = {self.table.partition_directory(row) in directories for row in rows.to_pylist()}
                if len(matches) > 1:
                    raise ValueError(f"Cannot partially overwrite mixed partitions in {path}")
                if True in matches:
                    yield path

    def _validate_null_partition(self, path, size, keys):
        # The old writer allowed literal partition values equal to the marker.
        # Validate all candidates before publishing or removing any files.
        if self.table.format() == Format.TEXT:
            if path.rsplit("/", 1)[-1].startswith(NULL_TEXT_FILE_PREFIX):
                return
        else:
            reader = self.table.new_read_builder().with_projection(keys).new_read()
            rows = reader.to_arrow([FormatDataSplit(path, size, dict.fromkeys(keys))])
            if all(rows[key].null_count == rows.num_rows for key in keys):
                return
        raise ValueError(f"Cannot overwrite ambiguous partition.default-name in {path}")

    def abort(self, commit_messages: List[FormatTableCommitMessage]) -> None:
        for msg in commit_messages:
            for path in msg.written_paths:
                if msg.staged and not path.rsplit("/", 1)[-1].startswith(".data-"):
                    continue
                try:
                    if self.table.file_io.exists(path):
                        self.table.file_io.delete(path, False)
                except Exception:
                    pass

    def close(self) -> None:
        pass
