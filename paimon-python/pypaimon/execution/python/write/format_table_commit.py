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

import pyarrow.fs as pafs

from pypaimon.table.format.format_table import FormatTable
from pypaimon.execution.python.read.format_table_scan import _is_data_file_name
from pypaimon.table.format.format_commit_message import FormatTableCommitMessage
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
        if overwrite is None:
            return

        # Dynamic overwrite touches only partitions with output. A fully specified
        # partition (including the unpartitioned table) also accepts empty input.
        directories = set()
        if len(overwrite) == len(self.table.partition_keys):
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
            old_files = list(self._old_files(directories))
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

    def _old_files(self, directories):
        legacy_parents = set()
        default = self.table.partition_default_name()
        only_value = self.table.partition_path_only_value()
        for directory in directories:
            for path, _ in self._data_files(directory):
                yield path
            # Older writers stopped at the first null partition component.
            parent = self.table.location()
            parts = directory[len(parent) + 1:].split("/")
            for key, part in zip(self.table.partition_keys, parts):
                if part == (default if only_value else f"{key}={default}"):
                    legacy_parents.add(parent)
                    break
                parent += "/" + part

        for parent in legacy_parents:
            for path, size in self._data_files(parent):
                # A file outside a complete partition path can only be removed
                # after checking its rows. Never discard a different partition.
                reader = self.table.new_read_builder().with_projection(self.table.partition_keys).new_read()
                rows = reader.to_arrow([FormatDataSplit(path, size)])
                matches = {self.table.partition_directory(row) in directories for row in rows.to_pylist()}
                if len(matches) > 1:
                    raise ValueError(f"Cannot partially overwrite mixed partitions in {path}")
                if True in matches:
                    yield path

    def abort(self, commit_messages: List[FormatTableCommitMessage]) -> None:
        for msg in commit_messages:
            for path in msg.written_paths:
                if msg.overwrite_partition is not None and not path.rsplit("/", 1)[-1].startswith(".data-"):
                    continue
                try:
                    if self.table.file_io.exists(path):
                        self.table.file_io.delete(path, False)
                except Exception:
                    pass

    def close(self) -> None:
        pass
