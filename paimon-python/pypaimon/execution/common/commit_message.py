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

"""Mutable file-store increments for Python writers and explicit native imports."""

from dataclasses import dataclass, field
from typing import List, Tuple, Optional, TYPE_CHECKING

from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.table.sink import BatchCommitMessage, WrittenFile

if TYPE_CHECKING:
    from pypaimon.execution.python.manifest.index_manifest_entry import IndexManifestEntry


# Java CommitMessageSerializer body version, supplied separately from the bytes.
VERSION = 14


@dataclass
class CommitMessage(BatchCommitMessage):
    partition: Tuple
    bucket: int
    new_files: List[DataFileMeta]
    check_from_snapshot: Optional[int] = None
    deleted_files: List[DataFileMeta] = field(default_factory=list)
    index_adds: List['IndexManifestEntry'] = field(default_factory=list)
    index_deletes: List['IndexManifestEntry'] = field(default_factory=list)
    changelog_files: List[DataFileMeta] = field(default_factory=list)
    total_buckets: Optional[int] = None
    # Java CommitMessageImpl keeps compaction changes separate from data changes.
    compact_before: List[DataFileMeta] = field(default_factory=list)
    compact_after: List[DataFileMeta] = field(default_factory=list)
    compact_changelog_files: List[DataFileMeta] = field(default_factory=list)
    compact_index_adds: List['IndexManifestEntry'] = field(default_factory=list)
    compact_index_deletes: List['IndexManifestEntry'] = field(default_factory=list)

    def added_index_count(self):
        return len(self.index_adds)

    def deleted_index_count(self):
        return len(self.index_deletes)

    def new_files_row_count(self):
        return sum(f.row_count for f in self.new_files
                   if not DataFileMeta.is_blob_file(f.file_name) and not DataFileMeta.is_vector_file(f.file_name))

    def written_files(self) -> List[WrittenFile]:
        return [WrittenFile(f.file_name, f.row_count, f.file_size) for f in self.new_files]

    def is_empty(self):
        return (
            not self.new_files
            and not self.deleted_files
            and not self.index_adds
            and not self.index_deletes
            and not self.changelog_files
            and not self.compact_before
            and not self.compact_after
            and not self.compact_changelog_files
            and not self.compact_index_adds
            and not self.compact_index_deletes
        )
