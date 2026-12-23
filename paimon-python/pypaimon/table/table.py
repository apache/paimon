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

from abc import ABC, abstractmethod
from typing import Dict, List, Optional, TYPE_CHECKING, Union

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.table.sink import BatchWriteBuilder
from pypaimon.table.source import ReadBuilder

if TYPE_CHECKING:
    from pypaimon.common.file_io import FileIO
    from pypaimon.common.identifier import Identifier
    from pypaimon.manifest.reader import ManifestListReader, ManifestFileReader, IndexManifestFileReader
    from pypaimon.table.metadata_reader import TableMetadataReader
    from pypaimon.read.stream_read_builder import StreamReadBuilder
    from pypaimon.schema.data_types import DataField, RowType
    from pypaimon.schema.table_schema import TableSchema
    from pypaimon.snapshot.snapshot import Snapshot
    from pypaimon.table.source.batch_vector_search_builder import BatchVectorSearchBuilder
    from pypaimon.table.source.full_text_search_builder import FullTextSearchBuilder
    from pypaimon.table.source.hybrid_search_builder import HybridSearchBuilder
    from pypaimon.table.source.vector_search_builder import VectorSearchBuilder
    from pypaimon.tag.tag import Tag
    from pypaimon.write.write_builder import StreamWriteBuilder


class TableOptions(CoreOptions):
    """Typed table options, also accessible as a map via table.options()."""

    def __call__(self) -> Dict[str, str]:
        # Dynamic changes must go through Table.copy and its validation.
        return dict(self.options.to_map())


class Table(ABC):
    """Public table API. Use the table's factories to obtain matching readers and writers.

    Metadata such as fields and keys is exposed as Python attributes. Operations
    unavailable for a particular table type raise NotImplementedError.
    """

    identifier: "Identifier"
    file_io: "FileIO"
    fields: List["DataField"]
    field_names: List[str]
    partition_keys: List[str]
    primary_keys: List[str]
    options: TableOptions
    # A system table may expose logical keys without doing primary-key merges.
    is_primary_key_table: bool = False

    @staticmethod
    def from_path(table_path: str, file_io_options: Optional[dict] = None) -> "Table":
        """Open a Paimon table by path without a catalog."""
        from pypaimon.table.table_factory import from_path
        return from_path(table_path, file_io_options)

    def _python_execution_view(self):
        """Keep an internal operation on Python without changing its snapshot or schema."""
        from copy import copy

        view = copy(self)
        view.options = TableOptions(self.options.options.copy(), native_supported=False)
        return view

    def name(self) -> str:
        return self.identifier.get_object_name()

    def full_name(self) -> str:
        return self.identifier.get_full_name()

    def uuid(self) -> str:
        return self.full_name()

    def row_type(self) -> "RowType":
        from pypaimon.schema.data_types import RowType
        return RowType(False, self.fields)

    def schema(self) -> "TableSchema":
        """Return the catalog schema when one exists."""
        raise self._unsupported("catalog schemas")

    def comment(self) -> Optional[str]:
        return None

    def statistics(self):
        """Return table statistics if available."""
        return None

    @abstractmethod
    def location(self) -> str:
        """Return the root path of the table."""

    @abstractmethod
    def copy(self, options: dict) -> "Table":
        """Return a table with the supplied dynamic options."""

    def copy_without_time_travel(self, options: dict) -> "Table":
        """Apply overrides while keeping an already resolved schema."""
        return self.copy(options)

    def copy_with_latest_schema(self) -> "Table":
        """Refresh the write schema without changing the branch or effective options."""
        raise self._unsupported("schema refresh")

    def _unsupported(self, operation: str) -> NotImplementedError:
        return NotImplementedError("%s does not support %s." % (type(self).__name__, operation))

    def latest_snapshot(self) -> Optional["Snapshot"]:
        """Return the latest committed snapshot, or None for an empty table."""
        raise self._unsupported("snapshots")

    def snapshot(self, snapshot_id: int) -> "Snapshot":
        """Return the requested snapshot or raise ValueError if it does not exist."""
        raise self._unsupported("snapshots")

    def resolve_snapshot(self) -> Optional["Snapshot"]:
        """Resolve the configured read view, including an explicitly empty view."""
        return self.latest_snapshot()

    def is_snapshot_pinned(self) -> bool:
        """Whether the read snapshot is fixed, including an explicitly empty view."""
        return False

    def pin_read_view(self) -> "Table":
        """Resolve the snapshot and its read schema once."""
        return self.copy_with_snapshot(self.resolve_snapshot())

    def copy_with_snapshot(self, snapshot: Optional["Snapshot"]) -> "Table":
        """Pin the resolved snapshot while retaining the current read schema."""
        raise self._unsupported("snapshot pinning")

    def metadata_reader(self) -> "TableMetadataReader":
        """Access versioned schemas, retained snapshots and physical metadata."""
        raise self._unsupported("physical metadata inspection")

    def manifest_list_reader(self) -> "ManifestListReader":
        raise self._unsupported("manifest list reads")

    def manifest_file_reader(self) -> "ManifestFileReader":
        raise self._unsupported("manifest file reads")

    def index_manifest_file_reader(self) -> "IndexManifestFileReader":
        raise self._unsupported("index manifest reads")

    def rollback_to(self, target: Union[int, str]) -> None:
        """Roll back to a snapshot ID or tag name."""
        raise self._unsupported("rollback")

    def rollback_to_timestamp(self, timestamp_millis: int) -> None:
        raise self._unsupported("timestamp rollback")

    def rollback_schema(self, schema_id: int) -> None:
        raise self._unsupported("schema rollback")

    def create_tag(self, tag_name: str, snapshot_id: Optional[int] = None,
                   ignore_if_exists: bool = False, time_retained: Optional[str] = None) -> None:
        raise self._unsupported("tags")

    def rename_tag(self, old_name: str, new_name: str) -> None:
        raise self._unsupported("tags")

    def replace_tag(self, tag_name: str, snapshot_id: Optional[int] = None,
                    time_retained: Optional[str] = None) -> None:
        raise self._unsupported("tags")

    def delete_tag(self, tag_name: str) -> bool:
        raise self._unsupported("tags")

    def delete_tags(self, tag_names: str) -> None:
        for name in tag_names.split(","):
            self.delete_tag(name.strip())

    def get_tag(self, tag_name: str) -> Optional["Tag"]:
        raise self._unsupported("tags")

    def list_tags(self) -> List[str]:
        raise self._unsupported("tags")

    def create_branch(self, branch_name: str, tag_name: Optional[str] = None,
                      ignore_if_exists: bool = False) -> None:
        raise self._unsupported("branches")

    def delete_branch(self, branch_name: str) -> None:
        raise self._unsupported("branches")

    def delete_branches(self, branch_names: str) -> None:
        for name in branch_names.split(","):
            self.delete_branch(name.strip())

    def rename_branch(self, from_branch: str, to_branch: str) -> None:
        raise self._unsupported("branches")

    def list_branches(self) -> List[str]:
        raise self._unsupported("branches")

    def fast_forward(self, branch_name: str) -> None:
        raise self._unsupported("fast forward")

    def merge_branch(self, source_branch: str, target_branch: str) -> None:
        raise self._unsupported("branch merge")

    def new_expire_snapshots(self):
        raise self._unsupported("snapshot expiration")

    def new_expire_changelog(self):
        raise self._unsupported("changelog expiration")

    @abstractmethod
    def new_read_builder(self) -> ReadBuilder:
        """Return a builder for batch scans and reads."""

    def new_stream_read_builder(self) -> "StreamReadBuilder":
        raise self._unsupported("stream read")

    def new_batch_write_builder(self) -> BatchWriteBuilder:
        raise self._unsupported("batch write")

    def new_stream_write_builder(self) -> "StreamWriteBuilder":
        raise self._unsupported("stream write")

    def new_full_text_search_builder(self) -> "FullTextSearchBuilder":
        raise self._unsupported("full-text search")

    def new_vector_search_builder(self) -> "VectorSearchBuilder":
        raise self._unsupported("vector search")

    def new_hybrid_search_builder(self) -> "HybridSearchBuilder":
        raise self._unsupported("hybrid search")

    def new_batch_vector_search_builder(self) -> "BatchVectorSearchBuilder":
        raise self._unsupported("batch vector search")
