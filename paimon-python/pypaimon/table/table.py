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

    def with_overrides(self, overrides: dict) -> Dict[str, str]:
        if "type" in overrides and overrides["type"] != self.type():
            raise ValueError("Cannot change table type dynamically")
        options = {**self(), **overrides}
        return {key: value for key, value in options.items() if value is not None}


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
    is_file_store_table: bool = False

    def _init_from_schema(self, file_io, identifier, table_path, table_schema, catalog_environment, *, native):
        from pypaimon.catalog.catalog_environment import CatalogEnvironment
        from pypaimon.schema.schema_manager import SchemaManager
        self.file_io = file_io
        self.identifier = identifier
        self.table_path = table_path
        self.catalog_environment = catalog_environment or CatalogEnvironment.empty()

        self.schema_manager = SchemaManager(file_io, table_path, branch=self.current_branch())
        self._set_schema(table_schema, native)

    def _set_schema(self, table_schema, native):
        from pypaimon.common.options.options import Options
        self.table_schema = table_schema
        self.fields = table_schema.fields
        self.field_names = [field.name for field in table_schema.fields]
        self.field_dict = {field.name: field for field in self.fields}
        self.primary_keys = table_schema.primary_keys
        self.primary_keys_fields = [self.field_dict[name] for name in self.primary_keys]
        self.partition_keys = table_schema.partition_keys
        self.partition_keys_fields = [self.field_dict[name] for name in self.partition_keys]
        self.trimmed_primary_keys = [pk for pk in self.primary_keys if pk not in self.partition_keys]
        self.trimmed_primary_keys_fields = [self.field_dict[name] for name in self.trimmed_primary_keys]

        self.options = TableOptions(Options(table_schema.options), native_execution=native)
        self.cross_partition_update = self.table_schema.cross_partition_update()
        self.is_primary_key_table = bool(self.primary_keys)
        self.total_buckets = self.options.bucket()

    @staticmethod
    def _path_identifier(table_path: str) -> "Identifier":
        from pypaimon.common.identifier import DEFAULT_MAIN_BRANCH, Identifier, UNKNOWN_DATABASE
        parent, _, name = table_path.rpartition("/")
        directory = parent.rsplit("/", 1)[-1]
        database = directory[:-3] if directory.endswith(".db") else UNKNOWN_DATABASE
        # A directory component is a literal table name, even if it contains '$branch_'.
        return Identifier(database, name, branch=DEFAULT_MAIN_BRANCH)

    def current_branch(self) -> str:
        """Get the current branch name from the identifier."""
        return self.identifier.get_branch_name_or_default()

    @staticmethod
    def from_path(table_path: str, file_io_options: Optional[dict] = None) -> "Table":
        """Open a Paimon table by path without a catalog."""
        from pypaimon.table.table_factory import from_path
        return from_path(table_path, file_io_options)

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
        if self.is_file_store_table:
            return self.metadata_reader().apply_options(options, resolve_time_travel=False)
        return self.copy(options)

    def copy_with_latest_schema(self) -> "Table":
        """Refresh the write schema without changing the branch or effective options."""
        return self.metadata_reader().copy_with_latest_schema()

    def _with_snapshot_schema(self, snapshot, *, use_snapshot_layout):
        return self.metadata_reader().with_snapshot_schema(snapshot, use_snapshot_layout=use_snapshot_layout)

    def path_factory(self):
        return self.metadata_reader().path_factory()

    def _create_external_paths(self):
        return self.metadata_reader()._create_external_paths()

    def _require_file_store(self, operation):
        if not self.is_file_store_table:
            raise self._unsupported(operation)

    def _unsupported(self, operation: str) -> NotImplementedError:
        return NotImplementedError("%s does not support %s." % (type(self).__name__, operation))

    def latest_snapshot(self) -> Optional["Snapshot"]:
        """Return the latest committed snapshot, or None for an empty table."""
        raise self._unsupported("snapshots")

    def snapshot(self, snapshot_id: int) -> "Snapshot":
        """Return the requested snapshot or raise ValueError if it does not exist."""
        snapshot = self.metadata_reader().snapshot(snapshot_id)
        if snapshot is None:
            raise ValueError(f"Snapshot {snapshot_id} not found for table '{self.full_name()}'.")
        return snapshot

    def resolve_snapshot(self) -> Optional["Snapshot"]:
        """Resolve the configured read view, including an explicitly empty view."""
        return self.latest_snapshot()

    def is_snapshot_pinned(self) -> bool:
        """Whether the read snapshot is fixed, including an explicitly empty view."""
        return '_read_snapshot' in vars(self)

    def pin_read_view(self) -> "Table":
        """Capture the selected snapshot while preserving schema-only ALTERs and pinned views."""
        from pypaimon.snapshot.time_travel_util import SCAN_KEYS
        snapshot = self.resolve_snapshot()
        view = self
        if (self.is_file_store_table and snapshot is not None and not self.is_snapshot_pinned()
                and (any(key in self.table_schema.options for key in SCAN_KEYS)
                     or snapshot.schema_id is None or snapshot.schema_id > self.table_schema.id)):
            view = self._with_snapshot_schema(snapshot, use_snapshot_layout=False)
        return view.copy_with_snapshot(snapshot)

    def copy_with_snapshot(self, snapshot: Optional["Snapshot"]) -> "Table":
        """Pin the resolved snapshot while retaining the current read schema."""
        raise self._unsupported("snapshot pinning")

    def metadata_reader(self) -> "TableMetadataReader":
        """Access versioned schemas, retained snapshots and physical metadata."""
        raise self._unsupported("physical metadata inspection")

    def manifest_list_reader(self) -> "ManifestListReader":
        self._require_file_store("manifest list reads")
        from pypaimon.manifest.manifest_list_manager import ManifestListManager
        return ManifestListManager(self)

    def manifest_file_reader(self) -> "ManifestFileReader":
        self._require_file_store("manifest file reads")
        from pypaimon.manifest.manifest_file_manager import ManifestFileManager
        return ManifestFileManager(self)

    def index_manifest_file_reader(self) -> "IndexManifestFileReader":
        self._require_file_store("index manifest reads")
        from pypaimon.manifest.index_manifest_file import IndexManifestFile
        return IndexManifestFile(self)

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

    def branch_manager(self):
        raise self._unsupported("branches")

    def create_branch(self, branch_name: str, tag_name: Optional[str] = None,
                      ignore_if_exists: bool = False) -> None:
        self.branch_manager().create_branch(branch_name, tag_name, ignore_if_exists)

    def delete_branch(self, branch_name: str) -> None:
        self.branch_manager().drop_branch(branch_name)

    def delete_branches(self, branch_names: str) -> None:
        for name in branch_names.split(","):
            self.delete_branch(name.strip())

    def rename_branch(self, from_branch: str, to_branch: str) -> None:
        self.branch_manager().rename_branch(from_branch, to_branch)

    def list_branches(self) -> List[str]:
        return self.branch_manager().branches()

    def fast_forward(self, branch_name: str) -> None:
        self.branch_manager().fast_forward(branch_name)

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
        self._require_file_store("stream read")
        from pypaimon.read.stream_read_builder import StreamReadBuilder
        return StreamReadBuilder(self)

    def new_batch_write_builder(self) -> BatchWriteBuilder:
        raise self._unsupported("batch write")

    def new_stream_write_builder(self) -> "StreamWriteBuilder":
        self._require_file_store("stream write")
        from pypaimon.write.write_builder import StreamWriteBuilder
        return StreamWriteBuilder(self)

    def new_full_text_search_builder(self) -> "FullTextSearchBuilder":
        self._require_file_store("full-text search")
        from pypaimon.table.source.full_text_search_builder import FullTextSearchBuilderImpl
        return FullTextSearchBuilderImpl(self)

    def new_vector_search_builder(self) -> "VectorSearchBuilder":
        self._require_file_store("vector search")
        from pypaimon.table.source.vector_search_builder import VectorSearchBuilderImpl
        return VectorSearchBuilderImpl(self)

    def new_hybrid_search_builder(self) -> "HybridSearchBuilder":
        self._require_file_store("hybrid search")
        from pypaimon.table.source.hybrid_search_builder import HybridSearchBuilderImpl
        return HybridSearchBuilderImpl(self)

    def new_batch_vector_search_builder(self) -> "BatchVectorSearchBuilder":
        self._require_file_store("batch vector search")
        from pypaimon.table.source.batch_vector_search_builder import BatchVectorSearchBuilderImpl
        return BatchVectorSearchBuilderImpl(self)

    def new_postpone_fixed_bucket_write_builder(self):
        self._require_file_store("postponed bucket writes")
        from pypaimon.write.postpone_batch_table_write import (
            PostponeFixedBucketWriteBuilder,
        )
        return PostponeFixedBucketWriteBuilder(self)

    def create_global_index(self, index_column, index_type: str = "btree",
                            partition_filter=None, partitions=None,
                            options: Optional[dict] = None, *, extra_fields=None, execution="local",
                            concurrency=None, ray_remote_args=None) -> int:
        self._require_file_store("global index creation")
        from pypaimon.globalindex.create_global_index import create_global_index
        return create_global_index(
            self, index_column, index_type=index_type, partition_filter=partition_filter, partitions=partitions,
            options=options, extra_fields=extra_fields, execution=execution, concurrency=concurrency,
            ray_remote_args=ray_remote_args)

    def drop_global_index(self, index_column, index_type: str = "btree",
                          partition_filter=None, partitions=None,
                          dry_run: bool = False) -> int:
        self._require_file_store("global index deletion")
        from pypaimon.globalindex.drop_global_index import drop_global_index
        return drop_global_index(self, index_column, index_type=index_type, partition_filter=partition_filter,
                                 partitions=partitions, dry_run=dry_run)

    def consumer_manager(self):
        """Get the consumer manager for this table."""
        self._require_file_store("consumers")
        from pypaimon.consumer.consumer_manager import ConsumerManager
        return ConsumerManager(self.file_io, self.table_path, self.current_branch())

    def snapshot_manager(self):
        """Get the snapshot manager for this table."""
        self._require_file_store("snapshots")
        from pypaimon.snapshot.snapshot_manager import SnapshotManager
        return SnapshotManager(
            self.file_io,
            self.table_path,
            self.current_branch(),
            self.catalog_environment.snapshot_loader(),
        )

    def tag_manager(self):
        """Get the tag manager for this table."""
        self._require_file_store("tags")
        from pypaimon import TagManager
        return TagManager(self.file_io, self.table_path, self.current_branch())

    def changelog_manager(self):
        """Get the changelog manager for this table."""
        self._require_file_store("changelogs")
        from pypaimon.changelog.changelog_manager import ChangelogManager
        return ChangelogManager(self.file_io, self.table_path, self.current_branch())

    def new_snapshot_commit(self):
        """Create a new SnapshotCommit instance using the catalog environment."""
        return self.catalog_environment.snapshot_commit(self.snapshot_manager())

    def _with_schema(self, schema: "TableSchema") -> "Table":
        view = type(self)(self.file_io, self.identifier, self.location(), schema, self.catalog_environment)
        view._applied_dynamic_options = dict(getattr(self, '_applied_dynamic_options', {}))
        return view
