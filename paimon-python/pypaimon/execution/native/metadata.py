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


"""Expose the metadata managers of the current native table and branch."""

from pypaimon.execution.native.catalog.rust_catalog import validate_tag_retention
from pypaimon.changelog.changelog import Changelog
from pypaimon.changelog.changelog_manager import ChangelogManager
from pypaimon.common.json_util import JSON
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.consumer.consumer import Consumer
from pypaimon.consumer.consumer_manager import ConsumerManager
from pypaimon.schema.table_schema import TableSchema
from pypaimon.snapshot.snapshot_commit import SnapshotCommit
from pypaimon.snapshot.snapshot import Snapshot
from pypaimon.snapshot.snapshot_manager import SnapshotPaths
from pypaimon.schema.schema_manager import SchemaPaths
from pypaimon.table.metadata_reader import TableMetadataReader
from pypaimon.tag.tag_manager import TagManager
from pypaimon.utils.file_store_path_factory import TablePaths
from pypaimon.utils.path import to_file_io_path


def _snapshot(value):
    if value is None:
        return None
    from copy import deepcopy
    snapshot = JSON.from_json(value._to_json(), Snapshot)
    # Nested refresh state belongs to the caller just like properties and log offsets.
    snapshot._source = (value, deepcopy(snapshot))
    return snapshot


def _schema(value):
    return None if value is None else TableSchema.from_json(value.to_json())


class _SnapshotCommit(SnapshotCommit):
    def __init__(self, native):
        self._native = native

    def commit(self, base_snapshot_uuid, snapshot, statistics):
        from pypaimon.execution.native.catalog.rust_catalog import json_array
        return self._native.commit_snapshot(base_snapshot_uuid, _native_snapshot(snapshot), json_array(statistics))

    def close(self):
        # The table owns the catalog and FileIO.
        pass


class RustTablePaths(TablePaths):
    def __init__(self, table):
        options = table.options
        super().__init__(str(table.table_path), table.partition_keys,
                         options.get(CoreOptions.PARTITION_DEFAULT_NAME),
                         options.get(CoreOptions.DATA_FILE_PATH_DIRECTORY),
                         options.get(CoreOptions.INDEX_FILE_IN_DATA_FILE_DIR))
        self._table = table

    def _partition_bytes(self, partition):
        from pypaimon.table.row.generic_row import GenericRow, GenericRowSerializer
        fields = self._table.partition_keys_fields
        if len(fields) != len(partition):
            raise ValueError("partition arity does not match partition fields")
        return GenericRowSerializer.to_bytes(GenericRow(list(partition), fields))

    def _canonical_relative_bucket_path(self, partition, bucket):
        return self._table._native_table().bucket_path(self._partition_bytes(partition), bucket, relative=True)

    def bucket_path(self, partition, bucket, canonical_partition=False):
        if not canonical_partition:
            return super().bucket_path(partition, bucket)
        path = self._table._native_table().bucket_path(self._partition_bytes(partition), bucket)
        return to_file_io_path(path) if self.data_file_path_directory is not None else path


class RustTableMetadata(TableMetadataReader):
    def _new_path_factory(self):
        return RustTablePaths(self._table)

    def partition_spec(self, partition):
        from pypaimon.table.row.generic_row import GenericRowSerializer
        return dict(self._table._native_table().partition_spec(GenericRowSerializer.to_bytes(partition)))

    def data_file_path(self, entry):
        return entry.file.external_path or entry.file.logical_path or entry.file.file_path

    def load_system_table(self, name):
        from pypaimon.execution.native.read.system_table import RustSystemTable
        return RustSystemTable(self._table, name)

    def new_snapshot_commit(self):
        if self._table.is_snapshot_pinned():
            raise ValueError("Cannot commit through a pinned snapshot")
        return _SnapshotCommit(self._table._native_table())

    def bind_split_stats(self, splits, snapshot_id):
        """Bind retained stats by field ID without reading another manifest."""
        from pypaimon.execution.native.manifest import bind_file_stats
        bind_file_stats(self._table, (file for split in splits for file in split.files))
        return ()

    def snapshot_manager(self):
        return RustSnapshotManager(self._table)

    def tag_manager(self):
        return RustTagManager(self._table)

    def consumer_manager(self):
        return RustConsumerManager(self._table)

    def changelog_manager(self):
        return RustChangelogManager(self._table)


class RustSchemaManager(SchemaPaths):
    def __init__(self, table, branch=None):
        super().__init__(table.file_io, table.table_path, branch or table.current_branch())
        self._table = table

    def copy_with_branch(self, branch_name):
        return RustSchemaManager(self._table, branch_name or 'main')

    def _manager(self):
        manager = self._table._native_table().schema_manager()
        return manager if self.branch == self._table.current_branch() else manager.copy_with_branch(self.branch)

    def get_schema(self, schema_id):
        return _schema(self._manager().schema(schema_id))

    def latest(self):
        return _schema(self._manager().latest())

    def list_all(self, limit=None):
        return [_schema(s) for s in self._manager().list_all(None if limit is None else max(0, limit))]

    def earliest_creation_time(self):
        return self._manager().earliest_creation_time()

    def commit_changes(self, changes):
        from pypaimon.execution.native.catalog.rust_catalog import json_array
        if self._table.is_snapshot_pinned():
            raise ValueError("Cannot change schema through a historical table")
        return _schema(self._manager().commit_changes(json_array(changes)))


class RustSnapshotManager(SnapshotPaths):
    def __init__(self, table, branch=None):
        super().__init__(table.file_io, table.table_path, branch or table.current_branch())
        self._table = table

    def copy_with_branch(self, branch_name):
        return RustSnapshotManager(self._table, branch_name or 'main')

    def get_latest_snapshot(self):
        return _snapshot(self._table._native_table().latest_snapshot(branch=self.branch))

    def read_latest_file(self, max_retries=5):
        latest = self.get_latest_snapshot()
        if latest is None:
            raise RuntimeError(f"No snapshot content found in {self.snapshot_dir}")
        return str(latest.id)

    def try_get_earliest_snapshot(self, stop_snapshot_id=None):
        return _snapshot(self._table._native_table().earliest_snapshot(
            branch=self.branch, stop_id=stop_snapshot_id))

    def earlier_or_equal_time_mills(self, timestamp):
        return _snapshot(self._table._native_table().earlier_or_equal_time_millis(timestamp, branch=self.branch))

    def earlier_than_time_mills(self, timestamp):
        return self._table._native_table().earlier_than_time_millis(timestamp, branch=self.branch)

    def later_or_equal_watermark(self, watermark):
        return _snapshot(self._table._native_table().later_or_equal_watermark(watermark, branch=self.branch))

    def list_snapshot_ids(self):
        return self._table._native_table().list_snapshot_ids(branch=self.branch)

    def get_snapshot_by_id(self, snapshot_id):
        return _snapshot(self._table._native_table().snapshots_by_id([snapshot_id], branch=self.branch)[0])

    def get_snapshots_batch(self, snapshot_ids, max_workers=4):
        snapshots = self._table._native_table().snapshots_by_id(
            snapshot_ids, branch=self.branch, max_workers=max_workers)
        return {key: _snapshot(value) for key, value in zip(snapshot_ids, snapshots)}

    def list_snapshots(self, limit=None):
        snapshots = self._table._native_table().list_snapshots(
            branch=self.branch, ascending=True, limit=None if limit is None else max(0, limit))
        return [_snapshot(s) for s in snapshots]


def _native_snapshot(snapshot):
    if snapshot is None:
        return None
    if '_source' in vars(snapshot):
        native, original = snapshot._source
        if original == snapshot:
            return native
    from pypaimon_rust.datafusion import Snapshot
    return Snapshot._from_json(JSON.to_json(snapshot))


class RustTagManager(TagManager):
    def __init__(self, table):
        super().__init__(table.file_io, table.table_path, table.current_branch())
        self._table = table

    def get(self, tag_name):
        return self._table.get_tag(tag_name)

    def tag_exists(self, tag_name):
        return self._table._native_table().tag_exists(tag_name)

    def list_tags(self):
        return self._table.list_tags()

    def create_tag(self, snapshot, tag_name, ignore_if_exists=False, time_retained=None):
        validate_tag_retention(time_retained)
        return self._table._native_table().create_tag(
            tag_name, snapshot=_native_snapshot(snapshot), ignore_if_exists=ignore_if_exists,
            time_retained=time_retained)

    def replace_tag(self, snapshot, tag_name, time_retained=None):
        validate_tag_retention(time_retained)
        return self._table._native_table().replace_tag(
            tag_name, snapshot=_native_snapshot(snapshot), time_retained=time_retained)

    def rename_tag(self, old_name, new_name):
        return self._table.rename_tag(old_name, new_name)

    def delete_tag(self, tag_name):
        return self._table.delete_tag(tag_name)


class RustConsumerManager(ConsumerManager):
    def __init__(self, table, branch=None):
        super().__init__(table.file_io, table.table_path, branch or table.current_branch())
        self._table = table

    def with_branch(self, branch):
        return RustConsumerManager(self._table, branch or 'main')

    def _manager(self):
        return self._table._native_table().consumer_manager(branch=self._branch)

    def consumer(self, consumer_id):
        value = self._manager().get(consumer_id)
        return None if value is None else Consumer(value)

    def reset_consumer(self, consumer_id, consumer):
        self._manager().reset(consumer_id, consumer.next_snapshot)

    def delete_consumer(self, consumer_id):
        self._manager().delete(consumer_id)

    def min_next_snapshot(self):
        return self._manager().min_next_snapshot()

    def expire(self, expire_datetime):
        self._manager().expire(int(expire_datetime.timestamp() * 1000))

    def list_all_ids(self):
        return self._manager().list_all_ids()

    def consumers(self):
        return self._manager().list_all()

    def clear_consumers(self, including_pattern, excluding_pattern=None):
        self._manager().clear(including_pattern, excluding_pattern)


class RustChangelogManager(ChangelogManager):
    def __init__(self, table):
        super().__init__(table.file_io, table.table_path, table.current_branch())
        self._table = table

    def _manager(self):
        return self._table._native_table().changelog_manager()

    def latest_long_lived_changelog_id(self):
        return self._manager().latest_id()

    def earliest_long_lived_changelog_id(self):
        return self._manager().earliest_id()

    def long_lived_changelog_exists(self, snapshot_id):
        return self._manager().exists(snapshot_id)

    def try_get_changelog(self, snapshot_id):
        value = self._manager().get(snapshot_id)
        if value is None:
            raise FileNotFoundError(self.long_lived_changelog_path(snapshot_id))
        return JSON.from_json(value._to_json(), Changelog)

    def changelog(self, snapshot_id):
        try:
            return self.try_get_changelog(snapshot_id)
        except FileNotFoundError as exc:
            raise RuntimeError(f"Failed to read changelog from path {exc}") from exc

    long_lived_changelog = changelog

    def commit_changelog(self, changelog, changelog_id):
        self._manager().commit(changelog_id, _native_snapshot(changelog))

    def list_changelog_ids(self):
        return self._manager().list_ids()

    def safely_get_all_changelogs(self):
        return [JSON.from_json(value._to_json(), Changelog) for value in self._manager().list_all()]

    def commit_long_lived_changelog_latest_hint(self, snapshot_id):
        self._manager().set_latest_hint(snapshot_id)

    def commit_long_lived_changelog_earliest_hint(self, snapshot_id):
        self._manager().set_earliest_hint(snapshot_id)

    def delete_latest_hint(self):
        self._manager().set_latest_hint(None)

    def delete_earliest_hint(self):
        self._manager().set_earliest_hint(None)
