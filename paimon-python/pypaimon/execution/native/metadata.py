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
from pypaimon.consumer.consumer import Consumer
from pypaimon.consumer.consumer_manager import ConsumerManager
from pypaimon.schema.table_schema import TableSchema
from pypaimon.snapshot.snapshot import Snapshot
from pypaimon.snapshot.snapshot_manager import SnapshotPaths
from pypaimon.schema.schema_manager import SchemaPaths
from pypaimon.table.metadata_reader import TableMetadataReader
from pypaimon.tag.tag_manager import TagManager


def _snapshot(value):
    if value is None:
        return None
    from copy import copy
    from dataclasses import replace
    snapshot = JSON.from_json(value._to_json(), Snapshot)
    # Only the two maps are mutable. Keep an independent copy for the handle check.
    original = replace(snapshot, properties=copy(snapshot.properties), log_offsets=copy(snapshot.log_offsets))
    snapshot._source = (value, original)
    return snapshot


def _schema(value):
    return None if value is None else TableSchema.from_json(value.to_json())


class RustTableMetadata(TableMetadataReader):
    def bind_split_stats(self, splits, snapshot_id):
        """Bind retained stats by field ID without reading another manifest."""
        from pypaimon.execution.native.manifest import bind_stats
        schema = self._table.schema()
        schemas = {schema.id: schema}
        for split in splits:
            for file in split.files:
                if file.schema_id not in schemas:
                    schemas[file.schema_id] = self.schema(file.schema_id)
                bind_stats(file, schemas[file.schema_id])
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

    def get_schema(self, schema_id):
        return _schema(self._table._native_table().get_schema(schema_id, branch=self.branch))

    def latest(self):
        return _schema(self._table._native_table().latest_schema(branch=self.branch))

    def list_all(self, limit=None):
        limit = None if limit is None else max(0, limit)
        return [_schema(s) for s in self._table._native_table().list_schemas(branch=self.branch, limit=limit)]

    def earliest_creation_time(self):
        return self._table._native_table().earliest_creation_time(branch=self.branch)

    def commit_changes(self, changes):
        from pypaimon.common.identifier import Identifier
        identifier = self._table.identifier
        target = Identifier.create(identifier.get_database_name(), identifier.get_table_name(), self.branch)
        loader = self._table.catalog_environment.catalog_loader
        if loader is None:
            raise ValueError("Schema changes require a catalog-backed table")
        loader.load().alter_table(target, changes)
        return self.latest()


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
        ids = self.list_snapshot_ids()
        if limit is not None:
            ids = ids[:max(0, limit)]
        return [s for s in self.get_snapshots_batch(ids).values() if s is not None]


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
