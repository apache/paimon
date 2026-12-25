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


"""Python views of a Rust table and its versioned metadata."""

from copy import copy

from pypaimon.branch.filesystem_branch_manager import FileSystemBranchManager
from pypaimon.common.json_util import JSON
from pypaimon.schema.table_schema import TableSchema
from pypaimon.snapshot.snapshot import Snapshot
from pypaimon.table.bucket_mode import BucketMode
from pypaimon.table.file_store_table import FileStoreTableMetadata
from pypaimon.table.table import Table
from pypaimon.tag.tag import Tag


def _snapshot(value):
    return None if value is None else JSON.from_json(value._to_json(), Snapshot)


def _schema(value):
    return None if value is None else TableSchema.from_json(value.to_json())


class RustTable(Table):
    """Keep PyPaimon's builders and return types over the catalog's native table."""

    def __init__(self, file_io, identifier, table_path, table_schema, catalog_environment=None, *, table_type=None):
        from pypaimon_rust import TableType
        from pypaimon.execution.native.catalog.rust_catalog import _ProcessLocalHandles

        self.table_type = table_type or TableType(table_schema.options.get('type', TableType.TABLE))
        self._native_handle = _ProcessLocalHandles()
        self._applied_dynamic_options = {}
        self._init_from_schema(file_io, identifier, table_path, table_schema, catalog_environment, native=True)
        if self.table_type is TableType.OBJECT_TABLE and not self.fields:
            # REST can omit the object columns. Rust supplies the fixed metadata schema.
            self._set_schema(TableSchema.from_json(self._native_table().schema_json()), native=True)

    def _require_file_store(self, operation):
        from pypaimon_rust import TableType
        if self.table_type not in (TableType.TABLE, TableType.MATERIALIZED_TABLE):
            raise self._unsupported(operation)

    def location(self):
        return self.table_path

    def schema(self):
        return self.table_schema

    def comment(self):
        return self.table_schema.comment

    def validate_write_columns(self, names):
        from pypaimon_rust import TableType
        if self.table_type is not TableType.FORMAT_TABLE:
            return
        if len(names) != len(self.field_names) or set(names) != set(self.field_names):
            raise ValueError(f"Format table write schema mismatch: expected {self.field_names}, got {names}")

    def format(self):
        from pypaimon.table.format.format_table import Format
        return Format.parse(self.options.file_format())

    def copy(self, options=None, *, dynamic_options=None):
        if options is not None and dynamic_options is not None:
            raise TypeError("Specify either options or dynamic_options")
        return self._copy(options or dynamic_options or {}, resolve_time_travel=True)

    def copy_without_time_travel(self, options):
        return self._copy(options, resolve_time_travel=False)

    def _copy(self, options, *, resolve_time_travel):
        from pypaimon_rust import TableType
        from pypaimon.execution.native.table import _native_table, copy_native_table
        from pypaimon.common.identifier import DEFAULT_MAIN_BRANCH, Identifier
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.snapshot.time_travel_util import SCAN_KEYS
        from pypaimon.table.simple_table import validate_simple_table_read

        if options.get('branch') is not None:
            self._require_file_store("branches")
        applied = {**self._applied_dynamic_options, **options}
        pinned = self.is_snapshot_pinned() and not any(
            key in options for key in SCAN_KEYS + CoreOptions.INCREMENTAL_SCAN_KEYS + ['scan.mode', 'branch'])
        native = None
        if self.table_type is TableType.ICEBERG_TABLE:
            schema = self.table_schema.copy(new_options=self.options.with_overrides(options))
        else:
            schema, native = copy_native_table(self, options, applied, resolve=resolve_time_travel and not pinned)
        identifier, env = self.identifier, self.catalog_environment
        if 'branch' in options:
            identifier = Identifier.create(identifier.get_database_name(), identifier.get_table_name(),
                                           branch=options['branch'] or DEFAULT_MAIN_BRANCH)
            if env.identifier is not None:
                env = env.copy(identifier)
        view = RustTable(self.file_io, identifier, self.table_path, schema, env, table_type=self.table_type)
        view._applied_dynamic_options = applied
        if self.table_type not in (TableType.TABLE, TableType.MATERIALIZED_TABLE):
            validate_simple_table_read(view)
        if not options:
            view._native_handle = self._native_handle
        elif native is not None:
            _native_table(view, resolved=native)
        if pinned:
            self._copy_read_state(view)
        return view

    def bucket_mode(self):
        return BucketMode.from_table(self)

    def new_read_builder(self):
        from pypaimon_rust import TableType
        from pypaimon.read.read_builder import ReadBuilder
        if self.table_type is TableType.ICEBERG_TABLE:
            raise self._unsupported("read")
        return ReadBuilder(self)

    def new_batch_write_builder(self):
        from pypaimon_rust import TableType
        from pypaimon.write.write_builder import BatchWriteBuilder
        if self.table_type is not TableType.FORMAT_TABLE:
            self._require_file_store("batch write")
        return BatchWriteBuilder(self)

    @classmethod
    def from_path(cls, table_path, file_io_options=None):
        import os
        from pypaimon_rust.datafusion import Table
        from pypaimon.execution.native.catalog.rust_catalog import (
            _options_to_native, native_filesystem_path, relative_local_path)
        from pypaimon.common.file_io import FileIO
        from pypaimon.common.identifier import Identifier
        from pypaimon.common.options import Options
        from pypaimon.execution.native.table import retain_storage_table

        path = native_filesystem_path(str(table_path).rstrip('/'))
        if relative_local_path(path):
            path = os.path.abspath(path)
        file_io = FileIO.get(path, Options(file_io_options or {}))
        options = _options_to_native(file_io.properties.to_map())
        native = Table.from_path(path, options=options)
        identifier = Identifier(*native.identifier_parts(), branch=native.branch())
        table = cls(file_io, identifier, path, TableSchema.from_json(native.schema_json()),
                    table_type=native.table_type())
        retain_storage_table(table, native, options=options)
        return table

    def _native_table(self):
        from pypaimon.execution.native.table import _native_table
        return _native_table(self)

    def _open_blob(self, descriptor):
        return self._native_table().open_blob(descriptor.serialize())

    def _read_blob_ranges(self, ranges, parallelism):
        from pypaimon.execution.native.read.blob_batch import read_descriptors
        from pypaimon.table.row.blob import BlobDescriptor
        descriptors = [None if r is None or None in r else BlobDescriptor(*r).serialize() for r in ranges]
        return read_descriptors(self, descriptors, parallelism)

    def uuid(self):
        return self.catalog_environment.uuid or self._native_table().uuid()

    def manifest_list_reader(self):
        from pypaimon.execution.native.manifest import ManifestLists
        self._require_file_store("manifest list reads")
        return ManifestLists(self)

    def manifest_file_reader(self):
        from pypaimon.execution.native.manifest import Manifests
        self._require_file_store("manifest file reads")
        return Manifests(self)

    def index_manifest_file_reader(self):
        from pypaimon.execution.native.manifest import IndexManifests
        self._require_file_store("index manifest reads")
        return IndexManifests(self)

    def metadata_reader(self):
        self._require_file_store("physical metadata inspection")
        return _RustMetadataReader(self)

    def latest_snapshot(self):
        self._require_file_store("snapshots")
        return _snapshot(self._native_table().latest_snapshot())

    def _travel_to_snapshot(self, options):
        from pypaimon.snapshot.time_travel_util import SCAN_KEYS
        selectors = {key: str(value) for key, value in options.to_map().items() if key in SCAN_KEYS}
        if selectors:
            return _snapshot(self._native_table().snapshot_for_scan(selectors))

    def resolve_snapshot(self):
        if self.is_snapshot_pinned():
            return self._read_snapshot
        return self._travel_to_snapshot(self.options.options) or self.latest_snapshot()

    def copy_with_latest_schema(self):
        from pypaimon.execution.native.catalog.rust_catalog import _ProcessLocalHandles
        from pypaimon.execution.native.table import _native_table

        self._require_file_store("schema refresh")
        native = self._native_table().copy_with_latest_schema()
        schema = TableSchema.from_json(native.schema_json())
        # REST clients can independently assign a creation time to the same schema.
        if schema.id == self.table_schema.id and schema.options == self.table_schema.options:
            return self
        view = copy(self)
        view._native_handle = _ProcessLocalHandles()
        view._set_schema(schema, native=True)
        # A refresh can supply a new default for a previously removed option.
        view._applied_dynamic_options = {key: schema.options.get(key) for key in self._applied_dynamic_options}
        _native_table(view, resolved=native)
        return view

    def copy_with_snapshot(self, snapshot):
        self._require_file_store("snapshot pinning")
        from pypaimon.execution.native.read.builder import _native_read_builder
        view = copy(self)
        view._read_snapshot = snapshot
        view._read_full_scan = False
        _native_read_builder(view)  # Validate the original scan options before distribution.
        return view

    def _copy_read_state(self, view):
        view._read_snapshot = self._read_snapshot
        if '_native_read_snapshot' in vars(self):
            view._native_read_snapshot = self._native_read_snapshot
        view._read_full_scan = getattr(self, '_read_full_scan', False)

    def _copy_with_snapshot(self, snapshot):
        # Explicit metadata reads select the complete state without rewriting options.
        view = self.copy_with_snapshot(snapshot)
        view._read_full_scan = True
        return view

    def create_tag(self, tag_name, snapshot_id=None, ignore_if_exists=False, time_retained=None):
        from pypaimon.execution.native.catalog.rust_catalog import validate_tag_retention

        self._require_file_store("tags")
        validate_tag_retention(time_retained)
        return _table_call(self._native_table().create_tag, tag_name, snapshot_id, ignore_if_exists, time_retained)

    def replace_tag(self, tag_name, snapshot_id=None, time_retained=None):
        from pypaimon.execution.native.catalog.rust_catalog import validate_tag_retention

        self._require_file_store("tags")
        validate_tag_retention(time_retained)
        return _table_call(self._native_table().replace_tag, tag_name, snapshot_id, time_retained)

    def rename_tag(self, old_name, new_name):
        self._require_file_store("tags")
        return _table_call(self._native_table().rename_tag, old_name, new_name)

    def delete_tag(self, tag_name):
        self._require_file_store("tags")
        return _table_call(self._native_table().delete_tag, tag_name)

    def get_tag(self, tag_name):
        self._require_file_store("tags")
        tag = self._native_table().get_tag_json(tag_name)
        return None if tag is None else JSON.from_json(tag, Tag)

    def list_tags(self):
        self._require_file_store("tags")
        return self._native_table().list_tag_names()

    def branch_manager(self):
        self._require_file_store("branches")
        if self.catalog_environment.supports_version_management and self.catalog_environment.catalog_loader:
            from pypaimon.branch.catalog_branch_manager import CatalogBranchManager
            return CatalogBranchManager(self.catalog_environment.catalog_loader, self.identifier)
        return _RustFileSystemBranchManager(self)

    def rollback_to(self, target):
        self._require_file_store("rollback")
        from pypaimon_rust.datafusion import Instant
        if not isinstance(target, (int, str)):
            raise ValueError(f"Unsupported rollback target type: {type(target)}")
        instant = Instant.snapshot(target) if isinstance(target, int) else Instant.tag(target)
        try:
            return _table_call(self._native_table().rollback_to, instant)
        except Exception as exc:
            if not self.catalog_environment.supports_version_management:
                raise
            raise RuntimeError(f"Failed to rollback table {self.identifier}: {exc}") from exc

    def rollback_to_timestamp(self, timestamp_millis):
        self._require_file_store("rollback")
        return _table_call(self._native_table().rollback_to_timestamp, timestamp_millis)


class _RustFileSystemBranchManager(FileSystemBranchManager):
    def __init__(self, table):
        super().__init__(table.file_io, table.table_path, table.snapshot_manager(), table.tag_manager(),
                         table.schema_manager, table.current_branch())
        self._table = table

    def create_branch(self, branch_name, tag_name=None, ignore_if_exists=False):
        table = self._table._native_table()
        if ignore_if_exists and table.branch_exists(branch_name):
            return
        return _table_call(table.create_branch, branch_name, tag_name)

    def drop_branch(self, branch_name):
        return _table_call(self._table._native_table().drop_branch, branch_name)

    def rename_branch(self, from_branch, to_branch):
        return _table_call(self._table._native_table().rename_branch, from_branch, to_branch)

    def branches(self):
        return self._table._native_table().list_branches()

    def branch_exists(self, branch_name):
        return self._table._native_table().branch_exists(branch_name)

    def fast_forward(self, branch_name):
        return _table_call(self._table._native_table().fast_forward, branch_name)


class _RustMetadataReader(FileStoreTableMetadata):
    def snapshot_manager(self):
        from pypaimon.execution.native.metadata import RustSnapshotManager
        return RustSnapshotManager(self._table)

    def tag_manager(self):
        from pypaimon.execution.native.metadata import RustTagManager
        return RustTagManager(self._table)

    def consumer_manager(self):
        from pypaimon.execution.native.metadata import RustConsumerManager
        return RustConsumerManager(self._table)

    def changelog_manager(self):
        from pypaimon.execution.native.metadata import RustChangelogManager
        return RustChangelogManager(self._table)

    def schema(self, schema_id):
        return _schema(self._table._native_table().get_schema(schema_id))

    def latest_schema(self):
        return _schema(self._table._native_table().latest_schema())

    def list_schemas(self, limit=None):
        table = self._table._native_table()
        if limit is None:
            return [_schema(schema) for schema in table.list_schemas()]
        schemas = (table.get_schema(i) for i in table.list_schema_ids()[:max(0, limit)])
        return [_schema(s) for s in schemas if s is not None]

    def snapshot(self, snapshot_id):
        return _snapshot(self._table._native_table().snapshots_by_id([snapshot_id])[0])

    def list_snapshots(self, limit=None):
        return self.snapshot_manager().list_snapshots(limit)


def _table_call(method, *args, **kwargs):
    from pypaimon_rust.datafusion import CatalogError
    try:
        return method(*args, **kwargs)
    except CatalogError as err:
        if err.resource_type == 'TAG':
            if err.code == 404 and method.__name__ == 'rollback_to':
                raise ValueError(f"Rollback tag '{err.resource_name}' doesn't exist.") from err
            reason = "doesn't exist" if err.code == 404 else "already exists"
            raise ValueError(f"Tag '{err.resource_name}' {reason}.") from err
        if err.resource_type == 'BRANCH' and err.code in (404, 409):
            reason = "doesn't exist" if err.code == 404 else "already exists"
            raise ValueError(f"Branch name '{err.resource_name}' {reason}.") from err
        if err.resource_type == 'SNAPSHOT':
            if method.__name__ == 'rollback_to':
                raise ValueError(f"Rollback snapshot '{err.resource_name}' doesn't exist.") from err
            raise ValueError(f"Snapshot id '{err.resource_name}' doesn't exist.") from err
        if err.code == 400:
            raise ValueError(err.message) from err
        raise
