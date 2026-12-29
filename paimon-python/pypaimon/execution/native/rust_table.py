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

from pypaimon.branch.branch_manager import BranchManager
from pypaimon.common.json_util import JSON
from pypaimon.execution.native.metadata import RustTableMetadata, _snapshot
from pypaimon.schema.table_schema import TableSchema
from pypaimon.read.read_builder import ReadBuilder
from pypaimon.table.bucket_mode import BucketMode
from pypaimon.table.table import Table
from pypaimon.tag.tag import Tag


class NativeReadBuilder(ReadBuilder):
    @staticmethod
    def row_id_index(splits):
        from pypaimon.execution.native.read.split_adapter import NativeRowIdReadIndex
        return NativeRowIdReadIndex(splits)

    @staticmethod
    def prepare_blob_read(query, names, parallelism):
        builder, scalar, blobs = query._blob_read_builder(names, as_descriptor=False)

        videos = builder.table.options.video_frame_fields().intersection(blobs)

        def materialize(batch):
            # Video columns retain frame descriptors even on a payload scan.
            bodies = {name: batch.column(index).to_pylist()
                      for name, index in blobs.items() if name not in videos}
            if videos:
                from pypaimon.multimodal.blob_read import read_payloads
                from pypaimon.utils.arrow_utils import as_array
                frames = {name: as_array(batch.column(blobs[name])) for name in videos}
                bodies.update(read_payloads(builder.table.file_io, frames, parallelism))
            return batch.select(scalar), bodies

        return builder, materialize, parallelism

    def plan_for_merge(self):
        from pypaimon.execution.native.read.plan import plan_for_merge
        return plan_for_merge(self)

    def new_merge_read(self):
        read = self.new_read()
        read._for_merge = True
        return read

    @staticmethod
    def indexed_lookup():
        from pypaimon.execution.native.read import indexed_lookup
        return indexed_lookup

    @staticmethod
    def system_table_type(table):
        from pypaimon.execution.native.read.system_table import system_table_type
        return system_table_type(table)

    @staticmethod
    def read_system_table(read, splits):
        from pypaimon.execution.native.read.system_table import read_system_table
        return read_system_table(read, splits[0]) if splits else read._empty_table()

    @staticmethod
    def frame_locator(table, snapshot, splits):
        # Core applies frame predicates directly in the snapshot scan.
        return None

    @staticmethod
    def episode_reader():
        from pypaimon.execution.native.read.episode_reader import EpisodeReader
        return EpisodeReader

    @staticmethod
    def reader_type(read):
        from pypaimon_rust import TableType
        from pypaimon.execution.native.read.table_read import NativeTableRead
        if read.table.table_type is TableType.OBJECT_TABLE:
            from pypaimon.schema.data_types import PyarrowFieldParser
            read._schema_for_read = PyarrowFieldParser.from_paimon_schema
        return NativeTableRead

    @staticmethod
    def configure_scan(scan):
        from pypaimon.execution.native.read.plan import NativeTableScan
        return NativeTableScan

    @staticmethod
    def stream_scan(scan, poll_interval_ms, prefetch_enabled, diff_threshold):
        from pypaimon.common.native_support import propagate_fork_safety_error
        try:
            from pypaimon.execution.native.read.streaming_table_scan import StreamTableScan
            return StreamTableScan(
                scan.table, predicate=scan.predicate, read_type=scan._read_type,
                poll_interval_ms=poll_interval_ms, bucket_filter=scan._bucket_filter,
                consumer_id=scan._consumer_id)
        except Exception as error:
            propagate_fork_safety_error(error)
            raise


class RustTable(Table):
    """Keep PyPaimon's builders and return types over the catalog's native table."""

    def __init__(self, file_io, identifier, table_path, table_schema, catalog_environment=None, *,
                 table_type=None, native=None):
        from pypaimon_rust import TableType

        loader = getattr(catalog_environment, 'catalog_loader', None)
        if getattr(loader, 'metastore', None) == 'hive':
            for key in ('scan.primary-branch', 'scan.fallback-branch'):
                if table_schema.options.get(key) or loader.context().options.to_map().get(key):
                    raise ValueError(f"Unsupported Hive scan option: {key}")

        self.table_type = table_type or TableType(table_schema.options.get('type', TableType.TABLE))
        if native is not None and table_schema.options.get('query-auth.enabled', 'false') not in ('true', 'false'):
            # Keep the original Python spelling while enforcing the same policy in Rust.
            native = native._with_catalog(None)
        self._native = native
        self._native_schema = (table_schema, table_schema.options.copy()) if native is not None else None
        self._file_io_identifier = identifier
        self._applied_dynamic_options = {}
        self._init_from_schema(file_io, identifier, table_path, table_schema, catalog_environment)
        if self.table_type is TableType.OBJECT_TABLE and not self.fields:
            # REST can omit the object columns. Rust supplies the fixed metadata schema.
            self._set_schema(TableSchema.from_json(self._native_table().schema_json()))

    @property
    def _table_type_name(self):
        return self.table_type.value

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
        from pypaimon.execution.native.catalog.rust_catalog import _options_to_native, schema_json
        from pypaimon.common.identifier import DEFAULT_MAIN_BRANCH, Identifier
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.snapshot.time_travel_util import SCAN_KEYS
        from pypaimon.table.simple_table import validate_simple_table_read

        if options.get('branch') is not None:
            self._require_file_store("branches")
        applied = {**self._applied_dynamic_options, **options}
        pinned = self.is_snapshot_pinned() and not any(
            key in options for key in SCAN_KEYS + CoreOptions.INCREMENTAL_SCAN_KEYS + ['scan.mode', 'branch'])
        resolve = resolve_time_travel and not pinned
        # Keep manually supplied schemas lazy until a branch or snapshot needs storage.
        schema_only = self._native is None and self.table_type in (TableType.TABLE, TableType.MATERIALIZED_TABLE)
        if schema_only and resolve:
            selectors = self.table_schema.options.keys() | options.keys()
            schema_only = 'branch' not in options and selectors.isdisjoint(SCAN_KEYS)

        native = None
        if not options or self.table_type is TableType.ICEBERG_TABLE:
            schema = self.table_schema.copy(new_options=self.options.with_overrides(options))
        elif schema_only:
            from pypaimon_rust import TableSchema as NativeSchema
            changes = _options_to_native(options, overrides=True)
            updated = NativeSchema.copy_with_options(schema_json(self.table_schema), changes)
            schema = TableSchema.from_json(updated.to_json())
        else:
            changes = _options_to_native(applied if self._native is None else options, overrides=True)
            base = self._native_table()
            native = base.copy(changes) if resolve else base.copy_without_time_travel(changes)
            schema = TableSchema.from_json(native.schema_json())
        identifier, env = self.identifier, self.catalog_environment
        if 'branch' in options:
            identifier = Identifier.create(identifier.get_database_name(), identifier.get_table_name(),
                                           branch=options['branch'] or DEFAULT_MAIN_BRANCH)
            if env.identifier is not None:
                env = env.copy(identifier)
        view = RustTable(self.file_io, identifier, self.table_path, schema, env,
                         table_type=self.table_type, native=native)
        if native is None:
            view._native = self._native
            view._native_schema = self._native_schema
        if hasattr(self, '_standalone_binding'):
            view._standalone_binding = self._standalone_binding
        view._file_io_identifier = self._file_io_identifier
        view._applied_dynamic_options = applied
        if self.table_type not in (TableType.TABLE, TableType.MATERIALIZED_TABLE):
            validate_simple_table_read(view)
        if pinned:
            self._copy_read_state(view)
        return view

    def bucket_mode(self):
        return BucketMode.from_table(self)

    _read_builder_type = NativeReadBuilder

    def new_read_builder(self):
        from pypaimon_rust import TableType
        if self.table_type is TableType.ICEBERG_TABLE:
            raise self._unsupported("read")
        return self._read_builder_type(self)

    @property
    def _search(self):
        from pypaimon.execution.native.read import native_search_plan
        return native_search_plan

    _search_result = _search

    @property
    def _temporal(self):
        from pypaimon.execution.native.read import temporal
        return temporal

    @property
    def _write(self):
        from pypaimon.execution.native.write import builder
        return builder

    def new_batch_write_builder(self):
        from pypaimon_rust import TableType
        if self.table_type is not TableType.FORMAT_TABLE:
            self._require_file_store("batch write")
        return self._write.NativeBatchWriteBuilder(self)

    @classmethod
    def from_path(cls, table_path, file_io_options=None):
        import os
        from pypaimon_rust.datafusion import Table
        from pypaimon.execution.native.catalog.rust_catalog import (
            _options_to_native, native_filesystem_path, relative_local_path)
        from pypaimon.execution.native.file_io import RustFileIO
        from pypaimon.common.identifier import Identifier
        from pypaimon.common.options import Options

        path = native_filesystem_path(str(table_path).rstrip('/'))
        if relative_local_path(path):
            path = os.path.abspath(path)
        properties = Options(file_io_options or {})
        native = Table.from_path(path, options=_options_to_native(properties.to_map()))
        file_io = RustFileIO(native, properties)
        identifier = Identifier(*native.identifier_parts(), branch=native.branch())
        return cls(file_io, identifier, path, TableSchema.from_json(native.schema_json()),
                   table_type=native.table_type(), native=native)

    @property
    def schema_manager(self):
        from pypaimon.execution.native.metadata import RustSchemaManager
        return RustSchemaManager(self)

    def _native_table(self):
        from pypaimon.execution.native.table import _native_table
        return _native_table(self)

    def _blob_ref(self, descriptor, ref=None):
        from pypaimon.execution.native.read.row_iterator import native_blob_ref
        return native_blob_ref(self, descriptor, ref)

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
        return RustTableMetadata(self)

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
        self._require_file_store("schema refresh")
        native = self._native_table().copy_with_latest_schema()
        schema = TableSchema.from_json(native.schema_json())
        # REST clients can independently assign a creation time to the same schema.
        if schema.id == self.table_schema.id and schema.options == self.table_schema.options:
            return self
        view = copy(self)
        view._native = native
        view._set_schema(schema)
        # A refresh can supply a new default for a previously removed option.
        view._applied_dynamic_options = {key: schema.options.get(key) for key in self._applied_dynamic_options}
        view._native_schema = (schema, schema.options.copy())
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
        return self._native_table().create_tag(tag_name, snapshot_id, ignore_if_exists, time_retained)

    def replace_tag(self, tag_name, snapshot_id=None, time_retained=None):
        from pypaimon.execution.native.catalog.rust_catalog import validate_tag_retention

        self._require_file_store("tags")
        validate_tag_retention(time_retained)
        return self._native_table().replace_tag(tag_name, snapshot_id, time_retained)

    def rename_tag(self, old_name, new_name):
        self._require_file_store("tags")
        return self._native_table().rename_tag(old_name, new_name)

    def delete_tag(self, tag_name):
        self._require_file_store("tags")
        return self._native_table().delete_tag(tag_name)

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
        return self._native_table().rollback_to(instant)

    def rollback_to_timestamp(self, timestamp_millis):
        self._require_file_store("rollback")
        return self._native_table().rollback_to_timestamp(timestamp_millis)


class _RustFileSystemBranchManager(BranchManager):
    def __init__(self, table):
        self._table = table

    def create_branch(self, branch_name, tag_name=None, ignore_if_exists=False):
        table = self._table._native_table()
        if ignore_if_exists and table.branch_exists(branch_name):
            return
        return table.create_branch(branch_name, tag_name)

    def drop_branch(self, branch_name):
        return self._table._native_table().drop_branch(branch_name)

    def rename_branch(self, from_branch, to_branch):
        return self._table._native_table().rename_branch(from_branch, to_branch)

    def branches(self):
        return self._table._native_table().list_branches()

    def branch_exists(self, branch_name):
        return self._table._native_table().branch_exists(branch_name)

    def fast_forward(self, branch_name):
        return self._table._native_table().fast_forward(branch_name)
