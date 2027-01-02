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
from functools import lru_cache, partial

from pypaimon.execution.native.table import new_read_builder
from pypaimon.table.bucket_mode import BucketMode
from pypaimon.execution.common.schema_table import SchemaTable


@lru_cache(maxsize=1)
def _register_read_types():
    from pypaimon_rust import TableRead, TableScan
    from pypaimon.table import source
    source.TableScan.register(TableScan)
    source.TableRead.register(TableRead)


class RustTable(SchemaTable):
    """Keep PyPaimon's builders and return types over the catalog's native table."""

    def __new__(cls, *args, **kwargs):
        # Pickle allocates a table without running __init__.
        _register_read_types()
        return super().__new__(cls)

    def __init__(self, file_io, identifier, native, *, catalog_loader=None):
        self.catalog_loader = catalog_loader
        self.table_type = native.table_type()
        schema = native.schema()
        if schema.options.get('query-auth.enabled', 'false') not in ('true', 'false'):
            native = native._with_catalog(None)
        self._native = native
        self._init_from_schema(file_io, identifier, native.location(), schema)

    def _arrow_schema(self):
        return self.schema().to_arrow_schema()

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
        return self._native.schema()

    @property
    def table_schema(self):
        schema = self.schema()
        # The SDK normalizes this flag for execution. Keep the catalog spelling on the public view.
        auth = self.options.to_map().get('query-auth.enabled')
        if auth is not None:
            schema.options['query-auth.enabled'] = auth
        return schema

    def comment(self):
        return self.schema().comment

    def format(self):
        from pypaimon.table.format.format import Format
        return Format.parse(self.options.file_format())

    def copy(self, options=None, *, dynamic_options=None):
        if options is not None and dynamic_options is not None:
            raise TypeError("Specify either options or dynamic_options")
        return self._copy(options or dynamic_options or {}, resolve_time_travel=True)

    def copy_without_time_travel(self, options):
        return self._copy(options, resolve_time_travel=False)

    def _copy(self, options, *, resolve_time_travel):
        from pypaimon.execution.native.catalog.rust_catalog import _options_to_native
        from pypaimon.snapshot.time_travel_util import SNAPSHOT_SELECTION_KEYS

        pinned = self.is_snapshot_pinned() and SNAPSHOT_SELECTION_KEYS.isdisjoint(options)
        changes = _options_to_native(options, overrides=True)
        table = self._native
        native = table.copy(changes) if resolve_time_travel and not pinned else table.copy_without_time_travel(changes)
        identifier = self.identifier
        branch = native.branch()
        if branch != self.current_branch():
            identifier = copy(identifier)
            identifier.branch = branch
        view = RustTable(self.file_io, identifier, native, catalog_loader=self.catalog_loader)
        if pinned:
            view._read_snapshot = self._read_snapshot
            view._read_full_scan = self._read_full_scan
        return view

    def bucket_mode(self):
        return BucketMode.from_table(self)

    from pypaimon.execution.native import read as _read

    @property
    def _data(self):
        from pypaimon_rust import data
        return data

    @property
    def _episode_reader(self):
        from pypaimon.execution.native.read.episode_reader import EpisodeReader
        return EpisodeReader

    def _new_indexed_lookup(self, key):
        return new_read_builder(self).new_indexed_lookup(key)

    def raw_file_reader(self, columns):
        builder = new_read_builder(self)
        if columns is not None:
            builder.with_projection(columns)
        return builder.new_read().raw_files

    def list_manifests(self, snapshot, *, kind='all', limit=None):
        return self._native.list_manifests(snapshot, kind=kind, limit=limit)

    def inspect_manifest(self, name):
        return self._native.inspect_manifest(name)

    def _row_id_index(self, splits):
        from pypaimon_rust import RowIdReadIndex
        return RowIdReadIndex(splits, _convert_split=partial(self._read.read_split, self))

    def new_read_builder(self):
        from pypaimon_rust import TableType
        if self.table_type is TableType.ICEBERG_TABLE:
            raise self._unsupported("read")
        return self._read.NativeReadBuilder(self)

    def new_stream_read_builder(self):
        self._require_file_store("stream read")
        return self._read.NativeStreamReadBuilder(self)

    @property
    def _search(self):
        from pypaimon.execution.native.read import native_search_plan
        return native_search_plan

    @property
    def _search_result(self):
        from pypaimon.execution.native.read import search_result
        return search_result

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
        from pypaimon_rust.datafusion import Table
        from pypaimon.execution.native.catalog.rust_catalog import _options_to_native
        from pypaimon.execution.native.file_io import RustFileIO
        from pypaimon.common.identifier import Identifier
        from pypaimon.common.options import Options

        properties = Options(file_io_options or {})
        native = Table.from_path(str(table_path).rstrip('/'), options=_options_to_native(properties.to_map()))
        file_io = RustFileIO(native, properties)
        identifier = Identifier(*native.identifier_parts(), branch=native.branch())
        return cls(file_io, identifier, native)

    @property
    def schema_manager(self):
        return self._native.schema_manager(read_only=self.is_snapshot_pinned())

    def _blob_ref(self, descriptor, ref=None):
        from pypaimon.execution.native.read.row_iterator import native_blob_ref
        return native_blob_ref(self, descriptor, ref)

    def catalog_context(self):
        return self.catalog_loader.context() if self.catalog_loader else None

    def uuid(self):
        return self._native.uuid()

    def path_factory(self):
        self._require_file_store("physical metadata inspection")
        return self._native.path_factory()

    def snapshot_manager(self):
        self._require_file_store("snapshots")
        return self._native.snapshot_manager()

    def tag_manager(self):
        self._require_file_store("tags")
        return self._native.tag_manager()

    def consumer_manager(self):
        self._require_file_store("consumers")
        return self._native.consumer_manager()

    def changelog_manager(self):
        self._require_file_store("changelogs")
        return self._native.changelog_manager()

    def new_snapshot_commit(self):
        self._require_file_store("snapshot commits")
        if self.is_snapshot_pinned():
            raise ValueError("Cannot publish a snapshot from a pinned read view")
        return self._native.new_snapshot_commit()

    def latest_snapshot(self):
        self._require_file_store("snapshots")
        return self._native.latest_snapshot()

    def resolve_snapshot(self):
        self._require_file_store("snapshots")
        if self.is_snapshot_pinned():
            return self._read_snapshot
        return self._native.resolve_snapshot()

    def copy_with_latest_schema(self):
        self._require_file_store("schema refresh")
        native = self._native.copy_with_latest_schema()
        schema = native.schema()
        # REST clients can independently assign a creation time to the same schema.
        current = self.schema()
        if schema.id == current.id and schema.options == current.options:
            return self
        view = copy(self)
        view._native = native
        view._set_schema(schema)
        return view

    def copy_with_snapshot(self, snapshot, *, full_scan=False):
        self._require_file_store("snapshot pinning")
        view = copy(self)
        view._read_snapshot = snapshot
        view._read_full_scan = full_scan
        # Validate scan options before distributing the captured view to workers.
        new_read_builder(view)
        return view

    def create_tag(self, tag_name, snapshot_id=None, ignore_if_exists=False, time_retained=None):
        self._require_file_store("tags")
        return self._native.create_tag(tag_name, snapshot_id, ignore_if_exists, time_retained)

    def replace_tag(self, tag_name, snapshot_id=None, time_retained=None):
        self._require_file_store("tags")
        return self._native.replace_tag(tag_name, snapshot_id, time_retained)

    def rename_tag(self, old_name, new_name):
        self._require_file_store("tags")
        return self._native.rename_tag(old_name, new_name)

    def delete_tag(self, tag_name):
        self._require_file_store("tags")
        return self._native.delete_tag(tag_name)

    def get_tag(self, tag_name):
        self._require_file_store("tags")
        return self._native.get_tag(tag_name)

    def list_tags(self):
        self._require_file_store("tags")
        return self._native.list_tag_names()

    def branch_manager(self):
        self._require_file_store("branches")
        return self._native.branch_manager(pinned=self.is_snapshot_pinned())

    def rollback_to(self, target):
        self._require_file_store("rollback")
        from pypaimon_rust.datafusion import Instant
        if not isinstance(target, (int, str)):
            raise ValueError(f"Unsupported rollback target type: {type(target)}")
        instant = Instant.snapshot(target) if isinstance(target, int) else Instant.tag(target)
        return self._native.rollback_to(instant)

    def rollback_to_timestamp(self, timestamp_millis):
        self._require_file_store("rollback")
        return self._native.rollback_to_timestamp(timestamp_millis)
