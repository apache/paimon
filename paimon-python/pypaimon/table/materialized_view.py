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

"""Single-process, explicitly refreshed projection materializations.

This experimental API has its own versioned definition; it does not implement
Spark SQL materialized-table metadata or incremental refresh. The caller must
reserve the destination for this API and coordinate writers across machines.
"""

import hashlib
import json
import os
import stat
import tempfile
from contextlib import ExitStack, contextmanager

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from pypaimon.schema.schema import Schema
from pypaimon.snapshot.time_travel_util import TimeTravelUtil


_DEFINITION = 'python.materialized-view.definition'
_SOURCE_SNAPSHOT = 'python.materialized-view.source-snapshot'


class MaterializedView:
    """A persisted single-source projection, rebuilt in bounded Arrow batches.

    ``projection`` has the same syntax as ``ReadBuilder.with_projection``.
    ``arrays`` optionally packs named projected columns into homogeneous ARRAY
    columns; the component columns are removed from the output. ``where`` is a
    Paimon reader predicate string. No Python callable is persisted or executed.

    Full refresh replaces all destination rows in one snapshot commit, together
    with the source snapshot ID. Readers keep seeing the previous result until
    that commit succeeds. Overlapping refreshes on the same host/user are rejected. There is no
    distributed scheduler or cross-host locking protocol.
    """

    def __init__(self, catalog, identifier):
        self.catalog = catalog
        self.identifier = identifier

    @classmethod
    def create(cls, catalog, identifier, source, projection, *, where=None, arrays=None,
               source_snapshot_id=None, source_tag=None):
        """Create and populate a new materialization; never overwrite a table.

        A failed initial population can leave an empty table with its definition.
        Reopen it with ``MaterializedView(catalog, identifier)`` and refresh.
        """
        if not isinstance(source, str) or not isinstance(identifier, str):
            raise TypeError('source and identifier must be table name strings')
        if source_snapshot_id is not None and (
                isinstance(source_snapshot_id, bool)
                or not isinstance(source_snapshot_id, int) or source_snapshot_id <= 0):
            raise ValueError('source_snapshot_id must be a positive integer')
        if source_tag is not None and (not isinstance(source_tag, str) or not source_tag):
            raise ValueError('source_tag must be a nonempty string')
        if source_snapshot_id is not None and source_tag is not None:
            raise ValueError('Specify either source_snapshot_id or source_tag')
        if not isinstance(projection, dict) or not projection:
            raise ValueError('projection must be a nonempty mapping')
        if not all(isinstance(k, str) and isinstance(v, str) for k, v in projection.items()):
            raise TypeError('projection names and expressions must be strings')
        if where is not None and not isinstance(where, str):
            raise TypeError('where must be a predicate string')
        arrays = {} if arrays is None else arrays
        if not isinstance(arrays, dict):
            raise TypeError('arrays must be a mapping')
        for name, components in arrays.items():
            if (not isinstance(name, str) or name in projection
                    or not isinstance(components, list) or not components
                    or any(not isinstance(c, str) or c not in projection for c in components)):
                raise ValueError('array names must be new and components must name projected columns')
        definition = dict(version=2, source=source, projection=projection,
                          where=where, arrays=arrays)
        source_table = catalog.get_table(source)
        definition['source_identity'] = cls._source_identity(source_table)
        if source_snapshot_id is not None or source_tag is not None:
            selector = ({'scan.tag-name': source_tag} if source_tag is not None
                        else {'scan.snapshot-id': str(source_snapshot_id)})
            frozen = TimeTravelUtil.resolve_snapshot(source_table.copy(selector))
            definition['frozen'] = dict(id=frozen.id, uuid=frozen.uuid, tag=source_tag)
        # Round-trip to detach mutable caller-owned dictionaries and lists.
        encoded = json.dumps(definition)
        definition = json.loads(encoded)
        view = cls(catalog, identifier)
        with view._read_source(definition) as (reader, snapshot_id):
            schema = view._transform(pa.RecordBatch.from_arrays(
                [pa.array([], type=f.type) for f in reader.schema],
                schema=reader.schema), definition).schema
            catalog.create_table(identifier, Schema.from_pyarrow_schema(
                schema, options={'bucket': '-1', _DEFINITION: encoded}), False)
            target = catalog.get_table(identifier)
            with view._refresh_lock(target):
                view._populate(target, reader, snapshot_id, definition)
        return view

    def refresh(self):
        """Recompute from one source snapshot, keeping the old result on failure.

        Source schema changes that change the result schema are rejected. The
        source's retained snapshots must outlive the refresh. Do not mutate or
        drop/recreate source or destination tables while refreshing.
        """
        table = self.catalog.get_table(self.identifier)
        with self._refresh_lock(table):
            # Reload after acquiring the lock: an earlier refresh may have committed.
            self._refresh(self.catalog.get_table(self.identifier))

    def _refresh(self, table):
        encoded = table.table_schema.options.get(_DEFINITION)
        if encoded is None:
            raise ValueError('Table is not a Python materialized view')
        definition = json.loads(encoded)
        if definition.get('version') != 2:
            raise ValueError('Unsupported materialized-view definition version')
        with self._read_source(definition) as (reader, snapshot_id):
            self._populate(table, reader, snapshot_id, definition)

    @contextmanager
    def _read_source(self, definition):
        source = self.catalog.get_table(definition['source'])
        if source.primary_keys:
            raise ValueError('Only append and Data Evolution sources are supported')
        if self._source_identity(source) != definition['source_identity']:
            raise ValueError('Source table identity changed; create a new view')
        frozen = definition.get('frozen')
        if frozen is not None:
            # A retained tag can still resolve a snapshot removed from snapshot/.
            # Never follow a retargeted tag to a different snapshot.
            selector = ({'scan.tag-name': frozen['tag']} if frozen['tag'] is not None
                        else {'scan.snapshot-id': str(frozen['id'])})
            source = source.copy(selector)
            snapshot = TimeTravelUtil.resolve_snapshot(source)
            if snapshot.id != frozen['id'] or snapshot.uuid != frozen['uuid']:
                raise ValueError('Frozen source tag or snapshot changed; refusing refresh')
        else:
            snapshot = source.snapshot_manager().get_latest_snapshot()
            if snapshot is not None:
                source = source.copy({'scan.snapshot-id': str(snapshot.id)})
        snapshot_id = snapshot.id if snapshot is not None else None
        builder = source.new_read_builder().with_projection(definition['projection'])
        if definition['where'] is not None:
            builder.with_filter(definition['where'])
        # An empty source stays empty even if another writer commits now.
        splits = builder.new_scan().plan().splits() if snapshot is not None else []
        with builder.new_read()._to_managed_arrow_batch_reader(splits) as reader:
            yield reader, snapshot_id

    @staticmethod
    def _source_identity(table):
        identity = table.catalog_environment.uuid
        if identity is None:
            # Schema zero is retained for the table's lifetime. Fail closed if
            # it cannot be read, rather than binding a recreated table by name.
            initial = table.schema_manager.get_schema(0)
            if initial is None:
                raise ValueError('Cannot establish source table identity')
            identity = str(initial.time_millis)
        return dict(location=table.table_path, uuid=identity,
                    branch=str(table.identifier))

    @staticmethod
    @contextmanager
    def _refresh_lock(table):
        """Advisory same-host/user lock, independent of catalog object identity.

        Never unlink lock files: another process may already have the same
        inode open. This is not an object-store or distributed lease.
        """
        try:
            import fcntl
        except ImportError:
            raise NotImplementedError('Single-node refresh locking requires POSIX flock')
        directory = os.path.join(tempfile.gettempdir(), 'pypaimon-mv-' + str(os.getuid()))
        os.makedirs(directory, mode=0o700, exist_ok=True)
        info = os.lstat(directory)
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise ValueError('Refresh lock directory must be private to the current user')
        path = table.table_path
        if '://' not in path:
            path = os.path.realpath(path)
        key = hashlib.sha256(path.encode('utf-8')).hexdigest()
        descriptor = os.open(os.path.join(directory, key),
                             os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise RuntimeError('A refresh is already running for this destination')
            yield
        finally:
            os.close(descriptor)

    @staticmethod
    def _transform(batch, definition):
        arrays = definition['arrays']
        components = {c for columns in arrays.values() for c in columns}
        names = [name for name in batch.schema.names if name not in components]
        columns = [batch.column(batch.schema.get_field_index(name)) for name in names]
        for name, parts in arrays.items():
            values = [batch.column(batch.schema.get_field_index(part)) for part in parts]
            dtype = values[0].type
            if any(value.type != dtype for value in values):
                raise ValueError('Array components must have identical types')
            # Interleave columns in Arrow, preserving null elements and order.
            indices = pa.array((np.arange(batch.num_rows, dtype=np.int64)[:, None]
                                + batch.num_rows * np.arange(len(parts), dtype=np.int64)).ravel())
            flat = pc.take(pa.concat_arrays(values), indices)
            offsets = pa.array(range(0, (batch.num_rows + 1) * len(parts), len(parts)),
                               type=pa.int32())
            columns.append(pa.ListArray.from_arrays(offsets, flat))
            names.append(name)
        return pa.RecordBatch.from_arrays(columns, names=names)

    def _populate(self, table, reader, snapshot_id, definition):
        from pypaimon.schema.arrow_schema import read_arrow_schema
        expected = read_arrow_schema(table.fields)
        empty = pa.RecordBatch.from_arrays(
            [pa.array([], type=f.type) for f in reader.schema], schema=reader.schema)
        actual = self._transform(empty, definition).schema
        if not actual.equals(expected, check_metadata=False):
            raise ValueError('Materialized-view result schema changed; create a new view')
        builder = table.new_batch_write_builder().overwrite()
        with ExitStack() as resources:
            writer = builder.new_write()
            resources.callback(writer.close)
            commit = builder.new_commit()
            resources.callback(commit.close)
            for batch in reader:
                writer.write_arrow(self._transform(batch, definition))
            commit.commit(writer.prepare_commit(), snapshot_properties={
                _SOURCE_SNAPSHOT: str(snapshot_id) if snapshot_id is not None else 'empty'})
