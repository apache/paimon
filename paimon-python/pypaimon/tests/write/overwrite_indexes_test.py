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

"""Overwrite retires matching index metadata without deleting historical files."""

import json
from contextlib import contextmanager
from copy import deepcopy
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon.execution.python.manifest.index_manifest_file import IndexManifestFile
from pypaimon import Schema
from pypaimon.tests.commit_utils import python_messages
from pypaimon.execution.native.rust_table import RustTable
from pypaimon.globalindex.create_global_index import GlobalIndexBuilder
from pypaimon.globalindex.drop_global_index import GlobalIndexDropper
from pypaimon.tests.write.commit_semantics_test import _publication


_SCHEMA = pa.schema([('id', pa.int64()), ('pt', pa.string()), ('region', pa.string())])
_ROWS = [dict(id=1, pt='a', region='us'), dict(id=2, pt='a', region='us'),
         dict(id=3, pt='b', region='eu'), dict(id=4, pt='b', region='eu')]


def _write(table, rows):
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.Table.from_pylist(rows, schema=_SCHEMA))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()


def _indexed_table(catalog, index_type):
    options = {
        'bucket': '-1', 'dynamic-bucket.target-row-num': '100',
        'dynamic-partition-overwrite': 'false',
        'commit.min-retry-wait': '0 ms', 'commit.max-retry-wait': '0 ms',
    }
    if index_type != 'HASH':
        options.update({'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true',
                        'deletion-vectors.enabled': 'true' if index_type == 'DELETION_VECTORS' else 'false'})
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        _SCHEMA, partition_keys=['pt', 'region'],
        primary_keys=['id', 'pt', 'region'] if index_type == 'HASH' else [], options=options), False)
    table = catalog.get_table('default.t')
    if index_type == 'DELETION_VECTORS':
        # The concurrent writer deletes row ID 1 in partition a. Partition flush order is unspecified.
        _write(table, _ROWS[:2])
        _write(table, _ROWS[2:])
        _delete(table, [0, 2])
    else:
        _write(table, _ROWS)
    if index_type == 'btree':
        assert table.create_global_index('id') == 2
    entries = IndexManifestFile(table).read_snapshot(table.latest_snapshot())
    assert {entry.index_file.index_type for entry in entries} == {index_type}
    assert {entry.partition.values[0] for entry in entries} == {'a', 'b'}
    return table


def _delete(table, row_ids):
    builder = table.new_batch_write_builder()
    commit = builder.new_commit()
    try:
        commit.commit(builder.new_update().delete_by_row_id(row_ids))
    finally:
        commit.close()


def _rows(table, snapshot=None):
    if snapshot is not None:
        table = table.copy_with_snapshot(snapshot, full_scan=True)
    builder = table.new_read_builder()
    return builder.new_read().to_arrow(builder.new_scan().plan().splits()).sort_by('id').to_pylist()


def _index_paths(table, entries):
    factory = table.path_factory()
    return [entry.index_file.external_path or (
        factory.bucket_index_path(tuple(entry.partition.values), entry.bucket, entry.index_file)
        if entry.index_file.index_type in ('HASH', 'DELETION_VECTORS') else
        factory.index_file_path(entry.index_file)) for entry in entries]


@contextmanager
def _native_only(commit):
    if not isinstance(commit.table, RustTable):
        yield
        return
    from pypaimon.execution.python.write.table_commit import create_python_commit

    def create_for_owner(owner):
        if owner is commit:
            raise AssertionError('Python fallback')
        # The mock REST server can concurrently commit through its own Python
        # storage table. Guard only the client's selected execution backend.
        return create_python_commit(owner)

    assert commit._execution is None
    with patch('pypaimon.execution.python.write.table_commit.create_python_commit', side_effect=create_for_owner):
        yield


@pytest.mark.parametrize('index_type', ['HASH', 'DELETION_VECTORS', 'btree'])
@pytest.mark.parametrize('operation', ['truncate-table', 'truncate-partitions', 'overwrite'])
def test_overwrite_retires_only_matching_index_metadata(rest_catalog, index_type, operation):
    catalog, _ = rest_catalog
    table = _indexed_table(catalog, index_type)
    before = table.snapshot_manager().get_latest_snapshot()
    original_rows = _rows(table)
    original_indexes = IndexManifestFile(table).read_snapshot(before)
    paths = _index_paths(table, original_indexes)
    builder = table.new_batch_write_builder()
    if operation == 'overwrite':
        builder.overwrite({'pt': 'a'})
    commit = builder.new_commit()
    writer = None
    try:
        with _native_only(commit):
            if operation == 'truncate-table':
                commit.truncate_table()
            elif operation == 'truncate-partitions':
                commit.truncate_partitions([{'pt': 'a'}])
            else:
                writer = builder.new_write()
                writer.write_arrow(pa.Table.from_pylist([dict(id=10, pt='a', region='us')], schema=_SCHEMA))
                commit.commit(writer.prepare_commit())
        latest = table.snapshot_manager().get_latest_snapshot()
        remaining = IndexManifestFile(table).read_snapshot(latest)
        old_names = {entry.index_file.file_name for entry in original_indexes if entry.partition.values[0] == 'a'}
        assert not old_names.intersection(entry.index_file.file_name for entry in remaining)
        if operation == 'truncate-table':
            assert latest.index_manifest is None
            expected = []
        else:
            retained_names = {entry.index_file.file_name for entry in remaining if entry.partition.values[0] == 'b'}
            assert retained_names == {entry.index_file.file_name for entry in original_indexes
                                      if entry.partition.values[0] == 'b'}
            expected = [row for row in original_rows if row['pt'] == 'b']
            if operation == 'overwrite':
                expected = [dict(id=10, pt='a', region='us')] + expected
        assert _rows(table) == sorted(expected, key=lambda row: row['id'])
        assert _rows(table, before) == original_rows
        assert all(table.file_io.exists(path) for path in paths)
        assert table.file_io.exists(table.table_path.rstrip('/') + '/manifest/' + before.index_manifest)
    finally:
        if writer is not None:
            writer.close()
        commit.close()


@pytest.mark.parametrize('index_type', ['HASH', 'DELETION_VECTORS'])
def test_truncate_retry_replans_indexes_added_by_concurrent_writer(rest_catalog, index_type):
    catalog, server = rest_catalog
    table = _indexed_table(catalog, index_type)
    original = table.snapshot_manager().get_latest_snapshot()
    original_rows = _rows(table)
    builder = table.new_batch_write_builder()
    commit = builder.new_commit()
    publish = server._table_commit_handle
    concurrent = []
    attempts = []

    def change_before_first_compare_and_swap(method, data, identifier, branch=None):
        request = json.loads(data)
        if request['snapshot']['commitUser'] == builder.commit_user:
            attempts.append(request['snapshot']['id'])
            if len(attempts) == 1:
                # A direct storage writer runs inside the single-threaded mock
                # REST server, avoiding a recursive HTTP request to that server.
                storage = server._get_file_table(identifier, branch)
                if index_type == 'HASH':
                    _write(storage, [dict(id=5, pt='a', region='us')])
                else:
                    _delete(storage, [1])
                snapshot = storage.snapshot_manager().get_latest_snapshot()
                concurrent.extend(IndexManifestFile(storage).read_snapshot(snapshot))
        return publish(method, data, identifier, branch)

    try:
        with patch.object(server, '_table_commit_handle', side_effect=change_before_first_compare_and_swap), \
                _native_only(commit):
            commit.truncate_partitions([{'pt': 'a'}])
        assert attempts == [original.id + 1, original.id + 2]
        latest = table.snapshot_manager().get_latest_snapshot()
        remaining = IndexManifestFile(table).read_snapshot(latest)
        assert {entry.partition.values[0] for entry in remaining} == {'b'}
        assert {entry.index_file.file_name for entry in remaining} == {
            entry.index_file.file_name for entry in concurrent if entry.partition.values[0] == 'b'}
        assert all(table.file_io.exists(path) for path in _index_paths(table, concurrent))
        assert _rows(table) == [row for row in original_rows if row['pt'] == 'b']
        assert _rows(table, original) == original_rows
    finally:
        commit.close()


@pytest.mark.parametrize('index_change', ['add', 'delete'])
@pytest.mark.parametrize('with_data', [False, True])
def test_dynamic_overwrite_targets_only_partitions_with_data_changes(
        rest_catalog, index_change, with_data):
    catalog, _ = rest_catalog
    table = _indexed_table(catalog, 'btree')
    before = table.snapshot_manager().get_latest_snapshot()
    before_indexes = IndexManifestFile(table).read_snapshot(before)
    if index_change == 'delete':
        index_messages = GlobalIndexDropper(table, 'id', partitions={'pt': 'b'}).build()
    else:
        # Prepared index files are legitimate outputs of the existing builder;
        # an otherwise empty dynamic overwrite must leave them uncommitted.
        index_messages = GlobalIndexBuilder(
            table, 'id', index_type='bitmap', partitions={'pt': 'b'}).build()
    assert index_messages and all(not message.written_files() for message in index_messages)
    index_paths = _index_paths(
        table, [entry for message in python_messages(index_messages)
                for entry in message.index_adds + message.index_deletes])
    table = table.copy({'dynamic-partition-overwrite': 'true'})
    builder = table.new_batch_write_builder().overwrite()
    writer, commit = builder.new_write(), builder.new_commit()
    callback = Mock()
    commit.add_commit_callback(callback)
    try:
        messages = []
        if with_data:
            writer.write_arrow(pa.Table.from_pylist([dict(id=10, pt='a', region='us')], schema=_SCHEMA))
            messages.extend(writer.prepare_commit())
        messages.extend(index_messages)
        with _native_only(commit):
            commit.commit(messages)
        latest = table.snapshot_manager().get_latest_snapshot()
        if with_data:
            assert latest.id == before.id + 1
            assert _rows(table) == [dict(id=3, pt='b', region='eu'), dict(id=4, pt='b', region='eu'),
                                    dict(id=10, pt='a', region='us')]
            callback.call.assert_called_once()
            entries = callback.call.call_args[0][0].commit_entries
            assert entries
            paths = table.path_factory()
            for entry in entries:
                spec = (entry.partition_spec if isinstance(table, RustTable)
                        else paths.partition_spec(entry.partition.values))
                assert spec == {'pt': 'a', 'region': 'us'}
            remaining = IndexManifestFile(table).read_snapshot(latest)
            if index_change == 'delete':
                assert remaining == []
            else:
                assert {entry.index_file.index_type for entry in remaining} == {'btree', 'bitmap'}
                assert {entry.partition.values[0] for entry in remaining} == {'b'}
        else:
            assert latest == before
            assert IndexManifestFile(table).read_snapshot(latest) == before_indexes
            assert _rows(table) == _ROWS
            callback.call.assert_not_called()
        assert all(table.file_io.exists(path) for path in index_paths)
        assert _rows(table, before) == _ROWS
    finally:
        writer.close()
        commit.close()


@pytest.mark.parametrize('mismatch', ['missing', 'duplicate', 'type', 'partition', 'bucket', 'size', 'row-count',
                                      'external-path', 'row-range', 'field-id', 'extra-fields', 'empty-extra-fields',
                                      'index-meta', 'source-meta'])
def test_stale_global_index_delete_fails_before_publication(rest_catalog, mismatch):
    catalog, _ = rest_catalog
    table = _indexed_table(catalog, 'btree')
    changes = python_messages(GlobalIndexDropper(table, 'id', partitions={'pt': 'a'}).build())
    paths = _index_paths(table, [entry for message in changes for entry in message.index_deletes])
    if mismatch == 'missing':
        first = table.new_batch_write_builder().new_commit()
        try:
            first.commit(deepcopy(changes))
        finally:
            first.close()
    else:
        entry = changes[0].index_deletes[0]
        meta = entry.index_file
        if mismatch == 'duplicate':
            changes[0].index_deletes.append(deepcopy(entry))
        elif mismatch == 'type':
            meta.index_type = 'bitmap'
        elif mismatch == 'partition':
            entry.partition = deepcopy(entry.partition)
            entry.partition.values[0] = 'b'
            changes[0].partition = tuple(entry.partition.values)
        elif mismatch == 'bucket':
            entry.bucket += 1
            changes[0].bucket = entry.bucket
        elif mismatch == 'size':
            meta.file_size += 1
        elif mismatch == 'row-count':
            meta.row_count += 1
        elif mismatch == 'external-path':
            meta.external_path = paths[0] + '.other'
        elif mismatch == 'row-range':
            meta.global_index_meta.row_range_start += 1
        elif mismatch == 'field-id':
            meta.global_index_meta.index_field_id += 1
        elif mismatch == 'extra-fields':
            meta.global_index_meta.extra_field_ids = [1]
        elif mismatch == 'empty-extra-fields':
            meta.global_index_meta.extra_field_ids = []
        elif mismatch == 'index-meta':
            meta.global_index_meta.index_meta = b'different'
        elif mismatch == 'source-meta':
            meta.global_index_meta.source_meta = b'different'
    before = table.snapshot_manager().get_latest_snapshot()
    before_indexes = IndexManifestFile(table).read_snapshot(before)
    commit = table.new_batch_write_builder().new_commit()
    callback = Mock()
    commit.add_commit_callback(callback)
    try:
        with _native_only(commit), pytest.raises(
                (RuntimeError, ValueError), match='does not exist|metadata does not match'):
            commit.commit(changes)
        assert table.snapshot_manager().get_latest_snapshot() == before
        assert IndexManifestFile(table).read_snapshot(before) == before_indexes
        callback.call.assert_not_called()
        assert all(table.file_io.exists(path) for path in paths)
        assert _rows(table) == _ROWS
    finally:
        commit.close()


def test_global_index_delete_recovers_lost_response_before_rechecking_current_files(rest_catalog):
    catalog, server = rest_catalog
    table = _indexed_table(catalog, 'btree')
    before = table.snapshot_manager().get_latest_snapshot()
    changes = GlobalIndexDropper(table, 'id', partitions={'pt': 'a'}).build()
    paths = _index_paths(table, [entry for message in python_messages(changes) for entry in message.index_deletes])
    commit = table.new_batch_write_builder().new_commit()
    callback = Mock()
    commit.add_commit_callback(callback)
    try:
        with _publication(server, commit, lose_response=True) as attempts:
            commit.commit(changes)
        assert attempts == [200]
        latest = table.snapshot_manager().get_latest_snapshot()
        assert latest.id == before.id + 1
        assert {entry.partition.values[0] for entry in IndexManifestFile(table).read_snapshot(latest)} == {'b'}
        callback.call.assert_called_once()
        context = callback.call.call_args[0][0]
        assert context.snapshot == latest
        assert context.commit_entries == []
        assert all(table.file_io.exists(path) for path in paths)
        assert _rows(table, before) == _rows(table) == _ROWS
    finally:
        commit.close()
