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

"""Historical read snapshots remain the conflict baseline of partial updates."""

from contextlib import ExitStack
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon import Schema
from pypaimon.tests.commit_utils import message_files
from pypaimon.execution.common.row_id import message_snapshot
from pypaimon.execution.native.rust_table import RustTable
from pypaimon.execution.native.catalog.rust_catalog import RustCatalog
from pypaimon.schema.data_types import AtomicType
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.table.data_evolution_merge_into import WhenMatched, WhenNotMatched, source_col
from pypaimon.table.row.generic_row import GenericRow
from pypaimon_rust import ShardTableUpdator as RustShardTableUpdator
from pypaimon.execution.python.write.table_update_by_row_id import PythonTableUpdateByRowId
from pypaimon_rust import TableUpdateByRowId as RustTableUpdateByRowId


_OPERATIONS = ['row_id', 'incremental', 'groups', 'predicate', 'shard', 'merge']


def _append(table, data):
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(data)
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()


def _tables(catalog, selector):
    schema = pa.schema([('id', pa.int32()), ('value', pa.int32()), ('keep', pa.int32())])
    name = 'default.historical_updates'
    catalog.create_table(name, Schema.from_pyarrow_schema(schema, options={
        'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true',
        'deletion-vectors.enabled': 'true',
    }), False)
    table = catalog.get_table(name)
    _append(table, pa.table({'id': [1, 2], 'value': [10, 20], 'keep': [100, 200]}, schema=schema))
    snapshot = table.snapshot_manager().get_latest_snapshot()
    table.create_tag('before_new')
    catalog.alter_table(name, [SchemaChange.add_column('extra', AtomicType('INT'))])
    latest = catalog.get_table(name)
    _append(latest, pa.table({'id': [3], 'value': [30], 'keep': [300], 'extra': [999]},
                             schema=schema.append(pa.field('extra', pa.int32()))))
    historical = latest.copy({selector: 'before_new' if selector == 'scan.tag-name' else str(snapshot.id)})
    assert historical.field_names == ['id', 'value', 'keep']
    assert latest.field_names == ['id', 'value', 'keep', 'extra']
    return latest, historical, snapshot.id


def _rows(table):
    builder = table.new_read_builder()
    return builder.new_read().to_arrow(builder.new_scan().plan().splits()).sort_by('id').to_pydict()


def _commit(latest, messages):
    commit = latest.new_batch_write_builder().new_commit()
    try:
        commit.commit(messages)
    finally:
        commit.close()


def _update(table, operation, stream):
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    update = builder.new_update().with_update_type(['value'])
    kwargs = dict(commit_identifier=37) if stream else {}
    changed = pa.table({'_ROW_ID': [0], 'value': [11]})
    with ExitStack() as stack:
        if isinstance(table, RustTable):
            stack.enter_context(patch.object(PythonTableUpdateByRowId, 'update_columns',
                                             side_effect=AssertionError('Python historical update fallback')))
        if operation == 'row_id':
            return update.update_by_arrow_with_row_id(changed, **kwargs)
        if operation == 'groups':
            return update.update_by_arrow_batches_with_row_id(iter([changed]), **kwargs)
        if operation == 'incremental':
            updater = update.new_update_by_row_id(**kwargs)
            assert isinstance(updater, RustTableUpdateByRowId) == isinstance(table, RustTable)
            return updater.update_columns(changed, ['value'])
        if operation == 'predicate':
            predicate = table.new_read_builder().new_predicate_builder().equal('id', 1)
            return update.update_by_predicate(predicate, {'value': 11}, **kwargs)
        if operation == 'merge':
            source = pa.table({'id': pa.array([1], type=pa.int32()), 'value': [11]})
            return update.merge_into(source, on=['id'], when_matched=[
                WhenMatched.update({'value': source_col('value')})], **kwargs)
        shard = update.new_shard_updator(0, 1)
        if isinstance(table, RustTable):
            assert isinstance(shard, RustShardTableUpdator)
        try:
            seen = []
            for batch in shard.arrow_reader():
                ids = batch.column('id').to_pylist()
                seen.extend(ids)
                shard.update_by_arrow_batch(pa.record_batch([
                    pa.array([11 if value == 1 else 20 for value in ids], type=pa.int32()),
                ], names=['value']))
            assert sorted(seen) == [1, 2]
            return shard.prepare_commit()
        finally:
            if isinstance(table, RustTable):
                shard.close()


@pytest.mark.parametrize('selector', ['scan.snapshot-id', 'scan.tag-name'])
@pytest.mark.parametrize('operation,stream', [
    (operation, stream) for operation in _OPERATIONS for stream in (False, True)
    if operation != 'groups' or not stream])
def test_historical_update_commits_old_schema_with_snapshot_conflict_baseline(
        rest_client, stream, selector, operation):
    latest, historical, snapshot_id = _tables(rest_client, selector)
    messages = _update(historical, operation, stream)
    assert messages
    assert all(message_snapshot(message) == snapshot_id for message in messages)
    assert all(file.schema_id == historical.table_schema.id for message in messages for file in message_files(message))
    _commit(latest, messages)
    expected = {'id': [1, 2, 3], 'value': [11, 20, 30], 'keep': [100, 200, 300], 'extra': [None, None, 999]}
    assert _rows(latest) == expected
    # A second operation still observes the historical group. Its conflict
    # baseline must not silently move to latest just before publication.
    stale = _update(historical, 'row_id', stream)
    assert all(message_snapshot(message) == snapshot_id for message in stale)
    with pytest.raises(RuntimeError, match='(?i)conflict'):
        _commit(latest, stale)
    assert _rows(latest) == expected


@pytest.mark.parametrize('stream', [False, True], ids=['batch', 'stream'])
@pytest.mark.parametrize('operation', ['row_id', 'predicate'])
def test_historical_delete_does_not_delete_newer_rows(rest_client, stream, operation):
    latest, historical, snapshot_id = _tables(rest_client, 'scan.snapshot-id')
    builder = historical.new_stream_write_builder() if stream else historical.new_batch_write_builder()
    update = builder.new_update()
    kwargs = dict(commit_identifier=37) if stream else {}
    with ExitStack() as stack:
        if isinstance(rest_client, RustCatalog):
            stack.enter_context(patch('pypaimon.execution.python.write.table_delete.PythonTableDeleteByRowId.delete',
                                      side_effect=AssertionError('Python historical delete fallback')))
        if operation == 'row_id':
            messages = update.delete_by_row_id([0, 0], **kwargs)
        else:
            predicate = historical.new_read_builder().new_predicate_builder().equal('id', 1)
            messages = update.delete_by_predicate(predicate, **kwargs)
    assert messages
    assert all(message_snapshot(message) == snapshot_id for message in messages)
    _commit(latest, messages)
    assert _rows(latest) == {'id': [2, 3], 'value': [20, 30], 'keep': [200, 300], 'extra': [None, 999]}


def _append_mutation(table, operation, only_matched=False, stream=False):
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    update = builder.new_update().with_update_type(['value'])
    kwargs = dict(commit_identifier=37) if stream else {}
    data = pa.table({'id': [1] if only_matched else [1, 4],
                     'value': [11] if only_matched else [11, 40],
                     'keep': [101] if only_matched else [101, 400]},
                    schema=pa.schema([('id', pa.int32()), ('value', pa.int32()), ('keep', pa.int32())]))
    with ExitStack() as stack:
        if isinstance(table, RustTable):
            for method in (
                    'pypaimon.execution.python.write.table_upsert_by_key.PythonTableUpsert._upsert_partition',
                    'pypaimon.execution.python.write.table_upsert_by_key.PythonTableUpsert._upsert_row_partition',
                    'pypaimon.execution.python.write.merge_into._build_tables'):
                stack.enter_context(patch(method, side_effect=AssertionError('Python historical mutation fallback')))
        if operation == 'upsert':
            return update.upsert_by_key(data, ['id'], **kwargs)
        if operation == 'row-upsert':
            return update.upsert_by_key([
                GenericRow([row[name] for name in table.field_names], table.fields) for row in data.to_pylist()
            ], ['id'], **kwargs)
        return update.merge_into(data, on=['id'], when_matched=[
            WhenMatched.update({'value': source_col('value')})],
            when_not_matched=[WhenNotMatched('*')], **kwargs)


@pytest.mark.parametrize('operation', ['upsert', 'row-upsert', 'merge'])
@pytest.mark.parametrize('stream', [False, True], ids=['batch', 'stream'])
@pytest.mark.parametrize('only_matched', [False, True], ids=['mixed', 'matched'])
def test_historical_append_mutations_preserve_schema_and_conflict_baseline(
        rest_client, operation, stream, only_matched):
    latest, historical, snapshot_id = _tables(rest_client, 'scan.snapshot-id')
    messages = _append_mutation(historical, operation, only_matched, stream)
    assert any(message_snapshot(message) == snapshot_id for message in messages)
    assert all(message_snapshot(message) in (None, snapshot_id) for message in messages)
    assert all(file.schema_id == historical.table_schema.id for message in messages for file in message_files(message))
    if not only_matched:
        assert any(message_snapshot(message) is None for message in messages)
        assert all(file.first_row_id is None for message in messages if message_snapshot(message) is None
                   for file in message_files(message))
    _commit(latest, messages)
    expected = {'id': [1, 2, 3], 'value': [11, 20, 30], 'keep': [100, 200, 300], 'extra': [None, None, 999]}
    if not only_matched:
        for name, value in zip(('id', 'value', 'keep', 'extra'), (4, 40, 400, None)):
            expected[name].append(value)
    assert _rows(latest) == expected
    stale = _append_mutation(historical, operation, only_matched, stream)
    with pytest.raises(RuntimeError, match='(?i)conflict'):
        _commit(latest, stale)
    assert _rows(latest) == expected


@pytest.mark.parametrize('operation', ['upsert', 'merge'])
def test_captured_empty_append_mutations_use_new_row_ids(rest_client, operation):
    latest, historical, _ = _tables(rest_client, 'scan.snapshot-id')
    empty = historical.copy_with_snapshot(None, full_scan=True)
    messages = _append_mutation(empty, operation)
    assert messages
    assert all(message_snapshot(message) is None for message in messages)
    assert all(file.first_row_id is None and file.schema_id == historical.table_schema.id
               for message in messages for file in message_files(message))
    _commit(latest, messages)
    # The existing key 1 was not visible in the captured empty target. It must
    # append a fresh row, rather than update the concurrently visible row 1.
    assert _rows(latest) == {
        'id': [1, 1, 2, 3, 4], 'value': [10, 11, 20, 30, 40],
        'keep': [100, 101, 200, 300, 400], 'extra': [None, None, None, 999, None]}


@pytest.mark.parametrize('change', ['rename', 'drop_readd', 'widen'])
@pytest.mark.parametrize('operation', ['row-id', 'upsert', 'merge'])
def test_historical_partial_files_keep_original_field_ids(rest_client, change, operation):
    latest, historical, snapshot_id = _tables(rest_client, 'scan.snapshot-id')
    catalog, name = rest_client, 'default.historical_updates'
    if change == 'rename':
        catalog.alter_table(name, [SchemaChange.rename_column('value', 'renamed')])
    elif change == 'drop_readd':
        catalog.alter_table(name, [SchemaChange.drop_column('value')])
        catalog.alter_table(name, [SchemaChange.add_column('value', AtomicType('INT'))])
    else:
        catalog.alter_table(name, [SchemaChange.update_column_type('value', AtomicType('BIGINT'))])
    latest = catalog.get_table(name)
    value_name = 'renamed' if change == 'rename' else 'value'
    values = {'id': [4], value_name: [2 ** 40 if change == 'widen' else 40], 'keep': [400], 'extra': [1000]}
    from pypaimon.schema.data_types import PyarrowFieldParser
    _append(latest, pa.table(values, schema=PyarrowFieldParser.from_paimon_schema(latest.fields)))
    messages = (_update(historical, 'row_id', False) if operation == 'row-id' else
                _append_mutation(historical, operation))
    assert all(message_snapshot(message) in (None, snapshot_id) for message in messages)
    for message in messages:
        for file in message_files(message):
            assert file.schema_id == historical.table_schema.id
            if message_snapshot(message) is not None:
                assert file.write_cols == ['value']
    if change == 'drop_readd':
        # Reject the entire commit, including new rows from upsert/merge.
        before = latest.snapshot_manager().get_latest_snapshot()
        error = ValueError if isinstance(historical, RustTable) else RuntimeError
        with pytest.raises(error, match='cannot restore a dropped field'):
            _commit(historical, messages)
        assert latest.snapshot_manager().get_latest_snapshot().id == before.id
        assert _rows(latest) == {
            'id': [1, 2, 3, 4], 'value': [None, None, None, 40],
            'keep': [100, 200, 300, 400], 'extra': [None, None, 999, 1000]}
        assert all(latest.file_io.exists(file.file_path) for message in messages for file in message_files(message))
        return
    _commit(historical, messages)
    values = [11, 20, 30, 2 ** 40 if change == 'widen' else 40]
    expected = {
        'id': [1, 2, 3, 4], value_name: values, 'keep': [100, 200, 300, 400],
        'extra': [None, None, 999, 1000]}
    if operation != 'row-id':
        # A second row with logical key 4 is new to snapshot 1 and receives a
        # fresh physical row ID, even though latest already contains key 4.
        expected['id'].append(4)
        expected[value_name].append(40)
        expected['keep'].append(400)
        expected['extra'].append(None)
    assert _rows(latest) == expected
    stale = (_update(historical, 'row_id', False) if operation == 'row-id' else
             _append_mutation(historical, operation))
    with pytest.raises(RuntimeError, match='(?i)conflict'):
        _commit(historical, stale)
    assert _rows(latest) == expected


def test_historical_deletion_vector_does_not_restore_concurrent_deletion(rest_client):
    latest, historical, snapshot_id = _tables(rest_client, 'scan.snapshot-id')
    newer = latest.new_batch_write_builder().new_update().delete_by_row_id([1])
    _commit(latest, newer)
    stale = historical.new_batch_write_builder().new_update().delete_by_row_id([0])
    assert all(message_snapshot(message) == snapshot_id for message in stale)
    with pytest.raises(RuntimeError, match='(?i)conflict'):
        _commit(latest, stale)
    assert _rows(latest) == {
        'id': [1, 3], 'value': [10, 30], 'keep': [100, 300], 'extra': [None, 999]}


@pytest.mark.parametrize('operation', ['predicate', 'delete', 'shard', 'merge'])
def test_captured_empty_update_view_stays_empty(rest_client, operation):
    latest, _, _ = _tables(rest_client, 'scan.snapshot-id')
    captured = latest.copy_with_snapshot(None, full_scan=True)
    update = captured.new_batch_write_builder().new_update().with_update_type(['value'])
    assignment = Mock(side_effect=AssertionError('An empty view must not evaluate assignments'))
    if operation == 'predicate':
        messages = update.update_by_predicate(None, {'value': assignment}, read_columns=['value'])
    elif operation == 'delete':
        messages = update.delete_by_predicate(None)
    elif operation == 'merge':
        messages = update.merge_into(
            pa.table({'id': pa.array([1], type=pa.int32())}), on=['id'], when_matched=[
                WhenMatched.update({'value': assignment})])
    else:
        shard = update.new_shard_updator(0, 1)
        if isinstance(rest_client, RustCatalog):
            assert isinstance(shard, RustShardTableUpdator)
        try:
            assert list(shard.arrow_reader()) == []
            messages = shard.prepare_commit()
        finally:
            if isinstance(rest_client, RustCatalog):
                shard.close()
    assert messages == []
    assignment.assert_not_called()
    assert _rows(latest) == {
        'id': [1, 2, 3], 'value': [10, 20, 30], 'keep': [100, 200, 300], 'extra': [None, None, 999]}


@pytest.mark.parametrize('source_view', [
    'latest', 'snapshot', 'captured', 'empty', 'same-current', 'same-captured'])
def test_row_id_merge_respects_independent_source_read_view(rest_client, source_view):
    latest, historical, snapshot_id = _tables(rest_client, 'scan.snapshot-id')
    builder = latest.new_batch_write_builder()
    _commit(latest, builder.new_update().update_by_arrow_with_row_id(
        pa.table({'_ROW_ID': [0], 'value': [99]})))
    current_snapshot = latest.snapshot_manager().get_latest_snapshot()
    target = historical
    if source_view == 'snapshot':
        source = latest.copy({'scan.snapshot-id': str(current_snapshot.id)})
    elif source_view == 'captured':
        source = latest.copy_with_snapshot(current_snapshot, full_scan=True)
    elif source_view == 'empty':
        source = latest.copy_with_snapshot(None, full_scan=True)
    elif source_view == 'same-current':
        target = source = latest
    elif source_view == 'same-captured':
        target = source = historical.copy_with_snapshot(
            historical.snapshot_manager().get_snapshot_by_id(snapshot_id), full_scan=True)
    else:
        source = latest
    assignment = Mock(side_effect=lambda batch: batch['s.value'])
    with ExitStack() as stack:
        if isinstance(rest_client, RustCatalog):
            stack.enter_context(patch('pypaimon.execution.python.write.merge_into._build_tables',
                                      side_effect=AssertionError('Python MERGE fallback')))
        messages = target.new_batch_write_builder().new_update().merge_into(
            source, on=['_ROW_ID'], when_matched=[WhenMatched.update({'keep': assignment})])
    expected = {'id': [1, 2, 3], 'value': [99, 20, 30], 'keep': [100, 200, 300],
                'extra': [None, None, 999]}
    if source_view == 'empty':
        assert messages == []
        assignment.assert_not_called()
    else:
        expected_values = ([99, 20, 30] if source_view == 'same-current' else
                           [10, 20] if source_view == 'same-captured' else [99, 20])
        assignment.assert_called_once()
        assert assignment.call_args[0][0]['s.value'].to_pylist() == expected_values
        assert messages
        baseline = current_snapshot.id if source_view == 'same-current' else snapshot_id
        assert all(message_snapshot(message) == baseline for message in messages)
        _commit(latest, messages)
        expected['keep'] = expected_values + ([300] if len(expected_values) == 2 else [])
    assert _rows(latest) == expected


def test_mixed_update_snapshots_cannot_overwrite_a_concurrent_update(tmp_path):
    from pypaimon import CatalogFactory
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    schema = pa.schema([('id', pa.int32()), ('value', pa.int64())])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(schema, options={
        'file.format': 'parquet', 'row-tracking.enabled': 'true',
        'data-evolution.enabled': 'true', 'write-only': 'true',
    }), False)
    table = catalog.get_table('default.t')

    def update(row_id, value):
        updater = table.new_batch_write_builder().new_update().with_update_type(['value'])
        return updater.update_by_arrow_with_row_id(pa.table({'_ROW_ID': [row_id], 'value': [value]}))

    _append(table, pa.table({'id': [0], 'value': [10]}, schema=schema))
    first = update(0, 11)
    _append(table, pa.table({'id': [1], 'value': [20]}, schema=schema))
    second = update(1, 21)
    _commit(table, update(1, 99))
    head = table.latest_snapshot().id
    with pytest.raises(ValueError, match='different row-id check snapshots'):
        _commit(table, first + second)
    assert table.latest_snapshot().id == head
    assert _rows(table) == {'id': [0, 1], 'value': [10, 99]}
