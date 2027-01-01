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

"""Arrow row-ID deletes preserve the same snapshot and bitmap semantics."""

import pickle
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.execution.common.row_id import message_snapshot
from pypaimon.execution.common.row_id import capture_row_id_plan

_SCHEMA = pa.schema([('id', pa.int32()), ('v', pa.int32())])


@pytest.fixture
def table(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    catalog.create_table('default.t', Schema.from_pyarrow_schema(_SCHEMA, options={
        'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
        'deletion-vectors.enabled': 'true'}), False)
    result = catalog.get_table('default.t')
    _append(result, [0, 1, 2, 3])
    return result


def _append(table, ids):
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.table({'id': ids, 'v': ids}, schema=_SCHEMA))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()


def _commit(table, messages):
    commit = table.new_batch_write_builder().new_commit()
    try:
        commit.commit(messages)
    finally:
        commit.close()


def _ids(table):
    read = table.new_read_builder().with_projection(['id'])
    return sorted(read.new_read().to_arrow(read.new_scan().plan().splits())['id'].to_pylist())


@pytest.mark.parametrize('entry', ['planned', 'batch', 'stream'])
@pytest.mark.parametrize('layout', ['sequence', 'slice', 'chunked'])
def test_row_id_delete_inputs_are_idempotent(table, entry, layout):
    worker_table = table
    row_ids = {
        'sequence': [1, 3, 1],
        'slice': pa.array([99, 1, 3, 1, 99], type=pa.uint32()).slice(1, 3),
        'chunked': pa.chunked_array([[], [1, 3], [], [1]], type=pa.int16()),
    }[layout]
    if entry == 'planned':
        plan = capture_row_id_plan(worker_table)
        messages = worker_table._write.delete_planned_rows(worker_table, plan, row_ids)
    else:
        builder = (worker_table.new_stream_write_builder() if entry == 'stream'
                   else worker_table.new_batch_write_builder())
        update = builder.new_update()
        messages = update.delete_by_row_id(row_ids, 7) if entry == 'stream' else update.delete_by_row_id(row_ids)
    assert messages and all(message_snapshot(message) == 1 for message in messages)
    _commit(table, messages)
    assert _ids(table) == [0, 2]
    assert worker_table.new_batch_write_builder().new_update().delete_by_row_id(row_ids) == []


@pytest.mark.parametrize('row_ids,error', [
    (pa.array([0.9]), TypeError),
    (pa.array([True]), TypeError),
    (pa.array([], type=pa.float64()), TypeError),
    (pa.array([None]), TypeError),
    (pa.array([0, None], type=pa.int64()), ValueError),
    (pa.chunked_array([[0], [None]], type=pa.int16()), ValueError),
    (pa.array([0, 1 << 63], type=pa.uint64()), pa.ArrowInvalid),
    (pa.chunked_array([[0], [1 << 63]], type=pa.uint64()), pa.ArrowInvalid),
])
def test_invalid_arrow_ids_cannot_stage_a_partial_delete(table, row_ids, error):
    before = set(Path(table.table_path).rglob('*'))
    update = table.new_batch_write_builder().new_update()
    with pytest.raises(error):
        update.delete_by_row_id(row_ids)
    assert set(Path(table.table_path).rglob('*')) == before
    assert _ids(table) == [0, 1, 2, 3]


def test_captured_arrow_delete_preserves_other_anchors_and_new_appends(table):
    _append(table, [4, 5])
    _commit(table, table.new_batch_write_builder().new_update().delete_by_row_id([0]))
    worker_table = table
    captured = capture_row_id_plan(worker_table)
    captured = captured.for_split(next(split for start, _, split in captured.groups() if start == 4))
    _append(table, [6])
    with patch('pypaimon.execution.common.scan.TableScan.plan', side_effect=AssertionError('worker replanned')):
        messages = worker_table._write.delete_planned_rows(
            worker_table, captured, pa.chunked_array([[4], [], [4]], type=pa.int32()))
    assert all(message_snapshot(message) == 3 for message in messages)
    assert sum(message.deleted_index_count() for message in messages) == 1
    _commit(table, messages)
    assert _ids(table) == [1, 2, 3, 5, 6]


@pytest.mark.parametrize('row_ids', [pa.array([], type=pa.int32()), pa.chunked_array([], type=pa.int64()), []])
@pytest.mark.execution_defaults
def test_empty_delete_keeps_native_execution_selected(table, row_ids):

    update = table.new_batch_write_builder().new_update()
    with patch('pypaimon_rust.BatchTableUpdate.delete_by_row_id',
               wraps=update._update.delete_by_row_id) as select, \
            patch('pypaimon.execution.python.write.table_update.PythonTableUpdate',
                  side_effect=AssertionError('Python loaded')):
        assert table.new_batch_write_builder().new_update().delete_by_row_id(row_ids) == []
        select.assert_called_once()


@pytest.mark.execution_defaults
@pytest.mark.parametrize('dtype', [pa.int16(), pa.uint32(), pa.int64()])
def test_native_delete_preserves_arrow_chunks_and_buffer_ownership(table, dtype):
    original = pa.chunked_array([pa.array([99, 1, 3], type=dtype).slice(1),
                                 pa.array([0], type=dtype)])
    visited = []

    class ArrowOnlyDelete:
        def delete_by_row_id(self, ids, commit_identifier=None):
            assert isinstance(ids, pa.ChunkedArray)
            assert ids.num_chunks == 2 and ids.chunk(0).offset == 1
            assert [chunk.buffers()[1].address for chunk in ids.chunks] == [
                chunk.buffers()[1].address for chunk in original.chunks]
            visited.append(commit_identifier)
            return []

    with patch('pypaimon.execution.native.write.native_update.worker_update', return_value=ArrowOnlyDelete()), \
            patch('pypaimon_rust.BatchTableUpdate.delete_by_row_id', ArrowOnlyDelete().delete_by_row_id), \
            patch('pypaimon_rust.StreamTableUpdate.delete_by_row_id', ArrowOnlyDelete().delete_by_row_id):
        assert table._write.delete_planned_rows(table, object(), original) == []
        assert table.new_batch_write_builder().new_update().delete_by_row_id(original) == []
        assert table.new_stream_write_builder().new_update().delete_by_row_id(original, 7) == []
    assert visited == [None, None, 7]


@pytest.mark.parametrize('configured', [False, True])
def test_stream_row_id_operations_keep_commit_identifiers_after_pickle(table, configured):
    builder = table.new_stream_write_builder()
    update = builder.new_update()
    if configured:
        update.with_update_type(['v'])
    worker = pickle.loads(pickle.dumps(update))
    commit = builder.new_commit()
    try:
        data = pa.table({'_ROW_ID': [1], 'v': pa.array([42], type=pa.int32())})
        commit.commit(worker.update_by_arrow_with_row_id(data, 7), 7)
        assert table.snapshot_manager().get_latest_snapshot().commit_identifier == 7
        commit.commit(worker.delete_by_row_id([2], 8), 8)
        assert table.snapshot_manager().get_latest_snapshot().commit_identifier == 8
    finally:
        commit.close()
    read = table.new_read_builder()
    rows = read.new_read().to_arrow(read.new_scan().plan().splits()).sort_by('id')
    assert rows.to_pydict() == {'id': [0, 1, 3], 'v': [0, 42, 3]}


@pytest.mark.parametrize('entry', ['planned', 'batch', 'stream'])
def test_invalid_iterable_cannot_stage_a_partial_delete(table, entry):
    if entry == 'planned':
        plan = capture_row_id_plan(table)

        def delete(ids):
            return table._write.delete_planned_rows(table, plan, ids)
    elif entry == 'stream':
        update = table.new_stream_write_builder().new_update()

        def delete(ids):
            return update.delete_by_row_id(ids, 7)
    else:
        delete = table.new_batch_write_builder().new_update().delete_by_row_id

    before = set(Path(table.table_path).rglob('*'))
    for invalid, error in [('1', TypeError), (1.9, TypeError), (False, TypeError), (None, ValueError),
                           (1 << 63, OverflowError), (-(1 << 63) - 1, OverflowError)]:
        with pytest.raises(error):
            delete(iter([0, invalid]))
        assert set(Path(table.table_path).rglob('*')) == before
    _commit(table, delete(iter([1, 1, 3])))
    assert _ids(table) == [0, 2]
