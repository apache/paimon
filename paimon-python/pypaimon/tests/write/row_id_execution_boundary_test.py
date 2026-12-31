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

from pathlib import Path
import subprocess
import sys
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.execution.python.write.row_id_file_index import RowIdFileIndex
from pypaimon.execution.python.write.table_delete import PythonTableDeleteByRowId
from pypaimon.execution.python.write.table_update_by_row_id import PythonTableUpdateByRowId
from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.write.table_delete import TableDeleteByRowId
from pypaimon.write.table_update_by_row_id import TableUpdateByRowId


@pytest.fixture
def row_update_table(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    schema = pa.schema([('id', pa.int32()), ('v', pa.int32()), ('label', pa.string())])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(schema, options={
        'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'}), False)
    table = catalog.get_table('default.t')
    seed = table.new_batch_write_builder()
    writer, commit = seed.new_write(), seed.new_commit()
    try:
        writer.write_arrow(pa.table({'id': [1, 2, 3], 'v': [1, 2, 3], 'label': ['a', 'b', 'c']}, schema=schema))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    return table


@pytest.mark.parametrize('projection', [['label'], ['label', 'v', 'id']])
def test_projected_iterator_can_feed_row_id_updates(row_update_table, projection):
    table = row_update_table
    builder = table.new_batch_write_builder()
    updater = builder.new_update().new_update_by_row_id()
    read = table.new_read_builder().with_projection(projection)
    rows = read.new_read().to_iterator(read.new_scan().plan().splits())
    messages = updater.update_rows_columns(rows, [[2], [], [0]], ['label'])
    commit = builder.new_commit()
    try:
        commit.commit(messages)
    finally:
        commit.close()
    read = table.new_read_builder()
    result = read.new_read().to_arrow(read.new_scan().plan().splits()).sort_by('id')
    assert result.column('label').to_pylist() == ['c', 'b', 'a']


def test_reused_dict_and_duplicate_row_metadata(row_update_table):
    table = row_update_table
    builder = table.new_batch_write_builder()
    updater = builder.new_update().new_update_by_row_id()
    duplicate = GenericRow([3, 4], [table.field_dict['v']] * 2)
    with pytest.raises(ValueError, match='duplicate.*v'):
        updater.update_row_columns(duplicate, [0], ['v'])
    assert updater.commit_messages == []

    def rows():
        shared = {'v': 10}
        yield shared
        yield object()
        shared['v'] = 30
        yield shared

    messages = updater.update_rows_columns(rows(), [[0, 2], [], [1]], ['v'])
    commit = builder.new_commit()
    try:
        commit.commit(messages)
    finally:
        commit.close()
    read = table.new_read_builder()
    result = read.new_read().to_arrow(read.new_scan().plan().splits()).sort_by('id')
    assert result.column('v').to_pylist() == [10, 30, 10]


@pytest.mark.parametrize('stream', [False, True])
def test_row_and_arrow_updates_share_one_file_group_index(tmp_path, stream, row_update_table):
    table = row_update_table
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    update = builder.new_update()
    updater = update.new_update_by_row_id(7) if stream else update.new_update_by_row_id()
    updater.update_columns(pa.table({'_ROW_ID': [1], 'v': [20]}), ['v'])
    paths = set(tmp_path.rglob('*.parquet'))
    with pytest.raises(ValueError, match='overlapping first_row_ids'):
        updater.update_row_columns(GenericRow([10], [table.field_dict['v']]), [0], ['v'])
    assert set(tmp_path.rglob('*.parquet')) == paths

    class ProjectedRow(GenericRow):
        def get_field(self, pos):
            assert pos == 2, 'read an unselected field'
            return super().get_field(pos)

    rows = [ProjectedRow([0, 0, label], table.fields) for label in ('both', object(), None)]
    messages = updater.update_rows_columns(rows, [[2, 0], [], [1]], ['label', 'label'])
    with pytest.raises(ValueError, match='overlapping first_row_ids'):
        updater.update_columns(pa.table({'_ROW_ID': [0], 'label': ['again']}), ['label'])
    commit = builder.new_commit()
    try:
        commit.commit(messages, 7) if stream else commit.commit(messages)
    finally:
        commit.close()
    read = table.new_read_builder()
    result = read.new_read().to_arrow(read.new_scan().plan().splits()).sort_by('id')
    assert result.to_pydict() == {'id': [1, 2, 3], 'v': [1, 20, 3], 'label': ['both', None, 'both']}


def test_direct_row_id_update_caches_executor_and_delegates_messages():
    table, execution = Mock(), Mock()
    data = pa.table({'_ROW_ID': [0], 'value': [10]})
    messages = execution.update_columns.return_value
    with patch('pypaimon.write.table_update_by_row_id.create_row_id_update_execution',
               return_value=execution) as prepare, \
            patch.object(PythonTableUpdateByRowId, '__init__', side_effect=AssertionError('Python initialized')):
        update = TableUpdateByRowId(table, 'user', BATCH_COMMIT_IDENTIFIER)
        assert update.update_columns(data, ['value']) is messages
        assert update.commit_messages is execution.commit_messages
        row = object()
        assert update.update_row_columns(row, [2, 0], ['value']) is execution.update_rows_columns.return_value
        prepare.assert_called_once_with(table, 'user', BATCH_COMMIT_IDENTIFIER, None)
    execution.update_columns.assert_called_once_with(data, ['value'])
    execution.update_rows_columns.assert_called_once_with([row], [[2, 0]], ['value'])
    assert not hasattr(update, '_merge_update_with_original')
    assert not hasattr(update, '_write_by_first_row_id')


def test_direct_row_id_execution_error_never_initializes_python():
    execution = Mock()
    execution.update_columns.side_effect = RuntimeError('already staged')
    with patch('pypaimon.write.table_update_by_row_id.create_row_id_update_execution', return_value=execution), \
            patch.object(PythonTableUpdateByRowId, '__init__', side_effect=AssertionError('Python fallback')):
        update = TableUpdateByRowId(Mock(), 'user', BATCH_COMMIT_IDENTIFIER)
        with pytest.raises(RuntimeError, match='already staged'):
            update.update_columns(pa.table({'_ROW_ID': [0], 'value': [10]}), ['value'])


def test_direct_delete_caches_executor_and_preserves_execution_error():
    execution = Mock()
    prepare_delete = 'pypaimon.write.table_delete.create_row_id_delete_execution'
    with patch(prepare_delete, return_value=execution.delete) as prepare, \
            patch.object(PythonTableDeleteByRowId, '__init__', side_effect=AssertionError('Python initialized')):
        table = Mock()
        delete = TableDeleteByRowId(table)
        assert delete.delete([1, 1]) is execution.delete.return_value
        execution.delete.side_effect = RuntimeError('already staged')
        with pytest.raises(RuntimeError, match='already staged'):
            delete.delete([2])
        prepare.assert_called_once_with(table, None)
    assert not hasattr(delete, '_scan_anchor_ranges')
    assert not hasattr(delete, '_write_deletion_vector_index')


def test_selected_python_row_id_coordinator_reuses_captured_index():
    info = RowIdFileIndex(snapshot_id=7, first_row_ids=[100])
    with patch('pypaimon.write.table_update_by_row_id.create_row_id_update_execution',
               side_effect=AssertionError('backend selected again')), \
            patch.object(RowIdFileIndex, 'from_table', side_effect=AssertionError('snapshot replanned')):
        update = PythonTableUpdateByRowId(Mock(), 'user', BATCH_COMMIT_IDENTIFIER, info)
        assert update.snapshot_id == 7
        assert update.first_row_ids == [100]
        assert update._first_row_id_index is info.first_row_id_index
        assert update.commit_messages == []


def test_selected_python_delete_coordinator_keeps_anchor_snapshot():
    table = Mock()
    anchor = Mock(file_name='data.parquet')
    plan = Mock()
    plan.snapshot_id.return_value = 7
    plan.groups.return_value = [(0, 2, Mock(files=[anchor]))]
    with patch.object(PythonTableDeleteByRowId, '_scan_anchor_ranges', side_effect=AssertionError('replanned')):
        snapshot_id, anchors = PythonTableDeleteByRowId(table, plan)._load_anchor_ranges()
        assert snapshot_id == 7
        assert anchors[0].anchor_file is anchor


def test_builder_row_id_rejects_unsupported_native_update():
    from pypaimon.write.table_update import BatchTableUpdate

    from pypaimon.execution.native.write import builder
    table = Mock(_write=builder)
    with patch('pypaimon.execution.native.write.native_update.create_native_update_by_row_id',
               side_effect=NotImplementedError) as prepare, \
            patch.object(RowIdFileIndex, 'from_table') as python_index:
        with pytest.raises(NotImplementedError, match='native.enabled=false'):
            BatchTableUpdate(table, 'user').new_update_by_row_id()
    prepare.assert_called_once()
    python_index.assert_not_called()


@pytest.mark.parametrize('operation', ['update', 'delete'])
def test_direct_native_row_id_api_does_not_import_python_execution(operation):
    source = r'''
import importlib.abc
import sys
from types import SimpleNamespace

class BlockPython(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.startswith('pypaimon.execution.python'):
            raise AssertionError('Native imported Python execution: ' + fullname)

sys.meta_path.insert(0, BlockPython())
import pyarrow as pa
from pypaimon.execution.native.write import native_update
from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
from pypaimon.write.table_delete import TableDeleteByRowId
from pypaimon.write.table_update_by_row_id import TableUpdateByRowId

class Execution:
    commit_messages = ['message']
    def update_columns(self, data, columns):
        assert data['_ROW_ID'].to_pylist() == [3] and columns == ['value']
        return self.commit_messages
    def delete_by_row_id(self, row_ids):
        assert row_ids == [3]
        return self.commit_messages

def create_update(table, user, identifier, plan, *, stream, owner):
    assert user == 'user' and identifier == BATCH_COMMIT_IDENTIFIER
    assert plan is None and stream is None and owner is None
    return Execution()

native_update.create_native_update_by_row_id = create_update
native_update.create_native_update = lambda table, commit_user, plan: Execution()
from pypaimon.execution.native.write import builder
table = SimpleNamespace(_write=builder, options={}, identifier=object(),
                        catalog_environment=SimpleNamespace(table_query_auth=lambda *args: None))
if sys.argv[1] == 'update':
    update = TableUpdateByRowId(table, 'user', BATCH_COMMIT_IDENTIFIER)
    assert update.update_columns(pa.table({'_ROW_ID': [3], 'value': [10]}), ['value']) == ['message']
else:
    assert TableDeleteByRowId(table).delete([3]) == ['message']
assert not any(name.startswith('pypaimon.execution.python') for name in sys.modules)
'''
    result = subprocess.run([sys.executable, '-c', source, operation],
                            cwd=str(Path(__file__).resolve().parents[3]),
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            universal_newlines=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
