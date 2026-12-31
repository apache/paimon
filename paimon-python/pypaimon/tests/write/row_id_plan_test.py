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


import pickle
import sys
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.tests.split_utils import split_rows
from pypaimon.execution.native.rust_table import RustTable
from pypaimon.execution.common.row_id import capture_row_id_plan

pytestmark = pytest.mark.python_only


@pytest.fixture
def table(tmp_path):
    return _create_table(tmp_path)


def _create_table(tmp_path, **options):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), **options})
    catalog.create_database('default', True)
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int32()), ('v', pa.int32())]), options={
            'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
            'deletion-vectors.enabled': 'true'}), False)
    return catalog.get_table('default.t')


def _append(table, ids):
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    writer.write_arrow(pa.table({'id': ids, 'v': [0] * len(ids)},
                                schema=pa.schema([('id', pa.int32()), ('v', pa.int32())])))
    builder.new_commit().commit(writer.prepare_commit())
    writer.close()


@pytest.mark.execution_defaults
@pytest.mark.parametrize("native", [False, True])
def test_update_builder_reads_original_row_ids_from_worker_plan(tmp_path, native):
    from pypaimon.table.source.plan import plan_snapshot_id

    table = _create_table(tmp_path, **{'native.enabled': native})
    _append(table, [10, 20])
    builder = table.new_read_builder().for_update().with_projection(['id', '_ROW_ID'])
    plan = builder.new_scan().plan()
    worker_plan = pickle.loads(pickle.dumps(plan))
    _append(table, [30])

    assert builder.new_read().to_arrow(worker_plan).to_pydict() == {
        'id': [10, 20], '_ROW_ID': [0, 1]}
    assert plan_snapshot_id(table.new_read_builder().new_scan().plan()) > plan_snapshot_id(plan)


@pytest.mark.execution_defaults
def test_distributed_delete_restores_one_plan_per_worker_function(table):
    pytest.importorskip("ray")
    from ray import cloudpickle
    from pypaimon.ray.data_evolution_merge_join import distributed_delete_apply

    _append(table, [1, 2])
    _append(table, [3])
    source = Mock()
    mapped = source.map_batches.return_value.groupby.return_value.map_groups
    mapped.return_value.iter_batches.return_value = []
    with patch("ray.put", side_effect=lambda x: x), patch("ray.get", side_effect=lambda x: x) as get:
        distributed_delete_apply(source, table, num_partitions=1)
        assign = cloudpickle.loads(cloudpickle.dumps(source.map_batches.call_args[0][0]))
        delete = cloudpickle.loads(cloudpickle.dumps(mapped.call_args[0][0]))
        for row_id in (0, 2):
            result = delete(assign(pa.table({"_ROW_ID": [row_id]})))
            assert result["n_deleted"].to_pylist() == [1]
            assert pickle.loads(result["msgs_blob"][0].as_py())
        assert get.call_count == 2


@pytest.mark.execution_defaults
def test_distributed_lookup_selects_only_the_routed_group(table):
    pytest.importorskip("ray")
    from ray import cloudpickle
    from pypaimon.ray.data_evolution_merge_join import distributed_read_by_row_id

    _append(table, [1, 2])
    _append(table, [3])
    source = Mock()
    plan_type = type(capture_row_id_plan(table))
    select = plan_type.select

    def select_group(plan, ids):
        assert len(plan) == 1
        return select(plan, ids)

    with patch("ray.put", side_effect=lambda x: x), patch("ray.get", side_effect=lambda x: x) as get, \
            patch.object(plan_type, "select", select_group):
        distributed_read_by_row_id(source, table, ["id"], num_partitions=1)
        assign = source.map_batches.call_args[0][0]
        read = source.map_batches.return_value.groupby.return_value.map_groups.call_args[0][0]
        # Ray serializes the routing and reading functions into separate tasks.
        assign = cloudpickle.loads(cloudpickle.dumps(assign))
        read = cloudpickle.loads(cloudpickle.dumps(read))
        for row_id in (2, 0, 1):
            result = read(assign(pa.table({"_ROW_ID": [row_id]})))
            assert result.to_pylist() == [{"id": row_id + 1, "_ROW_ID": row_id}]
        assert get.call_count == 2


@pytest.mark.execution_defaults
def test_complete_shards_do_not_materialize_split_wrappers(table):
    for i in range(3):
        _append(table, [i])
    routing = capture_row_id_plan(table)
    with patch('pypaimon_rust.Plan.splits',
               side_effect=AssertionError('expanded splits for a worker')):
        for index, expected in enumerate(([0, 1], [2])):
            part = pickle.loads(pickle.dumps(routing.shard(index, 2)))
            assert part.snapshot_id() == routing.snapshot_id()
            assert part.first_row_ids() == expected
            assert len(part.plan()) == len(expected)
        assert len(routing.shard(3, 4)) == 0


@pytest.mark.execution_defaults
@pytest.mark.parametrize('native', [False, True])
def test_integer_chunks_route_and_select_against_one_snapshot(tmp_path, native):
    table = _create_table(tmp_path, **{'native.enabled': native})
    assert isinstance(table, RustTable) == native
    _append(table, [1, 2])
    _append(table, [3])
    plan = capture_row_id_plan(table)
    ids = pa.chunked_array([[99, 2, 0], [], [1, 0]], type=pa.uint32()).slice(1)
    assert plan.route(ids).to_pylist() == [2, 0, 0, 0]
    assert plan.first_row_ids() == [0, 2]
    assert plan.for_split(plan.groups()[1][2]).first_row_ids() == [2]
    assert [split_rows(s) for s in plan.group_plan(0, 2).splits()] == [2, 1]
    with pytest.raises(IndexError):
        plan.group_plan(0, 3)
    assert plan.route_by_bucket(ids).to_pylist() == [0, 0, 0, 0]
    assert [split_rows(split) for split in plan.select(ids).splits()] == [2, 1]
    for execute in (plan.route, plan.route_by_bucket, plan.select):
        with pytest.raises(TypeError):
            execute(pa.chunked_array([], type=pa.float64()))
        with pytest.raises(ValueError):
            execute(pa.chunked_array([[1], [None]], type=pa.int16()))
        with pytest.raises(pa.ArrowInvalid):
            execute(pa.chunked_array([[1], [2 ** 63]], type=pa.uint64()))


def test_single_group_uses_the_captured_index(table):
    _append(table, [1, 2])
    _append(table, [3])
    captured = capture_row_id_plan(table)
    group = captured.groups()[1]
    with patch.object(table._write, 'create_row_id_plan',
                      side_effect=AssertionError('rebuilt the captured plan')), \
            patch('pypaimon.read.table_scan.TableScan.plan', side_effect=AssertionError('worker replanned')):
        for worker in (captured.for_group(1), captured.for_groups(1, 2), captured.for_split(group[2])):
            assert worker.snapshot_id() == captured.snapshot_id()
            assert worker.first_row_ids() == [2]
            assert worker.route_by_bucket(pa.array([2])).to_pylist() == [2]
            assert [f.file_name for f in worker.plan().splits()[0].files] == [f.file_name for f in group[2].files]


@pytest.mark.execution_defaults
def test_scans_keep_their_projections_after_column_update(table):
    _append(table, [1, 2])
    write = table.new_batch_write_builder()
    update = write.new_update().new_update_by_row_id()
    write.new_commit().commit(update.update_columns(pa.table({'_ROW_ID': [0], 'v': [9]}), ['v']))

    builder = table.new_read_builder().with_projection(['id'])
    source = builder.new_scan()
    reader = builder.new_read()
    scan = builder.with_projection(['v']).new_scan()
    assert builder.new_read().to_arrow(scan.plan())['v'].to_pylist() == [9, 0]
    projected, = source.plan().splits()
    complete, = source.plan(all_files=True).splits()
    assert len(projected.data_files()) == 1
    assert len(complete.data_files()) == 2
    assert any(file.write_cols == ['v'] for file in complete.data_files())
    assert reader.to_arrow(source.plan())['id'].to_pylist() == [1, 2]


@pytest.mark.execution_defaults
def test_routing_keeps_uninspected_scan_in_rust(table):
    _append(table, [1, 2])
    _append(table, [3])
    with patch('pypaimon_rust.Plan.splits',
               side_effect=AssertionError('unexpected split materialization')):
        plan = table.new_read_builder().new_scan().plan(all_files=True)
        assert plan.snapshot_id() == 2
        assert plan.stats() is not None
        with patch('pypaimon_rust.TableScan.plan',
                   side_effect=AssertionError('built a split plan for file metadata')):
            ranges = table.new_read_builder().with_limit(1).new_scan().file_group_ranges()
        assert [(r.from_, r.to) for r in ranges] == [(0, 1), (2, 2)]
        routing = capture_row_id_plan(table, plan)
        assert routing.first_row_ids() == [0, 2]
        shard = pickle.loads(pickle.dumps(routing.group_plan(1, 2)))
        assert shard.snapshot_id() == 2
        assert table.new_read_builder().new_read().to_arrow(shard)['id'].to_pylist() == [3]
        workers = pickle.loads(pickle.dumps([routing.for_group(i) for i in range(len(routing))]))
        assert [table.new_read_builder().new_read().to_arrow(worker.plan())['id'].to_pylist()
                for worker in workers] == [[1, 2], [3]]
        assert routing.route(pa.array([0, 2])).to_pylist() == [0, 2]
        restored = pickle.loads(pickle.dumps(routing))
        assert len(restored) == len(routing)
        selected = restored.select(pa.array([0]))
        counters = selected.stats().to_dict()
        assert counters['final_splits'] == counters['final_files'] == 1
        assert counters['manifest_entries_read'] == plan.stats().manifest_entries_read > 0
        assert 0 < counters['planned_data_file_bytes'] < plan.stats().planned_data_file_bytes
        for worker in workers:
            assert worker.plan().stats().manifest_entries_read == plan.stats().manifest_entries_read
            assert worker.plan().stats().final_files == 1
        assert routing.group_plan(0, 1).stats().to_dict() == counters
        recaptured = pickle.loads(pickle.dumps(capture_row_id_plan(table, selected)))
        assert recaptured.route(pa.array([0])).to_pylist() == [0]
    assert recaptured.plan().stats().to_dict() == counters
    assert selected.snapshot_id() == plan.snapshot_id()
    assert selected.stats().final_splits == len(selected.splits())
    assert pickle.loads(pickle.dumps(plan)).splits()[0].row_count() == plan.splits()[0].row_count()
    plan.splits().clear()
    assert len(capture_row_id_plan(table, plan)) == 2
    assert len(capture_row_id_plan(table, plan[:0])) == 0


@pytest.mark.execution_defaults
def test_native_capture_and_shard_keep_the_selected_view(tmp_path):
    from pypaimon_rust.datafusion import RowIdPlan

    table = _create_table(tmp_path, **{'native.enabled': True})
    empty = capture_row_id_plan(table)
    _append(table, [1, 2])
    _append(table, [3])
    assert len(pickle.loads(pickle.dumps(empty))) == 0 and empty.snapshot_id() is None
    with patch.object(RustTable, 'resolve_snapshot', side_effect=AssertionError('separate head lookup')), \
            patch.object(RustTable, 'copy_with_snapshot', side_effect=AssertionError('builder rebuilt')), \
            patch('pypaimon.execution.native.rust_table._snapshot', side_effect=AssertionError('eager snapshot')):
        captured = capture_row_id_plan(table)
        _append(table, [4])
        restored = pickle.loads(pickle.dumps(captured))
        assert isinstance(restored, RowIdPlan)
    assert captured.snapshot_id() == restored.snapshot_id() == 2
    assert restored.first_row_ids() == [0, 2]
    assert restored.plan().stats().final_files == 2
    worker = pickle.loads(pickle.dumps(restored.for_groups(1, 2)))
    assert isinstance(worker, RowIdPlan)
    assert worker.snapshot_id() == 2 and worker.first_row_ids() == [2]


@pytest.mark.execution_defaults
def test_native_plan_keeps_incremental_head_without_promoting_changes_to_mutation_groups(tmp_path):
    table = _create_table(tmp_path, **{'native.enabled': True})
    for value in (1, 2, 3):
        _append(table, [value])
    incremental = table.copy({'incremental-between': '1,2'})
    plan = incremental.new_read_builder().new_scan().plan(all_files=True)
    assert plan.snapshot_id() == 2
    assert plan.snapshot().id() == 3
    with pytest.raises(ValueError, match='full snapshot file groups'):
        capture_row_id_plan(incremental)


def test_captured_update_and_delete_keep_snapshot_without_manifest_rescan(table):
    _append(table, [1, 2])
    captured = pickle.loads(pickle.dumps(capture_row_id_plan(table)))
    _append(table, [3])
    assert captured.snapshot_id() == 1
    assert captured.first_row_ids() == [0]
    assert [(start, end) for start, end, _ in captured.groups()] == [(0, 1)]

    from pypaimon.write.table_update_by_row_id import TableUpdateByRowId
    from pypaimon.write.table_delete import TableDeleteByRowId
    with patch('pypaimon.read.table_scan.TableScan.plan', side_effect=AssertionError('worker replanned')):
        updater = TableUpdateByRowId(table, 'planned', 1, captured)
        updates = updater.update_columns(pa.table({'_ROW_ID': [1], 'v': [9]}), ['v'])
        deletes = TableDeleteByRowId(table, captured).delete([0])
    assert updates and deletes
    assert all(message.check_from_snapshot == 1 for message in updates + deletes)
    with pytest.raises(ValueError, match='valid range'):
        TableUpdateByRowId(table, 'foreign', 2, captured).update_columns(
            pa.table({'_ROW_ID': [2], 'v': [9]}), ['v'])


def test_self_merge_tasks_transport_only_their_complete_captured_group(table):
    from pypaimon.ray.data_evolution_merge_join import (
        build_self_merge_update_plan, distributed_self_merge_update_apply)
    from pypaimon.write.merge_types import TargetColumnRef, _NormalizedClause
    from pypaimon.execution.python.write.row_id_plan import PythonRowIdPlan
    from pypaimon.write.table_update_by_row_id import TableUpdateByRowId

    _append(table, [1, 2])
    _append(table, [3, 4])
    messages = TableUpdateByRowId(table, 'partial', 1).update_columns(
        pa.table({'_ROW_ID': [0], 'v': [9]}), ['v'])
    table.new_batch_write_builder().new_commit().commit(messages)

    clauses = [_NormalizedClause({'v': TargetColumnRef('v')})]
    schema = pa.schema([('id', pa.int32()), ('v', pa.int32())])
    projection = table._write.merge_transforms().plan_merge(
        schema, None, {'_ROW_ID': '_ROW_ID'}, clauses, []).updates
    plan = build_self_merge_update_plan(table=table, clauses=clauses, projection=projection)
    assert len(plan.row_id_plan) == 2
    expected = {start: {file.file_name for file in split.files}
                for start, _, split in plan.row_id_plan.groups()}
    assert max(len(names) for names in expected.values()) == 2
    _append(table, [5])
    submitted = []

    def submit(context, captured):
        assert not hasattr(context, 'row_id_plan'), 'shared context includes whole-table metadata'
        assert isinstance(captured, PythonRowIdPlan)
        captured = pickle.loads(pickle.dumps(captured))
        assert len(captured.groups()) == len(captured.plan().splits()) == 1
        assert context.scan_table.resolve_snapshot().id == captured.snapshot_id() == plan.row_id_plan.snapshot_id()
        start, _, split = captured.groups()[0]
        assert {file.file_name for file in split.files} == expected[start]
        assert captured.plan().splits() == [split]
        submitted.append(start)
        return start

    scheduler = SimpleNamespace(
        put=lambda value: value, remote=lambda function: SimpleNamespace(remote=submit),
        wait=lambda pending, **kwargs: (pending[:1], pending[1:]), get=lambda ref: ([], 0, None))
    with patch.dict(sys.modules, {'ray': scheduler}):
        assert distributed_self_merge_update_apply(plan, num_partitions=2) == ([], 0, None)
    assert submitted == list(expected)


@pytest.mark.execution_defaults
def test_unchanged_plan_retains_native_splits(table):
    if not isinstance(table, RustTable):
        pytest.skip("Requires Rust splits")
    from pypaimon_rust import Plan, RowIdPlan

    _append(table, [1, 2])
    plan = table.new_read_builder().new_scan().plan(all_files=True)
    with patch('pypaimon.common.split_serializer.serialize_split_v1',
               side_effect=AssertionError('re-encoded a native split')):
        captured = capture_row_id_plan(table, plan)
        assert len(captured.groups()) == 1
        assert isinstance(captured, RowIdPlan)
        assert isinstance(captured.plan(), Plan)
        assert captured.plan().snapshot_id() == 1

        split, = captured.plan().splits()
        assert split.data_files()
        with patch.object(table, '_native_table', side_effect=AssertionError('looked up split schema')):
            restored, = pickle.loads(pickle.dumps(captured.plan())).splits()
        assert restored.serialize() == split.serialize()
        assert captured.for_split(split).first_row_ids() == [0]


@pytest.mark.execution_defaults
def test_captured_plan_does_not_construct_python_index(table):
    _append(table, [1, 2])
    plan = table.new_read_builder().new_scan().plan(all_files=True)
    split = plan.splits()[0]
    with patch('pypaimon.common.split_serializer.serialize_split_v1',
               side_effect=AssertionError('Unexpected split conversion')), \
            patch('pypaimon.execution.python.write.row_id_file_index.RowIdFileIndex.from_splits',
                  side_effect=AssertionError('Python index loaded')):
        captured = capture_row_id_plan(table, plan)
        restored = pickle.loads(pickle.dumps(captured))
        assert len(restored) == restored.bucket_count() == 1
        selection = restored.select(pa.array([0]))
        assert isinstance(selection, type(plan))
        selected, = selection.splits()
        assert selected.row_ranges() == [(0, 0)]
        assert selection.splits() is not selection.splits()
        assert restored.route(pa.array([0, 1])) == captured.route(pa.array([0, 1]))
    selected, = captured.for_split(split).plan().splits()
    assert [file.file_name for file in selected.data_files()] == [file.file_name for file in split.data_files()]
    assert pickle.loads(pickle.dumps(captured)).snapshot_id() == plan.snapshot_id()


@pytest.mark.execution_defaults
def test_planned_native_factory_applies_plan_before_creating_writer(table):
    from pypaimon.execution.native.write.native_update import create_native_update_by_row_id
    _append(table, [1])
    captured = capture_row_id_plan(table)
    core = Mock()
    update = core.new_batch_write_builder.return_value.with_commit_user.return_value.new_update.return_value
    with patch('pypaimon.execution.native.write.native_update._native_table', return_value=core):
        operation = create_native_update_by_row_id(table, 'user', (1 << 63) - 1, captured)
    update.with_plan.assert_called_once()
    wire, = update.with_plan.call_args.args
    assert wire is captured
    assert wire.snapshot_id() == captured.snapshot_id()
    update.new_update_by_row_id.assert_called_once_with()
    assert operation is update.new_update_by_row_id.return_value


@pytest.mark.execution_defaults
def test_planned_native_authorization_error_is_not_replayed(table):
    from pypaimon.write.table_update_by_row_id import create_row_id_update_execution
    _append(table, [1])
    captured = capture_row_id_plan(table)
    failure = PermissionError('worker grant denied')
    with patch('pypaimon.execution.native.write.native_update.create_native_update_by_row_id',
               side_effect=failure), \
            patch('pypaimon.execution.python.write.table_update_by_row_id.PythonTableUpdateByRowId',
                  side_effect=AssertionError('Python replay')):
        with pytest.raises(PermissionError) as raised:
            create_row_id_update_execution(table, 'user', 1, captured)
    assert raised.value is failure


@pytest.mark.execution_defaults
@pytest.mark.parametrize('native', [False, True])
@pytest.mark.parametrize('operation', ['update', 'delete'])
def test_foreign_row_id_plan_is_rejected_before_writing(tmp_path, native, operation):
    from pypaimon.write.table_update_by_row_id import create_row_id_update_execution
    from pypaimon.write.table_delete import create_row_id_delete_execution

    source, target = [_create_table(tmp_path / name, **{'native.enabled': native})
                      for name in ('source', 'target')]
    for table in (source, target):
        _append(table, [1])
    worker = pickle.loads(pickle.dumps(capture_row_id_plan(source).for_group(0)))
    with pytest.raises(ValueError, match='different table'):
        if operation == 'update':
            create_row_id_update_execution(target, 'user', 1, worker)
        else:
            create_row_id_delete_execution(target, worker)


def test_captured_split_requires_the_complete_group(table):
    _append(table, [1, 2])
    captured = capture_row_id_plan(table)
    from dataclasses import replace
    unrelated = replace(captured.plan().splits()[0].files[0], file_name='not-captured.parquet')
    from pypaimon.table.source.split import DataSplit
    split = DataSplit(files=[unrelated], partition=captured.plan().splits()[0].partition, bucket=0)
    with pytest.raises(ValueError, match='complete captured'):
        captured.for_split(split)


@pytest.mark.execution_defaults
def test_capture_routes_complete_file_groups_for_index_selection(table):
    from pypaimon.utils.range import Range
    from pypaimon_rust import Split

    _append(table, [1, 2])
    indexed = table.new_read_builder().new_scan().with_row_ranges([Range(1, 1)]).plan()
    original, = indexed.splits()
    captured = capture_row_id_plan(table.copy_without_time_travel({}), indexed)
    assert captured.snapshot_id() == indexed.snapshot_id()
    assert captured.groups()[0][:2] == (0, 1)
    assert captured.route(pa.array([0, 1])).to_pylist() == [0, 0]
    complete, = captured.plan().splits()
    assert isinstance(complete, Split)
    assert complete.row_count() == 2
    assert [f.path for f in complete.files()] == [f.path for f in original.files()]
    assert original.row_ranges() == [(1, 1)]


def test_capture_keeps_query_auth_rules_when_normalizing_and_grouping(table):
    from pypaimon.catalog.table_query_auth import TableQueryAuthResult
    from pypaimon.table.source.indexed_split import IndexedSplit
    from pypaimon.execution.python.read.plan import Plan
    from pypaimon.table.source.query_auth_split import QueryAuthSplit
    from pypaimon.utils.range import Range

    _append(table, [1, 2])
    plan = table.new_read_builder().new_scan().plan(all_files=True)
    original = plan.splits()[0]
    grant = TableQueryAuthResult(['restricted-row-filter'], {})
    indexed = Plan([QueryAuthSplit(IndexedSplit(original, [Range(1, 1)]), grant)], plan.snapshot_id)
    table = table.copy_without_time_travel({})
    captured = capture_row_id_plan(table, indexed)
    # A caller requesting a group by its unwrapped split cannot discard its grant.
    group = captured.groups()[0][2]
    retained = captured.for_split(original).plan().splits()[0]
    key = captured.route(pa.array([1]))[0].as_py()
    by_key = captured.for_first_row_id(key).plan().splits()[0]
    for routed in (captured.plan().splits()[0], group, retained, by_key):
        assert isinstance(routed, QueryAuthSplit)
        assert routed.auth_result.filter == grant.filter
        assert routed.auth_result.column_masking == grant.column_masking
        assert routed.split.snapshot_id == original.snapshot_id
        assert routed.split.row_count == original.row_count
        assert not isinstance(routed.split, IndexedSplit)


@pytest.mark.execution_defaults
@pytest.mark.parametrize('layout', ['external', 'dedicated'])
@pytest.mark.parametrize('authorized', [False, True])
def test_mutation_plan_retains_bucket_and_external_layout(table, layout, authorized):
    from dataclasses import replace
    from pypaimon_rust import Plan, Split
    from pypaimon.catalog.table_query_auth import TableQueryAuthResult
    from pypaimon.table.source.query_auth_split import QueryAuthSplit
    from pypaimon.table.source.split import DataSplit
    from pypaimon.common.split_serializer import serialize_split_v1
    from pypaimon.table.source.deletion_file import DeletionFile
    from pypaimon.tests.split_utils import python_split

    _append(table, [1, 2])
    read_plan = table.new_read_builder().new_scan().plan(all_files=True)
    source = python_split(read_plan[0])
    files = list(source.files)
    if layout == 'external':
        path = str(table.table_path) + '-external/' + files[0].file_name
        files[0] = replace(files[0], external_path=path, file_path=path)
    else:
        files.append(replace(files[0], file_name='payload.blob', write_cols=['payload'],
                             file_path=str(table.table_path) + '-blobs/payload.blob'))
    deletion = DeletionFile(str(table.table_path) + '/index/dv', 4, 12, 1)
    split = DataSplit(files, source.partition, source.bucket, data_deletion_files=[deletion] * len(files),
                      snapshot_id=read_plan.snapshot_id(), bucket_path=source.bucket_path)
    grant = TableQueryAuthResult(['restricted-row-filter'], {})
    selected = QueryAuthSplit(split, grant) if authorized else split
    native = Split.deserialize(serialize_split_v1(selected), schema=table._native_table().schema())
    captured = capture_row_id_plan(table, Plan(read_plan.snapshot_id(), [native]))
    transported = pickle.loads(pickle.dumps(captured.for_group(0).plan()))[0]
    assert transported.bucket_path() == native.bucket_path()
    if authorized:
        assert transported.auth_result().filter == grant.filter
        assert transported.auth_result().column_masking == grant.column_masking
    else:
        assert transported.auth_result() is None
    assert transported.deletion_files() == native.deletion_files()
    assert [file.path for file in transported.files()] == [file.path for file in native.files()]


@pytest.mark.execution_defaults
@pytest.mark.parametrize("native", [False, True])
def test_preplanned_ray_worker_keeps_update_mode_and_task_limit(tmp_path, native):
    pytest.importorskip("ray")
    from ray import cloudpickle

    table = _create_table(tmp_path, **{'native.enabled': native})
    _append(table, [10, 20])
    builder = table.new_read_builder().for_update().with_projection(['id', '_ROW_ID'])
    plan = builder.new_scan().plan()
    driver = builder.new_read()
    with patch('pypaimon.ray.datasource.create_ray_dataset', side_effect=lambda provider, **kwargs: provider):
        provider = driver.to_ray(plan)
    factory = cloudpickle.loads(cloudpickle.dumps(provider.reader_factory(1)))
    worker = factory()
    assert worker.update_read
    assert worker.to_arrow(plan).to_pydict() == {'id': [10], '_ROW_ID': [0]}
    assert driver.limit is None
    assert driver.to_arrow(plan).to_pydict() == {'id': [10, 20], '_ROW_ID': [0, 1]}
