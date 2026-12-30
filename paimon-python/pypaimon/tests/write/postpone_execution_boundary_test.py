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

"""Ray input grouping must not allocate a Python file execution backend."""

from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.execution.native.write.native_write import NativePostponeFixedBucketTableWrite
from pypaimon.write.bucket_plan import PostponeBucketPlan


def _table(tmp_path, partition_name='p'):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': True})
    catalog.create_database('default', True)
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int32()), (partition_name, pa.string()), ('value', pa.int64())]),
        primary_keys=['id', partition_name], partition_keys=[partition_name], options={
            'bucket': '-2', 'postpone.batch-write-fixed-bucket': 'true',
            'postpone.target-row-num-per-bucket': '2',
            'postpone.batch-write-fixed-bucket.max-parallelism': '8',
        }), False)
    return catalog.get_table('default.t')


def _native_table(table):
    native = Mock()
    native.new_postpone_fixed_bucket_write_builder.return_value.resolve_bucket_plan.return_value = pa.record_batch([
        pa.array(['existing']), pa.array([3], type=pa.int32())], names=['p', 'total_buckets'])
    return native


@pytest.fixture
def native_input_sdk(monkeypatch):
    import pypaimon_rust.datafusion as sdk

    def planner(_schema, known):
        core = Mock()
        core.current_plan.return_value = known
        core.plan.return_value = known
        return core

    def router(_schema):
        core = Mock()
        core.with_bucket_plan.return_value = core
        core.route.side_effect = lambda batch: pa.array([0] * batch.num_rows, type=pa.int32())
        return core

    monkeypatch.setattr(sdk, 'PostponeBucketPlanner', Mock(side_effect=planner))
    monkeypatch.setattr(sdk, 'BucketRouter', Mock(side_effect=router))


@pytest.fixture
def forbid_python_execution():
    with patch('pypaimon.execution.python.write.postpone_bucket.PythonPostponeBucketPlanner.__init__',
               side_effect=AssertionError('Python bucket planner was constructed')), \
            patch('pypaimon.execution.python.write.row_key_extractor.RowKeyExtractor.__init__',
                  side_effect=AssertionError('Python row-key extractor was constructed')), \
            patch('pypaimon.execution.python.read.scanner.file_scanner.FileScanner.__init__',
                  side_effect=AssertionError('Python file scanner was constructed')), \
            patch('pypaimon.execution.python.write.table_write.PythonTableWrite.__init__',
                  side_effect=AssertionError('Python data writer was constructed')):
        yield


@pytest.mark.parametrize('overwrite', [False, True])
@pytest.mark.usefixtures("native_input_sdk")
def test_ray_planning_uses_native_metadata_and_input_routing(
        tmp_path, forbid_python_execution, overwrite):
    pytest.importorskip('ray')
    table = _table(tmp_path)
    core = Mock()
    writer = NativePostponeFixedBucketTableWrite(table, 'user', None, None, core)
    dataset = Mock()
    expected = {('existing',): 1 if overwrite else 3, ('new',): 8, ('pending',): 1}
    native_table = _native_table(table)
    with patch('pypaimon.execution.native.write.postpone_bucket._native_table',
               return_value=native_table), \
            patch('pypaimon.execution.native.write.input_routing._native_table',
                  return_value=native_table), \
            patch('pypaimon.execution.native.write.postpone_bucket.NativePostponeBucketPlanner.plan',
                  return_value=PostponeBucketPlan(expected)), \
            patch('pypaimon.write.ray_datasink._collect_partition_stats', return_value=(
                dataset, {('existing',): (2, 0), ('new',): (9, 0), ('pending',): (1, 0)})), \
            patch('pypaimon.write.ray_datasink._write_primary_key_groups') as write:
        writer.write_ray(dataset, overwrite=overwrite)
        args = write.call_args[1]
        assert args['postpone_bucket_plan'].as_dict() == expected
        batch = pa.record_batch([[1, 2], ['existing', 'new'], [10, 20]], names=['id', 'p', 'value'])
        buckets = args['bucket_router'].route(batch).to_pylist()
        assert 0 <= buckets[0] < expected[('existing',)]
        assert 0 <= buckets[1] < 8
        if overwrite:
            native_table.new_postpone_fixed_bucket_write_builder.assert_not_called()
        else:
            native_table.new_postpone_fixed_bucket_write_builder.return_value.resolve_bucket_plan.assert_called_once()
        assert writer._native_writer is not None
        core.write_arrow.assert_not_called()
    writer.close()


@pytest.mark.usefixtures("native_input_sdk")
def test_ray_explicit_plan_does_not_load_metadata(tmp_path, forbid_python_execution):
    pytest.importorskip('ray')
    table = _table(tmp_path)
    from pypaimon.execution.native.write.postpone_bucket import _ArrowBucketPlan
    expected = {('existing',): 7}
    explicit = _ArrowBucketPlan(PostponeBucketPlan(expected).to_arrow(table))
    writer = NativePostponeFixedBucketTableWrite(table, 'user', None, explicit, Mock())
    dataset = Mock()
    native_table = _native_table(table)
    with patch('pypaimon.execution.native.write.postpone_bucket._native_table',
               return_value=native_table), \
            patch('pypaimon.execution.native.write.input_routing._native_table',
                  return_value=_native_table(table)), \
            patch('pypaimon.write.ray_datasink._collect_partition_stats', return_value=(dataset, {})), \
            patch('pypaimon.write.ray_datasink._write_primary_key_groups') as write:
        with patch.object(explicit, 'as_dict', side_effect=AssertionError('converted Arrow plan to dict')):
            writer.write_ray(dataset)
        assert write.call_args[1]['postpone_bucket_plan'].as_dict() == expected
        native_table.new_postpone_fixed_bucket_write_builder.assert_not_called()
    writer.close()


@pytest.mark.usefixtures("native_input_sdk")
def test_metadata_preparation_failure_propagates_before_input(tmp_path):
    from pypaimon.write.input_adapter import create_postpone_bucket_planner
    from pypaimon.execution.python.write.postpone_bucket import PythonPostponeBucketPlanner

    table = _table(tmp_path)
    with patch('pypaimon.execution.native.write.postpone_bucket._native_table',
               side_effect=RuntimeError('native metadata unavailable')), \
            patch.object(PythonPostponeBucketPlanner, '_load_bucket_metadata',
                         return_value={('existing',): 3}) as load, \
            patch('pypaimon.execution.python.write.postpone_bucket.PythonPostponeBucketPlanner',
                  wraps=PythonPostponeBucketPlanner) as pure:
        with pytest.raises(RuntimeError, match='native metadata unavailable'):
            create_postpone_bucket_planner(table)
        pure.assert_not_called()
        load.assert_not_called()


@pytest.mark.usefixtures("native_input_sdk")
def test_ray_execution_failure_does_not_replay_python_planning(tmp_path, forbid_python_execution):
    pytest.importorskip('ray')
    table = _table(tmp_path)
    writer = NativePostponeFixedBucketTableWrite(table, 'user', None, None, Mock())
    dataset = Mock()
    failure = TimeoutError('Ray task may have written files')
    with patch('pypaimon.execution.native.write.postpone_bucket._native_table',
               return_value=_native_table(table)), \
            patch('pypaimon.execution.native.write.input_routing._native_table',
                  return_value=_native_table(table)), \
            patch('pypaimon.write.ray_datasink._collect_partition_stats', return_value=(dataset, {})), \
            patch('pypaimon.write.ray_datasink._write_primary_key_groups', side_effect=failure) as write:
        with pytest.raises(TimeoutError) as raised:
            writer.write_ray(dataset)
        assert raised.value is failure
        write.assert_called_once()
        assert writer._native_writer is not None
    writer.close()


def test_direct_public_bucket_planner_uses_native_execution(tmp_path, forbid_python_execution):
    from pypaimon.write.postpone_bucket import PostponeBucketPlanner

    table = _table(tmp_path)
    planner = PostponeBucketPlanner(table, known_num_buckets={('existing',): 3})
    batch = pa.record_batch([pa.array(range(4), pa.int32()), ['existing'] + ['new'] * 3,
                             pa.array(range(4), pa.int64())], names=['id', 'p', 'value'])
    stats = planner.input_partition_stats(batch)
    assert stats == {('new',): (3, 0)}
    assert planner.plan(stats).as_dict() == {('existing',): 3, ('new',): 2}


def test_bucket_metadata_reports_core_conflicts(tmp_path, forbid_python_execution):
    from pypaimon.execution.native.write.postpone_bucket import NativePostponeBucketPlanner

    table = _table(tmp_path)
    native = _native_table(table)
    failure = ValueError('Existing postpone files contain conflicting total bucket counts')
    native.new_postpone_fixed_bucket_write_builder.return_value.resolve_bucket_plan.side_effect = failure
    with patch('pypaimon.execution.native.write.postpone_bucket._native_table', return_value=native):
        with pytest.raises(ValueError, match='conflicting total bucket counts') as raised:
            NativePostponeBucketPlanner(table)
    assert raised.value is failure


def test_bucket_plan_keeps_a_partition_named_total_buckets(tmp_path):
    from pypaimon.execution.native.write.postpone_bucket import NativePostponeBucketPlanner

    table = _table(tmp_path, 'total_buckets')
    native = _native_table(table)
    native.new_postpone_fixed_bucket_write_builder.return_value.resolve_bucket_plan.return_value = pa.record_batch([
        pa.array(['west', 'east']), pa.array([3, 7], type=pa.int32())],
        names=['total_buckets', 'total_buckets'])
    with patch('pypaimon.execution.native.write.postpone_bucket._native_table', return_value=native):
        assert NativePostponeBucketPlanner._load_bucket_metadata(table).as_dict() == {('west',): 3, ('east',): 7}
