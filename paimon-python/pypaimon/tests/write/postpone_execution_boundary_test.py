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

from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.tests.commit_utils import bucket_plan, plan_counts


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


def _data(partitions):
    return pa.table({'id': pa.array(range(len(partitions)), type=pa.int32()), 'p': partitions,
                     'value': list(range(len(partitions)))})


def _statistics(dataset, planner, table):
    return dataset, planner.input_statistics(dataset)


@pytest.mark.parametrize('overwrite', [False, True])
def test_ray_planning_uses_native_metadata_and_input_routing(tmp_path, forbid_python_execution, overwrite):
    pytest.importorskip('ray')
    table = _table(tmp_path)
    builder = table._write.postpone_write_builder(table, bucket_plan(table, {('existing',): 3}))
    seed = builder.new_write()
    try:
        seed.write_arrow(_data(['existing']))
        builder.new_commit().commit(seed.prepare_commit())
    finally:
        seed.close()

    writer = table.new_postpone_fixed_bucket_write_builder().new_write()
    data = _data(['existing'] + ['new'] * 4)
    try:
        with patch('pypaimon.ray.write._collect_partition_stats', side_effect=_statistics), \
                patch('pypaimon.ray.write._write_primary_key_groups') as write:
            writer.write_ray(data, overwrite=overwrite)
        args = write.call_args.kwargs
        expected = {('existing',): 1 if overwrite else 3, ('new',): 2}
        assert plan_counts(args['postpone_bucket_plan']) == expected
        buckets = args['bucket_router'].route(data).to_pylist()
        assert 0 <= buckets[0] < expected[('existing',)]
        assert all(0 <= bucket < 2 for bucket in buckets[1:])
    finally:
        writer.close()


@pytest.mark.parametrize('overwrite', [False, True])
def test_ray_explicit_plan_keeps_resolved_counts(tmp_path, forbid_python_execution, overwrite):
    pytest.importorskip('ray')
    table = _table(tmp_path)
    expected = {('existing',): 7}
    writer = table._write.postpone_write_builder(table, bucket_plan(table, expected)).new_write()
    try:
        with patch('pypaimon.ray.write._collect_partition_stats', side_effect=_statistics), \
                patch('pypaimon.ray.write._write_primary_key_groups') as write:
            writer.write_ray(_data(['existing']), overwrite=overwrite)
        assert plan_counts(write.call_args.kwargs['postpone_bucket_plan']) == expected
    finally:
        writer.close()


@pytest.mark.parametrize('failure', [RuntimeError('metadata unavailable'), ValueError('conflicting bucket counts')])
def test_metadata_preparation_failure_propagates_before_input(tmp_path, forbid_python_execution, failure):
    table = _table(tmp_path)
    with patch('pypaimon.execution.native.table._native_table') as native:
        builder = native.return_value.new_postpone_fixed_bucket_write_builder.return_value
        builder.new_bucket_planner.side_effect = failure
        with pytest.raises(type(failure)) as raised:
            table._write.create_postpone_bucket_planner(table)
        assert raised.value is failure


def test_ray_execution_failure_does_not_replay_python_planning(tmp_path, forbid_python_execution):
    pytest.importorskip('ray')
    table = _table(tmp_path)
    writer = table.new_postpone_fixed_bucket_write_builder().new_write()
    failure = TimeoutError('Ray task may have written files')
    try:
        with patch('pypaimon.ray.write._collect_partition_stats', side_effect=_statistics), \
                patch('pypaimon.ray.write._write_primary_key_groups', side_effect=failure) as write:
            with pytest.raises(TimeoutError) as raised:
                writer.write_ray(_data(['existing']))
            assert raised.value is failure
            write.assert_called_once()
    finally:
        writer.close()


def test_bucket_plan_keeps_a_partition_named_total_buckets(tmp_path, forbid_python_execution):
    from pypaimon_rust import PostponeBucketPlanner
    table = _table(tmp_path, 'total_buckets')
    counts = {('west',): 3, ('east',): 7}
    planner = table._write.create_postpone_bucket_planner(table, bucket_plan(table, counts))
    assert isinstance(planner, PostponeBucketPlanner)
    assert plan_counts(planner.current_plan()) == counts
