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

"""Shared requests keep Native planning independent of Python execution."""

from types import SimpleNamespace
from unittest.mock import patch

import pytest

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options import Options
from pypaimon.common.predicate import Predicate
from pypaimon.execution.native.read.plan import NativeTableScan
from pypaimon.read.plan import Plan
from pypaimon.read.scan_request import ScanRequest
from pypaimon.execution.python.read.scanner.file_scanner import apply_push_down_limit, validate_chunk_shuffle_compat
from pypaimon.read.table_scan import TableScan
from pypaimon.schema.data_types import AtomicType, DataField
from pypaimon.utils.range import Range


class _Split:
    partition = None

    def __init__(self, merged):
        self._merged = merged

    def merged_row_count(self):
        return self._merged


def _scan():
    predicate = Predicate('equal', 0, 'pt', [1])
    scan = TableScan.__new__(TableScan)
    scan.table = SimpleNamespace(
        is_primary_key_table=False, partition_keys=['pt'], options=CoreOptions(Options({})))
    scan.file_scanner = SimpleNamespace(
        predicate=predicate, _user_predicate=predicate,
        partition_key_predicate=predicate, _explicit_partition_filter=False,
        auth_has_non_partition_filter=False, limit=10,
        data_evolution=True, deletion_vectors_enabled=False,
        idx_of_this_subtask=None, number_of_para_subtasks=None,
        start_pos_of_this_subtask=None, end_pos_of_this_subtask=None,
        chunk_shuffle=None, _global_index_result=None, _row_ranges=[Range(1, 3)])
    scan.predicate = predicate
    scan.limit = 10
    scan.partition_predicate = None
    scan._read_type = [DataField(0, 'pt', AtomicType('INT'))]
    return scan


def test_request_recaptures_external_configuration_and_authorization_changes():
    scan = _scan()
    before = scan._scan_request()
    scanner = scan.file_scanner
    scanner._row_ranges[0].to = 8
    scanner.limit = 2
    scanner.predicate = None
    scanner.auth_has_non_partition_filter = True
    scanner.idx_of_this_subtask, scanner.number_of_para_subtasks = 1, 3
    scan._read_type.append(DataField(1, 'extra', AtomicType('STRING')))
    after = scan._scan_request()

    assert before.row_ranges == ((1, 3),)
    assert after.row_ranges == ((1, 8),)
    assert before.limit == 10 and after.limit == 2
    assert after.read_limit == 10
    assert after.predicate is None and after.read_predicate is scan.predicate
    assert after.user_predicate is scan.predicate
    assert not before.auth_has_non_partition_filter and after.auth_has_non_partition_filter
    assert (after.idx_of_this_subtask, after.number_of_para_subtasks) == (1, 3)
    assert len(before.read_type) == 1 and len(after.read_type) == 2


def test_prepare_observes_the_latest_public_scanner_configuration():
    scan = _scan()
    with patch.object(NativeTableScan, '_has_scanner_hooks', return_value=False), \
            patch('pypaimon.execution.native.read.plan.native_plan', return_value=Plan([], 7)) as native:
        assert NativeTableScan(scan).plan().snapshot_id == 7
        assert native.call_args[0][1].row_ranges == ((1, 3),)
        scan.file_scanner._row_ranges = []
        scan.file_scanner.idx_of_this_subtask, scan.file_scanner.number_of_para_subtasks = 1, 3
        assert NativeTableScan(scan).plan().snapshot_id == 7
        assert native.call_args[0][1].row_ranges == ()
        request = native.call_args[0][1]
        assert (request.idx_of_this_subtask, request.number_of_para_subtasks) == (1, 3)


def test_planner_receives_limit_with_shard_and_keeps_the_result():
    class Scan:
        _file_scanner = None
        table = SimpleNamespace(options=CoreOptions(Options({})))

        @property
        def file_scanner(self):
            raise AssertionError('Native planning touched a Python scanner')

        def _scan_request(self):
            return ScanRequest(limit=2, read_limit=2, idx_of_this_subtask=0, number_of_para_subtasks=2)

    result = Plan([_Split(2), _Split(8)], 7)
    with patch('pypaimon.execution.native.read.plan.native_plan', return_value=result) as native:
        plan = NativeTableScan(Scan()).plan()
    assert plan is result
    assert native.call_args[0][1].read_limit == 2
    request = native.call_args[0][1]
    assert (request.idx_of_this_subtask, request.number_of_para_subtasks) == (0, 2)


def test_metadata_limit_uses_merged_counts_and_keeps_unknown_counts():
    options = dict(limit=3, deletion_vectors_enabled=True, data_evolution=False,
                   non_partition_filter=False, auth_has_non_partition_filter=False,
                   explicit_partition_filter=False, predicate=None)
    splits = [_Split(2), _Split(2), _Split(8)]
    assert apply_push_down_limit(splits, **options) == splits[:2]
    unknown = [splits[0], _Split(None), splits[2]]
    assert apply_push_down_limit(unknown, **options) is unknown


@pytest.mark.parametrize('changes', [
    {'data_evolution': True, 'deletion_vectors_enabled': True},
    {'auth_has_non_partition_filter': True},
    {'non_partition_filter': True, 'predicate': Predicate('equal', 0, 'payload', [1])},
    {'explicit_partition_filter': True, 'predicate': Predicate('equal', 0, 'pt', [1])},
])
def test_metadata_limit_waits_for_row_filters_and_deletion_vectors(changes):
    class UnreadSplit:
        def merged_row_count(self):
            raise AssertionError('Unsafe metadata LIMIT inspected row counts')

    options = dict(limit=1, deletion_vectors_enabled=False, data_evolution=False,
                   non_partition_filter=False, auth_has_non_partition_filter=False,
                   explicit_partition_filter=False, predicate=None)
    options.update(changes)
    splits = [UnreadSplit()]
    assert apply_push_down_limit(splits, **options) is splits


def test_chunk_validation_keeps_the_original_filter_and_empty_range_selection():
    options = dict(is_primary_key_table=False, start_pos_of_this_subtask=None, limit=None,
                   global_index_result=None, auth_has_non_partition_filter=False, partition_keys=('pt',))
    with pytest.raises(ValueError, match='only partition keys'):
        validate_chunk_shuffle_compat(**options, user_predicate=Predicate('equal', 0, 'payload', [1]), row_ranges=None)
    with pytest.raises(ValueError, match='row ranges'):
        validate_chunk_shuffle_compat(**options, user_predicate=None, row_ranges=())


def test_scan_request_does_not_parse_table_options():
    table = SimpleNamespace(is_primary_key_table=False, partition_keys=['pt'])
    assert ScanRequest.for_table(table) == ScanRequest()
