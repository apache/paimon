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

from copy import copy
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options import Options
from pypaimon.common.predicate import Predicate
from pypaimon.execution.native.read.plan import NativeTableScan
from pypaimon.read.scan_request import ScanRequest
from pypaimon.execution.python.read.scanner.file_scanner import FileScanner, apply_push_down_limit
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
    scan._scan_configuration = ScanRequest(row_ranges=((1, 3),))
    scan.file_scanner = None
    scan.predicate = predicate
    scan.limit = 10
    scan.partition_predicate = None
    scan._read_type = [DataField(0, 'pt', AtomicType('INT'))]
    return scan


def test_request_captures_shared_scanner_settings_and_local_projection():
    scan = _scan()
    source = _scan()
    scanner = scan.file_scanner = source.file_scanner
    before = scan._scan_request()
    scanner._row_ranges[0].to = 8
    scanner.limit = 2
    scanner.predicate = None
    scanner.idx_of_this_subtask, scanner.number_of_para_subtasks = 1, 3
    scan._read_type.append(DataField(1, 'extra', AtomicType('STRING')))
    after = scan._scan_request()

    assert before.row_ranges == ((1, 3),)
    assert after.row_ranges == ((1, 8),)
    assert before.read_limit == 10 and after.read_limit == scan.limit == 2
    assert before.read_predicate is not None and after.read_predicate is scan.predicate is None
    assert (after.idx_of_this_subtask, after.number_of_para_subtasks) == (1, 3)
    assert len(before.read_type) == 1 and len(after.read_type) == 2


def test_partition_inspection_resolves_aliases_without_using_nested_leaves():
    scan = _scan()
    scan.table.fields = scan._read_type
    alias = Predicate('equal', 1, 'alias', [1], ['pt'])
    nested = Predicate('equal', 0, 'pt', [2], ['payload', 'pt'])
    scan.predicate = Predicate('and', None, None, [alias, nested])
    assert scan.file_scanner.partition_key_predicate == Predicate('equal', 0, 'pt', [1], ['pt'])
    scan.predicate = Predicate('or', None, None, [alias, nested])
    assert scan.file_scanner.partition_key_predicate is None


def test_local_update_captures_live_borrowed_filters_and_ranges():
    source, scan = _scan(), _scan()
    scan.file_scanner = source.file_scanner
    source.file_scanner._row_ranges[0].to = 8
    source.partition_predicate = {'pt': 'one'}
    source.limit = 2
    scan.with_chunk_shuffle(7, 4)
    source.file_scanner._row_ranges[0].to = 9
    source.partition_predicate['pt'] = 'two'
    source.limit = 3
    request = scan._scan_request()
    assert request.row_ranges == ((1, 8),)
    assert request.partition_filter == {'pt': 'one'}
    assert request.read_limit == 2
    assert request.chunk_shuffle == (7, 4)
    assert source._scan_request().chunk_shuffle is None


def test_local_limit_preserves_the_borrowed_index_selection():
    source, scan = _scan(), _scan()
    result = object()
    source.file_scanner._row_ranges = None
    source.file_scanner._global_index_result = result
    scan.file_scanner = source.file_scanner
    scan.limit = 2
    assert scan._scan_request().read_limit == 2
    assert scan._scan_request().global_index_result is result
    assert source._scan_request().read_limit == 10


def test_borrowed_scanner_validates_before_detaching():
    source, scan = _scan(), _scan()
    scan.file_scanner = source.with_slice(0, 1).file_scanner
    with pytest.raises(ValueError, match='with_shard and with_slice'):
        scan.with_shard(0, 2)
    source.limit = 1
    assert scan._scan_request().read_limit == 1


def test_borrowed_scanner_keeps_target_table_constraints():
    source, scan = _scan(), _scan()
    scan._scan_configuration = ScanRequest(is_primary_key_table=True)
    source.file_scanner.data_evolution = True
    scan.file_scanner = source.file_scanner
    with pytest.raises(NotImplementedError, match='Primary key tables'):
        scan.with_slice(0, 1)
    with pytest.raises(ValueError, match='data evolution tables'):
        scan.with_row_ranges([Range(1, 2)])


def test_custom_scanner_does_not_supply_the_authorized_query():
    scan = _scan()
    scan.file_scanner = SimpleNamespace(limit=2, predicate=None)
    request = scan._scan_request()
    assert request.read_limit == 10
    assert request.read_predicate is scan.predicate


def test_empty_selection_clears_in_place_scanner_edits():
    scan = _scan()
    scan.table.options = CoreOptions.from_dict({'data-evolution.enabled': 'true'})
    scan.with_row_ranges([])
    scan.file_scanner._row_ranges.append(Range(0, 0))
    assert scan._scan_request().row_ranges == ((0, 0),)
    scan.with_row_ranges([])
    assert scan._scan_request().row_ranges == ()


def test_file_scanner_edits_survive_recreating_the_view():
    scan = _scan()
    scan.file_scanner._row_ranges[0].to = 5
    scan.file_scanner = None
    assert scan._scan_request().row_ranges == ((1, 5),)
    assert scan.file_scanner._row_ranges[0].to == 5


def test_copy_freezes_projection_and_partition_filter_before_opening_a_scanner():
    scan = _scan()
    scan.table._read_builder_type = SimpleNamespace(create_scan=NativeTableScan)
    scan.partition_predicate = {'pt': 'one'}
    copied = copy(scan)
    scan._read_type.append(DataField(1, 'extra', AtomicType('STRING')))
    scan.partition_predicate['pt'] = 'two'
    assert [field.name for field in copied._scan_request().read_type] == ['pt']
    assert copied.partition_predicate == {'pt': 'one'}
    assert scan._file_scanner is copied._file_scanner is None


def test_copy_rebinds_an_existing_file_scanner():
    scan = _scan()
    scan.table._read_builder_type = SimpleNamespace(create_scan=NativeTableScan)
    scan.file_scanner.skip_level0 = False
    copied = copy(scan)
    copied.file_scanner.with_shard(1, 2)
    assert copied._scan_request().idx_of_this_subtask == 1
    assert copied._scan_request().skip_level0 is False
    assert scan._scan_request().idx_of_this_subtask is None


def test_copied_scan_keeps_its_own_mutable_ranges():
    scan = _scan()
    scan.table._read_builder_type = SimpleNamespace(create_scan=NativeTableScan)
    scan.file_scanner._row_ranges[0].to = 5
    copied = copy(scan)
    copied.file_scanner._row_ranges[0].to = 9
    assert scan._scan_request().row_ranges == ((1, 5),)
    assert copied._scan_request().row_ranges == ((1, 9),)


def test_prepare_observes_the_latest_public_scanner_configuration():
    scan = _scan()
    with patch.object(NativeTableScan, '_has_scanner_hooks', return_value=False), \
            patch('pypaimon.execution.native.read.plan.native_plan') as native:
        assert NativeTableScan(scan).plan() is native.return_value
        assert native.call_args[0][1].row_ranges == ((1, 3),)
        scan.file_scanner._row_ranges = []
        scan.file_scanner.idx_of_this_subtask, scan.file_scanner.number_of_para_subtasks = 1, 3
        assert NativeTableScan(scan).plan() is native.return_value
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
            return ScanRequest(read_limit=2, idx_of_this_subtask=0, number_of_para_subtasks=2)

    result = object()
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
    scanner = SimpleNamespace(
        table=_scan().table, start_pos_of_this_subtask=None, limit=None, _global_index_result=None,
        _row_ranges=None, auth_has_non_partition_filter=False,
        _user_predicate=Predicate('equal', 0, 'payload', [1]))
    with pytest.raises(ValueError, match='only partition keys'):
        FileScanner._validate_chunk_shuffle_compat(scanner)
    scanner._user_predicate = None
    scanner._row_ranges = []
    with pytest.raises(ValueError, match='row ranges'):
        FileScanner._validate_chunk_shuffle_compat(scanner)


def test_scan_request_does_not_parse_table_options():
    table = SimpleNamespace(is_primary_key_table=False,
                            _read_builder_type=SimpleNamespace(create_scan=lambda scan: None))
    assert TableScan(table, None, None)._scan_request() == ScanRequest()
