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

import pyarrow as pa
import pytest

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.predicate import Predicate
from pypaimon.execution.native import read as native_builder
from pypaimon.read.scan_request import ScanRequest
from pypaimon.execution.python.read.scanner.file_scanner import FileScanner, apply_push_down_limit
from pypaimon.read.read_builder import ReadBuilder
from pypaimon.schema.data_types import AtomicType, DataField
from pypaimon.utils.range import Range


class _Split:
    partition = None

    def __init__(self, merged):
        self._merged = merged

    def merged_row_count(self):
        return self._merged


def _builder():
    table = SimpleNamespace(
        is_primary_key_table=False, partition_keys=['pt'],
        options=CoreOptions.from_dict({'data-evolution.enabled': 'true'}),
        _read=native_builder)
    return ReadBuilder(table).with_limit(10)


def test_scan_captures_projection_and_partition_spec_on_creation():
    fields = [DataField(0, 'pt', AtomicType('INT'))]
    spec = {'pt': 'one'}
    builder = _builder().with_read_type(fields).with_partition_filter(spec)
    spec['pt'] = 'two'
    scan = builder.new_scan()
    builder.with_partition_filter({'pt': 'three'})
    fields.clear()
    assert [field.name for field in scan._request.read_type] == ['pt']
    assert scan._request.partition_filter == {'pt': 'one'}


def test_scan_copy_and_empty_selection_are_independent_of_input_edits():
    ranges = [Range(1, 5)]
    scan = _builder().new_scan().with_row_ranges(ranges)
    ranges[0].to = 7
    ranges.clear()
    copied = copy(scan).with_row_ranges(ranges).with_shard(1, 2)
    ranges.append(Range(0, 0))
    assert scan._request.row_ranges == ((1, 5),)
    assert scan._request.shard is None
    assert copied._request.row_ranges == ()
    assert copied._request.shard == (1, 2)
    with patch('pypaimon.execution.native.read.create_scan', side_effect=[object(), object()]):
        assert copied._execution is not scan._execution


def test_scan_keeps_arrow_chunks_until_execution():
    ids = pa.chunked_array([[3, 1], [2, 3]], type=pa.int64())
    scan = _builder().new_scan().with_row_ranges(ids)
    assert scan._request.row_ranges is ids
    assert copy(scan)._request.row_ranges is ids


def test_invalid_changes_do_not_replace_a_configured_request():
    scan = _builder().new_scan().with_slice(0, 1).with_global_index_result(object())
    request = scan._request
    with pytest.raises(ValueError, match='with_shard and with_slice'):
        scan.with_shard(0, 2)
    with pytest.raises(ValueError, match='mutually exclusive'):
        scan.with_row_ranges([])
    with pytest.raises(ValueError, match='chunk_size'):
        scan.with_chunk_shuffle(1, 0)
    assert scan._request is request


def test_planner_receives_limit_and_selection_once_per_plan():
    scan = _builder().new_scan().with_shard(1, 3).with_row_ranges([Range(1, 3)])
    with patch('pypaimon.execution.native.read.create_scan') as native:
        assert scan.plan() is native.return_value.plan.return_value
        before = native.call_args.args[0]._request
        scan.with_row_ranges([]).with_shard(0, 2)
        assert scan.plan() is native.return_value.plan.return_value
    assert native.call_count == 2
    after = native.call_args.args[0]._request
    assert before.row_ranges == ((1, 3),) and before.shard == (1, 3)
    assert after.row_ranges == () and after.shard == (0, 2)
    assert before.read_limit == after.read_limit == 10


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
        table=_builder().table, _request=ScanRequest(), limit=None,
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
                            _read=SimpleNamespace(create_scan=lambda scan: None))
    assert ReadBuilder(table).new_scan()._request == ScanRequest()
