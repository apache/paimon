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

"""Compare split metadata across execution backends in parity tests."""

from contextlib import contextmanager
from unittest.mock import Mock, patch

import pytest

from pypaimon.table.source.split import is_native_split
from pypaimon.table.source.deletion_file import DeletionFile
from pypaimon.utils.path import to_file_io_path
from pypaimon.utils.range import Range


SCAN_PLANS = (
    pytest.param(lambda scan: scan.plan(), id='plan'),
    pytest.param(lambda scan: scan.plan(all_files=True), id='all_files'),
)


def scan_with_stats(scan):
    from pypaimon.execution.python.read.table_scan import PythonTableScan
    if isinstance(scan, PythonTableScan):
        return scan.scan_with_stats()
    plan = scan.plan()
    return plan, plan.stats()


def mock_native_split(file_name='data.parquet', file_size=1):
    from unittest.mock import Mock
    from pypaimon_rust import Split
    split = Mock(spec=Split)
    split.data_files.return_value = [Mock(file_name=file_name, file_size=file_size, row_count=1, schema_id=0)]
    return split


def split_bucket(split):
    return split.bucket() if is_native_split(split) else split.bucket


def split_rows(split):
    return split.row_count() if is_native_split(split) else split.row_count


def split_snapshot(split):
    return split.snapshot_id() if is_native_split(split) else split.snapshot_id


def split_streaming(split):
    return split.is_streaming() if is_native_split(split) else split.is_streaming


def split_raw(split):
    return split.raw_convertible() if is_native_split(split) else split.raw_convertible


def split_ranges(split):
    ranges = getattr(split, 'row_ranges', lambda: None)()
    return [Range(*r) for r in ranges] if is_native_split(split) and ranges is not None else ranges


def split_deletions(split):
    if not is_native_split(split):
        return split.data_deletion_files
    files = split.deletion_files()
    return None if files is None else [
        None if f is None else DeletionFile(to_file_io_path(f[0]), *f[1:]) for f in files]


def python_split(split):
    """Build an editable fixture only when a test constructs its own reader input."""
    if not is_native_split(split):
        return split
    from pypaimon.common.split_serializer import deserialize_split_v1
    from pypaimon.schema.data_types import DataField
    files = split.data_files()
    keys = files[0].key_stats.fields if files else None
    return deserialize_split_v1(split.serialize(),
                                [DataField.from_dict(f) for f in split.partition_fields()],
                                [DataField.from_dict(f) for f in keys or ()])


@contextmanager
def observe_reads(reader_type=None, methods=None):
    """Count real SDK reads without substituting a planner or reader."""
    from pypaimon_rust import TableRead
    from contextlib import ExitStack
    calls = Mock()
    reader_type = reader_type or TableRead

    def observe(method):
        def counted(reader, *args, **kwargs):
            calls(reader, *args, **kwargs)
            return method(reader, *args, **kwargs)
        return counted

    with ExitStack() as stack:
        for name in methods or ('to_arrow', 'to_arrow_batch_reader', '_row_batches'):
            stack.enter_context(patch.object(reader_type, name, observe(getattr(reader_type, name))))
        yield calls


@contextmanager
def no_replanning():
    from pypaimon.execution.python.read.table_scan import PythonTableScan
    from pypaimon_rust import TableScan
    with patch.object(PythonTableScan, 'plan', side_effect=AssertionError('worker replanned')), \
            patch.object(TableScan, 'plan', side_effect=AssertionError('worker replanned')):
        yield
