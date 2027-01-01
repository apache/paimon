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

"""Batch startup modes based on data-file and snapshot creation times."""

import pickle
import json
from contextlib import closing
from dataclasses import replace

import pyarrow as pa
import pytest

from pypaimon.table.source.plan import plan_snapshot_id
from pypaimon import CatalogFactory, Schema
from pypaimon.table.source.split import split_files
from pypaimon.tests.commit_utils import message_files, python_messages
from pypaimon.table.table_factory import is_rust_table
from pypaimon.data.timestamp import Timestamp


SCHEMA = pa.schema([('id', pa.int64()), ('v', pa.string())])
_CREATION_STEP_MILLIS = 3_600_000


@pytest.fixture(params=[False, pytest.param(True, marks=pytest.mark.execution_defaults)])
def native_plan(request):
    if request.param:
        pytest.importorskip('pypaimon_rust.datafusion')
    return request.param


@pytest.fixture(params=['append', 'pk'])
def catalog(tmp_path, request, native_plan):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': native_plan})
    catalog.create_database('default', True)
    options = {
        'source.split.target-size': '1 b',
        'source.split.open-file-cost': '1 b',
    }
    primary_keys = []
    if request.param == 'pk':
        options['bucket'] = '1'
        primary_keys = ['id']
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        SCHEMA, primary_keys=primary_keys, options=options), False)
    return catalog


def _write(catalog, rows, creation_millis):
    """Commit one batch with controlled data-file creation times."""
    table = catalog.get_table('default.t')
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    files = []
    try:
        writer.write_arrow(pa.Table.from_pylist(rows, schema=SCHEMA))
        messages = python_messages(writer.prepare_commit())
        for message in messages:
            message.new_files = [
                replace(file, creation_time=Timestamp.from_epoch_millis(creation_millis))
                for file in message.new_files
            ]
            files.extend(message.new_files)
        commit.commit(messages)
    finally:
        writer.close()
        commit.close()
    snapshot = table.snapshot_manager().get_latest_snapshot()
    return snapshot.id, max(file.creation_time_epoch_millis() for file in files)


def _set_snapshot_time(catalog, snapshot_id, time_millis):
    table = catalog.get_table('default.t')
    manager = table.snapshot_manager()
    path = manager.get_snapshot_path(snapshot_id)
    snapshot = json.loads(table.file_io.read_file_utf8(path))
    snapshot['timeMillis'] = time_millis
    table.file_io.write_file(path, json.dumps(snapshot), overwrite=True)


def _read(catalog, options):
    table = catalog.get_table('default.t').copy(options)
    builder = table.new_read_builder()
    scan = builder.new_scan()
    plan = scan.plan()
    if is_rust_table(table):
        from pypaimon_rust import TableScan as RustTableScan
        assert isinstance(scan._execution, RustTableScan)
    rows = builder.new_read().to_arrow(plan.splits()).to_pylist()
    return plan, sorted(rows, key=lambda row: row['id'])


@pytest.fixture
def staged(catalog):
    """Two batches whose file and snapshot timestamps are fully controlled."""
    first_id, first_epoch = _write(catalog, [{'id': 1, 'v': 'first'}], 1_000_000_000_000)
    second_id, second_epoch = _write(
        catalog,
        [{'id': 2, 'v': 'second'}],
        1_000_000_000_000 + _CREATION_STEP_MILLIS,
    )
    # Both snapshots commit after the data files, so a creation timestamp
    # between the file times is older than every retained snapshot.
    first_snapshot_time = second_epoch + 1_000_000
    second_snapshot_time = second_epoch + 2_000_000
    _set_snapshot_time(catalog, first_id, first_snapshot_time)
    _set_snapshot_time(catalog, second_id, second_snapshot_time)
    return {
        'first_id': first_id,
        'second_id': second_id,
        'first_epoch': first_epoch,
        'second_epoch': second_epoch,
        'first_snapshot_time': first_snapshot_time,
        'second_snapshot_time': second_snapshot_time,
    }


def test_pin_preserves_scan_boundaries_after_new_commit(catalog, staged):
    table = catalog.get_table('default.t')
    first = staged['first_snapshot_time']
    second = staged['second_snapshot_time']
    windows = [
        {'scan.file-creation-time-millis': str(staged['second_epoch'])},
        {'scan.creation-time-millis': str(staged['second_epoch'])},
        {'scan.mode': 'latest-delta'},
        {'incremental-between': f"{staged['first_id']},{staged['second_id']}"},
        {'incremental-between-timestamp': f'{first},{second + 10_000_000}'},
    ]

    def read_ids(view):
        builder = view.new_read_builder()
        return builder.new_read().to_arrow(builder.new_scan().plan().splits())['id'].to_pylist()

    pinned = []
    full_views = []
    snapshot = table.latest_snapshot()
    for options in windows:
        view = table.copy(options)
        assert read_ids(view) == [2]
        pinned.extend([view.pin_read_view(), view.copy_with_snapshot(view.resolve_snapshot())])
        full_views.append(view.copy_with_snapshot(snapshot, full_scan=True))
    future = table.copy({'scan.creation-time-millis': str(second + 100)})
    before_append = future.resolve_snapshot()
    assert read_ids(future) == []
    snapshot_id, _ = _write(catalog, [{'id': 3, 'v': 'third'}], second + 1000)
    _set_snapshot_time(catalog, snapshot_id, second + 2000)

    assert future.resolve_snapshot().id == snapshot_id
    assert read_ids(future.copy_with_snapshot(before_append)) == []
    for view in pinned:
        assert read_ids(view) == [2]
        assert read_ids(view.copy({'read.parallelism': '1'}).pin_read_view()) == [2]
        assert read_ids(pickle.loads(pickle.dumps(view))) == [2]
    for view in full_views:
        assert sorted(read_ids(view)) == [1, 2]
        restored = pickle.loads(pickle.dumps(view.copy({'read.parallelism': '1'})))
        assert sorted(read_ids(restored)) == [1, 2]


def test_from_file_creation_time_reads_only_new_files(catalog, staged):
    threshold = (staged['first_epoch'] + staged['second_epoch']) // 2

    plan, rows = _read(catalog, {
        'scan.mode': 'from-file-creation-time',
        'scan.file-creation-time-millis': str(threshold),
    })

    assert rows == [{'id': 2, 'v': 'second'}]
    assert plan_snapshot_id(plan) == staged['second_id']


@pytest.mark.parametrize('key', ['scan.file-creation-time-millis', 'scan.creation-time-millis'])
def test_creation_time_keeps_only_new_data_evolution_columns(tmp_path, native_plan, key, monkeypatch):
    from pypaimon.execution.python.utils.data_evolution_utils import is_dedicated

    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': native_plan})
    catalog.create_database('default', True)
    data = pa.table({
        'id': [10, 11],
        'embedding': pa.array([[1., 2.], [3., 4.]], pa.list_(pa.float32(), 2)),
        'image': pa.array([b'a', b'b'], pa.large_binary()),
    })
    catalog.create_table('default.t', Schema.from_pyarrow_schema(data.schema, options={
        'row-tracking.enabled': 'true',
        'data-evolution.enabled': 'true',
        'vector.file.format': 'parquet',
    }), False)
    table = catalog.get_table('default.t')
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(data)
        messages = python_messages(writer.prepare_commit())
        # Both timestamps predate the first snapshot. Only the BLOB and
        # vector files meet the inclusive cutoff, as in Java's file filter.
        for message in messages:
            for file in message.new_files:
                millis = 1_000_000_000_000 + (_CREATION_STEP_MILLIS if is_dedicated(file) else 0)
                file.creation_time = Timestamp.from_epoch_millis(millis)
        threshold = max(f.creation_time_epoch_millis() for m in messages for f in m.new_files)
        commit.commit(messages)
    finally:
        writer.close()
        commit.close()

    reader = table.copy({key: str(threshold)}).new_read_builder().with_projection(
        ['id', 'embedding', 'image', '_ROW_ID', '_SEQUENCE_NUMBER'])
    scan = reader.new_scan()
    splits = scan.plan().splits()
    assert all(is_dedicated(f) for split in splits for f in split_files(split))
    if native_plan:
        from pypaimon.execution.python.read import table_read
        from pypaimon_rust import TableScan as RustTableScan
        assert isinstance(scan._execution, RustTableScan)
        monkeypatch.setattr(table_read, 'PythonTableRead', lambda *_: pytest.fail('Python reader ran'))
    assert reader.new_read().to_arrow(splits).to_pydict() == {
        'id': [None, None], 'embedding': [[1., 2.], [3., 4.]], 'image': [b'a', b'b'],
        '_ROW_ID': [0, 1], '_SEQUENCE_NUMBER': [1, 1],
    }


@pytest.mark.parametrize('delete', [False, True])
def test_creation_time_uses_partial_columns_and_snapshot_deletions(tmp_path, native_plan, delete):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': native_plan})
    catalog.create_database('default', True)
    catalog.create_table('default.t', Schema.from_pyarrow_schema(SCHEMA, options={
        'row-tracking.enabled': 'true',
        'data-evolution.enabled': 'true',
        'deletion-vectors.enabled': str(delete).lower(),
    }), False)
    _write(catalog, [{'id': 10, 'v': 'a'}, {'id': 11, 'v': 'b'}], 1_000_000_000_000)
    table = catalog.get_table('default.t')
    builder = table.new_batch_write_builder()
    with closing(builder.new_commit()) as commit:
        messages = builder.new_update().new_update_by_row_id().update_columns(
            pa.table({'_ROW_ID': [0, 1], 'v': ['x', 'y']}), ['v'])
        cutoff = message_files(messages[0])[0].creation_time_epoch_millis()
        commit.commit(messages)
    if delete:
        builder = table.new_batch_write_builder()
        with closing(builder.new_commit()) as commit:
            predicate = table.new_read_builder().new_predicate_builder().equal('id', 10)
            commit.commit(builder.new_update().delete_by_predicate(predicate))
    else:
        table.create_global_index('id', index_type='bitmap')

    reader = table.copy({'scan.file-creation-time-millis': str(cutoff)}).new_read_builder()
    reader.with_projection(['id', 'v', '_ROW_ID'])
    if not delete:
        reader.with_filter(reader.new_predicate_builder().is_null('id'))
    rows = reader.new_read().to_arrow(reader.new_scan().plan().splits()).to_pydict()
    assert rows == ({'id': [None], 'v': ['y'], '_ROW_ID': [1]} if delete else
                    {'id': [None, None], 'v': ['x', 'y'], '_ROW_ID': [0, 1]})
    if delete:
        chunks = reader.new_scan().with_chunk_shuffle(42, 1).plan().splits()
        assert len(chunks) == 1
        assert reader.new_read().to_arrow(chunks).to_pydict() == rows
    elif native_plan:
        unindexed = table.copy({'scan.file-creation-time-millis': str(cutoff), 'global-index.enabled': 'false'})
        reader = unindexed.new_read_builder().with_projection(['id', 'v', '_ROW_ID'])
        reader.with_filter(reader.new_predicate_builder().is_null('id'))
        scan = reader.new_scan()
        assert reader.new_read().to_arrow(scan.plan().splits()).to_pydict() == rows
        from pypaimon_rust import TableScan as RustTableScan
        assert isinstance(scan._execution, RustTableScan)


def test_from_file_creation_time_is_inclusive_and_option_implied(catalog, staged):
    # No explicit scan.mode: the option alone selects the mode.
    _, rows = _read(catalog, {
        'scan.file-creation-time-millis': str(staged['second_epoch']),
    })
    assert rows == [{'id': 2, 'v': 'second'}]

    _, rows = _read(catalog, {
        'scan.mode': 'from-file-creation-time',
        'scan.file-creation-time-millis': str(staged['second_epoch'] + 1),
    })
    assert rows == []


def test_from_creation_timestamp_starts_at_first_snapshot(catalog, staged):
    # Equal to the earliest snapshot time: that snapshot itself is the start.
    plan, rows = _read(catalog, {
        'scan.mode': 'from-creation-timestamp',
        'scan.creation-time-millis': str(staged['first_snapshot_time']),
    })
    assert rows == [{'id': 1, 'v': 'first'}]
    assert plan_snapshot_id(plan) == staged['first_id']

    plan, rows = _read(catalog, {
        'scan.mode': 'from-creation-timestamp',
        'scan.creation-time-millis': str(
            (staged['first_snapshot_time'] + staged['second_snapshot_time']) // 2),
    })
    assert rows == [{'id': 1, 'v': 'first'}, {'id': 2, 'v': 'second'}]
    assert plan_snapshot_id(plan) == staged['second_id']


def test_creation_time_option_selects_a_new_read_view(catalog):
    from pypaimon.execution.common.merge_inputs import _has_selected_read_view

    table = catalog.get_table('default.t')
    table = table.copy_with_snapshot(table.snapshot_manager().get_latest_snapshot())
    copied = table.copy({'scan.file-creation-time-millis': '1'})

    assert not copied.is_snapshot_pinned()
    assert _has_selected_read_view(copied)


def test_from_creation_timestamp_falls_back_to_file_creation_time(catalog, staged):
    # Older than every retained snapshot: read the latest snapshot but keep
    # only files created at or after the timestamp.
    threshold = (staged['first_epoch'] + staged['second_epoch']) // 2
    plan, rows = _read(catalog, {
        'scan.mode': 'from-creation-timestamp',
        'scan.creation-time-millis': str(threshold),
    })
    assert rows == [{'id': 2, 'v': 'second'}]
    assert plan_snapshot_id(plan) == staged['second_id']
