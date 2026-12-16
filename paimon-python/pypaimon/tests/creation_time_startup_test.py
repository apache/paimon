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

import json
from dataclasses import replace

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.data.timestamp import Timestamp


SCHEMA = pa.schema([('id', pa.int64()), ('v', pa.string())])
_CREATION_STEP_MILLIS = 3_600_000


@pytest.fixture(params=[False, pytest.param(True, marks=pytest.mark.native_plan)])
def native_plan(request):
    if request.param:
        pytest.importorskip('pypaimon_rust.datafusion')
    return request.param


@pytest.fixture(params=['append', 'pk'])
def catalog(tmp_path, request, native_plan):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    options = {
        'write.native.enabled': 'false',
        'read.native.enabled': 'false',
        'scan.native-plan.enabled': str(native_plan).lower(),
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
        messages = writer.prepare_commit()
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
    if table.options.native_plan_enabled():
        assert scan._execution._is_native
        files = scan._execution.plan_files(False, False)
        assert files is not None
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


def test_from_file_creation_time_reads_only_new_files(catalog, staged):
    threshold = (staged['first_epoch'] + staged['second_epoch']) // 2

    plan, rows = _read(catalog, {
        'scan.mode': 'from-file-creation-time',
        'scan.file-creation-time-millis': str(threshold),
    })

    assert rows == [{'id': 2, 'v': 'second'}]
    assert plan.snapshot_id == staged['second_id']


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
    assert plan.snapshot_id == staged['first_id']

    plan, rows = _read(catalog, {
        'scan.mode': 'from-creation-timestamp',
        'scan.creation-time-millis': str(
            (staged['first_snapshot_time'] + staged['second_snapshot_time']) // 2),
    })
    assert rows == [{'id': 1, 'v': 'first'}, {'id': 2, 'v': 'second'}]
    assert plan.snapshot_id == staged['second_id']


def test_creation_time_option_selects_a_new_read_view(catalog):
    from pypaimon.write.merge_inputs import _has_selected_read_view

    table = catalog.get_table('default.t')
    table._read_snapshot = table.snapshot_manager().get_latest_snapshot()
    copied = table.copy({'scan.file-creation-time-millis': '1'})

    assert not hasattr(copied, '_read_snapshot')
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
    assert plan.snapshot_id == staged['second_id']
