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

"""Java AbstractBatchTableScan L0 filtering, including native planning."""

import json
from dataclasses import replace
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon.table.source.plan import plan_snapshot_id
from pypaimon.table.source.split import split_files
from pypaimon.tests.commit_utils import python_messages
from pypaimon.execution.native.rust_table import RustTable
from pypaimon import CatalogFactory, Schema


SCHEMA = pa.schema([('id', pa.int64()), ('v', pa.string())])


def _table(tmp_path, engine, dv, mor):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        SCHEMA, primary_keys=['id'], options={
            'write-only': 'true', 'bucket': '1', 'merge-engine': engine,
            'deletion-vectors.enabled': str(dv).lower(),
            'deletion-vectors.merge-on-read': str(mor).lower(),
            'source.split.target-size': '1 b',
            'source.split.open-file-cost': '1 b',
        }), False)
    return catalog.get_table('default.t')


def _write(table, rows, timestamp, level=0, overwrite=False):
    builder = table.new_batch_write_builder()
    if overwrite:
        builder.overwrite()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.Table.from_pylist(rows, schema=SCHEMA))
        messages = python_messages(writer.prepare_commit())
        # A unique-key file marked L1 models the output of Java compaction.
        # Subsequent unmerged updates stay at L0.
        for message in messages:
            message.new_files = [replace(file, level=level) for file in message.new_files]
        commit.commit(messages)
    finally:
        writer.close()
        commit.close()
    manager = table.snapshot_manager()
    path = manager.get_snapshot_path(manager.get_latest_snapshot().id)
    snapshot = json.loads(table.file_io.read_file_utf8(path))
    snapshot['timeMillis'] = timestamp
    table.file_io.write_file(path, json.dumps(snapshot), overwrite=True)


def _read(table, predicate=None):
    builder = table.new_read_builder()
    if predicate is not None:
        builder.with_filter(predicate)
    scan = builder.new_scan()
    if isinstance(table, RustTable):
        with patch(
                'pypaimon.execution.python.read.scanner.file_scanner.FileScanner.scan',
                side_effect=AssertionError('native fallback')):
            plan = scan.plan()
    else:
        plan = scan.plan()
    return plan, sorted(builder.new_read().to_arrow(plan.splits()).to_pylist(), key=lambda row: row['id'])


@pytest.mark.parametrize('engine,dv,mor,skip_l0', [
    ('first-row', False, False, True),
    ('deduplicate', True, False, True),
    ('deduplicate', True, True, False),
    ('deduplicate', False, False, False),
])
def test_batch_scan_level_filter_and_value_predicate(tmp_path, engine, dv, mor, skip_l0):
    table = _table(tmp_path, engine, dv, mor)
    _write(table, [{'id': 1, 'v': 'base'}], 100, level=1)
    _write(table, [{'id': 1, 'v': 'updated'}, {'id': 2, 'v': 'new'}], 200)
    expected = ([{'id': 1, 'v': 'base'}] if skip_l0 else
                [{'id': 1, 'v': 'updated'}, {'id': 2, 'v': 'new'}])
    plan, rows = _read(table)
    assert rows == expected
    assert plan_snapshot_id(plan) == 2
    assert sum(len(split_files(split)) for split in plan.splits()) == (1 if skip_l0 else 2)
    pb = table.new_read_builder().new_predicate_builder()
    for value in ('base', 'updated', 'absent'):
        _, rows = _read(table, pb.equal('v', value))
        assert rows == [row for row in expected if row['v'] == value]
    assert _read(table.copy({'scan.snapshot-id': '1'}))[1] == [{'id': 1, 'v': 'base'}]


@pytest.mark.parametrize('engine,dv', [('first-row', False), ('deduplicate', True)])
def test_write_and_incremental_scans_keep_l0(tmp_path, engine, dv):
    table = _table(tmp_path, engine, dv, False)
    _write(table, [{'id': 1, 'v': 'base'}], 100, level=1)
    _write(table, [{'id': 1, 'v': 'updated'}, {'id': 2, 'v': 'new'}], 200)
    scan = table.new_read_builder().new_scan()
    assert sum(len(split_files(split)) for split in scan.plan().splits()) == 1
    assert sum(len(split_files(split)) for split in scan.plan(all_files=True).splits()) == 2
    assert sum(len(split_files(split)) for split in scan.plan().splits()) == 1
    incremental = table.copy({'incremental-between-timestamp': '100,200'})
    plan = incremental.new_read_builder().new_scan().plan()
    assert [file.level for split in plan.splits() for file in split_files(split)] == [0]
    assert _read(incremental)[1] == [{'id': 1, 'v': 'updated'}, {'id': 2, 'v': 'new'}]


@pytest.mark.parametrize('override', [None, 'false'])
def test_copy_can_disable_persisted_merge_on_read(tmp_path, override):
    table = _table(tmp_path, 'deduplicate', True, True)
    _write(table, [{'id': 1, 'v': 'base'}], 100, level=1)
    _write(table, [{'id': 1, 'v': 'updated'}], 200)
    assert _read(table)[1] == [{'id': 1, 'v': 'updated'}]
    table = table.copy({'deletion-vectors.merge-on-read': override})
    assert _read(table)[1] == [{'id': 1, 'v': 'base'}]


@pytest.mark.parametrize('engine,dv', [('first-row', False), ('deduplicate', True)])
def test_listing_partitions_includes_level_zero_without_changing_batch_scan(tmp_path, engine, dv):
    from pypaimon.tests.table_utils import partition_rows
    from pypaimon.table.source.split import split_partition

    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    catalog.create_table('default.parts', Schema.from_pyarrow_schema(
        SCHEMA, partition_keys=['v'], primary_keys=['v', 'id'], options={
            'write-only': 'true', 'bucket': '1', 'merge-engine': engine,
            'deletion-vectors.enabled': str(dv).lower(),
        }), False)
    table = catalog.get_table('default.parts')
    _write(table, [{'id': 1, 'v': 'base'}], 100, level=1)
    _write(table, [{'id': 2, 'v': 'pending'}], 200)
    scan = table.new_read_builder().new_scan()
    split, = scan.plan().splits()
    assert split_partition(split).values == ['base']
    assert sorted(row['partition'] for row in partition_rows(table)) == ['v=base', 'v=pending']
    parts = catalog.list_partitions_paged('default.parts').elements
    assert sorted(part.spec['v'] for part in parts) == ['base', 'pending']
    assert len(scan.plan().splits()) == 1


def test_first_row_streaming_and_overwrite_see_uncompacted_files(tmp_path):
    table = _table(tmp_path, 'first-row', False, False)
    _write(table, [{'id': 1, 'v': 'before'}], 100)
    assert _read(table)[1] == []
    stream = table.new_stream_read_builder().new_streaming_scan()
    plan = stream.plan()
    stream.close()
    assert sum(len(split_files(split)) for split in plan.splits()) == 1
    assert table.new_read_builder().new_read().to_arrow(plan.splits()).to_pylist() == [
        {'id': 1, 'v': 'before'}]

    _write(table, [{'id': 2, 'v': 'after'}], 200, overwrite=True)
    builder = table.new_read_builder()
    plan = builder.new_scan().plan(all_files=True)
    assert sum(len(split_files(split)) for split in plan.splits()) == 1
    assert builder.new_read().to_arrow(plan.splits()).to_pylist() == [{'id': 2, 'v': 'after'}]
