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

from pypaimon.table.source.plan import plan_snapshot_id
from pypaimon.tests.split_utils import split_bucket, split_deletions, split_rows, split_snapshot, split_streaming
from pypaimon.table.source.split import is_native_split, split_files, split_partition
from pypaimon.table.table_factory import is_rust_table
from pypaimon.execution.python.write.table_delete import PythonTableDeleteByRowId
import json
from collections import Counter
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.execution.python.deletionvectors.bitmap_deletion_vector import BitmapDeletionVector
from pypaimon.execution.native.runtime import (native_runtime_available)
from pypaimon.execution.common.commit_message import CommitMessage


pytestmark = [pytest.mark.execution_defaults, pytest.mark.skipif(
    not native_runtime_available(),
    reason='pypaimon-rust not installed')]


def _create_chunk_table(kind, tmp_path):
    de = kind.startswith('de')
    dv = kind.endswith('dv')
    row_tracking = de or kind.startswith('append-row-tracking')
    fields = [('id', pa.int64()), ('p', pa.string())]
    options = {'file.format': 'parquet', 'source.split.target-size': '1b',
               'source.split.open-file-cost': '1b'}
    if row_tracking:
        options['row-tracking.enabled'] = 'true'
    if de:
        fields.append(('payload', pa.large_binary()))
        options.update({'data-evolution.enabled': 'true',
                        'blob.target-file-size': '1b'})
    if dv:
        options['deletion-vectors.enabled'] = 'true'
    schema = pa.schema(fields)
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        schema, partition_keys=['p'], options=options), False)
    table = catalog.get_table('default.t')
    expected = []
    for start in (0, 6):
        rows = [{'id': i, 'p': (None, 'a', 'b')[i % 3]} for i in range(start, start + 6)]
        if de:
            for row in rows:
                row['payload'] = ('payload-%d' % row['id']).encode()
        expected.extend(rows)
        builder = table.new_batch_write_builder()
        writer, commit = builder.new_write(), builder.new_commit()
        try:
            writer.write_arrow(pa.Table.from_pylist(rows, schema=schema))
            commit.commit(writer.prepare_commit())
        finally:
            writer.close()
            commit.close()
    for snapshot_id in (1, 2):
        path = table.snapshot_manager().get_snapshot_path(snapshot_id)
        snapshot = json.loads(table.file_io.read_file_utf8(path))
        snapshot['timeMillis'] = snapshot_id * 100
        table.file_io.write_file(path, json.dumps(snapshot), overwrite=True)
    before_deletes = list(expected)
    if dv:
        builder = table.new_read_builder()
        plan = builder.new_scan().plan()
        index_adds = []
        for split in plan.splits():
            # Delete the first physical row in every main file. Sidecar files
            # inherit the anchor's DV through their aligned row-id group.
            for file in split_files(split):
                if not file.file_name.endswith('.parquet'):
                    continue
                from pypaimon.table.source.split import DataSplit
                one = DataSplit(files=[file], partition=split_partition(split), bucket=split_bucket(split),
                                raw_convertible=not de)
                row = builder.with_projection(['id']).new_read().to_arrow([one]).to_pylist()[0]
                expected = [candidate for candidate in expected if candidate['id'] != row['id']]
                vector = BitmapDeletionVector()
                vector.delete(0)
                index_adds.append((tuple(split_partition(split).values), split_bucket(split),
                                   PythonTableDeleteByRowId(table)._write_deletion_vector_index(
                                       split_partition(split), split_bucket(split), {file.file_name: vector})))
        commit = table.new_batch_write_builder().new_commit()
        try:
            commit.commit([CommitMessage(partition=partition, bucket=bucket, new_files=[],
                                         index_adds=[entry]) for partition, bucket, entry in index_adds])
        finally:
            commit.close()
    return table, expected, before_deletes


@pytest.fixture(params=['append', 'append-dv', 'de', 'de-dv'])
def chunk_table(request, tmp_path):
    return _create_chunk_table(request.param, tmp_path)


@pytest.fixture
def row_tracking_append_table(tmp_path):
    return _create_chunk_table('append-row-tracking', tmp_path)


def _chunks(table, seed, chunk_size=3, shard=None, predicate=None, projection=None):
    native = is_rust_table(table)
    plan_builder = table.new_read_builder()
    if predicate is not None:
        plan_builder.with_filter(predicate)
    if projection is not None:
        plan_builder.with_projection(projection)
    scan = plan_builder.new_scan().with_chunk_shuffle(seed, chunk_size)
    if shard is not None:
        scan.with_shard(*shard)
    if native:
        with patch(
                'pypaimon.execution.python.read.scanner.file_scanner.FileScanner.scan',
                side_effect=AssertionError('native fallback')), \
                patch(
                    'pypaimon.execution.python.read.scanner.file_scanner.FileScanner.plan_files',
                    side_effect=AssertionError('Python manifest scan')):
            plan = scan.plan()
    else:
        plan = scan.plan()

    read_builder = table.new_read_builder()
    if predicate is not None:
        read_builder.with_filter(predicate)
    if projection is not None:
        read_builder.with_projection(projection)
    assert all(
        split_snapshot(split) == plan_snapshot_id(plan) for split in plan.splits())
    chunks = []
    for split in plan.splits():
        if table.options.contains_key('incremental-between-timestamp'):
            assert split_streaming(split)
        if native:
            assert is_native_split(split)
            if projection == ['id']:
                assert all(not f.file_name.endswith('.blob') for f in split.data_files())
            with patch(
                    'pypaimon.execution.python.read.table_read.PythonTableRead._create_split_read',
                    side_effect=AssertionError('Python reader was used')):
                rows = read_builder.new_read().to_arrow([split]).to_pylist()
        else:
            rows = read_builder.new_read().to_arrow([split]).to_pylist()
        assert 0 < len(rows) <= chunk_size
        # Chunk planning selects live positions. IndexedSplit, like Java,
        # cannot infer the overlap of arbitrary ranges with an attached DV.
        if any(file is not None for file in split_deletions(split) or ()):
            assert split_rows(split) == len(rows)
            assert split.merged_row_count() is None
        else:
            assert split.merged_row_count() == len(rows)
        if rows and 'p' in rows[0]:
            assert len({row['p'] for row in rows}) == 1
        chunks.append(sorted(rows, key=lambda row: row['id']))
    return plan_snapshot_id(plan), chunks


def test_row_tracking_append_chunks(row_tracking_append_table):
    table, expected, _ = row_tracking_append_table
    _, chunks = _chunks(table, seed=42)
    assert sorted(
        (row for chunk in chunks for row in chunk),
        key=lambda row: row['id'],
    ) == expected


@pytest.mark.parametrize('seed', [-11, 42, 2 ** 70])
def test_chunks_preserve_order_live_counts_and_worker_assignment(chunk_table, seed):
    table, expected, _ = chunk_table
    snapshot_id, chunks = _chunks(table, seed)
    actual = [row for chunk in chunks for row in chunk]
    assert sorted(actual, key=lambda row: row['id']) == expected
    workers = []
    for worker in range(5):
        sid, assigned = _chunks(table, seed, shard=(worker, 5))
        assert sid == snapshot_id
        workers.extend(assigned)
    assert workers == chunks
    assert Counter(row['id'] for chunk in workers for row in chunk) == Counter(row['id'] for row in expected)


def test_chunks_keep_partition_filter_projection_and_time_travel(chunk_table):
    table, expected, before_deletes = chunk_table
    pb = table.new_read_builder().new_predicate_builder()
    for predicate, partition in ((pb.equal('p', 'a'), 'a'), (pb.is_null('p'), None)):
        _, chunks = _chunks(table, 7, predicate=predicate, projection=['id'])
        assert sorted(row['id'] for chunk in chunks for row in chunk) == [
            row['id'] for row in expected if row['p'] == partition]
    sid, chunks = _chunks(table.copy({'scan.snapshot-id': '2'}), 7)
    assert sid == 2
    assert sorted([row for chunk in chunks for row in chunk], key=lambda row: row['id']) == before_deletes
    sid, chunks = _chunks(table, 7, predicate=pb.equal('p', 'missing'))
    assert sid == table.snapshot_manager().get_latest_snapshot().id
    assert chunks == []


def test_incremental_chunks_keep_events_and_ignore_later_deletions(chunk_table):
    table, _, before_deletes = chunk_table
    incremental = table.copy({'incremental-between-timestamp': '0,200'})
    sid, chunks = _chunks(incremental, 42)
    assert sid == 2
    assert sorted([row for chunk in chunks for row in chunk], key=lambda row: row['id']) == before_deletes
