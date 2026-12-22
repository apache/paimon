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

"""Batch startup mode that reads the latest snapshot's delta."""

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema


SCHEMA = pa.schema([('id', pa.int64()), ('v', pa.string())])


@pytest.fixture(params=[False, pytest.param(True, marks=pytest.mark.native_plan)])
def native(request):
    if request.param:
        pytest.importorskip('pypaimon_rust.datafusion')
    return request.param


@pytest.fixture(params=['append', 'pk'])
def catalog(tmp_path, request, native):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    options = {
        'write.native.enabled': 'false',
        'read.native.enabled': str(native).lower(),
        'scan.native-plan.enabled': str(native).lower(),
    }
    primary_keys = []
    if request.param == 'pk':
        options['bucket'] = '1'
        primary_keys = ['id']
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        SCHEMA, primary_keys=primary_keys, options=options), False)
    return catalog


def _write(catalog, rows):
    table = catalog.get_table('default.t')
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.Table.from_pylist(rows, schema=SCHEMA))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    return table.snapshot_manager().get_latest_snapshot()


def _overwrite(catalog, rows):
    table = catalog.get_table('default.t')
    builder = table.new_batch_write_builder().overwrite()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.Table.from_pylist(rows, schema=SCHEMA))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    return table.snapshot_manager().get_latest_snapshot()


def _read(catalog):
    table = catalog.get_table('default.t').copy({'scan.mode': 'latest-delta'})
    builder = table.new_read_builder()
    scan = builder.new_scan()
    plan = scan.plan()
    if table.options.native_plan_enabled():
        assert scan._execution._is_native
        assert scan._execution.plan_files(False, False) is not None
    rows = builder.new_read().to_arrow(plan.splits()).to_pylist()
    return plan, sorted(rows, key=lambda row: row['id'])


def test_latest_delta_reads_only_the_latest_commit(catalog):
    _write(catalog, [{'id': 1, 'v': 'old'}, {'id': 2, 'v': 'old'}])
    latest = _write(catalog, [{'id': 3, 'v': 'new'}, {'id': 4, 'v': 'new'}])

    plan, rows = _read(catalog)

    assert plan.snapshot_id == latest.id
    assert rows == [{'id': 3, 'v': 'new'}, {'id': 4, 'v': 'new'}]


def test_latest_delta_ignores_a_non_append_latest_commit(catalog):
    _write(catalog, [{'id': 1, 'v': 'old'}])
    latest = _overwrite(catalog, [{'id': 5, 'v': 'overwritten'}])

    plan, rows = _read(catalog)

    assert plan.snapshot_id == latest.id
    assert rows == []


def test_latest_delta_on_empty_table_is_empty(catalog):
    plan, rows = _read(catalog)

    assert plan.snapshot_id is None
    assert rows == []


def test_latest_delta_blob_only_positions(tmp_path, native):
    from contextlib import closing

    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    data = pa.table({'id': [10, 11], 'image': pa.array([b'a', b'b'], pa.large_binary())})
    catalog.create_table('default.t', Schema.from_pyarrow_schema(data.schema, options={
        'row-tracking.enabled': 'true',
        'data-evolution.enabled': 'true',
        'scan.native-plan.enabled': str(native).lower(),
        'read.native.enabled': str(native).lower(),
    }), False)
    table = catalog.get_table('default.t')
    builder = table.new_batch_write_builder()
    with closing(builder.new_write()) as writer, closing(builder.new_commit()) as commit:
        writer.write_arrow(data)
        commit.commit(writer.prepare_commit())
    table.create_global_index('id', index_type='bitmap')
    builder = table.new_batch_write_builder()
    with closing(builder.new_commit()) as commit:
        commit.commit(builder.new_update().new_update_by_row_id().update_columns(
            pa.table({'_ROW_ID': [0, 1], 'image': pa.array([b'x', b'y'], pa.large_binary())}), ['image']))
    reader = table.copy({'scan.mode': 'latest-delta'}).new_read_builder().with_projection(
        ['_ROW_ID', 'image'])
    for scan, row_id in [(reader.new_scan().with_slice(0, 1), 0), (reader.new_scan().with_shard(1, 2), 1)]:
        assert reader.new_read().to_arrow(scan.plan().splits()).to_pydict() == {
            '_ROW_ID': [row_id], 'image': [[b'x', b'y'][row_id]]}

    # Accessing the public file scanner must not enable snapshot index pruning.
    reader = table.copy({'scan.mode': 'latest-delta'}).new_read_builder()
    reader.with_filter(reader.new_predicate_builder().is_null('id'))
    scan = reader.new_scan()
    scan.file_scanner.limit = 2
    assert reader.new_read().to_arrow(scan.plan().splits()).to_pydict() == {
        'id': [None, None], 'image': [b'x', b'y']}
    assert scan.file_scanner.is_streaming and not scan.file_scanner.skip_level0


def test_latest_delta_keeps_only_updated_data_evolution_columns(tmp_path, native):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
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
        'scan.native-plan.enabled': str(native).lower(),
        'read.native.enabled': str(native).lower(),
    }), False)
    table = catalog.get_table('default.t')
    builder = table.new_batch_write_builder()
    for columns in [['id'], ['embedding', 'image']]:
        writer, commit = builder.new_write().with_write_type(columns), builder.new_commit()
        try:
            writer.write_arrow(data.select(columns))
            messages = writer.prepare_commit()
            if 'id' not in columns:
                for message in messages:
                    for file in message.new_files:
                        file.first_row_id = 0
            commit.commit(messages)
        finally:
            writer.close()
            commit.close()

    reader = table.copy({'scan.mode': 'latest-delta'}).new_read_builder().with_projection(
        ['id', 'embedding', 'image', '_ROW_ID', '_SEQUENCE_NUMBER'])
    scan = reader.new_scan()
    plan = scan.plan()
    if native:
        assert scan._execution._is_native
    assert plan.snapshot_id == 2
    assert all(s.is_streaming for s in plan.splits())
    assert reader.new_read().to_arrow(plan.splits()).to_pydict() == {
        'id': [None, None], 'embedding': [[1., 2.], [3., 4.]], 'image': [b'a', b'b'],
        '_ROW_ID': [0, 1], '_SEQUENCE_NUMBER': [2, 2],
    }
