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


@pytest.fixture(params=['append', 'pk'])
def catalog(tmp_path, request):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    options = {
        'write.native.enabled': 'false',
        'read.native.enabled': 'false',
        'scan.native-plan.enabled': 'false',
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
    plan = builder.new_scan().plan()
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
