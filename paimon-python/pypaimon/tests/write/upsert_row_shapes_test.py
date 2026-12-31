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

"""Keep named-row presence through Native upsert matching and appending."""

from contextlib import ExitStack
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon.tests.commit_utils import message_files
from pypaimon.execution.native.rust_table import RustTable
from pypaimon import CatalogFactory, Schema
from pypaimon.table.row.generic_row import GenericRow


@pytest.fixture(params=[False, True], ids=['batch', 'stream'])
def stream(request):
    return request.param


@pytest.fixture
def table_factory(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)

    def create(partitioned=False):
        fields = [('id', pa.int32()), ('value', pa.int32()), ('score', pa.int32())]
        if partitioned:
            fields.append(('p', pa.int32()))
        schema = pa.schema(fields)
        catalog.create_table('default.t', Schema.from_pyarrow_schema(
            schema, partition_keys=['p'] if partitioned else None, options={
                'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true',
                'deletion-vectors.enabled': 'true',
            }), False)
        return catalog.get_table('default.t'), schema

    return create


def _seed(table, schema, rows):
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.Table.from_pylist(rows, schema=schema))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()


def _upsert(table, stream, rows, columns=('value',)):
    by_name = {field.name: field for field in table.fields}
    rows = [GenericRow(list(row.values()), [by_name[name] for name in row]) for row in rows]
    builder = (table.new_stream_write_builder() if stream else table.new_batch_write_builder())
    update = builder.new_update().with_update_type(list(columns))
    with ExitStack() as stack:
        if isinstance(table, RustTable):
            stack.enter_context(patch(
                'pypaimon.execution.python.write.table_upsert_by_key.PythonTableUpsert._upsert_row_partition',
                side_effect=AssertionError('named-row upsert fell back to Python')))
            stack.enter_context(patch(
                'pypaimon.execution.python.write.table_upsert_by_key.PythonTableUpsert._build_key_to_row_ids_map',
                side_effect=AssertionError('upsert keys were matched in Python')))
        messages = (update.upsert_by_key(rows, ['id'], 101) if stream
                    else update.upsert_by_key(rows, ['id']))
    commit = builder.new_commit()
    try:
        if stream:
            commit.commit(messages, 101)
        else:
            commit.commit(messages)
    finally:
        commit.close()
    return messages


def _rows(table):
    builder = table.new_read_builder()
    plan = builder.new_scan().plan()
    return sorted(builder.new_read().to_arrow(plan.splits()).to_pylist(),
                  key=lambda row: (row['id'], row.get('p', 0)))


def _append_shapes(messages):
    return {tuple(file.write_cols) for message in messages for file in message_files(message)
            if file.write_cols and 'id' in file.write_cols}


def test_upsert_deduplicates_across_shapes_before_validating_columns(
        stream, table_factory):
    table, schema = table_factory()
    _seed(table, schema, [
        {'id': 1, 'value': 10, 'score': 100},
        {'id': 1, 'value': 11, 'score': 101},
        {'id': 2, 'value': 20, 'score': 200},
    ])
    messages = _upsert(table, stream, [
        {'id': 1, 'score': 999}, {'id': 4, 'value': 40},
        {'value': 111, 'id': 1}, {'id': 4, 'score': 400},
        {'id': 2, 'value': 222, 'score': 999},
    ])
    assert _rows(table) == [
        {'id': 1, 'value': 111, 'score': 100},
        {'id': 1, 'value': 111, 'score': 101},
        {'id': 2, 'value': 222, 'score': 200},
        {'id': 4, 'value': None, 'score': 400},
    ]
    assert _append_shapes(messages) == {('id', 'score')}


def test_upsert_distinguishes_explicit_null_from_an_absent_field(stream, table_factory):
    table, schema = table_factory()
    _seed(table, schema, [{'id': 1, 'value': 10, 'score': 100}])
    messages = _upsert(table, stream, [
        {'id': 1, 'value': None}, {'id': 2, 'score': 200},
    ])
    assert _rows(table) == [
        {'id': 1, 'value': None, 'score': 100},
        {'id': 2, 'value': None, 'score': 200},
    ]
    assert _append_shapes(messages) == {('id', 'score')}


def test_upsert_allows_different_append_shapes_in_different_partitions(stream, table_factory):
    table, schema = table_factory(partitioned=True)
    _seed(table, schema, [
        {'id': 1, 'value': 10, 'score': 100, 'p': 1},
        {'id': 1, 'value': 20, 'score': 200, 'p': 2},
    ])
    messages = _upsert(table, stream, [
        {'id': 1, 'value': 111, 'p': 1}, {'id': 4, 'value': 40, 'p': 1},
        {'id': 4, 'score': 400, 'p': 2}, {'id': 1, 'value': 222, 'score': 999, 'p': 2},
        {'id': 4, 'value': 41, 'p': 1},
    ])
    assert _rows(table) == [
        {'id': 1, 'value': 111, 'score': 100, 'p': 1},
        {'id': 1, 'value': 222, 'score': 200, 'p': 2},
        {'id': 4, 'value': 41, 'score': None, 'p': 1},
        {'id': 4, 'value': None, 'score': 400, 'p': 2},
    ]
    assert _append_shapes(messages) == {('id', 'value', 'p'), ('id', 'score', 'p')}


@pytest.mark.parametrize('input_rows,message', [
    ([{'id': 1, 'value': 111}, {'id': 2, 'score': 222}], 'value'),
    ([{'id': 4, 'value': 40}, {'id': 5, 'score': 500}], 'same field set'),
])
def test_upsert_rejects_missing_winner_columns_and_inconsistent_appends(
        stream, table_factory, input_rows, message):
    table, schema = table_factory()
    original = [{'id': 1, 'value': 10, 'score': 100}, {'id': 2, 'value': 20, 'score': 200}]
    _seed(table, schema, original)
    before = table.snapshot_manager().get_latest_snapshot().id
    with pytest.raises(ValueError, match=message):
        _upsert(table, stream, input_rows)
    assert table.snapshot_manager().get_latest_snapshot().id == before
    assert _rows(table) == original


@pytest.mark.parametrize('representation', ['dict', 'batch', 'batches'])
def test_upsert_accepts_named_rows_and_arrow_batches(table_factory, representation):
    table, schema = table_factory()
    _seed(table, schema, [{'id': 1, 'value': 10, 'score': 100}])
    rows = [{'id': 1, 'value': 11, 'score': None}, {'id': 2, 'value': 22, 'score': 222}]
    batch = pa.Table.from_pylist(rows, schema=schema).to_batches()[0]
    data = {'dict': rows, 'batch': batch, 'batches': [batch.slice(0, 1), batch.slice(1)]}[representation]
    builder = table.new_batch_write_builder()
    messages = builder.new_update().upsert_by_key(data, ['id'])
    commit = builder.new_commit()
    try:
        commit.commit(messages)
    finally:
        commit.close()
    assert _rows(table) == rows


def test_reused_dict_keeps_each_upsert_key_and_value(table_factory):
    table, schema = table_factory()
    _seed(table, schema, [{'id': 1, 'value': 10, 'score': 100}, {'id': 2, 'value': 20, 'score': 200}])

    def rows():
        row = {}
        for i in (1, 2, 3):
            row.update(id=i, value=i * 100, score=i)
            yield row

    builder = table.new_batch_write_builder()
    messages = builder.new_update().upsert_by_key(rows(), ['id'])
    commit = builder.new_commit()
    try:
        commit.commit(messages)
    finally:
        commit.close()
    assert _rows(table) == [dict(id=i, value=i * 100, score=i) for i in (1, 2, 3)]


def test_direct_arrow_upsert_deduplicates_update_projection(table_factory):
    from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
    from pypaimon.write.table_upsert_by_key import TableUpsertByKey

    table, schema = table_factory()
    _seed(table, schema, [{'id': 1, 'value': 10, 'score': 100}])
    builder = table.new_batch_write_builder()
    upsert = TableUpsertByKey(table, builder.commit_user, BATCH_COMMIT_IDENTIFIER)
    data = pa.table({'id': [1], 'value': [33]}, schema=pa.schema(list(schema)[:2]))
    commit = builder.new_commit()
    try:
        commit.commit(upsert.upsert(data, ['id'], ['value', 'value']))
    finally:
        commit.close()
    assert _rows(table) == [{'id': 1, 'value': 33, 'score': 100}]


@pytest.mark.parametrize('partitioned', [False, True])
def test_invalid_append_type_does_not_stage_matched_rows(tmp_path, table_factory, partitioned):
    table, schema = table_factory(partitioned=partitioned)
    _seed(table, schema, [{'id': 1, 'value': 10, 'score': 100, 'p': 1}])
    before = set(tmp_path.rglob('*.parquet'))

    def batch(key, value):
        data = {'id': pa.array([key], pa.int32()), 'value': value}
        if partitioned:
            data['p'] = pa.array([key], pa.int32())
        return pa.record_batch(data)

    rows = [batch(1, pa.array([100], pa.int32())), batch(2, ['bad'])]
    update = table.new_batch_write_builder().new_update().with_update_type(['value'])
    with pytest.raises(ValueError, match='schema|incompatible'):
        update.upsert_by_key(iter(rows), ['id'])
    assert set(tmp_path.rglob('*.parquet')) == before


@pytest.mark.parametrize('keys', [[], ['missing']])
def test_invalid_upsert_keys_precede_generator_consumption(table_factory, keys):
    table, _ = table_factory()

    def rows():
        raise AssertionError("consumed an invalid upsert")
        yield

    with pytest.raises(ValueError, match='empty|missing'):
        table.new_batch_write_builder().new_update().upsert_by_key(rows(), keys)


def test_upsert_batches_keep_missing_fields_across_match_and_append(table_factory):
    table, schema = table_factory()
    _seed(table, schema, [{'id': 1, 'value': 10, 'score': 100}])
    batches = [pa.RecordBatch.from_pylist([row], schema=pa.schema([schema.field(k) for k in row]))
               for row in [{'id': 1, 'score': -1}, {'id': 2, 'score': 200}, {'id': 1, 'value': 11}]]
    builder = table.new_batch_write_builder()
    messages = builder.new_update().with_update_type(['value']).upsert_by_key(iter(batches), ['id'])
    commit = builder.new_commit()
    try:
        commit.commit(messages)
    finally:
        commit.close()
    assert _rows(table) == [{'id': 1, 'value': 11, 'score': 100}, {'id': 2, 'value': None, 'score': 200}]
    assert _append_shapes(messages) == {('id', 'score')}


@pytest.mark.parametrize('arrow', [False, True])
def test_invalid_append_in_later_partition_stages_nothing(tmp_path, table_factory, arrow):
    table, schema = table_factory(partitioned=True)
    _seed(table, schema, [{'id': 1, 'value': 10, 'score': 100, 'p': 1}])
    before = set(tmp_path.rglob('*.parquet'))
    rows = [{'id': 1, 'value': 11, 'p': 1}, {'id': 2, 'value': 22, 'p': 2}, {'id': 3, 'score': 33, 'p': 2}]
    if arrow:
        rows = [pa.RecordBatch.from_pylist([row], schema=pa.schema([schema.field(k) for k in row]))
                for row in rows]
    with pytest.raises(ValueError, match='same field set'):
        table.new_batch_write_builder().new_update().with_update_type(['value']).upsert_by_key(rows, ['id'])
    assert set(tmp_path.rglob('*.parquet')) == before


@pytest.mark.python_only
def test_upsert_reuses_match_snapshot_when_key_changes_before_write(table_factory):
    from pypaimon.execution.python.write.table_upsert_by_key import PythonTableUpsert

    table, schema = table_factory()
    _seed(table, schema, [{'id': 1, 'value': 10, 'score': 100}])
    baseline = table.latest_snapshot().id
    lookup = PythonTableUpsert._build_key_to_row_ids_map

    def concurrent_change(execution, *args):
        result = lookup(execution, *args)
        other = table.new_batch_write_builder()
        data = pa.table({'_ROW_ID': [0], 'id': pa.array([9], pa.int32()), 'value': pa.array([111], pa.int32())})
        messages = other.new_update().with_update_type(['id', 'value']).update_by_arrow_with_row_id(data)
        commit = other.new_commit()
        try:
            commit.commit(messages)
        finally:
            commit.close()
        return result

    builder = table.new_batch_write_builder()
    update = builder.new_update().with_update_type(['value'])
    with patch.object(PythonTableUpsert, '_build_key_to_row_ids_map', concurrent_change):
        messages = update.upsert_by_key([{'id': 1, 'value': 99}], ['id'])
    assert messages and all(message.check_from_snapshot == baseline for message in messages)
    commit = builder.new_commit()
    try:
        with pytest.raises(RuntimeError, match="multiple 'MERGE INTO'"):
            commit.commit(messages)
    finally:
        commit.close()
    assert _rows(table) == [{'id': 9, 'value': 111, 'score': 100}]
