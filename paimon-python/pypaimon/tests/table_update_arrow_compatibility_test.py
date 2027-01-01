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

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.execution.python.schema.arrow_schema import normalize_arrow_strings
from pypaimon.execution.python.write.table_update import PythonTableUpdate
from pypaimon.utils.arrow_utils import cast_arrow
from pypaimon.table.data_evolution_merge_into import WhenNotMatched, source_col


WRAPPERS = [
    pytest.param(lambda t: t, lambda v: v, id="struct"),
    pytest.param(lambda t: pa.struct([('outer', t)]),
                 lambda v: {'outer': v}, id="nested-struct"),
    pytest.param(pa.list_, lambda v: [v], id="list"),
    pytest.param(pa.large_list, lambda v: [v], id="large-list"),
    pytest.param(lambda t: pa.list_(t, 1), lambda v: [v], id="fixed-list"),
    pytest.param(lambda t: pa.map_(pa.string(), t),
                 lambda v: [('key', v)], id="map-value"),
    pytest.param(lambda t: pa.list_(pa.map_(pa.string(), t)),
                 lambda v: [[('key', v)]], id="list-map-value"),
]


@pytest.mark.parametrize("wrap_type,wrap_value", WRAPPERS)
@pytest.mark.parametrize("chunked", [False, True])
@pytest.mark.parametrize("projection", [
    "same", "subset-first", "subset-last", "add-field", "reordered",
])
def test_predicate_assignment_struct_cast(wrap_type, wrap_value, chunked, projection):
    source = wrap_type(pa.struct([('a', pa.int32()), ('b', pa.int32())]))
    fields = [('a', pa.int64()), ('b', pa.int64())]
    if projection == "subset-first":
        fields = fields[:1]
    elif projection == "subset-last":
        fields = fields[1:]
    elif projection == "add-field":
        fields.append(('c', pa.int64()))
    elif projection == "reordered":
        fields.reverse()
    target = wrap_type(pa.struct(fields))
    value = wrap_value({'a': 1, 'b': 2})
    values = pa.array([value, None], type=source)
    if chunked:
        values = pa.chunked_array([values.slice(0, 1), values.slice(1)])

    if projection == "reordered":
        with pytest.raises(ValueError, match="struct fields must match in order"):
            PythonTableUpdate._assignment_to_array(values, target, 2)
    else:
        try:
            expected = values.cast(target).to_pylist()
        except (pa.ArrowNotImplementedError, pa.ArrowTypeError) as error:
            # Older Arrow versions reject unsupported STRUCT field projections.
            with pytest.raises(type(error)) as raised:
                PythonTableUpdate._assignment_to_array(values, target, 2)
            assert str(raised.value) == str(error)
            return
        result = PythonTableUpdate._assignment_to_array(values, target, 2)
        assert result.type == target
        assert result.to_pylist() == expected


@pytest.mark.skipif(int(pa.__version__.split('.')[0]) < 16, reason="Requires nested MAP cast support")
@pytest.mark.parametrize("chunked", [False, True])
def test_cast_nested_map_after_take(chunked):
    source = pa.list_(pa.map_(pa.large_string(), pa.large_string()))
    target = pa.list_(pa.map_(pa.string(), pa.string()))
    row = [[('key', None), ('other', 'value')]]
    values = pa.array([row, [], None], type=source).take([0, 0, 1, 2])
    if chunked:
        values = pa.chunked_array([values.slice(0, 1), values.slice(1)])
    expected = [row, row, [], None]
    result = PythonTableUpdate._assignment_to_array(values, target, len(values))
    assert result.type == target
    assert result.to_pylist() == expected
    factory = pa.Table if chunked else pa.RecordBatch
    data = normalize_arrow_strings(factory.from_arrays([values], names=['m']))
    assert data.column(0).type == target
    assert data.column(0).to_pylist() == expected


@pytest.mark.skipif(int(pa.__version__.split('.')[0]) < 16, reason="Requires nested MAP cast support")
@pytest.mark.parametrize("chunked", [False, True])
@pytest.mark.parametrize("layout", [
    "plain", "dictionary", "list_view", "large_list_view",
    "struct_key", "list_view_key", "large_list_view_key",
])
def test_cast_map_layout_after_take(layout, chunked):
    target = pa.map_(pa.string(), pa.list_(pa.string()))
    keys = pa.array(['a', 'b'], type=pa.large_string())
    if layout in ('dictionary', 'large_list_view'):
        keys = keys.dictionary_encode()
    items = pa.array([['value', None], None], type=pa.list_(pa.large_string()))
    maps = pa.MapArray.from_arrays([0, 1, 2], keys, items).take([0, 0, 1])
    if layout == 'struct_key':
        if int(pa.__version__.split('.')[0]) < 20:
            pytest.skip("Older PyArrow can abort casting even bitmap-free STRUCT keys")
        maps = pa.StructArray.from_arrays([maps], names=['inner'])
        target = pa.struct([('inner', target)])
    elif 'list_view' in layout:
        if int(pa.__version__.split('.')[0]) < 24:
            pytest.skip("ListView to List casts require newer PyArrow")
        view = pa.ListViewArray if layout.startswith('list_view') else pa.LargeListViewArray
        mask = None if layout.endswith('_key') else pa.array([False, False, True])
        maps = view.from_arrays([1, 0, 1], [2, 2, 1], maps, mask=mask)
        target = pa.list_(target)
    if layout.endswith('_key'):
        maps = pa.MapArray.from_arrays([0, 1, 2, 3], maps, pa.array([1, 2, 3]))
        target = pa.map_(target, pa.int64())
    if chunked:
        maps = pa.chunked_array([maps.slice(0, 1), maps.slice(1)])
    result = cast_arrow(maps, target)
    assert result.type == target
    assert result.to_pylist() == maps.to_pylist()


@pytest.mark.parametrize("chunked", [False, True])
def test_merge_insert_callback_casts_map_after_take(tmp_path, map_after_take, chunked):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': 'false'})
    catalog.create_database('db', True)
    data, schema = map_after_take
    maps = data.column(0).chunk(0)
    target = schema.field('m').type
    expected = maps.to_pylist()
    schema = pa.schema([('id', pa.int64()), ('m', target)])
    catalog.create_table('db.t', Schema.from_pyarrow_schema(schema, options={
        'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
    }), False)

    def values(batch):
        if chunked:
            return pa.chunked_array([maps.slice(0, 1), maps.slice(1)])
        return maps

    builder = catalog.get_table('db.t').new_batch_write_builder()
    messages = builder.new_update().merge_into(
        pa.table({'id': [1, 2, 3]}), on=['id'],
        when_not_matched=[WhenNotMatched({'id': source_col('id'), 'm': values})])
    builder.new_commit().commit(messages)
    reader = catalog.get_table('db.t').new_read_builder()
    result = reader.new_read().to_arrow(reader.new_scan().plan().splits())
    assert result.column('m').type == target
    assert sorted(result.to_pylist(), key=lambda row: row['id']) == [
        {'id': i, 'm': value} for i, value in enumerate(expected, 1)]


@pytest.fixture
def map_after_take():
    if int(pa.__version__.split('.')[0]) < 16:
        pytest.skip("Requires nested MAP cast support")
    source = pa.map_(pa.large_string(), pa.large_string())
    values = pa.array([[('a', 'x')], [], [('b', None)]], type=source).take([0, 0, 2])
    return pa.table({'m': values}), pa.schema([('m', pa.map_(pa.string(), pa.string()))])


@pytest.mark.execution_defaults
def test_native_map_after_take(tmp_path, map_after_take):
    pytest.importorskip('pypaimon_rust')
    from pypaimon.tests.catalog.file_table_test import _format_table, _prepare

    data, schema = map_after_take
    table = _format_table(tmp_path, schema)
    builder = table.new_batch_write_builder()
    builder.new_commit().commit(_prepare(builder, data))
    reader = table.new_read_builder()
    result = reader.new_read().to_arrow(reader.new_scan().plan().splits())
    assert result.schema == schema
    assert result.to_pylist() == data.to_pylist()


def test_read_map_after_take(map_after_take):
    from pypaimon.execution.python.casting.schema_evolution import cast_array_for_schema_evolution
    from pypaimon.execution.python.read.format_table_read import _align_file_columns
    from pypaimon.execution.python.read.batches import _try_to_pad_batch_by_schema

    data, schema = map_after_take
    batch = data.to_batches()[0]
    aligned = _align_file_columns(data, Schema.from_pyarrow_schema(schema).fields)
    padded = _try_to_pad_batch_by_schema(batch, schema, allow_type_cast=True)
    evolved = cast_array_for_schema_evolution(batch.column(0), schema.field('m').type)
    for column in (aligned.column(0), padded.column(0), evolved):
        assert column.type == schema.field('m').type
        assert column.to_pylist() == data.column(0).to_pylist()


def test_multimodal_map_after_take(map_after_take):
    from pypaimon.multimodal.arrow_utils import strict_arrow_table

    data, schema = map_after_take
    result = strict_arrow_table(data, schema, 'input.h5', 0, 'HDF5')
    assert result.schema == schema
    assert result.to_pylist() == data.to_pylist()
