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

"""Rust schema-cast bindings and Native reader schema evolution."""

from decimal import Decimal
import json

import pyarrow as pa
import pytest

from pypaimon.tests.commit_utils import is_native_writer
from pypaimon.execution.native.rust_table import RustTable
from pypaimon.schema.data_types import (ArrayType, AtomicType, DataField, DataTypeParser,
                                        MapType, PyarrowFieldParser, RowType, field_data_type)
from pypaimon.tests.read import schema_evolution_cast_test

pytestmark = schema_evolution_cast_test.pytestmark

_CASES = [
    ('STRING', 'FLOAT', [' 1.25 ', '0x1.8p2', '1.25f', None], [1.25, 6.0, 1.25, None]),
    ('STRING', 'DOUBLE', [' 1.25 ', '0x1.8p2', '1.25D', None], [1.25, 6.0, 1.25, None]),
    ('FLOAT', 'STRING', [0.0001, 1e23, 16777216, None], ['1.0E-4', '1.0E23', '1.6777216E7', None]),
    ('DOUBLE', 'STRING', [0.0001, 1e23, None], ['1.0E-4', '9.999999999999999E22', None]),
    ('STRING', 'CHAR(3)', ['🙂中', 'a', 'abcdef', None], ['🙂中 ', 'a  ', 'abc', None]),
    ('STRING', 'VARCHAR(2)', ['🙂中x', 'a', None], ['🙂中', 'a', None]),
    ('STRING', 'BINARY(3)', ['ab', 'abcd', None], [b'ab\x00', b'abc', None]),
    ('STRING', 'VARBINARY(1)', ['🙂', None], [b'\xf0', None]),
    ('INT', 'DECIMAL(4,2)', [1, 100, None], [Decimal('1.00'), None, None]),
    ('STRING', 'DATE', ['42', '2001-02-28', None], [42, 11381, None]),
    ('STRING', 'TIMESTAMP(1)', ['1970-01-01 00:00:00.123456', None], [100, None]),
    ('TIMESTAMP(3)', 'TIMESTAMP(1)', [-(1 << 63), -1, 123, None],
     [9223372036854775716, -100, 100, None]),
    ('INT', 'TIMESTAMP(6)', [1, -1, None], [1000000, -1000000, None]),
    ('INTEGER', 'BIGINT', [1, -1, None], [1, -1, None]),
    ('DECIMAL', 'STRING', [Decimal('12'), None], ['12', None]),
    ('TIME', 'STRING', [0, 1000, None], ['00:00:00', '00:00:01', None]),
    ('TIMESTAMP', 'STRING', [0, 100000, None],
     ['1970-01-01 00:00:00.000000', '1970-01-01 00:00:00.100000', None]),
    ('TIMESTAMP_LTZ', 'TIMESTAMP_LTZ(3)', [0, 100000, None], [0, 100, None]),
]


def _type(name):
    logical = DataTypeParser.parse_data_type(name)
    return logical, PyarrowFieldParser.from_paimon_type(logical)


def _cast_in_rust(array, source_type, target_type):
    from pypaimon_rust.data import cast_array_for_schema_evolution

    source, target = json.dumps(source_type.to_dict()), json.dumps(target_type.to_dict())
    if isinstance(array, pa.ChunkedArray):
        chunks = array.chunks or [pa.array([], type=array.type)]
        return pa.chunked_array([cast_array_for_schema_evolution(chunk, source, target) for chunk in chunks])
    return cast_array_for_schema_evolution(array, source, target)


@pytest.mark.parametrize('source,target,values,expected', _CASES,
                         ids=lambda value: value if isinstance(value, str) else None)
@pytest.mark.parametrize('chunked', [False, True])
def test_rust_schema_cast_binding(source, target, values, expected, chunked):
    source_type, source_arrow = _type(source)
    target_type, target_arrow = _type(target)
    array = pa.array(values, type=source_arrow)
    if chunked:
        array = pa.chunked_array([array.slice(0, 1), array.slice(1), pa.array([], type=source_arrow)])
    result = _cast_in_rust(array, source_type, target_type)
    if chunked:
        assert isinstance(result, pa.ChunkedArray)
        result = result.combine_chunks()
    assert result.equals(pa.array(expected, type=target_arrow))


@pytest.mark.parametrize('mode', ['append', 'pk', 'de'])
@pytest.mark.parametrize('source,target,values,expected', _CASES,
                         ids=lambda value: value if isinstance(value, str) else None)
def test_existing_scalar_evolution_uses_native_rest_reader(rest_catalog, mode, source, target, values, expected):
    catalog, _ = rest_catalog
    source_type, source_arrow = _type(source)
    _, target_arrow = _type(target)
    schema_evolution_cast_test._table(catalog, mode, source_arrow, values, source_type)
    from pypaimon.schema.schema_change import SchemaChange
    catalog.alter_table('default.t', [SchemaChange.update_column_type('v', AtomicType(target))], False)
    result = schema_evolution_cast_test._read(catalog.get_table('default.t'), True)
    assert result.column('v').combine_chunks().equals(pa.array(expected, type=target_arrow))


_LENGTH_CASES = [
    ('STRING', 'CHAR(3)', ['abcdef', 'a', 'é🙂中x', '中', '', None], ['abc', 'a  ', 'é🙂中', '中  ', '   ', None]),
    ('STRING', 'VARCHAR(2)', ['abcdef', 'a', 'é🙂中x', '中', '', None], ['ab', 'a', 'é🙂', '中', '', None]),
    ('CHAR(2)', 'CHAR(4)', ['ab', None], ['ab  ', None]),
    ('VARCHAR(4)', 'CHAR(4)', ['ab', None], ['ab  ', None]),
    ('VARCHAR(4)', 'VARCHAR(2147483647)', ['ab', None], ['ab', None]),
    ('INT', 'CHAR(4)', [12345, 7, -7, None], ['1234', '7   ', '-7  ', None]),
    ('INT', 'VARCHAR(2)', [12345, 7, None], ['12', '7', None]),
    ('DECIMAL(5,2)', 'CHAR(5)', [Decimal('123.45'), Decimal('1.50'), None], ['123.4', '1.50 ', None]),
    ('BOOLEAN', 'CHAR(5)', [True, False, None], ['true ', 'false', None]),
    ('BOOLEAN', 'VARCHAR(2)', [True, False, None], ['tr', 'fa', None]),
    ('DATE', 'CHAR(12)', [0, None], ['1970-01-01  ', None]),
    ('DATE', 'VARCHAR(4)', [0, None], ['1970', None]),
    ('STRING', 'BINARY(3)', ['ab', 'abcd', '中x', None], [b'ab\x00', b'abc', '中'.encode(), None]),
    ('BYTES', 'BINARY(3)', [b'ab', b'abcd', None], [b'ab\x00', b'abc', None]),
    ('BYTES', 'VARBINARY(3)', [b'ab', b'abcd', None], [b'ab', b'abc', None]),
]


@pytest.mark.parametrize('mode', ['append', 'pk', 'de'])
@pytest.mark.parametrize('native', [False, True], ids=['python', 'native'])
@pytest.mark.parametrize('source,target,values,expected', _LENGTH_CASES,
                         ids=lambda value: value if isinstance(value, str) else None)
def test_type_change_applies_declared_length(rest_catalog, mode, native, source, target, values, expected):
    from pypaimon.schema.schema_change import SchemaChange

    catalog, _ = rest_catalog
    source_type, source_arrow = _type(source)
    schema_evolution_cast_test._table(catalog, mode, source_arrow, values, source_type)
    catalog.alter_table('default.t', [SchemaChange.update_column_type('v', AtomicType(target))], False)
    table = catalog.get_table('default.t')
    assert schema_evolution_cast_test._read(table, native).column('v').to_pylist() == expected
    # The old file's statistics must not hide rows that match after the cast.
    for index, value in enumerate(expected[:-1]):
        predicate = table.new_read_builder().new_predicate_builder().equal('v', value)
        result = schema_evolution_cast_test._read(table, native, predicate, ['id'])
        assert result.column('id').to_pylist() == [index]


def test_binary_to_char_applies_declared_length(rest_catalog):
    from pypaimon.schema.schema_change import SchemaChange

    catalog, _ = rest_catalog
    schema_evolution_cast_test._table(
        catalog, 'append', pa.binary(), ['中'.encode(), b'abcd', None], AtomicType('BYTES'))
    catalog.alter_table('default.t', [SchemaChange.update_column_type('v', AtomicType('CHAR(3)'))], False)
    # Java also pads and trims here; the native reader currently keeps the text as it is.
    result = schema_evolution_cast_test._read(catalog.get_table('default.t'), False)
    assert result.column('v').to_pylist() == ['中  ', 'abc', None]


@pytest.mark.parametrize('native', [False, True], ids=['python', 'native'])
@pytest.mark.parametrize('type_name,values', [('CHAR(3)', ['a', None]), ('BINARY(3)', [b'a', None])])
def test_type_change_leaves_other_columns_alone(rest_catalog, native, type_name, values):
    from pypaimon.schema.schema_change import SchemaChange

    catalog, _ = rest_catalog
    logical, arrow = _type(type_name)
    schema_evolution_cast_test._table(catalog, 'append', arrow, values, logical)
    catalog.alter_table('default.t', [SchemaChange.update_column_type('id', AtomicType('STRING'))], False)
    result = schema_evolution_cast_test._read(catalog.get_table('default.t'), native)
    assert result.column('id').to_pylist() == ['0', '1']
    assert result.column('v').to_pylist() == values


@pytest.mark.parametrize('native', [False, True], ids=['python', 'native'])
def test_nested_type_change_applies_declared_length(rest_catalog, native):
    from pypaimon.schema.schema_change import SchemaChange

    catalog, _ = rest_catalog
    text = AtomicType('STRING')
    logical = RowType(True, [DataField(2, 's', text), DataField(3, 'a', ArrayType(True, text))])
    values = [{'s': 'abcdef', 'a': ['a', None, 'abcd']}, None]
    schema_evolution_cast_test._table(
        catalog, 'append', PyarrowFieldParser.from_paimon_type(logical), values, logical)
    catalog.alter_table('default.t', [
        SchemaChange.update_column_type(['v', 's'], AtomicType('VARCHAR(2)')),
        SchemaChange.update_column_type(['v', 'a', 'element'], AtomicType('CHAR(3)')),
    ], False)
    table = catalog.get_table('default.t')
    result = schema_evolution_cast_test._read(table, native)
    assert result.column('v').to_pylist() == [{'s': 'ab', 'a': ['a  ', None, 'abc']}, None]
    leaf = schema_evolution_cast_test._read(table, native, projection=['id', 'v.s'])
    assert leaf.column('v_s').to_pylist() == ['ab', None]


@pytest.mark.parametrize('target', ['INT', 'FLOAT', 'DOUBLE', 'DATE', 'TIMESTAMP(3)'])
def test_invalid_scalar_text_is_an_error_instead_of_null(target):
    logical, _ = _type(target)
    with pytest.raises((ValueError, RuntimeError)):
        _cast_in_rust(pa.array(['bad']), AtomicType('STRING'), logical)


def test_empty_chunked_input_retains_the_requested_type():
    result = _cast_in_rust(
        pa.chunked_array([], type=pa.string()), AtomicType('STRING'), AtomicType('INT'))
    assert result.type == pa.int32() and len(result) == 0


def test_time_precision_changes_are_not_executable():
    from pypaimon.execution.python.schema.data_type_casts import can_execute_cast
    assert not can_execute_cast(AtomicType('TIME(3)'), AtomicType('TIME(1)'))
    with pytest.raises(NotImplementedError):
        _cast_in_rust(
            pa.array([], type=pa.time32('ms')), AtomicType('TIME(3)'), AtomicType('TIME(1)'))


@pytest.mark.parametrize('source,target', [('TIME', 'TIME(0)'), ('TIME(3)', 'TIME( 3 )'), ('TIME(3)', 'TIME(03)')])
def test_time_equivalent_precision_spellings_are_identity(source, target):
    from pypaimon.execution.python.schema.data_type_casts import can_execute_cast
    assert can_execute_cast(AtomicType(source), AtomicType(target))
    data = pa.array([100, None], type=pa.time32('ms'))
    assert _cast_in_rust(data, AtomicType(source), AtomicType(target)).equals(data)


def _decimal_container(kind, precision):
    leaf = AtomicType('DECIMAL({})'.format(precision), False)
    if kind == 'array':
        return ArrayType(True, leaf), ['v', 'element']
    if kind == 'row':
        return RowType(True, [DataField(2, 'd', leaf)]), ['v', 'd']
    if kind == 'map':
        return MapType(True, AtomicType('STRING', False), leaf), ['v', 'value']
    return leaf, 'v'


_DECIMAL_CONTAINERS = [
    ('leaf', [Decimal('9.995'), Decimal('1.000')], [None, Decimal('1.00')]),
    ('array', [[Decimal('9.995'), Decimal('1.000')], None, []], [[None, Decimal('1.00')], None, []]),
    ('row', [{'d': Decimal('9.995')}, None, {'d': Decimal('1.000')}],
     [{'d': None}, None, {'d': Decimal('1.00')}]),
    ('map', [[('a', Decimal('9.995')), ('b', Decimal('1.000'))], None, []],
     [[('a', None), ('b', Decimal('1.00'))], None, []]),
]


@pytest.mark.parametrize('kind,values,expected', _DECIMAL_CONTAINERS)
@pytest.mark.parametrize('chunked', [False, True])
def test_not_null_casts_can_return_java_runtime_nulls(kind, values, expected, chunked):
    from pypaimon.schema.arrow_schema import runtime_read_type

    source, _ = _decimal_container(kind, '6,3')
    target, _ = _decimal_container(kind, '3,2')
    data = pa.array(values, type=PyarrowFieldParser.from_paimon_type(source))
    if chunked:
        data = pa.chunked_array([data.slice(0, 1), data.slice(1)])
    if kind != 'leaf':
        # The standalone cast follows its explicit target, just like a native read.
        with pytest.raises(ValueError, match='[Nn]on-nullable'):
            _cast_in_rust(data, source, target)
    result = _cast_in_rust(data, source, runtime_read_type(target))
    assert result.to_pylist() == expected
    result.validate(full=True)


@pytest.mark.parametrize('mode', ['append', 'pk', 'de'])
@pytest.mark.parametrize('kind,values,expected', _DECIMAL_CONTAINERS)
def test_not_null_decimal_evolution_uses_native_rest_reader(rest_catalog, mode, kind, values, expected):
    catalog, _ = rest_catalog
    source, path = _decimal_container(kind, '6,3')
    schema_evolution_cast_test._table(
        catalog, mode, PyarrowFieldParser.from_paimon_type(source), values, source)
    from pypaimon.schema.schema_change import SchemaChange
    catalog.alter_table('default.t', [SchemaChange.update_column_type(path, AtomicType('DECIMAL(3,2)'), True)], False)
    table = catalog.get_table('default.t')
    for native in [False, True]:
        result = schema_evolution_cast_test._read(table, native)
        assert result.column('v').to_pylist() == expected
    # Read metadata permits cast-produced NULLs; persisted constraints are intact.
    logical = field_data_type(catalog.get_table('default.t').fields[1])
    if kind == 'array':
        logical = logical.element
    elif kind == 'row':
        logical = logical.fields[0].type
    elif kind == 'map':
        logical = logical.value
    assert not logical.nullable


@pytest.mark.parametrize('target,expected', [
    ('DECIMAL(10,2)', [Decimal('1.24'), None]), ('INT', [1, None]), ('STRING', ['1.235', None]),
])
def test_decimal256_physical_storage_uses_the_logical_decimal_type(target, expected):
    logical, arrow = _type(target)
    data = pa.array([Decimal('1.235'), None], type=pa.decimal256(20, 3))
    result = _cast_in_rust(data, AtomicType('DECIMAL(20,3)'), logical)
    assert result.equals(pa.array(expected, type=arrow))


@pytest.mark.parametrize('chunked', [False, True])
def test_large_list_rows_align_by_field_id_in_the_shared_core(chunked):
    source_row = RowType(True, [DataField(1, 'old', AtomicType('STRING')),
                                DataField(2, 'dropped', AtomicType('INT'))])
    target_row = RowType(True, [DataField(2, 'dropped', AtomicType('BIGINT')),
                                DataField(1, 'renamed', AtomicType('INT')),
                                DataField(3, 'added', AtomicType('INT'))])
    source, target = ArrayType(True, source_row), ArrayType(True, target_row)
    physical = pa.large_list(pa.struct([('old', pa.large_string()), ('dropped', pa.int32())]))
    data = pa.array([[{'old': 'bad', 'dropped': 0}],
                     [{'old': '1.9', 'dropped': 7}, None], None, [],
                     [{'old': 'bad', 'dropped': 0}]], type=physical).slice(1, 3)
    if chunked:
        data = pa.chunked_array([data.slice(0, 1), data.slice(1)])
    result = _cast_in_rust(data, source, target)
    assert result.to_pylist() == [[{'dropped': 7, 'renamed': 1, 'added': None}, None], None, []]


@pytest.mark.parametrize('kind,values,invalid', [
    ('array', [[Decimal('1.000')], None, []], [[None]]),
    ('row', [{'d': Decimal('1.000')}, None], [{'d': None}]),
    ('map', [[('a', Decimal('1.000'))], None, []], [[('a', None)]]),
])
def test_read_results_write_back_with_not_null_constraints(rest_catalog, kind, values, invalid):
    catalog, _ = rest_catalog
    logical, _ = _decimal_container(kind, '6,3')
    schema_evolution_cast_test._table(
        catalog, 'append', PyarrowFieldParser.from_paimon_type(logical), values, logical)
    table = catalog.get_table('default.t')
    data = schema_evolution_cast_test._read(table, True)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    assert is_native_writer(writer) == isinstance(table, RustTable)
    try:
        writer.write_arrow(data)
        commit.commit(writer.prepare_commit())
        bad = pa.Table.from_arrays(
            [pa.array([100], type=pa.int64()), pa.array(invalid, type=data.schema.field('v').type)],
            schema=data.schema)
        with pytest.raises(ValueError):
            writer.write_arrow(bad)
    finally:
        writer.close()
        commit.close()
    output = schema_evolution_cast_test._read(catalog.get_table('default.t'), True)
    assert output.num_rows == 2 * len(values)
