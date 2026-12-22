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

"""Decimal256 execution and schema changes in filesystem tables."""

from decimal import Decimal

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.schema.data_types import AtomicType
from pypaimon.schema.schema_change import SchemaChange


pytestmark = pytest.mark.execution_defaults


@pytest.fixture
def catalog(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    return catalog


def _append(table, data):
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(data)
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()


def _read(table):
    builder = table.new_read_builder()
    return builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pylist()


def test_overflow_does_not_truncate_null_partition(catalog):
    schema = pa.schema([('id', pa.int32()), ('pt', pa.decimal256(76, 38))])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(schema, partition_keys=['pt']), False)
    table = catalog.get_table('default.t')
    _append(table, pa.table({'id': [1, 2], 'pt': [None, Decimal(1)]}, schema=schema))
    commit = table.new_batch_write_builder().new_commit()
    try:
        with pytest.raises(ValueError, match='Invalid partition value'):
            commit.truncate_partitions([{'pt': '1e38'}])
        assert sorted(row['id'] for row in _read(table)) == [1, 2]
        commit.truncate_partitions([{'pt': '__DEFAULT_PARTITION__'}])
        assert [row['id'] for row in _read(table)] == [2]
    finally:
        commit.close()


@pytest.mark.parametrize('old,new', [(pa.int32(), 'DECIMAL(76, 2)'),
                                     (pa.decimal256(40, 2), 'DECIMAL(76, 3)')])
def test_bucket_key_evolution(catalog, old, new):
    schema = pa.schema([('amount', old), ('id', pa.int32())])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        schema, options={'bucket-key': 'amount', 'bucket': '8'}), False)
    with pytest.raises(RuntimeError, match='decimal bucket encoding'):
        catalog.alter_table('default.t', [SchemaChange.update_column_type('amount', AtomicType(new))], False)
    assert catalog.get_table('default.t').table_schema.id == 0


@pytest.mark.parametrize('primary_key', [None, 'id', 'amount'])
def test_decimal256_backend_and_merge(catalog, primary_key):
    schema = pa.schema([('id', pa.int32()), ('amount', pa.decimal256(76, 38))])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        schema, primary_keys=[primary_key] if primary_key else None,
        options={'bucket': '1'} if primary_key else {}), False)
    table = catalog.get_table('default.t')
    assert not table.options.native_plan_enabled()
    assert not table.options.native_read_enabled()
    assert not table.options.native_write_enabled()
    assert not table.options.native_commit_enabled()
    value = Decimal('9' * 38 + '.' + '9' * 38)
    data = pa.table({'id': [1], 'amount': [value]}, schema=schema)
    _append(table, data)
    if primary_key:
        _append(table, data)
    assert _read(table.copy({'read.native.enabled': 'true'})) == data.to_pylist()


@pytest.mark.parametrize('key,value', [('file.format', 'orc'), ('file.format.per.level', '0:orc'),
                                       ('changelog-file.format', 'orc')])
def test_decimal256_rejects_orc(catalog, key, value):
    schema = pa.schema([('id', pa.int32()), ('amounts', pa.list_(pa.decimal256(76, 38)))])
    with pytest.raises(ValueError, match='ORC does not support DECIMAL'):
        catalog.create_table('default.t', Schema.from_pyarrow_schema(
            schema, primary_keys=['id'], options={'bucket': '1', key: value}), False)


def test_nested_decimal256(catalog):
    schema = pa.schema([('id', pa.int32()), ('amounts', pa.list_(pa.decimal256(76, 38)))])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        schema, primary_keys=['id'], options={'bucket': '1'}), False)
    table = catalog.get_table('default.t')
    data = pa.table({'id': [1], 'amounts': [[None, Decimal('-1e-38')]]}, schema=schema)
    _append(table, data)
    _append(table, data)
    assert _read(table) == data.to_pylist()
