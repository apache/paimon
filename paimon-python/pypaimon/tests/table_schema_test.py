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

import tempfile
import unittest
from unittest.mock import Mock

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory
from pypaimon.execution.python.schema.data_file import data_file_fields, partial_file_write_cols
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.schema.data_types import AtomicType, DataField
from pypaimon.schema.schema import Schema
from pypaimon.schema.schema_change import RenameColumn, SchemaChange
from pypaimon.schema.table_schema import TableSchema


def _bigint_field(idx: int, name: str) -> DataField:
    return DataField(idx, name, AtomicType('BIGINT', nullable=False))


def _string_field(idx: int, name: str) -> DataField:
    return DataField(idx, name, AtomicType('STRING'))


def test_from_path_reports_missing_schema():
    file_io = Mock()
    file_io.read_file_utf8.side_effect = FileNotFoundError
    with pytest.raises(RuntimeError, match='Schema file not found: schema/schema-1'):
        TableSchema.from_path(file_io, 'schema/schema-1')


def test_copy_preserves_dynamic_options():
    schema = TableSchema(options={'scan.snapshot-id': '7'})
    copied = schema.copy()
    assert copied == schema
    copied.options.clear()
    assert schema.options == {'scan.snapshot-id': '7'}
    assert schema.copy(new_options={}).options == {}


def test_schema_change_field_paths_and_default_action():
    assert SchemaChange.rename_column('x', 'y').field_names == ['x']
    nested = SchemaChange.rename_column(['row', 'x'], 'y')
    assert nested == RenameColumn(['row', 'x'], 'y', action=None)
    assert nested.action == 'renameColumn'


class TableSchemaBucketKeysTest(unittest.TestCase):
    """Cover the ``bucket-key`` resolution lifted onto TableSchema.

    Mirrors Java ``TableSchema.bucketKeys()`` / ``logicalBucketKeyType()``.
    """

    def _schema(self, primary_keys=None, partition_keys=None, options=None):
        fields = [
            _bigint_field(0, 'id'),
            _string_field(1, 'region'),
            _bigint_field(2, 'val'),
        ]
        return TableSchema(
            id=0,
            fields=fields,
            partition_keys=partition_keys or [],
            primary_keys=primary_keys or [],
            options=options or {},
        )

    def test_explicit_bucket_key_option_returns_those_columns(self):
        schema = self._schema(
            primary_keys=['id'],
            options={'bucket-key': 'region,val'},
        )
        self.assertEqual(schema.bucket_keys, ['region', 'val'])

        fields = schema.logical_bucket_key_fields
        self.assertEqual([f.name for f in fields], ['region', 'val'])

    def test_no_bucket_key_falls_back_to_trimmed_primary_keys(self):
        # PK includes a partition column; trimmed bucket keys drop it.
        schema = self._schema(
            primary_keys=['region', 'id'],
            partition_keys=['region'],
        )
        self.assertEqual(schema.bucket_keys, ['id'])
        self.assertEqual(
            [f.name for f in schema.logical_bucket_key_fields], ['id'])

    def test_no_bucket_key_no_primary_keys_returns_empty(self):
        schema = self._schema()
        self.assertEqual(schema.bucket_keys, [])
        self.assertEqual(schema.logical_bucket_key_fields, [])

    def test_unknown_bucket_key_column_raises(self):
        schema = self._schema(options={'bucket-key': 'nope'})
        with self.assertRaises(ValueError):
            _ = schema.bucket_keys

    def test_whitespace_only_option_falls_back(self):
        # Whitespace-only ``bucket-key`` mirrors an unset option.
        schema = self._schema(
            primary_keys=['id'],
            options={'bucket-key': '   '},
        )
        self.assertEqual(schema.bucket_keys, ['id'])


class SchemaPrimaryKeyNullabilityTest(unittest.TestCase):

    def test_primary_key_is_not_nullable_by_default(self):
        schema = Schema.from_pyarrow_schema(
            pa.schema([pa.field('id', pa.int64())]), primary_keys=['id'])
        self.assertFalse(schema.fields[0].type.nullable)

    def test_primary_key_nullable_option_overrides_not_null_input(self):
        schema = Schema.from_pyarrow_schema(
            pa.schema([pa.field('id', pa.int64(), nullable=False)]),
            primary_keys=['id'],
            options={CoreOptions.PRIMARY_KEY_NULLABLE.key(): 'true'},
        )
        self.assertTrue(schema.fields[0].type.nullable)

    def test_nullable_primary_key_does_not_relax_non_key_field(self):
        bigint = AtomicType('BIGINT', nullable=False)
        fields = [DataField(0, 'id', bigint, 'Primary key'), DataField(1, 'value', bigint)]
        schema = Schema(fields, primary_keys=['id'],
                        options={CoreOptions.PRIMARY_KEY_NULLABLE.key(): 'true'})

        self.assertTrue(schema.fields[0].type.nullable)
        self.assertEqual(schema.fields[0].description, 'Primary key')
        self.assertFalse(schema.fields[1].type.nullable)
        self.assertFalse(fields[0].type.nullable)

    def test_shared_type_keeps_payload_nullable_in_persisted_schema(self):
        bigint = AtomicType('BIGINT')
        fields = [DataField(0, 'id', bigint), DataField(1, 'value', bigint)]
        options = {
            'bucket': '1',
            'file.format': 'parquet',
            'write-only': 'true',
        }
        with tempfile.TemporaryDirectory() as warehouse:
            catalog = CatalogFactory.create({'warehouse': warehouse})
            catalog.create_database('test', False)
            catalog.create_table('test.pk', Schema(fields, primary_keys=['id'], options=options), False)
            table = catalog.get_table('test.pk')
            builder = table.new_batch_write_builder()
            writer, commit = builder.new_write(), builder.new_commit()
            try:
                writer.write_arrow(pa.table({'id': [1], 'value': pa.array([None], type=pa.int64())}))
                commit.commit(writer.prepare_commit())
            finally:
                writer.close()
                commit.close()

            self.assertEqual([field.type.nullable for field in table.fields], [False, True])
            self.assertTrue(bigint.nullable)
            reader = table.new_read_builder()
            rows = reader.new_read().to_arrow(reader.new_scan().plan().splits()).to_pylist()
            self.assertEqual(rows, [{'id': 1, 'value': None}])

    def test_primary_key_nullable_requires_primary_key_table(self):
        with self.assertRaisesRegex(
                ValueError, "can only be enabled for a table with primary keys"):
            Schema.from_pyarrow_schema(
                pa.schema([pa.field('id', pa.int64())]),
                options={CoreOptions.PRIMARY_KEY_NULLABLE.key(): 'true'},
            )


class DataFileFieldsTest(unittest.TestCase):

    @staticmethod
    def _schema(optimized):
        options = {'data-evolution.enabled': 'true'}
        if optimized:
            options['data-evolution.write-cols-optimization.enabled'] = 'true'
        return TableSchema(
            id=0,
            fields=[
                DataField(0, 'id', AtomicType('INT')),
                DataField(1, 'blob', AtomicType('BLOB')),
                DataField(2, 'name', AtomicType('STRING')),
            ],
            options=options,
        )

    def test_null_write_cols_uses_legacy_meaning_without_option(self):
        schema = self._schema(False)
        self.assertEqual(
            ['id', 'blob', 'name'],
            [field.name for field in data_file_fields(schema)],
        )
        self.assertIsNone(partial_file_write_cols(schema, None))

    def test_null_write_cols_resolves_non_dedicated_fields_with_option(self):
        schema = self._schema(True)
        self.assertEqual(
            ['id', 'name'],
            [field.name for field in data_file_fields(schema)],
        )
        self.assertEqual(
            ['id', 'name'], partial_file_write_cols(schema, None)
        )


if __name__ == '__main__':
    unittest.main()
