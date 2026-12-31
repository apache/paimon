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

import os
import shutil
import tempfile
import unittest
from types import SimpleNamespace

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.read_projection import OutputProjection

import pyarrow as pa

from pypaimon import CatalogFactory, Schema
from pypaimon.ray.split_provider import (
    CatalogSplitProvider,
    PreResolvedSplitProvider,
)


def test_pre_resolved_schema_respects_table_builder_override():
    fields = Schema.from_pyarrow_schema(pa.schema([('id', pa.int32())])).fields

    class CustomBuilder:
        @staticmethod
        def schema_for_fields(projected, *, runtime=False):
            assert projected is fields and not runtime
            return pa.schema([('id', pa.int64())])

    table = SimpleNamespace(_read_builder_type=CustomBuilder)
    assert PreResolvedSplitProvider(table, [], fields).arrow_schema().field('id').type == pa.int64()


class SplitProviderTest(unittest.TestCase):
    """Unit tests for the two SplitProvider implementations."""

    @classmethod
    def setUpClass(cls):
        cls.tempdir = tempfile.mkdtemp()
        cls.warehouse = os.path.join(cls.tempdir, 'warehouse')
        cls.catalog_options = {'warehouse': cls.warehouse}

        catalog = CatalogFactory.create(cls.catalog_options)
        catalog.create_database('default', True)

        pa_schema = pa.schema([
            ('id', pa.int32()),
            ('name', pa.string()),
        ])
        cls.identifier = 'default.split_provider_test'
        schema = Schema.from_pyarrow_schema(pa_schema)
        catalog.create_table(cls.identifier, schema, False)
        table = catalog.get_table(cls.identifier)

        data = pa.Table.from_pydict(
            {'id': [1, 2, 3], 'name': ['a', 'b', 'c']}, schema=pa_schema
        )
        wb = table.new_batch_write_builder()
        writer = wb.new_write()
        writer.write_arrow(data)
        wb.new_commit().commit(writer.prepare_commit())
        writer.close()

    @classmethod
    def tearDownClass(cls):
        try:
            shutil.rmtree(cls.tempdir)
        except OSError:
            pass

    def test_catalog_provider_resolves_table_and_splits(self):
        """CatalogSplitProvider does the catalog→table→ReadBuilder→Scan dance lazily."""
        provider = CatalogSplitProvider(
            table_identifier=self.identifier,
            catalog_options=self.catalog_options,
        )

        self.assertIsNone(provider._table_cached)
        self.assertIsNone(provider._splits_cached)
        self.assertIsNone(provider._read_type_cached)

        table = provider.table()
        self.assertIsNotNone(table)
        self.assertIs(provider.table(), table)  # cached

        splits = provider.splits()
        self.assertGreater(len(splits), 0)
        # Native plans materialize new Python handles only on explicit split access.
        self.assertIs(provider.read_input(), provider._splits_cached)
        if isinstance(provider.read_input(), list):
            self.assertIs(provider.splits(), splits)
        else:
            self.assertEqual([s.serialize() for s in provider.splits()], [s.serialize() for s in splits])
        self.assertIsNotNone(provider.read_type())
        self.assertIsNone(provider.predicate())
        self.assertFalse(provider.include_row_kind())

    def test_catalog_provider_propagates_projection(self):
        """``projection`` reaches ``ReadBuilder.with_projection`` (visible via read_type)."""
        provider = CatalogSplitProvider(
            table_identifier=self.identifier,
            catalog_options=self.catalog_options,
            projection=['id'],
        )

        read_type = provider.read_type()
        field_names = [f.name for f in read_type]
        self.assertEqual(field_names, ['id'])

        named = CatalogSplitProvider(
            table_identifier=self.identifier,
            catalog_options=self.catalog_options,
            projection={'identifier': 'id'},
        )
        self.assertEqual([field.name for field in named.read_type()], ['id'])
        self.assertEqual(named.output_projection(),
                         OutputProjection([('identifier', ['id'])], True))

    def test_catalog_provider_propagates_predicate(self):
        """``predicate`` is held on the provider and surfaced via predicate()."""
        catalog = CatalogFactory.create(self.catalog_options)
        table = catalog.get_table(self.identifier)
        pb = table.new_read_builder().new_predicate_builder()
        pred = pb.equal('id', 2)

        provider = CatalogSplitProvider(
            table_identifier=self.identifier,
            catalog_options=self.catalog_options,
            predicate=pred,
        )

        self.assertIs(provider.predicate(), pred)

    def test_catalog_provider_propagates_limit(self):
        """``limit`` reaches ``ReadBuilder.with_limit``: splits are pruned once
        the per-split row budget is met. Uses a fresh partitioned table so
        each commit produces its own split."""
        pa_schema = pa.schema([('id', pa.int32()), ('name', pa.string())])
        identifier = 'default.split_provider_limit'
        schema = Schema.from_pyarrow_schema(pa_schema, partition_keys=['id'])
        catalog = CatalogFactory.create(self.catalog_options)
        catalog.create_table(identifier, schema, False)
        table = catalog.get_table(identifier)
        for i in range(3):
            data = pa.Table.from_pydict({'id': [i], 'name': [f'r{i}']}, schema=pa_schema)
            wb = table.new_batch_write_builder()
            writer = wb.new_write()
            writer.write_arrow(data)
            wb.new_commit().commit(writer.prepare_commit())
            writer.close()

        unlimited = CatalogSplitProvider(
            table_identifier=identifier, catalog_options=self.catalog_options,
        )
        limited = CatalogSplitProvider(
            table_identifier=identifier, catalog_options=self.catalog_options,
            limit=1,
        )

        # Three single-row commits → three splits; limit=1 prunes after the
        # first split meets the budget.
        self.assertEqual(len(unlimited.splits()), 3)
        self.assertLess(len(limited.splits()), len(unlimited.splits()))

    def test_catalog_provider_requires_identifier_and_options(self):
        with self.assertRaises(ValueError):
            CatalogSplitProvider(
                table_identifier='', catalog_options=self.catalog_options
            )
        with self.assertRaises(ValueError):
            CatalogSplitProvider(
                table_identifier=self.identifier, catalog_options=None
            )

    def test_catalog_provider_rejects_snapshot_id_and_tag_name_together(self):
        with self.assertRaises(ValueError):
            CatalogSplitProvider(
                table_identifier=self.identifier,
                catalog_options=self.catalog_options,
                snapshot_id=1,
                tag_name='v1',
            )

    def test_catalog_provider_time_travel_by_snapshot_id(self):
        """Two commits → snapshot_id=1 sees only the first commit's rows."""
        pa_schema = pa.schema([('id', pa.int32()), ('name', pa.string())])
        identifier = 'default.split_provider_snap_id'
        schema = Schema.from_pyarrow_schema(pa_schema)
        catalog = CatalogFactory.create(self.catalog_options)
        catalog.create_table(identifier, schema, False)
        table = catalog.get_table(identifier)
        for batch in [{'id': [10], 'name': ['a']}, {'id': [20], 'name': ['b']}]:
            wb = table.new_batch_write_builder()
            writer = wb.new_write()
            writer.write_arrow(pa.Table.from_pydict(batch, schema=pa_schema))
            wb.new_commit().commit(writer.prepare_commit())
            writer.close()

        provider = CatalogSplitProvider(
            table_identifier=identifier,
            catalog_options=self.catalog_options,
            snapshot_id=1,
        )
        from pypaimon.read.table_read import TableRead
        tr = TableRead(
            provider.table(),
            predicate=None,
            read_type=provider.read_type(),
        )
        rows = tr.to_arrow(provider.splits()).to_pylist()
        self.assertEqual([r['id'] for r in rows], [10])

    def test_catalog_provider_time_travel_by_tag_name(self):
        """Tag captures snapshot 1; reading via tag returns only that snapshot's rows."""
        pa_schema = pa.schema([('id', pa.int32()), ('name', pa.string())])
        identifier = 'default.split_provider_tag_name'
        schema = Schema.from_pyarrow_schema(pa_schema)
        catalog = CatalogFactory.create(self.catalog_options)
        catalog.create_table(identifier, schema, False)
        table = catalog.get_table(identifier)
        wb = table.new_batch_write_builder()
        writer = wb.new_write()
        writer.write_arrow(pa.Table.from_pydict({'id': [11], 'name': ['x']}, schema=pa_schema))
        wb.new_commit().commit(writer.prepare_commit())
        writer.close()
        table.create_tag('v1')
        wb = table.new_batch_write_builder()
        writer = wb.new_write()
        writer.write_arrow(pa.Table.from_pydict({'id': [22], 'name': ['y']}, schema=pa_schema))
        wb.new_commit().commit(writer.prepare_commit())
        writer.close()

        provider = CatalogSplitProvider(
            table_identifier=identifier,
            catalog_options=self.catalog_options,
            tag_name='v1',
        )
        from pypaimon.read.table_read import TableRead
        tr = TableRead(
            provider.table(),
            predicate=None,
            read_type=provider.read_type(),
        )
        rows = tr.to_arrow(provider.splits()).to_pylist()
        self.assertEqual([r['id'] for r in rows], [11])

    def test_dynamic_options_blob_as_descriptor(self):
        pa_schema = pa.schema([
            ('id', pa.int32()),
            ('picture', pa.large_binary()),
        ])
        identifier = 'default.split_provider_blob_desc'
        schema = Schema.from_pyarrow_schema(pa_schema, options={
            'blob-as-descriptor': 'false',
            'row-tracking.enabled': 'true',
            'data-evolution.enabled': 'true',
        })
        catalog = CatalogFactory.create(self.catalog_options)
        catalog.create_table(identifier, schema, False)

        provider = CatalogSplitProvider(
            table_identifier=identifier,
            catalog_options=self.catalog_options,
            dynamic_options={'blob-as-descriptor': 'true'},
        )
        table = provider.table()
        self.assertTrue(table.options.get(CoreOptions.BLOB_AS_DESCRIPTOR))

    def test_dynamic_options_rejects_tt_conflict(self):
        args = dict(table_identifier=self.identifier,
                    catalog_options=self.catalog_options)
        with self.assertRaises(ValueError):
            CatalogSplitProvider(
                **args, snapshot_id=1,
                dynamic_options={'scan.tag-name': 'v1'})
        with self.assertRaises(ValueError):
            CatalogSplitProvider(
                **args, tag_name='v1',
                dynamic_options={'scan.snapshot-id': '1'})
        with self.assertRaises(ValueError):
            CatalogSplitProvider(
                **args, dynamic_options={
                    'scan.snapshot-id': '1', 'scan.tag-name': 'v1'})

    def test_pre_resolved_provider_returns_inputs(self):
        """PreResolvedSplitProvider just hands back what it was given."""
        catalog = CatalogFactory.create(self.catalog_options)
        table = catalog.get_table(self.identifier)
        rb = table.new_read_builder()
        splits = rb.new_scan().plan().splits()
        read_type = rb.read_type()

        provider = PreResolvedSplitProvider(
            table=table, splits=splits, read_type=read_type, predicate=None
        )

        self.assertIs(provider.table(), table)
        self.assertIs(provider.splits(), splits)
        self.assertIs(provider.read_type(), read_type)
        self.assertIsNone(provider.predicate())

        self.assertFalse(provider.include_row_kind())
        provider = PreResolvedSplitProvider(
            table, splits, read_type, include_row_kind=True,
            output_projection=OutputProjection([('alias', ['id'])], True))
        self.assertTrue(provider.include_row_kind())
        self.assertEqual(OutputProjection([('alias', ['id'])], True),
                         provider.output_projection())


if __name__ == '__main__':
    unittest.main()
