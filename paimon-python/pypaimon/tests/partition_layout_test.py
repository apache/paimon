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
from datetime import date

import pyarrow as pa

from pypaimon import CatalogFactory, Schema
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.schema.table_schema import TableSchema


class PartitionLayoutTest(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="partition_layout_")
        self.catalog = CatalogFactory.create({
            "warehouse": os.path.join(self.temp_dir, "warehouse")
        })
        self.catalog.create_database("test_db", False)

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_stale_partition_layout_commit_is_rejected(self):
        self._assert_stale_commit_rejected(
            "stale_default",
            pa.schema([("id", pa.int64()), ("pt", pa.string())]),
            {"id": [1], "pt": [None]},
            SchemaChange.set_option("partition.default-name", "EMPTY"))
        self._assert_stale_commit_rejected(
            "stale_legacy",
            pa.schema([("id", pa.int64()), ("pt", pa.date32())]),
            {"id": [1], "pt": [date(1970, 1, 2)]},
            SchemaChange.set_option("partition.legacy-name", "false"))

    def test_restore_partition_layout_when_live_files_already_use_it(self):
        identifier = "test_db.restore_default"
        string_schema = pa.schema([("id", pa.int64()), ("pt", pa.string())])
        self._create(identifier, string_schema)
        self._append(identifier, {"id": [1], "pt": [None]}, string_schema)
        self._diverge(identifier, {"partition.default-name": "EMPTY"})
        with self.assertRaises(Exception) as broken:
            self._read_ids(identifier)
        self.assertIn("EMPTY", str(broken.exception))
        with self.assertRaises(RuntimeError) as rejected:
            self.catalog.alter_table(
                identifier, [SchemaChange.set_option("partition.default-name", "other")])
        self.assertIn("not supported yet", str(rejected.exception))
        self.catalog.alter_table(
            identifier, [SchemaChange.remove_option("partition.default-name")])
        self.assertEqual([1], self._read_ids(identifier))

        identifier = "test_db.restore_legacy"
        date_schema = pa.schema([("id", pa.int64()), ("pt", pa.date32())])
        self._create(identifier, date_schema)
        self._append(identifier, {"id": [1], "pt": [date(1970, 1, 2)]}, date_schema)
        self._diverge(identifier, {"partition.legacy-name": "false"})
        with self.assertRaises(Exception) as broken:
            self._read_ids(identifier)
        self.assertIn("1970-01-02", str(broken.exception))
        self.catalog.alter_table(
            identifier, [SchemaChange.set_option("partition.legacy-name", "true")])
        self.assertEqual([1], self._read_ids(identifier))

    def test_commit_ignores_missing_schema_file_for_layout_fence(self):
        # Evolution tests may stamp a schema id before schema-N exists on disk.
        identifier = "test_db.missing_schema_file"
        arrow_schema = pa.schema([("id", pa.int64()), ("pt", pa.string())])
        self._create(identifier, arrow_schema)
        table = self.catalog.get_table(identifier)
        table.table_schema.id = 1
        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        try:
            table_write.write_arrow(pa.Table.from_pydict(
                {"id": [1], "pt": [None]}, schema=arrow_schema))
            table_commit.commit(table_write.prepare_commit())
        finally:
            table_write.close()
            table_commit.close()
        self.assertIsNotNone(table.snapshot_manager().get_latest_snapshot())

    def test_restating_effective_partition_defaults_is_not_a_change(self):
        identifier = "test_db.restate_defaults"
        schema = pa.schema([("id", pa.int64()), ("pt", pa.string())])
        self._create(identifier, schema)
        self._append(identifier, {"id": [1], "pt": [None]}, schema)
        self.catalog.alter_table(identifier, [
            SchemaChange.set_option("partition.default-name", "__DEFAULT_PARTITION__"),
            SchemaChange.set_option("partition.legacy-name", "TRUE"),
        ])
        table = self.catalog.get_table(identifier)
        copied = table.copy({
            "partition.default-name": "__DEFAULT_PARTITION__",
            "partition.legacy-name": "true",
        })
        self.assertEqual([1], self._read_ids(identifier))
        read_builder = copied.new_read_builder()
        rows = read_builder.new_read().to_arrow(read_builder.new_scan().plan().splits())
        self.assertEqual([1], rows.column("id").to_pylist())
        with self.assertRaises(RuntimeError) as rejected:
            self.catalog.alter_table(
                identifier, [SchemaChange.set_option("partition.default-name", "EMPTY")])
        self.assertIn("not supported yet", str(rejected.exception))

    def _create(self, identifier, arrow_schema, options=None):
        self.catalog.create_table(
            identifier,
            Schema.from_pyarrow_schema(
                arrow_schema, partition_keys=["pt"], options=options),
            False)

    def _append(self, identifier, columns, arrow_schema):
        table = self.catalog.get_table(identifier)
        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        try:
            table_write.write_arrow(pa.Table.from_pydict(columns, schema=arrow_schema))
            table_commit.commit(table_write.prepare_commit())
        finally:
            table_write.close()
            table_commit.close()

    def _assert_stale_commit_rejected(self, name, arrow_schema, columns, change):
        identifier = "test_db." + name
        self._create(identifier, arrow_schema)
        table = self.catalog.get_table(identifier)
        write_builder = table.new_stream_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        try:
            table_write.write_arrow(pa.Table.from_pydict(columns, schema=arrow_schema))
            self.catalog.alter_table(identifier, [change])
            with self.assertRaises(RuntimeError) as rejected:
                table_commit.commit(table_write.prepare_commit(1), 1)
            self.assertIn(
                "Cannot commit files written with partition layout", str(rejected.exception))
            self.assertIsNone(table.snapshot_manager().get_latest_snapshot())
        finally:
            table_write.close()
            table_commit.close()
        self._append(identifier, columns, arrow_schema)
        self.assertEqual(columns["id"], self._read_ids(identifier))

    def _diverge(self, identifier, updates):
        table = self.catalog.get_table(identifier)
        current = table.schema_manager.latest()
        options = dict(current.options)
        options.update(updates)
        diverged = TableSchema(
            current.version,
            current.id + 1,
            current.fields,
            current.highest_field_id,
            current.partition_keys,
            current.primary_keys,
            options,
            current.comment,
            current.time_millis)
        self.assertTrue(table.schema_manager.commit(diverged, current.options))

    def _read_ids(self, identifier):
        table = self.catalog.get_table(identifier)
        read_builder = table.new_read_builder()
        rows = read_builder.new_read().to_arrow(read_builder.new_scan().plan().splits())
        return rows.column("id").to_pylist()
