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

import multiprocessing
import os
import shutil
import tempfile
import time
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

    def test_non_local_file_io_rejects_layout_alter_before_snapshot(self):
        from unittest.mock import MagicMock, patch

        from pypaimon.schema.schema_manager import SchemaManager

        table_path = "oss://bucket/warehouse/test_db.db/non_local_layout"
        manager = SchemaManager(MagicMock(), table_path)
        schema = TableSchema(
            0, 0, [], 0, ["pt"], [], {}, "", 0)
        with patch(
                "pypaimon.snapshot.snapshot_manager.SnapshotManager.get_latest_snapshot",
                return_value=None):
            with self.assertRaises(NotImplementedError) as rejected:
                manager._generate_table_schema(
                    schema, [SchemaChange.set_option("partition.default-name", "EMPTY")])
        self.assertIn("cross-process publication lock", str(rejected.exception))

    def test_non_local_file_io_rejects_layout_alter_after_snapshot(self):
        from unittest.mock import MagicMock, patch

        from pypaimon.schema.schema_manager import SchemaManager

        table_path = "oss://bucket/warehouse/test_db.db/non_local_layout_after"
        manager = SchemaManager(MagicMock(), table_path)
        schema = TableSchema(
            0, 0, [], 0, ["pt"], [], {}, "", 0)
        with patch(
                "pypaimon.snapshot.snapshot_manager.SnapshotManager.get_latest_snapshot",
                return_value=object()):
            with self.assertRaises(NotImplementedError) as rejected:
                manager._generate_table_schema(
                    schema, [SchemaChange.set_option("partition.default-name", "EMPTY")])
        self.assertIn("cross-process publication lock", str(rejected.exception))

    def test_publication_lock_serializes_alter_with_first_snapshot(self):
        identifier = "test_db.concurrent_first_snapshot"
        schema = pa.schema([("id", pa.int64()), ("pt", pa.string())])
        self._create(identifier, schema)
        table = self.catalog.get_table(identifier)
        warehouse = self.catalog.warehouse
        ready = os.path.join(self.temp_dir, "lock_ready")
        release = os.path.join(self.temp_dir, "lock_release")
        finished = os.path.join(self.temp_dir, "alter_finished")

        holder = multiprocessing.Process(
            target=_hold_publication_lock,
            args=(warehouse, identifier, ready, release),
            daemon=True)
        alter_proc = multiprocessing.Process(
            target=_run_alter_partition_default,
            args=(warehouse, identifier, ready, finished),
            daemon=True)
        holder.start()
        alter_proc.start()
        self.assertTrue(
            _wait_for_file(ready, timeout=10),
            "lock holder did not acquire publication lock")
        time.sleep(0.3)
        self.assertFalse(os.path.exists(finished))
        open(release, "w", encoding="utf-8").close()
        self.assertTrue(
            _wait_for_file(finished, timeout=10),
            "alter did not finish after publication lock release")
        holder.join(timeout=10)
        alter_proc.join(timeout=10)
        self.assertEqual(
            "EMPTY",
            self.catalog.get_table(identifier).table_schema.options.get(
                "partition.default-name"))
        write_builder = table.new_stream_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        try:
            table_write.write_arrow(pa.Table.from_pydict(
                {"id": [1], "pt": [None]}, schema=schema))
            with self.assertRaises(RuntimeError):
                table_commit.commit(table_write.prepare_commit(1), 1)
        finally:
            table_write.close()
            table_commit.close()
        self.assertIsNone(table.snapshot_manager().get_latest_snapshot())

    def test_copy_rejects_runtime_partition_layout_override(self):
        identifier = "test_db.copy_override"
        schema = pa.schema([("id", pa.int64()), ("pt", pa.string())])
        self._create(identifier, schema)
        table = self.catalog.get_table(identifier)
        with self.assertRaises(NotImplementedError) as rejected:
            table.copy({"partition.default-name": "EMPTY"})
        self.assertIn("partition.default-name", str(rejected.exception))

    def test_repair_checks_tag_snapshots_when_snapshot_file_expired(self):
        identifier = "test_db.expired_tag_snapshot"
        schema = pa.schema([("id", pa.int64()), ("pt", pa.string())])
        self._create(identifier, schema, {"partition.default-name": "EMPTY"})
        self._append(identifier, {"id": [1], "pt": [None]}, schema)
        self.catalog.create_tag(identifier, "keep", 1)
        self._append(identifier, {"id": [2], "pt": [None]}, schema)
        table = self.catalog.get_table(identifier)
        os.remove(table.snapshot_manager().get_snapshot_path(1))
        self._diverge(identifier, {"partition.default-name": "__DEFAULT_PARTITION__"})
        self._append(identifier, {"id": [3], "pt": [None]}, schema)
        self._diverge(identifier, {"partition.default-name": "EMPTY"})
        with self.assertRaises(RuntimeError) as rejected:
            self.catalog.alter_table(
                identifier, [SchemaChange.remove_option("partition.default-name")])
        self.assertIn("not supported yet", str(rejected.exception))

    def test_reset_allows_same_physical_path_under_different_options(self):
        identifier = "test_db.same_physical_path"
        schema = pa.schema([("id", pa.int64()), ("pt", pa.string())])
        self._create(identifier, schema)
        self._append(identifier, {"id": [1], "pt": [None]}, schema)
        self._diverge(identifier, {"partition.default-name": "EMPTY"})
        self._append(identifier, {"id": [2], "pt": ["x"]}, schema)
        self.catalog.alter_table(
            identifier, [SchemaChange.remove_option("partition.default-name")])
        self.assertEqual([1, 2], self._read_ids(identifier))

    def test_reset_rejected_when_retained_tag_would_break(self):
        identifier = "test_db.retained_tag"
        schema = pa.schema([("id", pa.int64()), ("pt", pa.string())])
        self._create(identifier, schema, {"partition.default-name": "EMPTY"})
        self._append(identifier, {"id": [1], "pt": [None]}, schema)
        self.catalog.create_tag(identifier, "keep", 1)
        self._diverge(identifier, {"partition.default-name": "__DEFAULT_PARTITION__"})
        self._append(identifier, {"id": [2], "pt": [None]}, schema)
        self._diverge(identifier, {"partition.default-name": "EMPTY"})
        table = self.catalog.get_table(identifier)
        tagged = table.copy({"scan.tag-name": "keep"})
        self.assertEqual([1], self._read_ids_from_table(tagged))
        with self.assertRaises(RuntimeError) as rejected:
            self.catalog.alter_table(
                identifier, [SchemaChange.remove_option("partition.default-name")])
        self.assertIn("not supported yet", str(rejected.exception))

    def test_native_commit_rejects_stale_partition_layout(self):
        from unittest.mock import Mock
        from pypaimon.common.options.core_options import CoreOptions
        from pypaimon.manifest.schema.data_file_meta import DataFileMeta
        from pypaimon.schema.table_schema import TableSchema
        from pypaimon.write.commit_message import CommitMessage
        from pypaimon.write.partition_layout_commit import reject_stale_partition_layout_messages

        identifier = "test_db.native_stale"
        schema = pa.schema([("id", pa.int64()), ("pt", pa.string())])
        self._create(identifier, schema)
        table = self.catalog.get_table(identifier)
        current = table.schema_manager.latest()
        old_options = dict(current.options)
        old_options["partition.default-name"] = "EMPTY"
        old_schema = TableSchema(
            current.version, current.id, current.fields, current.highest_field_id,
            current.partition_keys, current.primary_keys, old_options,
            current.comment, current.time_millis)
        staged = DataFileMeta.create(
            file_name="data-0-0.parquet", file_size=10, row_count=1,
            min_key=None, max_key=None, key_stats=None, value_stats=None,
            min_sequence_number=0, max_sequence_number=0,
            schema_id=old_schema.id, level=0, extra_files=[])
        message = CommitMessage((None,), 0, [staged])
        table.schema_manager.latest = Mock(return_value=TableSchema(
            current.version, current.id + 1, current.fields, current.highest_field_id,
            current.partition_keys, current.primary_keys,
            {CoreOptions.PARTITION_DEFAULT_NAME.key(): "OTHER", **{
                k: v for k, v in current.options.items()
                if k != CoreOptions.PARTITION_DEFAULT_NAME.key()}},
            current.comment, current.time_millis))
        table.schema_manager.get_schema = Mock(return_value=old_schema)
        with self.assertRaises(RuntimeError) as rejected:
            reject_stale_partition_layout_messages(table, [message])
        self.assertIn("partition layout", str(rejected.exception))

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
        return self._read_ids_from_table(self.catalog.get_table(identifier))

    def _read_ids_from_table(self, table):
        read_builder = table.new_read_builder()
        rows = read_builder.new_read().to_arrow(read_builder.new_scan().plan().splits())
        return rows.column("id").to_pylist()


def _wait_for_file(path, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if os.path.exists(path):
            return True
        time.sleep(0.05)
    return False


def _hold_publication_lock(warehouse, identifier, ready_path, release_path):
    from pypaimon import CatalogFactory
    from pypaimon.snapshot.table_publication_lock import publication_lock

    catalog = CatalogFactory.create({"warehouse": warehouse})
    table = catalog.get_table(identifier)
    lock = publication_lock(table.file_io, table.table_path, table.current_branch())
    lock.acquire()
    try:
        with open(ready_path, "w", encoding="utf-8") as ready:
            ready.write("ready")
        while not os.path.exists(release_path):
            time.sleep(0.05)
    finally:
        lock.release()


def _run_alter_partition_default(warehouse, identifier, ready_path, finished_path):
    from pypaimon import CatalogFactory
    from pypaimon.schema.schema_change import SchemaChange

    while not os.path.exists(ready_path):
        time.sleep(0.05)
    catalog = CatalogFactory.create({"warehouse": warehouse})
    catalog.alter_table(
        identifier,
        [SchemaChange.set_option("partition.default-name", "EMPTY")])
    with open(finished_path, "w", encoding="utf-8") as finished:
        finished.write("done")

