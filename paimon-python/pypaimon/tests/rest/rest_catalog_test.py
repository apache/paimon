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

import unittest

import pyarrow as pa

from pypaimon import Schema
from pypaimon.common.identifier import Identifier
from pypaimon.table.instant import Instant
from pypaimon.table.row.blob import BlobDescriptor, BlobViewStruct
from pypaimon.tests.rest.rest_base_test import RESTBaseTest


class RESTCatalogTest(RESTBaseTest):

    def test_nested_namespaces(self):
        catalog = self.rest_catalog
        catalog.create_database("sales.cn", False)
        self.assertIn("sales.cn", catalog.list_databases())
        self.assertIn("sales.cn", catalog.list_databases_paged().elements)
        catalog.create_table("sales.cn.orders", Schema.from_pyarrow_schema(self.pa_schema), False)
        table = catalog.get_table("sales.cn.orders")
        identifier = Identifier("sales.cn", "orders")
        self.assertEqual(table.identifier, identifier)
        self.assertEqual(catalog.get_table(identifier).table_path, table.table_path)
        self.assertEqual(catalog.get_table("`sales.cn`.orders").identifier, identifier)
        self.assertEqual(catalog.get_table_by_id(table.catalog_environment.uuid).identifier, identifier)
        self.assertEqual(catalog.catalog_loader().load().get_table("sales.cn.orders").identifier, identifier)
        self.assertEqual(catalog.list_tables_paged("sales.cn").elements, ["orders"])
        self.assertIsNotNone(catalog.get_table("sales.cn.orders$snapshots"))
        catalog.create_branch("sales.cn.orders", "release.v1")
        branch = catalog.get_table("sales.cn.orders$branch_release.v1")
        self.assertEqual(branch.identifier, Identifier("sales.cn", "orders", "release.v1"))
        catalog.drop_branch(identifier, "release.v1")
        catalog.create_database("sales.eu.fr", False)
        catalog.rename_table("sales.cn.orders", "sales.eu.fr.recent")
        self.assertEqual(catalog.list_tables("sales.eu.fr"), ["recent"])
        self.assertEqual(catalog.get_table("sales.eu.fr.recent").catalog_environment.uuid,
                         table.catalog_environment.uuid)
        catalog.drop_table("sales.eu.fr.recent")
        catalog.drop_database("sales.cn")
        catalog.drop_database("sales.eu.fr")

    def test_quoted_namespace_with_branch_marker(self):
        catalog = self.rest_catalog
        identifier = Identifier("sales.region$branch_uk", "orders")
        catalog.create_database(identifier.database, False)
        catalog.create_table(identifier, Schema.from_pyarrow_schema(self.pa_schema), False)
        for name in (identifier, identifier.quoted_name(), "sales.`region$branch_uk`.orders"):
            self.assertEqual(catalog.get_table(name).identifier, identifier)

    def test_nested_table_cli_and_branch_commands(self):
        from argparse import Namespace
        from unittest.mock import patch

        from pypaimon.cli import cli_branch, cli_table, cli_tag

        catalog = self.rest_catalog
        catalog.create_database("sales.cn", False)
        catalog.create_table("sales.cn.orders", Schema.from_pyarrow_schema(self.pa_schema), False)
        args = Namespace(config="unused", table="sales.cn.orders", target="sales.cn.recent")
        with patch("pypaimon.cli.cli.load_catalog_config", return_value=self.options):
            self.assertEqual(cli_table._open_schema_table(args).identifier, Identifier("sales.cn", "orders"))
            for command in (cli_tag, cli_branch):
                _, name = command._open_catalog(args)
                self.assertEqual(name, args.table)
            cli_table.cmd_table_rename(args)
        self.assertEqual(catalog.list_tables("sales.cn"), ["recent"])

    def test_multimodal_copy_preserves_quoted_table_and_branch(self):
        from pypaimon.multimodal.connection import MultimodalConnection

        conn = MultimodalConnection(self.rest_catalog, "sales")
        table = conn.create_table("sales.`cn.orders`", schema=self.pa_schema)
        conn.create_table("sales.cn.orders", schema=self.pa_schema)
        copied = table.copy({})
        self.assertEqual(copied.name, table.name)
        self.assertEqual(conn.get_table(copied.name).raw_table.identifier, Identifier("sales", "cn.orders"))
        self.rest_catalog.create_branch(table.raw_table.identifier, "release.v1")
        branched = copied.copy({"branch": "release.v1"})
        self.assertEqual(conn.get_table(branched.name).raw_table.identifier,
                         Identifier("sales", "cn.orders", "release.v1"))

    def test_multimodal_default_database_preserves_literal_branch_markers(self):
        from pypaimon.multimodal.connection import MultimodalConnection

        catalog = self.rest_catalog
        schema = pa.schema([("id", pa.int32())])
        other = MultimodalConnection(catalog, "sales")
        other.create_table("region", schema=schema)
        catalog.create_branch(Identifier("sales", "region"), "uk.orders")
        branch = Identifier("sales", "region", branch="uk.orders")

        def rows(identifier):
            builder = catalog.get_table(identifier).new_read_builder()
            return builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pylist()

        for database in ("sales.region$branch_uk", "sales.we`ird"):
            conn = MultimodalConnection(catalog, database)
            intended = Identifier(database, "orders")
            conn.create_table("orders", schema=schema)
            table = conn.get_table("orders")
            self.assertEqual(table.raw_table.identifier, intended)
            self.assertEqual(conn.get_table(table.name).raw_table.identifier, intended)
            table.add(pa.Table.from_pylist([{"id": 99}], schema=schema))
            self.assertEqual(rows(intended), [{"id": 99}])
            self.assertEqual(rows(branch), [])
            self.assertEqual(conn.get_table("sales.region$branch_uk.orders").raw_table.identifier, branch)
            conn.create_table("`orders.v2`", schema=schema)
            self.assertEqual(conn.get_table("`orders.v2`").raw_table.identifier, Identifier(database, "orders.v2"))
            conn.drop_table("orders")
            self.assertEqual(catalog.list_tables(database), ["orders.v2"])

    def test_nested_multimodal_and_lerobot_tables(self):
        from pypaimon.multimodal.connection import MultimodalConnection
        from pypaimon.multimodal.lerobot.api import _create_target_table, _plan_target_table
        from pypaimon.multimodal.lerobot.metadata import _companion_table_identifiers

        catalog = self.rest_catalog
        connection = MultimodalConnection(catalog, "sales.cn")
        connection.create_table("orders", schema=self.pa_schema)
        self.assertIn("sales.cn", catalog.list_databases())
        self.assertNotIn("sales", catalog.list_databases())
        catalog.create_database("sales", False)
        for name, expected in [("robot", "robot"), ("sales.cn.`old.v1`", "old.v1"), ("`robot.v2`", "robot.v2")]:
            frames, schema = _plan_target_table(connection, name, self.pa_schema, {}, [])
            table = _create_target_table(connection, frames, schema).raw_table
            self.assertEqual(table.identifier, Identifier("sales.cn", expected + "_frames"))
            for key, value in _companion_table_identifiers(table).items():
                catalog.create_table(value, schema, False)
                self.assertEqual(catalog.get_table(value).identifier, Identifier("sales.cn", expected + "_" + key))
        self.assertEqual(catalog.list_tables("sales"), [])

    def test_nested_lerobot_writer_reopens_the_same_table_group(self):
        import numpy as np
        import pytest

        pytest.importorskip("lerobot.datasets.compute_stats")
        from pypaimon.multimodal.connection import MultimodalConnection
        from pypaimon.multimodal.lerobot import PaimonLeRobotWriter

        connection = MultimodalConnection(self.rest_catalog, "sales.cn")
        features = {"action": {"dtype": "float32", "shape": (1,), "names": None}}
        for name, task in [("robot", "pick"), ("sales.cn.robot", "move")]:
            writer = PaimonLeRobotWriter(connection, name, fps=10, features=features)
            writer.add_frame({"action": np.array([1.0], dtype=np.float32), "task": task})
            writer.save_episode()
            writer.finalize()

        self.assertNotIn("sales", self.rest_catalog.list_databases())
        self.assertCountEqual(self.rest_catalog.list_tables("sales.cn"), ["robot", "robot_episodes", "robot_datasets"])
        for name, expected_rows in [("robot", 2), ("robot_episodes", 2), ("robot_datasets", 1)]:
            builder = self.rest_catalog.get_table("sales.cn." + name).new_read_builder()
            rows = builder.new_read().to_arrow(builder.new_scan().plan().splits())
            self.assertEqual(rows.num_rows, expected_rows, name)

    def test_blob_view_mixed_database_boundaries(self):
        catalog = self.rest_catalog
        catalog.create_database("media", False)
        catalog.create_database("media.cn", False)
        schema = pa.schema([("id", pa.int32()), ("picture", pa.large_binary())])

        def write(name, values, view=False):
            options = {"data-evolution.enabled": "true", "row-tracking.enabled": "true", "bucket": "-1"}
            if view:
                options["blob-view-field"] = "picture"
            catalog.create_table(name, Schema.from_pyarrow_schema(schema, options=options), False)
            table = catalog.get_table(name)
            builder = table.new_batch_write_builder()
            writer = builder.new_write()
            try:
                writer.write_arrow(pa.Table.from_pydict(
                    {"id": list(range(len(values))), "picture": values}, schema=schema))
                builder.new_commit().commit(writer.prepare_commit())
            finally:
                writer.close()
            return table

        def read(table):
            builder = table.new_read_builder()
            rows = builder.new_read().to_arrow(builder.new_scan().plan().splits(), blob_parallelism=2)
            return rows.sort_by("id").column("picture").to_pylist()

        flat = write("media.`cn.images`", [b"flat"])
        nested = write("media.cn.images", [b"nested", None])
        references = [BlobViewStruct.of(source, "picture", row).serialize()
                      for source, row in [(flat, 0), (nested, 0), (nested, 1)]] + [None]
        # A single-level destination can contain both formats in one batch.
        view = write("default.refs", references, view=True)
        self.assertEqual(read(view), [b"flat", b"nested", None, None])
        self.assertEqual(read(view.copy({"blob-view.resolve.enabled": "false"})), references)
        descriptors = read(view.copy({"blob-as-descriptor": "true"}))
        self.assertTrue(all(BlobDescriptor.is_blob_descriptor(value) for value in descriptors[:2]))
        self.assertNotEqual(descriptors[0], descriptors[1])
        self.assertEqual(descriptors[2:], [None, None])

        # Neighboring rows in one view can have different originating FileIOs.
        indirect = [BlobViewStruct.of(view, "picture", row).serialize() for row in (0, 1, 2, 3)]
        root = write("media.cn.root", indirect, view=True)
        self.assertEqual(read(root), [b"flat", b"nested", None, None])
        self.assertEqual(read(root.copy({"blob-as-descriptor": "true"})), descriptors)

    def test_blob_view_reference_cycle(self):
        schema = pa.schema([("picture", pa.large_binary())])
        options = {"data-evolution.enabled": "true", "row-tracking.enabled": "true",
                   "bucket": "-1", "blob-view-field": "picture"}
        self.rest_catalog.create_table("default.cycle", Schema.from_pyarrow_schema(schema, options=options), False)
        table = self.rest_catalog.get_table("default.cycle")
        builder = table.new_batch_write_builder()
        writer = builder.new_write()
        try:
            refs = [BlobViewStruct.of(table, "picture", row).serialize() for row in (1, 0)]
            writer.write_arrow(pa.Table.from_pydict({"picture": refs}, schema=schema))
            builder.new_commit().commit(writer.prepare_commit())
        finally:
            writer.close()
        reader = table.new_read_builder()
        with self.assertRaisesRegex(ValueError, "Cyclic blob view reference"):
            reader.new_read().to_arrow(reader.new_scan().plan().splits())

    def test_dotted_objects_and_nested_databases_are_distinct(self):
        catalog = self.rest_catalog
        catalog.create_database("sales", False)
        catalog.create_database("sales.cn", False)
        names = ["sales.cn.orders", "sales.`cn.orders`"]
        ids = [Identifier("sales.cn", "orders"), Identifier("sales", "cn.orders")]
        for name in names:
            catalog.create_table(name, Schema.from_pyarrow_schema(self.pa_schema), False)
        uuids = [catalog.get_table(name).catalog_environment.uuid for name in names]
        self.assertNotEqual(*uuids)
        self.assertEqual([catalog.get_table_by_id(uid).identifier for uid in uuids], ids)
        self.assertEqual(catalog.list_tables("sales"), ["cn.orders"])
        self.assertEqual(catalog.list_tables("sales.cn"), ["orders"])
        catalog.create_branch(names[0], "release.v1")
        self.assertNotIn("release.v1", catalog.list_branches(names[1]))
        catalog.rename_table(names[1], "sales.old")
        catalog.drop_table("sales.old")
        catalog.drop_database("sales")
        self.assertEqual(catalog.get_table(names[0]).catalog_environment.uuid, uuids[0])
        self.assertIn("release.v1", catalog.list_branches(names[0]))
        catalog.drop_table(names[0])
        catalog.drop_database("sales.cn")

    def test_escaped_backtick_does_not_alias_another_table(self):
        catalog = self.rest_catalog
        catalog.create_database("sales.cn", False)
        schema = Schema.from_pyarrow_schema(self.pa_schema)
        quoted = "sales.cn.`we``ird.v1`"
        literal = Identifier("sales.cn", "we`ird.v1")
        other = Identifier("sales.cn", "weird.v1")
        for identifier in (literal, other):
            catalog.create_table(identifier, schema, False)
        self.assertEqual(catalog.get_table(quoted).identifier, literal)
        catalog.drop_table(quoted)
        self.assertEqual(catalog.list_tables("sales.cn"), [other.object])

    def test_quoted_dots_in_table_names(self):
        catalog = self.rest_catalog
        identifier = Identifier("default", "orders.v1")
        catalog.create_table("default.`orders.v1`", Schema.from_pyarrow_schema(self.pa_schema), False)
        self.assertEqual(catalog.get_table("default.`orders.v1`").identifier, identifier)
        self.assertEqual(catalog.get_table(identifier).identifier, identifier)
        catalog.rename_table("default.`orders.v1`", "default.`orders.v2`")
        self.assertIn("orders.v2", catalog.list_tables("default"))
        catalog.drop_table("default.`orders.v2`")

    def test_catalog_rollback(self):
        """Test table rollback to snapshot and tag."""
        table_name = "default.table_for_rollback"
        pa_schema = pa.schema([('col1', pa.int32())])
        schema = Schema.from_pyarrow_schema(pa_schema, options={"write-only": "true"})
        self.rest_catalog.create_table(table_name, schema, False)
        table = self.rest_catalog.get_table(table_name)
        identifier = Identifier.from_string(table_name)

        # Write 10 commits and create a tag for each
        for i in range(10):
            write_builder = table.new_batch_write_builder()
            table_write = write_builder.new_write()
            table_commit = write_builder.new_commit()
            data = pa.Table.from_pydict({'col1': [i]}, schema=pa_schema)
            table_write.write_arrow(data)
            table_commit.commit(table_write.prepare_commit())
            table_write.close()
            table_commit.close()
            table.create_tag("tag-{}".format(i + 1))

        snapshot_mgr = table.snapshot_manager()
        tag_mgr = table.tag_manager()

        # Verify we have 10 snapshots and 10 tags
        latest = snapshot_mgr.get_latest_snapshot()
        self.assertEqual(latest.id, 10)

        # --- Rollback to snapshot 4 ---
        rollback_to_snapshot_id = 4
        self.rest_catalog.rollback_to(
            identifier, Instant.snapshot(rollback_to_snapshot_id))

        # After rollback, latest snapshot should be 4
        latest_after = snapshot_mgr.get_latest_snapshot()
        self.assertEqual(latest_after.id, rollback_to_snapshot_id)

        # Tags with snapshot > 4 should be cleaned (tag-6 and above)
        self.assertFalse(tag_mgr.tag_exists("tag-{}".format(rollback_to_snapshot_id + 2)))

        # Snapshots > 4 should not exist
        snapshot_5 = snapshot_mgr.get_snapshot_by_id(rollback_to_snapshot_id + 1)
        self.assertIsNone(snapshot_5)

        # Rollback to a non-existent snapshot (5) should fail
        with self.assertRaises(ValueError) as context:
            self.rest_catalog.rollback_to(
                identifier, Instant.snapshot(rollback_to_snapshot_id + 1))
        self.assertIn("Rollback snapshot", str(context.exception))
        self.assertIn("doesn't exist", str(context.exception))

        # --- Rollback to tag-3 (snapshot 3) ---
        rollback_to_tag_name = "tag-{}".format(rollback_to_snapshot_id - 1)
        self.rest_catalog.rollback_to(identifier, Instant.tag(rollback_to_tag_name))

        tag_snapshot = tag_mgr.get_or_throw(rollback_to_tag_name).trim_to_snapshot()
        latest_after_tag = snapshot_mgr.get_latest_snapshot()
        self.assertEqual(latest_after_tag.id, tag_snapshot.id)

        # --- Rollback to snapshot 2 with from_snapshot check ---
        # from_snapshot=4 should fail because latest is 3
        with self.assertRaises(Exception) as context:
            self.rest_catalog.rollback_to(
                identifier, Instant.snapshot(2), from_snapshot=4)
        self.assertIn("Latest snapshot 3 is not 4", str(context.exception))

        # from_snapshot=3 should succeed
        self.rest_catalog.rollback_to(
            identifier, Instant.snapshot(2), from_snapshot=3)
        latest_final = snapshot_mgr.get_latest_snapshot()
        self.assertEqual(latest_final.id, 2)

    def test_catalog_rollback_to_nonexistent_tag(self):
        """Test that rollback to a non-existent tag raises an error."""
        table_name = "default.table_rollback_no_tag"
        pa_schema = pa.schema([('col1', pa.int32())])
        schema = Schema.from_pyarrow_schema(pa_schema)
        self.rest_catalog.create_table(table_name, schema, False)
        table = self.rest_catalog.get_table(table_name)
        identifier = Identifier.from_string(table_name)

        # Write one commit so the table has a snapshot
        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        data = pa.Table.from_pydict({'col1': [1]}, schema=pa_schema)
        table_write.write_arrow(data)
        table_commit.commit(table_write.prepare_commit())
        table_write.close()
        table_commit.close()

        with self.assertRaises(ValueError) as context:
            self.rest_catalog.rollback_to(
                identifier, Instant.tag("nonexistent-tag"))
        self.assertIn("Rollback tag", str(context.exception))
        self.assertIn("nonexistent-tag", str(context.exception))
        self.assertIn("doesn't exist", str(context.exception))

    def test_catalog_rollback_with_string_identifier(self):
        """Test rollback using a string identifier instead of Identifier object."""
        table_name = "default.table_rollback_str_id"
        pa_schema = pa.schema([('col1', pa.int32())])
        schema = Schema.from_pyarrow_schema(pa_schema)
        self.rest_catalog.create_table(table_name, schema, False)
        table = self.rest_catalog.get_table(table_name)

        for i in range(3):
            write_builder = table.new_batch_write_builder()
            table_write = write_builder.new_write()
            table_commit = write_builder.new_commit()
            data = pa.Table.from_pydict({'col1': [i]}, schema=pa_schema)
            table_write.write_arrow(data)
            table_commit.commit(table_write.prepare_commit())
            table_write.close()
            table_commit.close()

        snapshot_mgr = table.snapshot_manager()
        self.assertEqual(snapshot_mgr.get_latest_snapshot().id, 3)

        # Use string identifier directly (not Identifier object)
        self.rest_catalog.rollback_to(table_name, Instant.snapshot(2))
        self.assertEqual(snapshot_mgr.get_latest_snapshot().id, 2)

    def test_catalog_rollback_on_nonexistent_table(self):
        """Test that rollback on a non-existent table raises an error."""
        from pypaimon.catalog.catalog_exception import TableNotExistException
        identifier = Identifier.from_string("default.no_such_table")
        with self.assertRaises(TableNotExistException) as context:
            self.rest_catalog.rollback_to(identifier, Instant.snapshot(1))
        self.assertIn("default.no_such_table", str(context.exception))
        self.assertIn("does not exist", str(context.exception))

    def test_table_operations_reject_branch_and_system_tables(self):
        from pypaimon.tests.catalog_table_guard_test import assert_table_guards
        assert_table_guards(self, self.rest_catalog, 'guard_db')

    def test_table_rollback_to_snapshot(self):
        """Test table-level rollback_to_snapshot via FileStoreTable."""
        table_name = "default.table_level_rollback_snapshot"
        pa_schema = pa.schema([('col1', pa.int32())])
        schema = Schema.from_pyarrow_schema(pa_schema, options={"write-only": "true"})
        self.rest_catalog.create_table(table_name, schema, False)
        table = self.rest_catalog.get_table(table_name)

        # Write 5 commits
        for i in range(5):
            write_builder = table.new_batch_write_builder()
            table_write = write_builder.new_write()
            table_commit = write_builder.new_commit()
            data = pa.Table.from_pydict({'col1': [i]}, schema=pa_schema)
            table_write.write_arrow(data)
            table_commit.commit(table_write.prepare_commit())
            table_write.close()
            table_commit.close()

        snapshot_mgr = table.snapshot_manager()
        self.assertEqual(snapshot_mgr.get_latest_snapshot().id, 5)

        # Rollback to snapshot 3 via table method (singledispatch on int)
        table.rollback_to(3)

        self.assertEqual(snapshot_mgr.get_latest_snapshot().id, 3)
        self.assertIsNone(snapshot_mgr.get_snapshot_by_id(4))
        self.assertIsNone(snapshot_mgr.get_snapshot_by_id(5))

    def test_table_rollback_to_tag(self):
        """Test table-level rollback_to_tag via FileStoreTable."""
        table_name = "default.table_level_rollback_tag"
        pa_schema = pa.schema([('col1', pa.int32())])
        schema = Schema.from_pyarrow_schema(pa_schema, options={"write-only": "true"})
        self.rest_catalog.create_table(table_name, schema, False)
        table = self.rest_catalog.get_table(table_name)

        # Write 5 commits and create tags
        for i in range(5):
            write_builder = table.new_batch_write_builder()
            table_write = write_builder.new_write()
            table_commit = write_builder.new_commit()
            data = pa.Table.from_pydict({'col1': [i]}, schema=pa_schema)
            table_write.write_arrow(data)
            table_commit.commit(table_write.prepare_commit())
            table_write.close()
            table_commit.close()
            table.create_tag("v{}".format(i + 1))

        snapshot_mgr = table.snapshot_manager()
        tag_mgr = table.tag_manager()
        self.assertEqual(snapshot_mgr.get_latest_snapshot().id, 5)

        # Rollback to tag v3 (singledispatch on str)
        table.rollback_to("v3")

        self.assertEqual(snapshot_mgr.get_latest_snapshot().id, 3)
        # Tags with snapshot > 3 should be cleaned
        self.assertFalse(tag_mgr.tag_exists("v4"))
        self.assertFalse(tag_mgr.tag_exists("v5"))
        # Tag v3 should still exist
        self.assertTrue(tag_mgr.tag_exists("v3"))

    def test_table_rollback_to_nonexistent_snapshot(self):
        """Test that table-level rollback to non-existent snapshot raises ValueError."""
        table_name = "default.table_level_rollback_no_snap"
        pa_schema = pa.schema([('col1', pa.int32())])
        schema = Schema.from_pyarrow_schema(pa_schema)
        self.rest_catalog.create_table(table_name, schema, False)
        table = self.rest_catalog.get_table(table_name)

        # Write 2 commits
        for i in range(2):
            write_builder = table.new_batch_write_builder()
            table_write = write_builder.new_write()
            table_commit = write_builder.new_commit()
            data = pa.Table.from_pydict({'col1': [i]}, schema=pa_schema)
            table_write.write_arrow(data)
            table_commit.commit(table_write.prepare_commit())
            table_write.close()
            table_commit.close()

        # Rollback to snapshot 99 should fail
        with self.assertRaises(Exception) as context:
            table.rollback_to(99)
        self.assertIn("Rollback snapshot", str(context.exception))
        self.assertIn("99", str(context.exception))
        self.assertIn("doesn't exist", str(context.exception))

    def test_table_rollback_to_nonexistent_tag(self):
        """Test that table-level rollback to non-existent tag raises ValueError."""
        table_name = "default.table_level_rollback_no_tag"
        pa_schema = pa.schema([('col1', pa.int32())])
        schema = Schema.from_pyarrow_schema(pa_schema)
        self.rest_catalog.create_table(table_name, schema, False)
        table = self.rest_catalog.get_table(table_name)

        # Write 1 commit
        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        data = pa.Table.from_pydict({'col1': [1]}, schema=pa_schema)
        table_write.write_arrow(data)
        table_commit.commit(table_write.prepare_commit())
        table_write.close()
        table_commit.close()

        with self.assertRaises(Exception) as context:
            table.rollback_to("no-such-tag")
        self.assertIn("Rollback tag", str(context.exception))
        self.assertIn("no-such-tag", str(context.exception))
        self.assertIn("doesn't exist", str(context.exception))

    def test_catalog_load_snapshot(self):
        """Test RESTCatalog.load_snapshot returns the latest snapshot."""
        table_name = "default.table_for_load_snapshot"
        pa_schema = pa.schema([('col1', pa.int32())])
        schema = Schema.from_pyarrow_schema(pa_schema)
        self.rest_catalog.create_table(table_name, schema, False)
        table = self.rest_catalog.get_table(table_name)
        identifier = Identifier.from_string(table_name)

        # Initially, no snapshot exists
        table_snapshot = self.rest_catalog.load_snapshot(identifier)
        self.assertIsNone(table_snapshot)

        # Write 3 commits
        for i in range(3):
            write_builder = table.new_batch_write_builder()
            table_write = write_builder.new_write()
            table_commit = write_builder.new_commit()
            data = pa.Table.from_pydict({'col1': [i]}, schema=pa_schema)
            table_write.write_arrow(data)
            table_commit.commit(table_write.prepare_commit())
            table_write.close()
            table_commit.close()

        # Load snapshot should return the latest (snapshot 3)
        snapshot = self.rest_catalog.load_snapshot(identifier).snapshot
        self.assertIsNotNone(snapshot)
        self.assertEqual(snapshot.id, 3)
        self.assertEqual(snapshot.schema_id, 0)

    def test_catalog_load_snapshot_with_string_identifier(self):
        """Test load_snapshot using a string identifier instead of Identifier object."""
        table_name = "default.table_load_snapshot_str_id"
        pa_schema = pa.schema([('col1', pa.int32())])
        schema = Schema.from_pyarrow_schema(pa_schema)
        self.rest_catalog.create_table(table_name, schema, False)
        table = self.rest_catalog.get_table(table_name)

        # Write 2 commits
        for i in range(2):
            write_builder = table.new_batch_write_builder()
            table_write = write_builder.new_write()
            table_commit = write_builder.new_commit()
            data = pa.Table.from_pydict({'col1': [i]}, schema=pa_schema)
            table_write.write_arrow(data)
            table_commit.commit(table_write.prepare_commit())
            table_write.close()
            table_commit.close()

        # Use string identifier directly
        table_snapshot = self.rest_catalog.load_snapshot(table_name)
        self.assertIsNotNone(table_snapshot)
        self.assertEqual(table_snapshot.snapshot.id, 2)

    def test_catalog_load_snapshot_nonexistent_table(self):
        """Test that load_snapshot on a non-existent table raises an error."""
        from pypaimon.catalog.catalog_exception import TableNotExistException
        identifier = Identifier.from_string("default.no_such_table_for_snapshot")
        with self.assertRaises(TableNotExistException) as context:
            self.rest_catalog.load_snapshot(identifier)
        self.assertIn("no_such_table_for_snapshot", str(context.exception))
        self.assertIn("does not exist", str(context.exception))

    def test_get_table_by_id(self):
        from pypaimon.catalog.catalog_exception import (TableIdNoPermissionException,
                                                        TableIdNotExistException)
        from pypaimon.execution.native.table import _resolved_rest_table_response
        # a dotted database name must come back unchanged
        identifier = Identifier.create("test.table_db", "get_table_by_id")
        self.rest_catalog.create_database(identifier.get_database_name(), False)
        pa_schema = pa.schema([('col1', pa.int32())])
        self.rest_catalog.create_table(identifier, Schema.from_pyarrow_schema(pa_schema), False)
        table = self.rest_catalog.get_table(identifier)
        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        table_write.write_arrow(pa.Table.from_pydict({'col1': [1]}, schema=pa_schema))
        table_commit.commit(table_write.prepare_commit())
        table_write.close()
        table_commit.close()

        table_id = table.catalog_environment.uuid
        table_by_id = self.rest_catalog.get_table_by_id(table_id)
        self.assertEqual(table_by_id.catalog_environment.uuid, table_id)
        self.assertEqual(table_by_id.identifier.get_database_name(), "test.table_db")
        self.assertEqual(table_by_id.identifier.get_table_name(), "get_table_by_id")
        self.assertEqual(table_by_id.table_path, table.table_path)
        # native readers can reuse the response
        self.assertIsNotNone(_resolved_rest_table_response(table_by_id))
        read_builder = table_by_id.new_read_builder()
        result = read_builder.new_read().to_arrow(read_builder.new_scan().plan().splits())
        self.assertEqual(result.column('col1').to_pylist(), [1])

        with self.assertRaises(TableIdNotExistException):
            self.rest_catalog.get_table_by_id("missing_table_id")
        self.server.add_no_permission_table(identifier)
        with self.assertRaises(TableIdNoPermissionException):
            self.rest_catalog.get_table_by_id(table_id)

    def test_alter_table_column_errors(self):
        from pypaimon.catalog.catalog_exception import (ColumnAlreadyExistException,
                                                        ColumnNotExistException,
                                                        TableNotExistException)
        from pypaimon.schema.data_types import AtomicType
        from pypaimon.schema.schema_change import SchemaChange
        identifier = "default.alter_table_column_errors"
        pa_schema = pa.schema([('col1', pa.int32())])
        self.rest_catalog.create_table(identifier, Schema.from_pyarrow_schema(pa_schema), False)

        with self.assertRaises(ColumnNotExistException) as context:
            self.rest_catalog.alter_table(identifier, [SchemaChange.drop_column('missing')])
        self.assertIn("missing", str(context.exception))
        with self.assertRaises(ColumnAlreadyExistException) as context:
            self.rest_catalog.alter_table(identifier, [SchemaChange.add_column('col1', AtomicType('INT'))])
        self.assertIn("col1", str(context.exception))

        missing = "default.no_such_table"
        with self.assertRaises(TableNotExistException):
            self.rest_catalog.alter_table(missing, [SchemaChange.drop_column('col1')])
        self.rest_catalog.alter_table(missing, [SchemaChange.drop_column('col1')], True)

    def test_create_table_in_missing_database(self):
        from pypaimon.catalog.catalog_exception import DatabaseNotExistException
        pa_schema = pa.schema([('col1', pa.int32())])
        with self.assertRaises(DatabaseNotExistException) as context:
            self.rest_catalog.create_table(
                "no_such_db.table", Schema.from_pyarrow_schema(pa_schema), False)
        self.assertIn("no_such_db", str(context.exception))

    def test_catalog_load_snapshot_after_rollback(self):
        """Test load_snapshot returns correct snapshot after rollback."""
        table_name = "default.table_load_snapshot_after_rollback"
        pa_schema = pa.schema([('col1', pa.int32())])
        schema = Schema.from_pyarrow_schema(pa_schema, options={"write-only": "true"})
        self.rest_catalog.create_table(table_name, schema, False)
        table = self.rest_catalog.get_table(table_name)
        identifier = Identifier.from_string(table_name)

        # Write 5 commits
        for i in range(5):
            write_builder = table.new_batch_write_builder()
            table_write = write_builder.new_write()
            table_commit = write_builder.new_commit()
            data = pa.Table.from_pydict({'col1': [i]}, schema=pa_schema)
            table_write.write_arrow(data)
            table_commit.commit(table_write.prepare_commit())
            table_write.close()
            table_commit.close()

        # Verify latest snapshot is 5
        table_snapshot = self.rest_catalog.load_snapshot(identifier)
        self.assertEqual(table_snapshot.snapshot.id, 5)

        # Rollback to snapshot 3
        from pypaimon.table.instant import Instant
        self.rest_catalog.rollback_to(identifier, Instant.snapshot(3))

        # Load snapshot should now return snapshot 3
        table_snapshot = self.rest_catalog.load_snapshot(identifier)
        self.assertIsNotNone(table_snapshot)
        self.assertEqual(table_snapshot.snapshot.id, 3)


if __name__ == '__main__':
    unittest.main()
